import {
	STEP_BEAT_MS,
	stepBeatRequest,
	stepClaimReadRequest,
	stepClaimStillOurs,
	type BeatRequest,
	type StepBeatStart,
} from "../../common/stepBeat.ts";

// The page's beat on the ready-up step the game is running (common/stepBeat.ts).
// One beat at a time: a new step's start replaces the last one's.

type Beating = {
	start: StepBeatStart;
	n: number;
	// The claim's updateTime as this page last saw it still this step's.
	updateTime: string | undefined;
	timer: ReturnType<typeof setTimeout> | undefined;
};

let current: Beating | undefined;

const send = async ({ url, init }: BeatRequest) => {
	const response = await fetch(url, init);
	return {
		status: response.status,
		doc: response.ok ? ((await response.json()) as unknown) : undefined,
	};
};

// One beat: write it onto the claim as last seen. If the claim changed since
// (another tab of this device beat it too, or a beat's answer got lost), read
// it, and beat onto it as it is now only while it is still this step's.
const beatOnce = async (
	beating: Beating,
): Promise<"beat" | "stop" | "retry"> => {
	for (let attempt = 0; attempt < 2; attempt += 1) {
		beating.n += 1;
		const wrote = await send(
			stepBeatRequest(beating.start, beating.n, beating.updateTime),
		);
		if (wrote.doc !== undefined) {
			beating.updateTime = stepClaimStillOurs(wrote.doc, beating.start);
			return beating.updateTime === undefined ? "stop" : "beat";
		}
		if (wrote.status === 403 || wrote.status === 404) {
			// Another user's claim now, or the room is gone.
			return "stop";
		}
		if (wrote.status !== 400 && wrote.status !== 409) {
			return "retry";
		}
		// Turned down: the claim changed.
		const read = await send(stepClaimReadRequest(beating.start));
		if (read.doc === undefined) {
			return read.status === 403 || read.status === 404 ? "stop" : "retry";
		}
		beating.updateTime = stepClaimStillOurs(read.doc, beating.start);
		if (beating.updateTime === undefined || current !== beating) {
			return "stop";
		}
	}
	return "retry";
};

const beat = async (beating: Beating) => {
	if (current !== beating) {
		return;
	}
	if (Date.now() >= beating.start.until) {
		stopStepBeat();
		return;
	}
	let result: "beat" | "stop" | "retry";
	try {
		result = await beatOnce(beating);
	} catch {
		// Offline for a moment: the next beat tries again.
		result = "retry";
	}
	if (current !== beating) {
		return;
	}
	if (result === "stop") {
		stopStepBeat();
		return;
	}
	beating.timer = setTimeout(() => {
		void beat(beating);
	}, STEP_BEAT_MS);
};

export const startStepBeat = (start: StepBeatStart) => {
	stopStepBeat();
	const beating: Beating = {
		start,
		n: 0,
		updateTime: undefined,
		timer: undefined,
	};
	current = beating;
	// The first beat at once: it is what says this page can beat at all.
	void beat(beating);
};

export const stopStepBeat = () => {
	if (current) {
		clearTimeout(current.timer);
		current = undefined;
	}
};

// From the worker: start beating a step, or stop.
export const stepBeat = (
	message: { start: StepBeatStart } | { stop: true },
) => {
	if ("start" in message) {
		startStepBeat(message.start);
	} else {
		stopStepBeat();
	}
};
