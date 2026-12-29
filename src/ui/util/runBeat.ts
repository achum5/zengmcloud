import {
	RUN_BEAT_MS,
	runBeatRequest,
	type RunBeatStart,
} from "../../common/runBeat.ts";

// The page's beat for the games this copy of the game holds (common/runBeat.ts).

let current: RunBeatStart | undefined;
let timer: ReturnType<typeof setTimeout> | undefined;

const stop = () => {
	current = undefined;
	clearTimeout(timer);
	timer = undefined;
};

const next = () => {
	timer = setTimeout(async () => {
		const start = current;
		if (!start || Date.now() >= start.until) {
			stop();
			return;
		}
		let gone = false;
		try {
			const { url, init } = runBeatRequest(start);
			const { status } = await fetch(url, init);
			// Not this user's to write, or the room is gone.
			gone = status === 403 || status === 404;
		} catch {
			// Offline for a moment: the next one tries again.
		}
		if (!current) {
			return;
		}
		if (gone && current === start) {
			stop();
			return;
		}
		next();
	}, RUN_BEAT_MS);
};

// From the worker: beat (or go on beating, with what it says now), or stop.
// (The claim it is for was the first beat.)
export const runBeat = (message: { start: RunBeatStart } | { stop: true }) => {
	if (!("start" in message)) {
		stop();
		return;
	}
	current = message.start;
	if (timer === undefined) {
		next();
	}
};
