import { toUIWithoutWaiting } from "../../util/index.ts";
import { syncDebugLog } from "./debugLog.ts";
import { syncRunId } from "./instanceOwner.ts";
import type { SyncTransport } from "./types.ts";

// The page beats for this run while it holds games of the day, or has the
// league marked as being simmed (common/runBeat.ts).
type BeatFor = "day" | "sim";

// Until when the page was last told to, for each.
const until: Record<BeatFor, number> = { day: 0, sim: 0 };
// Bumped by a stop, so that a start still finding its token says nothing.
const turn: Record<BeatFor, number> = { day: 0, sim: 0 };

export const startRunBeat = async (
	transport: SyncTransport,
	lastsMs: number,
	what: BeatFor = "day",
): Promise<void> => {
	if (!transport.runBeatTarget) {
		return;
	}
	const mine = turn[what];
	let target;
	try {
		target = await transport.runBeatTarget(lastsMs);
	} catch (error) {
		syncDebugLog("simDayFence:beat-unavailable", { error: String(error) });
		return;
	}
	if (!target || mine !== turn[what]) {
		return;
	}
	until[what] = Math.max(until[what], Date.now() + lastsMs);
	toUIWithoutWaiting("runBeat", [
		{
			start: {
				...target,
				run: syncRunId(),
				until: Math.max(until.day, until.sim),
			},
		},
	]);
};

// It is still needed: told to go on well before it would stop by itself.
export const keepRunBeat = (
	transport: SyncTransport,
	lastsMs: number,
	what: BeatFor = "day",
) => {
	if (until[what] - Date.now() < lastsMs / 2) {
		void startRunBeat(transport, lastsMs, what);
	}
};

export const stopRunBeat = (what: BeatFor = "day") => {
	turn[what] += 1;
	if (until[what] > 0) {
		until[what] = 0;
		if (until[what === "day" ? "sim" : "day"] <= Date.now()) {
			toUIWithoutWaiting("runBeat", [{ stop: true }]);
		}
	}
};
