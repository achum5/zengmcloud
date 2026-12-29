import { toUIWithoutWaiting } from "../../util/index.ts";
import { syncDebugLog } from "./debugLog.ts";
import { syncRunId } from "./instanceOwner.ts";
import type { SyncTransport } from "./types.ts";

// The page beats for this run while it holds games of the day
// (common/runBeat.ts).

// Until when the page was last told to.
let until = 0;
// Bumped by a stop, so that a start still finding its token says nothing.
let turn = 0;

export const startRunBeat = async (
	transport: SyncTransport,
	lastsMs: number,
): Promise<void> => {
	if (!transport.runBeatTarget) {
		return;
	}
	const mine = turn;
	let target;
	try {
		target = await transport.runBeatTarget(lastsMs);
	} catch (error) {
		syncDebugLog("simDayFence:beat-unavailable", { error: String(error) });
		return;
	}
	if (!target || mine !== turn) {
		return;
	}
	until = Math.max(until, Date.now() + lastsMs);
	toUIWithoutWaiting("runBeat", [
		{ start: { ...target, run: syncRunId(), until } },
	]);
};

// It is still needed: told to go on well before it would stop by itself.
export const keepRunBeat = (transport: SyncTransport, lastsMs: number) => {
	if (until - Date.now() < lastsMs / 2) {
		void startRunBeat(transport, lastsMs);
	}
};

export const stopRunBeat = () => {
	turn += 1;
	if (until > 0) {
		until = 0;
		toUIWithoutWaiting("runBeat", [{ stop: true }]);
	}
};
