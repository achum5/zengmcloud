import { promiseWorker } from "./promiseWorker.ts";
import type api from "../../ui/api/index.ts";
import type { Conditions } from "../../common/types.ts";

// What the screen was last told about a live game being on - the flag that
// freezes the score bar, the ticker and the header (see checkStrandedLiveFlag
// in core/sync/connect.ts, which takes it down if nothing owns it).
let liveFlag = false;
export const liveFlagShown = () => liveFlag;

// When conditions.hostID is set, the message goes to that tab only, and the returned promise rejects with a HostClosedError if that tab closes before responding. Broadcasts (no hostID) can't get that error.
//
// Never use this to ask the user something (a confirm dialog or similar) in the middle of worker code. The league could change while the dialog is open, and the work would continue in the wrong league. Ask in the UI before calling the worker instead.
export const toUI = <Name extends keyof typeof api>(
	name: Name,
	args: Parameters<(typeof api)[Name]>,
	conditions: Conditions = {},
): Promise<ReturnType<(typeof api)[Name]>> => {
	if (name === "updateLocal") {
		const v = (args[0] as { liveGameInProgress?: unknown } | undefined)
			?.liveGameInProgress;
		if (typeof v === "boolean") {
			liveFlag = v;
		}
	} else if (name === "resetLeague") {
		liveFlag = false;
	} else if (name === "realtimeUpdate" && conditions.asked && args[1]) {
		conditions.asked.goTo = args[1] as string;
	}
	if (__NODE_ENV === "test") {
		// @ts-expect-error
		return Promise.resolve();
	}

	return promiseWorker.postMessage([name, ...args], conditions.hostID) as any;
};

// promise-worker-bi identifies this error by name rather than by class. Only check it in the worker, because structured clone resets non-standard error names, so it arrives in the UI as a plain "Error"
const isHostClosedError = (error: unknown) =>
	error instanceof Error && error.name === "HostClosedError";

// For work nobody waits for that sends messages to one tab, as a .catch handler. If that tab closed, there is nobody left to show anything to, so that's ignored rather than reported as an unhandled rejection. Any other error is still reported.
export const ignoreHostClosedError = (error: unknown) => {
	if (!isHostClosedError(error)) {
		throw error;
	}
};

// For messages nobody waits for
export const toUIWithoutWaiting = <Name extends keyof typeof api>(
	name: Name,
	args: Parameters<(typeof api)[Name]>,
	conditions: Conditions = {},
) => {
	toUI(name, args, conditions).catch(ignoreHostClosedError);
};

// Whether a tab is still open. (Known only in a shared worker; a dedicated one
// has the one page.)
export const tabOpen = (hostID: number | undefined) => {
	const hosts = (promiseWorker as any)._hosts as Map<unknown, unknown>;
	return !(promiseWorker as any)._sharedWorker || hosts.has(hostID);
};
