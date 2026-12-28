import { changeTracker } from "../../db/changeTracker.ts";
import { shouldTraceSyncLabel, syncDebugLog } from "./debugLog.ts";
import { beginEdit } from "./editTurns.ts";

// A dependency-free indirection so the game engine can trigger a cloud-sync
// publish WITHOUT statically importing the sync layer (which would create an
// import cycle: game/play -> sync/afterAction -> league/loadGameAttributes ->
// game). worker/index.ts (which already imports afterAction) registers it here at
// startup; game/play.ts calls runAfterActionHook when a multi-day sim finishes,
// so its accumulated changes get drained + published even though the dispatched
// action already returned (fire-and-forget "until playoffs"/etc.).
//
// options.silent still PUBLISHES the changeset (so sync stays sound) but skips
// the phone push - used when simming a single game within a day, which
// shouldn't ping anyone.

// options.goesOn: what is sent is a part of a run that isn't over (queueSoFar).
// options.onQueued: called once it is in line for the room.
// options.bySim: the sim or phase change itself is asking (this hook), rather
// than a call that ended while one was under way.
// options.failed: it broke off with an error. What it had done is dropped here,
// and the room gets none of it.

export type AfterActionOptions = {
	silent?: boolean;
	goesOn?: boolean;
	onQueued?: () => void;
	bySim?: boolean;
	failed?: boolean;
};

type AfterActionFn = (
	type: string,
	name: string,
	options?: AfterActionOptions,
) => Promise<boolean>;

let hook: AfterActionFn | undefined;

export const setAfterActionHook = (fn: AfterActionFn | undefined) => {
	hook = fn;
	changeTracker.setQueueSoFar(fn && queueSoFar);
};

export const runAfterActionHook = async (
	type: string,
	name: string,
	options?: AfterActionOptions,
) => {
	const label = `${type}.${name}`;
	const trace = shouldTraceSyncLabel(label);
	if (trace) {
		syncDebugLog("afterActionHook:start", {
			label,
			hasHook: hook !== undefined,
			silentOption: !!options?.silent,
		});
	}

	if (!hook) {
		if (trace) {
			syncDebugLog("afterActionHook:missing", { label });
		}
		return true;
	}

	try {
		const synced = await hook(type, name, { ...options, bySim: true });
		if (trace) {
			syncDebugLog("afterActionHook:complete", { label, synced });
		}
		return synced;
	} catch (error) {
		if (trace) {
			syncDebugLog("afterActionHook:failed", { label, error });
		}
		throw error;
	}
};

// A sim's window (changeTracker.beginSim) around `run`, whose changes go to the
// room as one - or not at all, if it breaks off with an error.
export const asOneSim = async (
	advance: string | undefined,
	[type, name]: [string, string],
	run: () => Promise<unknown>,
) => {
	changeTracker.beginSim(advance);
	let failed = true;
	try {
		await run();
		failed = false;
	} finally {
		await changeTracker.savesStarted();
		changeTracker.endSim(advance);
		if (failed) {
			await runAfterActionHook(type, name, { failed });
		}
	}
	await runAfterActionHook(type, name);
};

// What has to be put right before a sim, as a change of its own: in line for the
// room ahead of the sim (not waiting for it to get there), and taken back alone
// if somebody else was first. As a part of the sim it took all of it back.
export const beforeSim = async (
	[type, name]: [string, string],
	change: () => Promise<unknown>,
) => {
	const turn = await beginEdit();
	try {
		await changeTracker.runCaptured(change);
		if (turn.done()) {
			await inLine(type, name, { silent: true });
		}
	} finally {
		turn.end();
	}
};

const inLine = (type: string, name: string, options: AfterActionOptions) =>
	new Promise<void>((resolve) => {
		void runAfterActionHook(type, name, { ...options, onQueued: resolve })
			.catch(() => undefined)
			.then(() => {
				resolve();
			});
	});

// What a run has made so far, in line for the room - not waiting for it to get
// there - so that it can be saved (Cache.savesWait). Under the run's own label,
// which afterAction knows.
export const queueSoFar = () => inLine("main", "queueSoFar", { goesOn: true });

// While a SINGLE-game sim (a live sim, or "Sim one game") is in flight, its game
// result must never trigger a phone push - only a full day/week/month sim does.
// The sim's OWN drain is already silent, but a live sim navigates to the live
// game and animates playback, so an interleaved worker call can drain the game
// changeset first under a non-silent label. And buildNotifications detects a sim
// by CONTENT (it sees `games`), so it would fire regardless of the label. This
// lets afterAction force silent for the ENTIRE single-game-sim window, no
// matter what ends up draining the changeset. Opened/closed in game/play.ts.
//
// Counted per sim, not a single on/off switch: Sim game clicked again while
// the previous one is still uploading starts the second sim before the first
// has finished, and the first one's "window over" used to switch the flag off
// under the second while it was still writing its game. A drain in that gap
// then published half of the second game under the drainer's own label.
let singleGameSims = 0;
// Bumped by a reset, so a sim opened before it can't decrement one opened after.
let generation = 0;

// Opens a single-game-sim window. Returns its close function, safe to call
// more than once.
export const beginSingleGameSim = (): (() => void) => {
	singleGameSims += 1;
	const openedIn = generation;
	let closed = false;
	return () => {
		if (closed) {
			return;
		}
		closed = true;
		if (openedIn === generation && singleGameSims > 0) {
			singleGameSims -= 1;
		}
	};
};

// Closes every open window - a whole-day sim starting, or a backstop once no
// sim is running at all.
export const resetSingleGameSims = () => {
	singleGameSims = 0;
	generation += 1;
};

export const isSingleGameSimActive = () => singleGameSims > 0;
