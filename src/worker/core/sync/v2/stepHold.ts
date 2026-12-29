import { idb } from "../../../db/index.ts";

// A READY-UP STEP'S WRITES STAY UNSAVED UNTIL THE ROOM TAKES THE STEP.
//
// A step this device claimed (draftReady.ts) runs in memory as every step
// does; what's new is that none of it is written to this device's league
// database until the room has accepted the version it publishes. Then it is
// saved, and only then does the database say it is at that version.
//
// What this buys, when the room turns the step down - another device took it
// over while this one was put away, and ran it first: the database still
// holds the league exactly as it was before the step, so dropping what's in
// memory and reading the database back puts this device where the room is,
// with no checkpoint (the rooms have none) and nothing left over. Before
// this, a late phone's discarded step stayed in its database for good.
//
// And when the app dies partway (closed, reloaded, killed): the step was
// never saved, so the next start of the app has the league as it was, plus
// the step's queued version, which it drops rather than publishes - if that
// version reached the room before the app died, the next catch-up brings it
// back from there, exactly; if not, the step is run again. A queued step
// published by the next start over a database that never had it is how a
// device came to show 21 days left of free agency with the room at 20
// (12-21).
//
// One hold at a time, for this copy of the game (one worker), whichever
// sync engine is running in it: a reconnect's new engine carries on with
// the hold it finds. It belongs to the league's cache as it was when the
// step began - a league switched away from and back has a fresh cache, and
// the hold is over.

export type StepHold = {
	id: string;
	code: string;
	stageKey: string;
	step: number;
	// The step is still running here: its writes are still coming.
	running: boolean;
	// Why the room turned it down, once it has.
	doomed?: string;
	// The newest version of it the room has taken. The database's marker
	// is moved to it only when the hold ends with the step saved.
	accepted?: number;
	settling?: boolean;
	// Somebody here changed something while the step was running: it is in the
	// step's own version, and is gone with it.
	asked?: boolean;
	// How it ended, once it has.
	result?: StepHoldResult;
	readonly cache: unknown;
	readonly waiters: ((result: StepHoldResult) => void)[];
};

// accepted: the room has all of it, and it is saved. discarded: the room
// turned it down, and this device is back where the room is. none: the step
// wrote nothing. pending: not settled yet.
export type StepHoldResult = "accepted" | "discarded" | "none" | "pending";

let hold: StepHold | undefined;

const makeHoldId = () =>
	`${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;

// The hold, if there is one for this room and the league as it is loaded.
export const currentStepHold = (code: string | undefined) =>
	hold !== undefined && hold.code === code && hold.cache === idb.cache
		? hold
		: undefined;

export const beginHold = (
	code: string,
	stageKey: string,
	step: number,
): StepHold => {
	const existing = currentStepHold(code);
	if (existing) {
		// A step chained on before the last one settled: one hold covers both.
		existing.stageKey = stageKey;
		existing.step = step;
		existing.running = true;
		return existing;
	}
	for (const waiter of hold?.waiters.splice(0) ?? []) {
		waiter("pending");
	}
	hold = {
		id: makeHoldId(),
		code,
		stageKey,
		step,
		running: true,
		cache: idb.cache,
		waiters: [],
	};
	idb.cache.holdWrites();
	return hold;
};

export const endHold = (ended: StepHold, result: StepHoldResult) => {
	if (hold === ended) {
		hold = undefined;
	}
	ended.result ??= result;
	for (const waiter of ended.waiters.splice(0)) {
		waiter(result);
	}
};

// Settled, or `ms` passed: whichever comes first.
export const awaitHold = (
	of: StepHold | undefined,
	ms: number,
): Promise<StepHoldResult> => {
	if (!of) {
		return Promise.resolve("none");
	}
	if (of.result !== undefined) {
		return Promise.resolve(of.result);
	}
	return new Promise((resolve) => {
		let done = false;
		const timer = setTimeout(() => {
			if (!done) {
				done = true;
				resolve("pending");
			}
		}, ms);
		of.waiters.push((result) => {
			if (!done) {
				done = true;
				clearTimeout(timer);
				resolve(result);
			}
		});
	});
};

// The league is no longer shared (an explicit disconnect): nothing is
// waiting for the room any more, and what's in memory is just the league.
export const releaseHoldOnLeave = () => {
	if (hold) {
		const left = hold;
		if (left.cache === idb.cache) {
			idb.cache.releaseWrites();
		}
		endHold(left, "pending");
	}
};

// Tests.
export const resetStepHoldForTests = () => {
	hold = undefined;
};
