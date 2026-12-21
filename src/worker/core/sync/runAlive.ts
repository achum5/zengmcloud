// WHETHER A RUN OF THE GAME ON THIS DEVICE IS STILL ALIVE.
//
// A step claim names the run of the app that made it (instanceOwner.ts
// syncRunId). When that run dies - the app closed and opened again, a phone
// that reloaded the page on the way back from the background - its claim
// used to hold the room for the whole lease (ten minutes with the smart CPU),
// even for the very phone that held it: the new run is another copy of the
// game, and for all the claim could tell the old one was still running the
// step. A free agency room sat ten minutes on exactly that.
//
// Every run holds a browser lock named for it from the moment it starts until
// it dies (Web Locks: released by the browser when the page or worker that
// holds it goes away, whatever way it goes). Any run on the device can ask
// for the device's held locks, so a run that is gone is told apart from one
// that is alive, frozen in the background, or open in another tab. Only a
// sure answer counts: no Web Locks, a query that fails, or a lock list that
// doesn't show this run's own lock (not granted yet) all say "can't tell",
// and the claim keeps its lease.

import { syncRunId } from "./instanceOwner.ts";

const PREFIX = "zengm-sync-run:";

const lockName = (run: string) => `${PREFIX}${run}`;

type LockManagerLike = {
	request: (
		name: string,
		options: { mode: "exclusive" },
		callback: () => Promise<void>,
	) => Promise<unknown>;
	query: () => Promise<{ held?: { name?: string }[] }>;
};

const lockManager = (): LockManagerLike | undefined => {
	const locks = (globalThis as any).navigator?.locks;
	return locks &&
		typeof locks.request === "function" &&
		typeof locks.query === "function"
		? (locks as LockManagerLike)
		: undefined;
};

let holding = false;

// Called once this run starts syncing. The lock is never let go: the browser
// frees it when the run dies.
export const holdRunLock = (locks = lockManager()) => {
	if (holding || !locks) {
		return;
	}
	holding = true;
	locks
		.request(lockName(syncRunId()), { mode: "exclusive" }, () => {
			return new Promise<void>(() => {});
		})
		.catch(() => {
			holding = false;
		});
};

// True only when it is certain `run` is gone from this device: this run's own
// lock shows (so the list is this device's and complete), and `run`'s doesn't.
export const runIsGone = async (
	run: string,
	locks = lockManager(),
): Promise<boolean> => {
	if (!locks || run === syncRunId()) {
		return false;
	}
	let held: { name?: string }[] | undefined;
	try {
		held = (await locks.query()).held;
	} catch {
		return false;
	}
	if (!held) {
		return false;
	}
	const names = new Set(held.map((lock) => lock.name));
	return names.has(lockName(syncRunId())) && !names.has(lockName(run));
};
