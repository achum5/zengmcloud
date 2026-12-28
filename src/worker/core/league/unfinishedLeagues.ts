import { idb } from "../../db/index.ts";
import remove from "./remove.ts";

// A league being made or imported isn't a league until all of it is there. Till
// then its lid is noted here, and if the making fails, or stops with the
// browser (a phone closes a page it's short of memory for), what there is of
// it is removed.
export type UnfinishedLeagues = Record<
	string,
	{
		// Of the lock held for as long as it's being made
		lock: string;
		at: number;
	}
>;

const KEY = "unfinishedLeagues";

// Where there are no locks to tell
const GIVEN_UP_MS = 24 * 60 * 60 * 1000;

const holding = async <T>(lock: string, run: () => Promise<T>): Promise<T> =>
	navigator.locks ? navigator.locks.request(lock, run) : run();

export const nextLid = (
	newestLid: number | undefined,
	unfinished: UnfinishedLeagues | undefined,
) => Math.max(newestLid ?? 0, ...Object.keys(unfinished ?? {}).map(Number)) + 1;

const start = async (lock: string) => {
	const tx = await idb.meta.transaction(["attributes", "leagues"], "readwrite");
	const attributes = tx.objectStore("attributes");
	const unfinished = (await attributes.get(KEY)) as
		| UnfinishedLeagues
		| undefined;
	const newest = await tx.objectStore("leagues").openCursor(undefined, "prev");
	const lid = nextLid(newest?.value.lid, unfinished);
	await attributes.put({ ...unfinished, [lid]: { lock, at: Date.now() } }, KEY);
	await tx.done;
	return lid;
};

const finish = async (lid: number) => {
	const tx = await idb.meta.transaction("attributes", "readwrite");
	const unfinished = {
		...((await tx.store.get(KEY)) as UnfinishedLeagues | undefined),
	};
	delete unfinished[lid];
	await tx.store.put(unfinished, KEY);
	await tx.done;
};

// Makes a league under a new lid: all of it, or nothing.
export const makeLeague = (make: (lid: number) => Promise<void>) => {
	const lock = `unfinished-league-${crypto.randomUUID()}`;
	return holding(lock, async () => {
		const lid = await start(lock);
		try {
			await make(lid);
		} catch (error) {
			try {
				await remove(lid);
				await finish(lid);
			} catch (error_) {
				// (Next time, then.)
				console.error(error_);
			}
			throw error;
		}
		await finish(lid);
		return lid;
	});
};

export const removeUnfinishedLeagues = async () => {
	const unfinished = (await idb.meta.get("attributes", KEY)) as
		| UnfinishedLeagues
		| undefined;
	for (const [key, { lock, at }] of Object.entries(unfinished ?? {})) {
		const lid = Number(key);
		const removeIt = async () => {
			await remove(lid);
			await finish(lid);
		};
		if (navigator.locks) {
			await navigator.locks.request(
				lock,
				{ ifAvailable: true },
				async (free) => {
					if (free) {
						await removeIt();
					}
				},
			);
		} else if (Date.now() - at > GIVEN_UP_MS) {
			await removeIt();
		}
	}
};
