import {
	isStoredPacked,
	namesKept,
	packStored,
} from "../../common/packedRow/storedRow.ts";
import { g, local, lock, sim } from "../util/index.ts";
import type Cache from "./Cache.ts";
import { idb } from "./index.ts";
import { aboutDatabase, noteDatabase } from "./leagueDatabase.ts";
import { moveLeague } from "./moveLeague.ts";
import { connectionOf, rowsAsKept, type PackedStore } from "./packedStores.ts";

// WHAT IS IN A LEAGUE AND NOT PACKED YET (packedStores.ts) is packed a few rows
// at a time while nothing else is going on: all of it, for a league from before
// rows were packed, and each season's box scores once the season is over.
//
// A row is read, packed, opened again to see that it is the same, and saved in
// one transaction. So wherever this stops - the page closed halfway, the phone
// put away - every row is whole, packed or not, and it goes on from there the
// next time.

// About how long it goes on at once, and then rests half as long.
const SLICE_MS = 40;
const MOST_ROWS_AT_ONCE = 20;
// How often it's noted how far it is: what was done since is gone through
// again, which takes little.
const ROWS_BETWEEN_NOTES = 200;

export const isQuiet = (cache: Cache) =>
	cache === idb.cache &&
	cache._status === "full" &&
	!cache._stopAutoFlush &&
	local.leagueLoaded &&
	!sim.isActive() &&
	!lock.get("newPhase") &&
	!local.autoPlayUntil;

const rest = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

// How many times what a row takes packed it took before, about.
const TIMES_SMALLER: Record<PackedStore, number> = {
	games: 9,
	liveGamePlayByPlay: 30,
};

// Says about how many bytes that freed.
export const packRows = async (
	db: ReturnType<typeof rowsAsKept>,
	store: PackedStore,
	gids: number[],
): Promise<number> => {
	const tx = db.transaction(store, "readwrite", { durability: "relaxed" });
	const { done } = tx;
	// (Whatever fails in it says so itself.)
	done.catch(() => {});
	const names = namesKept(tx.store as any);
	let freed = 0;
	const rows = await Promise.all(gids.map((gid) => tx.store.get(gid)));
	for (const row of rows) {
		if (row !== undefined && !isStoredPacked(row)) {
			const stored = packStored(row, names);
			if (stored !== row) {
				freed += stored.packed.length * (TIMES_SMALLER[store] - 1);
				tx.store.put(stored).catch(() => {});
			}
		}
	}
	await done;
	return freed;
};

class NotNow extends Error {}

export const packAll = async (cache: Cache) => {
	const { league } = idb;
	const connection = connectionOf(league);
	const season = g.get("season");
	const stopIfBusy = () => {
		if (!isQuiet(cache) || idb.league !== league) {
			throw new NotNow();
		}
	};

	const about = await aboutDatabase(connection.lid);
	stopIfBusy();
	// (One written again from here on is packed as it is.)
	connection.packBefore = season;
	let freed = about.freed ?? 0;

	const packThese = async (
		store: PackedStore,
		gids: number[],
		{
			counts,
			note,
		}: { counts: boolean; note?: (gid: number) => Promise<void> },
	) => {
		let count = 1;
		let noted = 0;
		for (let i = 0; i < gids.length;) {
			stopIfBusy();
			const some = gids.slice(i, i + count);
			const start = performance.now();
			const now = await packRows(rowsAsKept(league), store, some);
			const took = Math.max(1, performance.now() - start);
			if (counts) {
				freed += now;
			}
			i += some.length;
			count = Math.max(
				1,
				Math.min(
					MOST_ROWS_AT_ONCE,
					Math.round((some.length * SLICE_MS) / took),
				),
			);
			if (note && i - noted >= ROWS_BETWEEN_NOTES) {
				await note(some.at(-1)!);
				noted = i;
			}
			if (now > 0) {
				await rest(Math.min(took / 2, 3 * SLICE_MS));
			}
		}
	};

	let replaysThrough = about.replaysThrough ?? -Infinity;
	if (replaysThrough < Infinity) {
		const gids = (await league.getAllKeys(
			"liveGamePlayByPlay",
			IDBKeyRange.lowerBound(replaysThrough, true),
		)) as number[];
		await packThese("liveGamePlayByPlay", gids, {
			counts: true,
			note: (gid) =>
				noteDatabase(connection.lid, { replaysThrough: gid, freed }),
		});
		// (Those saved since were packed as they were.)
		replaysThrough = Infinity;
		await noteDatabase(connection.lid, { replaysThrough, freed });
	}

	let gamesThrough = about.gamesThrough ?? -Infinity;
	while (gamesThrough < season - 1) {
		stopIfBusy();
		const next = await league
			.transaction("games")
			.store.index("season")
			.openKeyCursor(IDBKeyRange.bound(gamesThrough, season, true, true));
		const oldSeason = (next?.key ?? season - 1) as number;
		await packThese(
			"games",
			(await league.getAllKeysFromIndex(
				"games",
				"season",
				oldSeason,
			)) as number[],
			// (The room last season's took is what this season's will.)
			{ counts: oldSeason < season - 1 },
		);
		gamesThrough = oldSeason;
		await noteDatabase(connection.lid, { gamesThrough, freed });
	}

	try {
		await moveLeague({ cache, league, freed });
	} catch (error) {
		// (No room for both, or the league was closed: when it's next opened.)
		console.log("Moving the league to a new database was cut off", error);
	}
};

const LOOK_EVERY_MS = 5000;
const kept = new WeakSet<Cache>();

// From when a league is opened till it's closed.
export const keepPacked = async (cache: Cache) => {
	if (kept.has(cache)) {
		return;
	}
	kept.add(cache);
	// The season it was last done in.
	let done: number | undefined;
	while (cache === idb.cache) {
		await rest(LOOK_EVERY_MS);
		if (!isQuiet(cache) || g.get("season") === done) {
			continue;
		}
		const season = g.get("season");
		try {
			await packAll(cache);
			done = season;
		} catch (error) {
			// (It's taken up again when nothing's going on.)
			if (!(error instanceof NotNow)) {
				console.log("Packing old games was cut off", error);
			}
		}
	}
};
