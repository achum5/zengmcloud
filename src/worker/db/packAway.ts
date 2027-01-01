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
// rows were packed; then each replay soon after it's saved, and each season's
// box scores once the season is over.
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
	!local.autoPlayUntil &&
	// (A 3D game needs all that a phone has.)
	!(Date.now() < local.courtUpUntil);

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
				freed += stored.packedRow.length * (TIMES_SMALLER[store] - 1);
				tx.store.put(stored).catch(() => {});
			}
		}
	}
	await done;
	return freed;
};

class NotNow extends Error {}

// Leagues whose latest replays have been looked through since they were opened.
const checked = new WeakSet<Cache>();
// And those not to be moved till they're next opened.
const stays = new WeakSet<Cache>();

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

	const packReplays = async (gids: number[]) => {
		// (They were written where there was room, so that much of it is there
		// again, and only what they took on top of that is more.)
		const before = freed;
		freed = 0;
		try {
			await packThese("liveGamePlayByPlay", gids, { counts: true });
		} finally {
			freed = Math.max(freed, before);
		}
	};

	let { replaysThrough = -Infinity, replaysBefore } = about;
	if (replaysBefore === undefined) {
		// (From now on, those of this season may be saved as they are.)
		replaysBefore = season;
		await noteDatabase(connection.lid, { replaysBefore });
	}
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
		replaysThrough = Infinity;
		await noteDatabase(connection.lid, { replaysThrough, freed });
	}
	if (!checked.has(cache)) {
		// Those still waiting when the league was closed.
		const [games, replays] = await Promise.all([
			league.getAllKeysFromIndex(
				"games",
				"season",
				IDBKeyRange.lowerBound(replaysBefore),
			),
			league.getAllKeys("liveGamePlayByPlay"),
		]);
		const has = new Set(replays);
		await packReplays((games as number[]).filter((gid) => has.has(gid)));
		checked.add(cache);
		await noteDatabase(connection.lid, { replaysBefore: season, freed });
	}
	const { waiting } = connection;
	if (waiting && waiting.size > 0) {
		// (One saved again meanwhile waits again.)
		const gids = [...waiting];
		waiting.clear();
		const had = freed;
		try {
			await packReplays(gids);
		} catch (error) {
			for (const gid of gids) {
				waiting.add(gid);
			}
			throw error;
		} finally {
			if (freed !== had) {
				await noteDatabase(connection.lid, { freed });
			}
		}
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

	if (!stays.has(cache)) {
		try {
			await moveLeague({ cache, league, freed });
		} catch (error) {
			// (No room for both, or the league was closed: when it's next opened.)
			stays.add(cache);
			console.log("Moving the league to a new database was cut off", error);
		}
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
	const connection = connectionOf(idb.league);
	connection.waiting ??= new Set();
	// The season it was last done in.
	let done: number | undefined;
	while (cache === idb.cache) {
		await rest(LOOK_EVERY_MS);
		if (
			!isQuiet(cache) ||
			(g.get("season") === done && connection.waiting.size === 0)
		) {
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
