import type { IDBPDatabase } from "@dumbmatter/idb";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import type { LeagueDB } from "../connectLeague.ts";
import { idb } from "../index.ts";
import {
	indexRowsCacheFirst,
	MergedStore,
	rowsCacheFirst,
	type Exclusive,
	type Query,
} from "./engine.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { collegeYear0Range } from "../../core/collegeLevel/stats.ts";
import { collegeLevelPlayers } from "../../core/collegeLevel/players.ts";
import { onProSide } from "../../util/proCollege.ts";
import { range } from "../../../common/utils.ts";

export type PlayersSelector = Exclusive<
	| { pids: readonly number[] }
	// number or [min, max]. Only works for players in the cache, so not retired players.
	| { tid: number | [number, number] }
	// The pro league's retirees that season. A college level's players whose
	// careers ended at school (onProSide) never played pro, so they aren't.
	| { retiredYear: number }
	// withoutDeathYears: minus college players whose death year is already
	// drawn (collegeLevel/deaths.ts), and without reading them.
	| { retired: true; minDraftYear: number; withoutDeathYears?: true }
	// All except draft prospects, in the pro league: not at a school, and not
	// done at the college level without reaching the pros (onProSide).
	| { activeAndRetired: true }
	// Everyone in the cache except retired players, which includes draft prospects
	| { nonRetired: true }
	// With statsTid, which of activeSeason and statsTid is actually applied depends on which is faster. So it will only return players who played for that team, but some of them might not have been active that season.
	| { activeSeason: number; statsTid?: number }
	// Active in any season from the first through the last: each player read
	// once, for a caller that needs several seasons of the league.
	| { activeSeasons: readonly [number, number] }
	| { statsTid: number }
	| { draftYear: number }
	| { hof: true }
	// In the College Hall of Fame (p.collegeHof).
	| { collegeHof: true }
	// Who played college ball in a season (rows with a school's tid then in
	// p.stats), found by his freshman season (collegeLevel/stats.ts).
	| { collegeSeason: number }
	// Everyone who ever went to a school.
	| { collegePlayers: true }
	| { note: true }
	| { watch: true }
>;

// Players who were active in a season. For the current season during the regular season or playoffs, this reads non-retired players from the cache, which is faster than the activeSeason selector but misses anyone who retired during the season (like from a tragic death) and is no longer in the cache.
export const getActiveSeasonSelector = (season: number): PlayersSelector => {
	if (g.get("season") === season && g.get("phase") <= PHASE.PLAYOFFS) {
		return { tid: [PLAYER.FREE_AGENT, Infinity] };
	}

	return { activeSeason: season };
};

// The college level's players in a season, as getActiveSeasonSelector reads
// the pros': those with a line for a school that season, and (this season)
// those at a school now who haven't played yet - not next season's signees.
export const getCollegeSeasonPlayers = async (season: number) => {
	const withLines = await idb.merged.players.getAll({ collegeSeason: season });
	if (season !== g.get("season")) {
		return withLines;
	}
	const have = new Set(withLines.map((p) => p.pid));
	const atSchools = (await collegeLevelPlayers()).filter(
		(p) =>
			p.school !== undefined && p.school.year0 <= season && !have.has(p.pid),
	);
	return [...withLines, ...atSchools];
};

async function* activeSeasonFromDb(
	league: IDBPDatabase<LeagueDB>,
	season: number,
) {
	const index = league
		.transaction("players")
		.store.index("draft.year, retiredYear");

	// -1 is because players drafted the year won't play until next year
	const range = IDBKeyRange.bound([-Infinity, season], [season - 1, Infinity]);
	for await (const cursor of index.iterate(range)) {
		const [draftYear, retiredYear] = cursor.key;

		// https://gist.github.com/inexorabletash/704e9688f99ac12dd336
		if (retiredYear < season) {
			cursor.continue([draftYear, season]);
		} else {
			yield cursor;
		}
	}
}

// This many draft classes are asked for at once below, each by its own key
// range. Older ones have few players still active or none, and are stepped
// through instead.
const CLASSES_AT_ONCE = 25;

// The pids alone (nothing deserialized) of everyone active in any season from
// `first` through `last`. Most of a recent season's players are in the cache,
// and rowsCacheFirst takes those from there.
const activeSeasonPids = async (first: number, last: number) => {
	const index = idb.league
		.transaction("players")
		.store.index("draft.year, retiredYear");

	// Players drafted in a season don't play until the next one
	const lastClass = last - 1;
	const firstClassAtOnce = lastClass - CLASSES_AT_ONCE + 1;
	const recent = Promise.all(
		range(firstClassAtOnce, lastClass + 1).map((year) =>
			index.getAllKeys(IDBKeyRange.bound([year, first], [year, Infinity])),
		),
	);

	const pids: number[] = [];
	let cursor = await index.openKeyCursor(
		IDBKeyRange.bound(
			[-Infinity, first],
			[firstClassAtOnce, -Infinity],
			false,
			true,
		),
	);
	while (cursor) {
		const [draftYear, retiredYear] = cursor.key;
		if (retiredYear < first) {
			// https://gist.github.com/inexorabletash/704e9688f99ac12dd336
			cursor = await cursor.continue([draftYear, first]);
		} else {
			pids.push(cursor.primaryKey);
			cursor = await cursor.continue();
		}
	}

	return [...pids, ...(await recent).flat()];
};

async function* activeSeasonsFromDb(first: number, last: number) {
	yield* rowsCacheFirst("players", await activeSeasonPids(first, last));
}

// This reads from IndexedDB only, ignoring the cache. It's exported for exhibition games, which read from some other league.
export const getPlayersActiveSeason = async (
	league: IDBPDatabase<LeagueDB>,
	season: number,
) => {
	const players: Player[] = [];
	for await (const { value } of activeSeasonFromDb(league, season)) {
		players.push(value);
	}
	return players;
};

async function* retiredYearFromDb(retiredYear: number) {
	const index = idb.league
		.transaction("players")
		.store.index("draft.year, retiredYear");
	for await (const cursor of index) {
		const [draftYear, currentRetiredYear] = cursor.key;

		// https://gist.github.com/inexorabletash/704e9688f99ac12dd336
		if (currentRetiredYear < retiredYear) {
			cursor.continue([draftYear, retiredYear]);
		} else if (currentRetiredYear > retiredYear) {
			cursor.continue([draftYear + 1, retiredYear]);
		} else {
			yield cursor;
		}
	}
}

// Retired players drafted in minDraftYear or later, one draft year at a time.
// Each year's range stops short of retiredYear Infinity, so the active
// players who share the index (a whole college league's worth) are never
// read, and a year is one getAll rather than a cursor step per player.
async function* retiredFromDb(
	minDraftYear: number,
	withoutDeathYears: boolean,
) {
	// A college level's retirees (about a thousand a season) are left out
	// by key, never read.
	const skip = withoutDeathYears
		? new Set(
				await idb.league.getAllKeysFromIndex("players", "school.deathYear"),
			)
		: undefined;
	const lastYear = g.get("season") + 10;
	for (let year = minDraftYear; year <= lastYear; year++) {
		const range = IDBKeyRange.bound(
			[year, -Infinity],
			[year, Infinity],
			false,
			true,
		);
		if (skip && skip.size > 0) {
			const pids = (
				await idb.league.getAllKeysFromIndex(
					"players",
					"draft.year, retiredYear",
					range,
				)
			).filter((pid) => !skip.has(pid));
			const store = idb.league.transaction("players").store;
			const rows = await Promise.all(pids.map((pid) => store.get(pid)));
			for (const value of rows) {
				if (value) {
					yield { value };
				}
			}
			continue;
		}
		const rows = await idb.league.getAllFromIndex(
			"players",
			"draft.year, retiredYear",
			range,
		);
		for (const value of rows) {
			yield { value };
		}
	}
	// Anyone drafted further out than that, which only an edited league has.
	for await (const cursor of idb.league
		.transaction("players")
		.store.index("draft.year, retiredYear")
		.iterate(IDBKeyRange.lowerBound([lastYear + 1]))) {
		if (!skip?.has(cursor.primaryKey)) {
			yield cursor;
		}
	}
}

// If statsTid and activeSeason are both defined, which index is faster depends on the number of seasons and teams
const shouldUseActiveSeasonIndex = (statsTid: number | undefined) => {
	if (statsTid === undefined) {
		return true;
	}

	const numTeams = g.get("numTeams");
	const numSeasons = g.get("season") - g.get("startingSeason");

	// Factor is based on testing when this actually gets faster
	return 5 * numTeams <= numSeasons;
};

// The cache's players, schools' rosters too, for the selectors college
// pages use (the cache's getAll is the pros': SCHOOL PLAYERS in Cache.ts).
const everyoneInCache = () => idb.cache.players.getAllWithSchools();

class PlayersStore extends MergedStore<"players", PlayersSelector> {
	protected override toQuery(
		selector: PlayersSelector | undefined,
	): Query<Player> | undefined {
		if (selector === undefined) {
			// The whole store: everyone in the cache too, schools' rosters
			// included.
			return {
				fromDb: () => idb.league.transaction("players").store.iterate(),
				fromCache: everyoneInCache,
			};
		}

		if (selector.pids !== undefined) {
			return {
				keys: selector.pids,
			};
		}

		if (selector.tid !== undefined) {
			const tid = selector.tid;

			// Retired players aren't all in the cache
			if (Array.isArray(tid)) {
				const [minTid, maxTid] = tid;
				if (minTid <= PLAYER.RETIRED && maxTid >= PLAYER.RETIRED) {
					throw new Error("Not implemented");
				}
			} else if (tid === PLAYER.RETIRED) {
				throw new Error("Not implemented");
			}

			return {
				fromCache: () => idb.cache.players.indexGetAll("playersByTid", tid),
			};
		}

		if (selector.retiredYear !== undefined) {
			const retiredYear = selector.retiredYear;
			return {
				fromDb: () => retiredYearFromDb(retiredYear),
				matches: (p) => p.retiredYear === retiredYear && onProSide(p),
			};
		}

		if (selector.retired) {
			const minDraftYear = selector.minDraftYear;
			const withoutDeathYears = !!selector.withoutDeathYears;
			return {
				fromDb: () => retiredFromDb(minDraftYear, withoutDeathYears),
				matches: (p) =>
					p.tid === PLAYER.RETIRED &&
					p.draft.year >= minDraftYear &&
					!(withoutDeathYears && p.school?.deathYear !== undefined),
			};
		}

		if (selector.activeAndRetired) {
			return {
				// Non-retired players are all in the cache, so only retired players need to be read from IndexedDB
				fromDb: () =>
					idb.league
						.transaction("players")
						.store.index("tid")
						.iterate(PLAYER.RETIRED),
				matches: (p) =>
					(p.tid === PLAYER.RETIRED || p.tid >= PLAYER.FREE_AGENT) &&
					onProSide(p),
			};
		}

		if (selector.nonRetired) {
			return {
				// Non-retired players are all in the cache, so there's no need to read from IndexedDB. Retired players can be in the cache too, like from a tragic death or an edited player this session.
				fromDb: undefined,
				matches: (p) => p.tid !== PLAYER.RETIRED,
			};
		}

		if (selector.activeSeason !== undefined) {
			const { activeSeason, statsTid } = selector;

			if (statsTid !== undefined && isSchoolTid(statsTid)) {
				// A school's players that season: college players aren't drafted
				// yet, so the activeSeason index doesn't have them. Those with a
				// line for the school that season.
				return {
					fromDb: () =>
						idb.league
							.transaction("players")
							.store.index("statsTids")
							.iterate(statsTid),
					fromCache: everyoneInCache,
					matches: (p) =>
						p.stats.some(
							(row) => row.tid === statsTid && row.season === activeSeason,
						),
				};
			}

			if (shouldUseActiveSeasonIndex(statsTid)) {
				return {
					fromDb: () => activeSeasonsFromDb(activeSeason, activeSeason),
					matches: (p) =>
						p.draft.year < activeSeason &&
						p.retiredYear >= activeSeason &&
						(statsTid === undefined || p.statsTids.includes(statsTid)),
				};
			}
		}

		if (selector.activeSeasons !== undefined) {
			const [first, last] = selector.activeSeasons;
			return {
				fromDb: () => activeSeasonsFromDb(first, last),
				matches: (p) => p.draft.year < last && p.retiredYear >= first,
			};
		}

		if (selector.collegeSeason !== undefined) {
			const season = selector.collegeSeason;
			const [min, max] = collegeYear0Range(season);
			return {
				// (Those at a school now are in the cache: only the rest read
				// off disk.)
				fromDb: () =>
					indexRowsCacheFirst(
						"players",
						"school.year0",
						IDBKeyRange.bound(min, max),
					),
				fromCache: everyoneInCache,
				matches: (p) =>
					p.school !== undefined &&
					p.stats.some((row) => row.season === season && isSchoolTid(row.tid)),
			};
		}

		if (selector.collegePlayers) {
			return {
				fromDb: () =>
					idb.league
						.transaction("players")
						.store.index("school.year0")
						.iterate(),
				fromCache: everyoneInCache,
				matches: (p) => p.school !== undefined,
			};
		}

		if (selector.statsTid !== undefined) {
			const statsTid = selector.statsTid;
			return {
				fromDb: () => indexRowsCacheFirst("players", "statsTids", statsTid),
				fromCache: isSchoolTid(statsTid) ? everyoneInCache : undefined,
				matches: (p) => p.statsTids.includes(statsTid),
			};
		}

		if (selector.draftYear !== undefined) {
			const draftYear = selector.draftYear;
			return {
				fromDb: () =>
					idb.league
						.transaction("players")
						.store.index("draft.year, retiredYear")
						.iterate(
							IDBKeyRange.bound([draftYear, -Infinity], [draftYear, Infinity]),
						),
				matches: (p) => p.draft.year === draftYear,
			};
		}

		if (selector.hof) {
			return {
				fromDb: () =>
					idb.league.transaction("players").store.index("hof").iterate(1),
				matches: (p) => p.hof === 1,
			};
		}

		if (selector.collegeHof) {
			return {
				fromDb: () =>
					idb.league
						.transaction("players")
						.store.index("collegeHof")
						.iterate(1),
				// (Those still on a school's roster too.)
				fromCache: everyoneInCache,
				matches: (p) => p.collegeHof === 1,
			};
		}

		if (selector.note) {
			return {
				// undefined for key returns all of the players with noteBool, since the ones without noteBool are not included in this index
				fromDb: () =>
					idb.league.transaction("players").store.index("noteBool").iterate(),
				fromCache: everyoneInCache,
				matches: (p) => p.noteBool === 1,
			};
		}

		if (selector.watch) {
			return {
				// undefined for key returns all of the players with watch, since the ones without watch are not included in this index
				fromDb: () =>
					idb.league.transaction("players").store.index("watch").iterate(),
				fromCache: everyoneInCache,
				matches: (p) => p.watch !== undefined,
			};
		}

		throw new Error("Invalid selector");
	}
}

export default new PlayersStore("players");
