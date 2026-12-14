import type { TeamStats } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { idb } from "../index.ts";
import { MergedStore, type Exclusive, type Query } from "./engine.ts";
import { SCHOOL_TID_OFFSET, isSchoolTid } from "../../../common/college.ts";

// Pro team stats, unless a selector names a school (a school's tid, or
// collegeSeason: every school's rows for a season). Schools' rows are pro rows
// too, kept apart in the cache (Cache.ts SCHOOL).
type TeamStatsSelector = Exclusive<
	| { tid: number; season?: number }
	| { collegeSeason: number }
	| { allSchools: true }
>;

class TeamStatsStore extends MergedStore<"teamStats", TeamStatsSelector> {
	protected override toQuery(
		selector: TeamStatsSelector | undefined,
	): Query<TeamStats> | undefined {
		if (selector === undefined) {
			// The whole store: pro rows
			return {
				fromDb: () => idb.league.transaction("teamStats").store.iterate(),
				matches: (row) => !isSchoolTid(row.tid),
			};
		}

		if (selector.allSchools) {
			return {
				fromDb: () =>
					idb.league
						.transaction("teamStats")
						.store.index("tid")
						.iterate(IDBKeyRange.lowerBound(SCHOOL_TID_OFFSET)),
				fromCache: () => idb.cache.teamStats.getAllSchools(),
				cacheByKey: () => idb.cache.teamStats.schoolsByKey(),
				matches: (row) => isSchoolTid(row.tid),
			};
		}

		if (selector.collegeSeason !== undefined) {
			const season = selector.collegeSeason;
			return {
				fromDb:
					season === g.get("season")
						? undefined
						: () =>
								idb.league
									.transaction("teamStats")
									.store.index("season, tid")
									.getAll(
										IDBKeyRange.bound(
											[season, SCHOOL_TID_OFFSET],
											[season, Infinity],
										),
									),
				fromCache: () => idb.cache.teamStats.getAllSchools(),
				cacheByKey: () => idb.cache.teamStats.schoolsByKey(),
				matches: (row) => row.season === season && isSchoolTid(row.tid),
			};
		}

		const { tid, season } = selector;
		const school = isSchoolTid(tid);
		// A school's rows this season: one regular season row and one playoffs
		// row at most, found by the index (one key each) instead of by looking
		// through every school's rows - once for each of hundreds of schools
		// whenever their stats are all formatted (team.getFormattedAll). (The
		// index keeps one row a key: if what it has under one is another
		// season's, every school's row is looked through after all.)
		const fromCache = !school
			? undefined
			: season === g.get("season")
				? async () => {
						const rows = [];
						for (const playoffs of [false, true]) {
							const row = await idb.cache.teamStats.indexGet(
								"teamStatsByPlayoffsTid",
								[playoffs, tid],
							);
							if (row?.season === season) {
								rows.push(row);
							} else if (row) {
								return idb.cache.teamStats.getAllSchools();
							}
						}
						return rows;
					}
				: () => idb.cache.teamStats.getAllSchools();
		const cacheByKey = school
			? () => idb.cache.teamStats.schoolsByKey()
			: undefined;

		if (season !== undefined) {
			// Single team, single season
			//
			// No fromCache using the teamStatsByPlayoffsTid index, because the cache only has the current season, which is just a couple rows per team, so scanning it is cheap. And for a range of compound keys like [[false, tid], [false, tid]], Cache._indexGetAll loops over every index key anyway, so it wouldn't avoid a scan.
			return {
				// The cache has every team stats row from the current season
				fromDb:
					season === g.get("season")
						? undefined
						: () =>
								idb.league
									.transaction("teamStats")
									.store.index("season, tid")
									.getAll([season, tid]),
				fromCache,
				cacheByKey,
				matches: (row) => row.tid === tid && row.season === season,
			};
		}

		// Single team, all seasons
		return {
			fromDb: () =>
				idb.league.transaction("teamStats").store.index("tid").getAll(tid),
			fromCache,
			cacheByKey,
			matches: (row) => row.tid === tid,
		};
	}
}

export default new TeamStatsStore("teamStats");
