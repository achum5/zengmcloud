import type { TeamSeason } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { SCHOOL_TID_OFFSET, isSchoolTid } from "../../../common/college.ts";
import { NUM_PRIOR_SEASONS_TEAM_SEASONS } from "../Cache.ts";
import { idb } from "../index.ts";
import { MergedStore, type Exclusive, type Query } from "./engine.ts";

// Pro team seasons, unless a selector names a school (a school's tid, or
// collegeSeason: every school's row for a season). Schools' rows are pro rows
// too (common/collegeTypes.ts SchoolSeason), kept apart in the cache
// (Cache.ts SCHOOL).
export type TeamSeasonsSelector = Exclusive<
	// seasons is [min, max]
	| { tid: number; season?: number; seasons?: Readonly<[number, number]> }
	| { season: number }
	| { collegeSeason: number }
	| { allSchools: true }
	| { note: true; college?: boolean }
>;

const isPro = (ts: TeamSeason) => !isSchoolTid(ts.tid);

// If true, all team seasons for this season are in the cache, so there is no need to read from IndexedDB
const isSeasonInCache = (season: number) => {
	return season >= g.get("season") - NUM_PRIOR_SEASONS_TEAM_SEASONS;
};

class TeamSeasonsStore extends MergedStore<"teamSeasons", TeamSeasonsSelector> {
	protected override toQuery(
		selector: TeamSeasonsSelector | undefined,
	): Query<TeamSeason> | undefined {
		if (selector === undefined) {
			// The whole store: pro rows
			return {
				fromDb: () => idb.league.transaction("teamSeasons").store.iterate(),
				matches: isPro,
			};
		}

		if (selector.note) {
			const college = !!selector.college;
			return {
				// undefined for key returns all of the team seasons with noteBool, since the ones without noteBool are not included in this index
				fromDb: () =>
					idb.league
						.transaction("teamSeasons")
						.store.index("noteBool")
						.iterate(),
				fromCache: college
					? () => idb.cache.teamSeasons.getAllSchools()
					: undefined,
				cacheByKey: college
					? () => idb.cache.teamSeasons.schoolsByKey()
					: undefined,
				matches: (ts) => ts.noteBool === 1 && isPro(ts) !== college,
			};
		}

		if (selector.allSchools) {
			// Every school, every season
			return {
				fromDb: () =>
					idb.league
						.transaction("teamSeasons")
						.store.index("tid, season")
						.iterate(IDBKeyRange.lowerBound([SCHOOL_TID_OFFSET])),
				fromCache: () => idb.cache.teamSeasons.getAllSchools(),
				cacheByKey: () => idb.cache.teamSeasons.schoolsByKey(),
				matches: (ts) => !isPro(ts),
			};
		}

		if (selector.collegeSeason !== undefined) {
			// Every school, single season
			const season = selector.collegeSeason;
			return {
				fromDb: isSeasonInCache(season)
					? undefined
					: () =>
							idb.league
								.transaction("teamSeasons")
								.store.index("season, tid")
								.iterate(
									IDBKeyRange.bound([season, SCHOOL_TID_OFFSET], [season, ""]),
								),
				fromCache: () =>
					idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
						[season, SCHOOL_TID_OFFSET],
						[season, "Z"],
					]),
				cacheByKey: () => idb.cache.teamSeasons.schoolsByKey(),
				matches: (ts) => ts.season === season && !isPro(ts),
			};
		}

		if (selector.tid === undefined) {
			// All teams, single season
			const season = selector.season;
			return {
				fromDb: isSeasonInCache(season)
					? undefined
					: () =>
							idb.league
								.transaction("teamSeasons")
								.store.index("season, tid")
								.iterate(
									IDBKeyRange.bound(
										[season],
										[season, SCHOOL_TID_OFFSET],
										false,
										true,
									),
								),
				fromCache: () =>
					idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
						[season],
						[season, "Z"],
					]),
				matches: (ts) => ts.season === season && isPro(ts),
			};
		}

		const { tid, season, seasons } = selector;
		const cacheByKey = isSchoolTid(tid)
			? () => idb.cache.teamSeasons.schoolsByKey()
			: undefined;

		if (season !== undefined) {
			// Single team, single season
			return {
				fromDb: isSeasonInCache(season)
					? undefined
					: () =>
							idb.league
								.transaction("teamSeasons")
								.store.index("season, tid")
								.iterate([season, tid]),
				fromCache: () =>
					idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
						[season, tid],
						[season, tid],
					]),
				cacheByKey,
				matches: (ts) => ts.tid === tid && ts.season === season,
			};
		}

		if (seasons !== undefined) {
			// Single team, range of seasons
			const [minSeason, maxSeason] = seasons;
			return {
				fromDb: isSeasonInCache(minSeason)
					? undefined
					: () =>
							idb.league
								.transaction("teamSeasons")
								.store.index("tid, season")
								.iterate(IDBKeyRange.bound([tid, minSeason], [tid, maxSeason])),
				fromCache: () =>
					idb.cache.teamSeasons.indexGetAll("teamSeasonsByTidSeason", [
						[tid, minSeason],
						[tid, maxSeason],
					]),
				cacheByKey,
				matches: (ts) =>
					ts.tid === tid && ts.season >= minSeason && ts.season <= maxSeason,
			};
		}

		// Single team, all seasons
		return {
			fromDb: () =>
				idb.league
					.transaction("teamSeasons")
					.store.index("tid, season")
					.iterate(IDBKeyRange.bound([tid], [tid, ""])),
			fromCache: () =>
				idb.cache.teamSeasons.indexGetAll("teamSeasonsByTidSeason", [
					[tid],
					[tid, "Z"],
				]),
			cacheByKey,
			matches: (ts) => ts.tid === tid,
		};
	}

	// There is at most one team season for a tid and season
	async getByTidSeason(tid: number, season: number) {
		const rows = await this.getAll({ tid, season });
		return rows[0];
	}
}

export default new TeamSeasonsStore("teamSeasons");
