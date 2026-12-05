import type { Game } from "../../../common/types.ts";
import {
	COLLEGE_GID_MIN,
	collegeGidRange,
	isCollegeGid,
} from "../../../common/college.ts";
import type { IDBPIndex } from "@dumbmatter/idb";
import type { LeagueDB } from "../connectLeague.ts";
import { g } from "../../util/index.ts";
import { idb } from "../index.ts";
import { MergedStore, type Exclusive, type Query } from "./engine.ts";

// The games store holds pro and college games (school tids, gids from
// COLLEGE_GID_MIN). No selector, season and note are pro games, the way pro
// code has always read them; the college ones are their own selectors. gids
// is whichever games those are.
export type GamesSelector = Exclusive<
	| { gids: readonly number[] }
	| { season: number }
	| { note: true }
	| { collegeSeason: number }
	// A school's games in a season (won.tid/lost.tid indexes).
	| { schoolTid: number; season: number }
	// A night's college games league-wide.
	| { collegeDay: number; season: number }
	| { collegeNote: true }
>;

// Pro games on disk by the season index, for seasons in a range: the index
// lists a season's games in gid order, pro before college, so at the first
// college game it skips to the next season.
export async function* proGamesBySeason(
	index: IDBPIndex<LeagueDB, any, "games", "season", any>,
	range: number | IDBKeyRange | undefined,
) {
	let cursor = await index.openCursor(range);
	while (cursor) {
		if (isCollegeGid(cursor.primaryKey)) {
			cursor = await cursor.continue(cursor.key + 1);
		} else {
			yield cursor;
			cursor = await cursor.continue();
		}
	}
}

const proSeasonFromDb = (season: number) =>
	proGamesBySeason(
		idb.league.transaction("games").store.index("season"),
		season,
	);

const collegeSeasonFromDb = (season: number) => {
	const [min, max] = collegeGidRange(season);
	return idb.league
		.transaction("games")
		.store.iterate(IDBKeyRange.bound(min, max, false, true));
};

const collegeInCache = async () =>
	Object.values(await idb.cache.collegeGamesByKey());

const collegeQuery = (
	query: Omit<Query<Game> & { keys?: undefined }, "fromCache" | "cacheByKey">,
): Query<Game> => ({
	...query,
	fromCache: collegeInCache,
	cacheByKey: () => idb.cache.collegeGamesByKey(),
});

class GamesStore extends MergedStore<"games", GamesSelector> {
	protected override toQuery(
		selector: GamesSelector | undefined,
	): Query<Game> | undefined {
		if (selector === undefined) {
			// The whole store: every pro game
			return {
				fromDb: () =>
					idb.league
						.transaction("games")
						.store.iterate(IDBKeyRange.upperBound(COLLEGE_GID_MIN, true)),
			};
		}

		if (selector.gids !== undefined) {
			return {
				keys: selector.gids,
			};
		}

		if (selector.collegeSeason !== undefined) {
			const season = selector.collegeSeason;
			return collegeQuery({
				fromDb: () => collegeSeasonFromDb(season),
				matches: (game) => isCollegeGid(game.gid) && game.season === season,
			});
		}

		if (selector.schoolTid !== undefined) {
			const { schoolTid: tid, season } = selector;
			return collegeQuery({
				fromDb: async () => {
					const range = IDBKeyRange.only([tid, season]);
					return [
						...(await idb.league.getAllFromIndex(
							"games",
							"won.tid, season",
							range,
						)),
						...(await idb.league.getAllFromIndex(
							"games",
							"lost.tid, season",
							range,
						)),
					];
				},
				matches: (game) =>
					isCollegeGid(game.gid) &&
					game.season === season &&
					(game.won.tid === tid || game.lost.tid === tid),
			});
		}

		if (selector.collegeDay !== undefined) {
			const { collegeDay: day, season } = selector;
			return collegeQuery({
				// (Pro games that night too, dropped by matches: a handful.)
				fromDb: () =>
					idb.league.getAllFromIndex(
						"games",
						"season, day",
						IDBKeyRange.only([season, day]),
					),
				matches: (game) =>
					isCollegeGid(game.gid) && game.season === season && game.day === day,
			});
		}

		if (selector.collegeNote) {
			return collegeQuery({
				fromDb: () =>
					idb.league.transaction("games").store.index("noteBool").iterate(),
				matches: (game) => isCollegeGid(game.gid) && game.noteBool === 1,
			});
		}

		if (selector.season !== undefined) {
			const season = selector.season;
			return {
				// The cache has every pro game from the current season
				fromDb:
					season === g.get("season")
						? undefined
						: () => proSeasonFromDb(season),
				matches: (game) => game.season === season && !isCollegeGid(game.gid),
			};
		}

		if (selector.note) {
			return {
				// undefined for key returns all of the games with noteBool, since the ones without noteBool are not included in this index
				fromDb: () =>
					idb.league.transaction("games").store.index("noteBool").iterate(),
				matches: (game) => game.noteBool === 1 && !isCollegeGid(game.gid),
			};
		}

		throw new Error("Invalid selector");
	}
}

export default new GamesStore("games");
