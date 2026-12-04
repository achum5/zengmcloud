import type {
	CollegeGame,
	CollegeStatsRow,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { schoolSeasonRid } from "./season.ts";

// Reading the college level for its pages. Box scores and past seasons'
// stat lines aren't held in the cache (collegeGames has no getData), so
// these read the database and lay what the cache has that isn't flushed yet
// over it.

export const getSchools = async () => {
	const schools = await idb.cache.schools.getAll();
	return new Map<number, School>(schools.map((s) => [s.sid, s]));
};

export const getSchoolSeasons = async (season: number) => {
	if (season === g.get("season")) {
		return idb.cache.schoolSeasons.indexGetAll("schoolSeasonsBySeasonSid", [
			[season],
			[season, "Z"],
		]);
	}
	return idb.league.getAllFromIndex(
		"schoolSeasons",
		"season, sid",
		IDBKeyRange.bound([season], [season, Infinity]),
	);
};

export const getSchoolSeason = async (
	sid: number,
	season: number,
): Promise<SchoolSeason | undefined> => {
	const rid = schoolSeasonRid(season, sid);
	return (
		(await idb.cache.schoolSeasons.get(rid)) ??
		(await idb.league.get("schoolSeasons", rid))
	);
};

// Seasons a school has a row for, oldest first.
export const getSchoolSeasonsOf = async (sid: number) => {
	const rows = await idb.league.getAllFromIndex(
		"schoolSeasons",
		"sid, season",
		IDBKeyRange.bound([sid], [sid, Infinity]),
	);
	const bySeason = new Map(rows.map((row) => [row.season, row]));
	for (const row of await idb.cache.schoolSeasons.getAll()) {
		if (row.sid === sid) {
			bySeason.set(row.season, row);
		}
	}
	return [...bySeason.values()].sort((a, b) => a.season - b.season);
};

export const getCollegeGame = async (
	gid: number,
): Promise<CollegeGame | undefined> =>
	(await idb.cache.collegeGames.get(gid)) ??
	(await idb.league.get("collegeGames", gid));

// A school's games in a season, in the order they were played.
export const getSchoolGames = async (sid: number, season: number) => {
	const range = IDBKeyRange.only([sid, season]);
	const games = new Map<number, CollegeGame>();
	for (const index of ["won.sid, season", "lost.sid, season"] as const) {
		for (const game of await idb.league.getAllFromIndex(
			"collegeGames",
			index,
			range,
		)) {
			games.set(game.gid, game);
		}
	}
	for (const game of await idb.cache.collegeGames.getAll()) {
		if (
			game.season === season &&
			(game.won.sid === sid || game.lost.sid === sid)
		) {
			games.set(game.gid, game);
		}
	}
	return [...games.values()].sort((a, b) => a.day - b.day || a.gid - b.gid);
};

// A player's college stat lines, one a season, oldest first.
export const getPlayerCollegeStats = async (pid: number) => {
	const rows = new Map<string, CollegeStatsRow>();
	for (const row of await idb.league.getAllFromIndex(
		"collegeStats",
		"pid",
		pid,
	)) {
		rows.set(row.rid, row);
	}
	for (const row of await idb.cache.collegeStats.indexGetAll(
		"collegeStatsByPid",
		pid,
	)) {
		rows.set(row.rid, row);
	}
	return [...rows.values()].sort((a, b) => a.season - b.season);
};

// A school's players' stat lines in a season.
export const getSchoolStats = async (sid: number, season: number) => {
	if (season === g.get("season")) {
		return idb.cache.collegeStats.indexGetAll("collegeStatsBySeasonSid", [
			[season, sid],
			[season, sid],
		]);
	}
	return idb.league.getAllFromIndex(
		"collegeStats",
		"season, sid",
		IDBKeyRange.only([season, sid]),
	);
};
