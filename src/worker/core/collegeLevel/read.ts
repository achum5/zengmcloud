import type {
	CollegeGame,
	CollegeLine,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { schoolSeasonRid } from "./season.ts";
import { isSchoolTid, schoolTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import { collegeLineOf, collegeLinesOf } from "./stats.ts";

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
	const tid = schoolTid(sid);
	const range = IDBKeyRange.only([tid, season]);
	const games = new Map<number, CollegeGame>();
	for (const index of ["won.tid, season", "lost.tid, season"] as const) {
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
			(game.won.tid === tid || game.lost.tid === tid)
		) {
			games.set(game.gid, game);
		}
	}
	return [...games.values()].sort((a, b) => a.day - b.day || a.gid - b.gid);
};

// A player's college stat lines, one a season, oldest first (his own
// stats' school rows, collegeLevel/stats.ts).
export const getPlayerCollegeStats = async (pid: number) => {
	const p =
		(await idb.cache.players.get(pid)) ??
		(await idb.league.get("players", pid));
	return p ? collegeLinesOf(p) : [];
};

// His college line for a season (regular season and postseason together),
// if he played then.
export const getCollegeLine = async (pid: number, season: number) => {
	const p =
		(await idb.cache.players.get(pid)) ??
		(await idb.league.get("players", pid));
	return p ? collegeLineOf(p, season) : undefined;
};

// Everyone who played college ball in a season (at one school, if given):
// their players and lines.
export const getCollegeSeasonPlayers = async (season: number, sid?: number) => {
	const tid = sid === undefined ? undefined : schoolTid(sid);
	const players = await idb.merged.players.getAll(
		tid === undefined ? { collegeSeason: season } : { statsTid: tid },
		{
			filter: (p) =>
				p.stats.some(
					(row) =>
						row.season === season &&
						(tid === undefined ? isSchoolTid(row.tid) : row.tid === tid),
				),
		},
	);
	const out: { p: Player; line: CollegeLine }[] = [];
	for (const p of players) {
		for (const line of collegeLinesOf(p)) {
			if (line.season === season && (tid === undefined || line.tid === tid)) {
				out.push({ p, line });
			}
		}
	}
	return out;
};

// A season's college lines (at one school, if given).
// (Only the lines kept in memory, not the players.)
export const getCollegeSeasonLines = async (season: number, sid?: number) => {
	const tid = sid === undefined ? undefined : schoolTid(sid);
	const lists = await idb.merged.players.getAll(
		tid === undefined ? { collegeSeason: season } : { statsTid: tid },
		{
			map: (p) =>
				collegeLinesOf(p).filter(
					(line) =>
						line.season === season && (tid === undefined || line.tid === tid),
				),
		},
	);
	return lists.flat();
};

// A school's players' stat lines in a season.
export const getSchoolStats = async (sid: number, season: number) =>
	getCollegeSeasonLines(season, sid);

// A night's games league-wide, in schedule order (gid): the ones on disk and
// the ones the cache holds that aren't flushed yet.
export const getCollegeGamesOnDay = async (season: number, day: number) => {
	const games = new Map<number, CollegeGame>();
	for (const game of await idb.league.getAllFromIndex(
		"collegeGames",
		"season, day",
		IDBKeyRange.only([season, day]),
	)) {
		games.set(game.gid, game);
	}
	for (const game of await idb.cache.collegeGames.getAll()) {
		if (game.season === season && game.day === day) {
			games.set(game.gid, game);
		}
	}
	return [...games.values()].sort((a, b) => a.gid - b.gid);
};

// Each day of a season that has played games, and how many: on disk by the
// day index (keys only, no box scores read), and the cache's unflushed ones.
export const getCollegeGameDays = async (season: number) => {
	const gidsByDay = new Map<number, Set<number>>();
	const add = (day: number, gids: Iterable<number>) => {
		let set = gidsByDay.get(day);
		if (!set) {
			set = new Set();
			gidsByDay.set(day, set);
		}
		for (const gid of gids) {
			set.add(gid);
		}
	};
	const index = idb.league
		.transaction("collegeGames")
		.store.index("season, day");
	const days: number[] = [];
	let cursor = await index.openKeyCursor(
		IDBKeyRange.bound([season], [season, Infinity]),
		"nextunique",
	);
	while (cursor) {
		days.push((cursor.key as [number, number])[1]);
		cursor = await cursor.continue();
	}
	for (const day of days) {
		add(
			day,
			await idb.league.getAllKeysFromIndex(
				"collegeGames",
				"season, day",
				IDBKeyRange.only([season, day]),
			),
		);
	}
	for (const game of await idb.cache.collegeGames.getAll()) {
		if (game.season === season) {
			add(game.day, [game.gid]);
		}
	}
	return new Map([...gidsByDay].map(([day, gids]) => [day, gids.size]));
};

// The last day of a season with played games.
export const lastCollegeGameDay = async (season: number) => {
	let last: number | undefined;
	const cursor = await idb.league
		.transaction("collegeGames")
		.store.index("season, day")
		.openKeyCursor(IDBKeyRange.bound([season], [season, Infinity]), "prev");
	if (cursor) {
		last = (cursor.key as [number, number])[1];
	}
	for (const game of await idb.cache.collegeGames.getAll()) {
		if (game.season === season && (last === undefined || game.day > last)) {
			last = game.day;
		}
	}
	return last;
};
