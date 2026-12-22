import {
	collegePlayoffKeyRange,
	type CollegePlayoffSeries,
} from "../../../common/collegePlayoffSeries.ts";
import type {
	CollegeGame,
	CollegeLine,
	School,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import {
	SCHOOL_TID_OFFSET,
	collegeGidRange,
	firstCollegeSeasonOf,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import type {
	LiveShown,
	Player,
	TeamSeason,
	TeamStats,
} from "../../../common/types.ts";
import { collegeLineOf, collegeLinesOf } from "./stats.ts";
import { g } from "../../util/index.ts";
import { team } from "../index.ts";

// Reading the college level for its pages. College box scores are in the
// games store and the cache holds only the ones not long written (Cache.ts
// getData for games), so these read the database and lay what the cache has
// over it (idb.merged).

// The last college season whose national title game has been played.
// (liveShown: not while it's still being played live.)
export const lastCompleteCollegeSeason = async (liveShown?: LiveShown) => {
	const season = g.get("season");
	const national = (await idb.merged.playoffSeries.getCollege(season)).find(
		(row) => row.college.kind === "ncaa",
	);
	const shown =
		national && liveShown ? liveShown.playoffSeries(national) : national;
	return shown?.college.champion !== undefined ? season : season - 1;
};

// The season being played's tournaments, as rows of the pros' playoffSeries
// store (common/collegePlayoffSeries.ts). They're all in the cache: made this
// session, or read with the season's rows when the cache was filled.
export const getCollegeSeasonTournaments = async (season: number) => {
	const [lo, hi] = collegePlayoffKeyRange(season);
	return (await idb.cache.playoffSeries.getAll()).filter(
		(row) => row.season >= lo && row.season <= hi,
	) as CollegePlayoffSeries[];
};

export const getSchools = async () => {
	const schools = await idb.cache.schools.getAll();
	return new Map<number, School>(schools.map((s) => [s.sid, s]));
};

// Schools' rows are pro team seasons (collegeTypes.ts SchoolSeason).
export const getSchoolSeasons = async (season: number) =>
	(await idb.merged.teamSeasons.getAll({
		collegeSeason: season,
	})) as unknown as SchoolSeason[];

export const getSchoolSeason = async (
	sid: number,
	season: number,
): Promise<SchoolSeason | undefined> =>
	(await idb.merged.teamSeasons.getByTidSeason(
		schoolTid(sid),
		season,
	)) as unknown as SchoolSeason | undefined;

// Seasons a school has a row for, oldest first.
export const getSchoolSeasonsOf = async (sid: number) => {
	const rows = (await idb.merged.teamSeasons.getAll({
		tid: schoolTid(sid),
	})) as unknown as SchoolSeason[];
	return rows.sort((a, b) => a.season - b.season);
};

// Every school's row of every season.
export const getAllSchoolSeasons = async () =>
	(await idb.merged.teamSeasons.getAll({
		allSchools: true,
	})) as unknown as SchoolSeason[];

// A school's row this season, from the cache (which has every school's row
// of the last seasons).
export const schoolSeasonNow = async (sid: number, season: number) =>
	(await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
		season,
		schoolTid(sid),
	])) as unknown as SchoolSeason | undefined;

// Every school's row of a recent season, from the cache.
export const schoolSeasonsNow = async (season: number) =>
	(await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
		[season, SCHOOL_TID_OFFSET],
		[season, "Z"],
	])) as unknown as SchoolSeason[];

// Saves a school's row (a pro team season row).
export const putSchoolSeason = (ss: SchoolSeason) =>
	idb.cache.teamSeasons.put(ss as unknown as TeamSeason);

// Every school's games played and points this season (regular season and
// postseason added up, college records' way), by sid, from the cache.
export const schoolPointsNow = async (season: number) => {
	const out = new Map<number, { gp: number; pts: number; oppPts: number }>();
	for (const row of await idb.cache.teamStats.getAllSchools()) {
		if (row.season !== season) {
			continue;
		}
		const sid = sidOfTid(row.tid);
		const entry = out.get(sid) ?? { gp: 0, pts: 0, oppPts: 0 };
		entry.gp += row.gp;
		entry.pts += row.pts;
		entry.oppPts += row.oppPts;
		out.set(sid, entry);
	}
	return out;
};

// A school's stats this season (regular season and postseason added up,
// college records' way), from the cache: games played and points.
export const schoolStatsNow = async (sid: number, season: number) => {
	const out = { gp: 0, pts: 0, oppPts: 0 };
	for (const playoffs of [false, true]) {
		const row = await idb.cache.teamStats.indexGet("teamStatsByPlayoffsTid", [
			playoffs,
			schoolTid(sid),
		]);
		if (row && row.season === season) {
			out.gp += row.gp;
			out.pts += row.pts;
			out.oppPts += row.oppPts;
		}
	}
	return out;
};

// Every school's team stats rows of a season, by sid: regular season and
// postseason (undefined if it played none).
export const getSchoolTeamStats = async (season: number) => {
	const out = new Map<number, { reg?: TeamStats; post?: TeamStats }>();
	for (const row of await idb.merged.teamStats.getAll({
		collegeSeason: season,
	})) {
		const sid = sidOfTid(row.tid);
		const entry = out.get(sid) ?? {};
		if (row.playoffs) {
			entry.post = row;
		} else {
			entry.reg = row;
		}
		out.set(sid, entry);
	}
	return out;
};

// Every school's games played and points in every season (regular season and
// postseason added up), by `${season}-${sid}`.
export const getAllSchoolPoints = async () => {
	const out = new Map<string, { gp: number; pts: number; oppPts: number }>();
	await idb.merged.teamStats.forEach({ allSchools: true }, (row) => {
		const key = `${row.season}-${sidOfTid(row.tid)}`;
		const entry = out.get(key) ?? { gp: 0, pts: 0, oppPts: 0 };
		entry.gp += row.gp;
		entry.pts += row.pts;
		entry.oppPts += row.oppPts;
		out.set(key, entry);
	});
	return out;
};

// A school's season totals of these stats, regular season and postseason
// added up.
export const sumSchoolStats = (
	entry: { reg?: TeamStats; post?: TeamStats } | undefined,
) => {
	const out: Record<string, number> & {
		gp: number;
		pts: number;
		oppPts: number;
	} = { gp: 0, pts: 0, oppPts: 0 };
	for (const row of [entry?.reg, entry?.post]) {
		if (!row) {
			continue;
		}
		for (const [key, value] of Object.entries(row)) {
			if (
				typeof value === "number" &&
				key !== "rid" &&
				key !== "season" &&
				key !== "tid"
			) {
				out[key] = (out[key] ?? 0) + value;
			}
		}
	}
	return out;
};

export const getCollegeGame = async (
	gid: number,
): Promise<CollegeGame | undefined> =>
	(await idb.merged.games.get(gid)) as CollegeGame | undefined;

// A school's games in a season, in the order they were played.
export const getSchoolGames = async (sid: number, season: number) => {
	const games = (await idb.merged.games.getAll({
		schoolTid: schoolTid(sid),
		season,
	})) as CollegeGame[];
	return games.sort((a, b) => a.day - b.day || a.gid - b.gid);
};

// A season's college games.
export const getCollegeSeasonGames = async (season: number) =>
	(await idb.merged.games.getAll({ collegeSeason: season })) as CollegeGame[];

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

// A night's games league-wide, in schedule order (gid).
export const getCollegeGamesOnDay = async (season: number, day: number) => {
	const games = (await idb.merged.games.getAll({
		collegeDay: day,
		season,
	})) as CollegeGame[];
	return games.sort((a, b) => a.gid - b.gid);
};

// A season's college game keys on disk by the day index, [season, day] ->
// gid, keys only (no box scores read). Pro games share the index; their gids
// are left out.
const collegeDayKeysOnDisk = async (
	season: number,
	direction: "next" | "prev",
	callback: (day: number, gid: number) => boolean | void,
) => {
	const [min, max] = collegeGidRange(season);
	let cursor = await idb.league
		.transaction("games")
		.store.index("season, day")
		.openKeyCursor(IDBKeyRange.bound([season], [season, Infinity]), direction);
	while (cursor) {
		const gid = cursor.primaryKey;
		if (gid >= min && gid < max) {
			if (callback((cursor.key as [number, number])[1], gid)) {
				return;
			}
		}
		cursor = await cursor.continue();
	}
};

const unflushedCollegeGames = async (season: number) => {
	const [min, max] = collegeGidRange(season);
	return Object.values(await idb.cache.collegeGamesByKey()).filter(
		(game) => game.gid >= min && game.gid < max,
	) as CollegeGame[];
};

// Each day of a season that has played games, and how many: on disk by the
// day index (keys only), and the cache's unflushed ones.
export const getCollegeGameDays = async (season: number) => {
	const gidsByDay = new Map<number, Set<number>>();
	const add = (day: number, gid: number) => {
		let set = gidsByDay.get(day);
		if (!set) {
			set = new Set();
			gidsByDay.set(day, set);
		}
		set.add(gid);
	};
	// (The cache's first: heldTillSaved in db/Cache.ts.)
	for (const game of await unflushedCollegeGames(season)) {
		add(game.day, game.gid);
	}
	await collegeDayKeysOnDisk(season, "next", add);
	return new Map([...gidsByDay].map(([day, gids]) => [day, gids.size]));
};

// The last day of a season with played games.
export const lastCollegeGameDay = async (season: number) => {
	let last: number | undefined;
	const add = (day: number) => {
		if (last === undefined || day > last) {
			last = day;
		}
	};
	// (The cache's first: heldTillSaved in db/Cache.ts.)
	for (const game of await unflushedCollegeGames(season)) {
		add(game.day);
	}
	await collegeDayKeysOnDisk(season, "prev", (day) => {
		add(day);
		return true;
	});
	return last;
};

// The first season the schools played (when they arrived, collegeDraftFrom,
// or the first College History played), where the college side's season
// lists start.
export const firstCollegeSeason = () =>
	firstCollegeSeasonOf({
		startingSeason: g.get("startingSeason"),
		collegeDraftFrom: g.get("collegeDraftFrom"),
		collegeFirstSeason: g.get("collegeFirstSeason"),
	});

// Every school as BBGM's pages read teams (team.getFormattedAll, the schools
// read as teams, as the Power Rankings reads them): its names and logo as of
// the season, conference, record and points for and against, by tid.
// (liveShown: a game still being played live isn't in them yet.)
export const getSchoolTeams = async (season: number, liveShown?: LiveShown) =>
	new Map(
		(
			await team.getFormattedAll({
				attrs: ["tid"],
				seasonAttrs: [
					"abbrev",
					"region",
					"name",
					"imgURL",
					"cid",
					"won",
					"lost",
				],
				stats: ["gp", "pts", "oppPts"],
				season,
				showNoStats: true,
				college: true,
				liveShown,
			})
		).map((t) => [t.tid, t]),
	);

type SchoolTeam = NonNullable<
	ReturnType<Awaited<ReturnType<typeof getSchoolTeams>>["get"]>
>;

// A school as a page lists it: tid, names, logo.
export const schoolTeamBrief = (sid: number, t: SchoolTeam | undefined) => ({
	tid: schoolTid(sid),
	abbrev: t?.seasonAttrs.abbrev ?? "",
	region: t?.seasonAttrs.region ?? "",
	name: t?.seasonAttrs.name ?? "",
	imgURL: t?.seasonAttrs.imgURL,
});
