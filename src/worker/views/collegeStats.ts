import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeStatsRow,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import {
	PHASE,
	PLAYER,
	PLAYER_STATS_TABLES,
	TEAM_STATS_TABLES,
} from "../../common/constants.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import type {
	Player,
	PlayerStatType,
	TeamStatAttr,
	TeamStats,
} from "../../common/types.ts";
import { team } from "../core/index.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { collegePerOf } from "./collegeShared.ts";
import {
	getCategoriesAndStats,
	leadersAddFirstNameShort,
	playerMeetsCategoryRequirements,
	type GamesPlayedCache,
	type Leader,
} from "./leaders.ts";

// The college level on the pro Player Stats, League Leaders and Team Stats
// pages: its stat lines turned into the rows those pages take for the pros.
// College stat lines are one per season (regular season and postseason
// together) and have no play-by-play numbers, so these pages show the box
// score stats: per game, per 36 and totals; team, opponent and advanced.

// A college game is two 20 minute halves.
const COLLEGE_GAME_LENGTH = 40;

// The season's stat lines, all schools or one.
export const seasonStatRows = async (
	season: number,
	sid?: number,
): Promise<CollegeStatsRow[]> => {
	if (season === g.get("season")) {
		return sid === undefined
			? idb.cache.collegeStats.getAll()
			: idb.cache.collegeStats.indexGetAll("collegeStatsBySeasonSid", [
					[season, sid],
					[season, sid],
				]);
	}
	return idb.league.getAllFromIndex(
		"collegeStats",
		"season, sid",
		sid === undefined
			? IDBKeyRange.bound([season], [season, Infinity])
			: IDBKeyRange.only([season, sid]),
	);
};

// His ratings row for a season: that season's, or the latest before it.
const ratingsFor = (p: Player, season: number) => {
	let out = p.ratings[0];
	for (const row of p.ratings) {
		if (row.season <= season) {
			out = row;
		}
	}
	return out;
};

export const totalsOf = (row: CollegeStatsRow) => {
	const line = decodeStatsRow(row);
	const totals: Record<string, number> = { gp: line.gp, ba: 0 };
	for (const key of COLLEGE_BOX_STATS) {
		totals[key] = line[key];
	}
	return { line, totals };
};

export const schoolGpOf = (schoolSeasons: SchoolSeason[]) => {
	const gp = new Map<number, number>();
	for (const ss of schoolSeasons) {
		gp.set(ss.sid, ss.gp);
	}
	return gp;
};

// The first season the schools played (collegeDraftFrom: when they arrived).
export const firstCollegeSeason = () =>
	Math.max(g.get("startingSeason"), g.get("collegeDraftFrom") ?? -Infinity);

// Every college stat line (at one school, if given), a season at a time,
// summed by player.
export const collegeCareerTotals = async (sid?: number) => {
	const byPid = new Map<
		number,
		{ totals: Record<string, number>; rows: CollegeStatsRow[] }
	>();
	for (let season = firstCollegeSeason(); season <= g.get("season"); season++) {
		for (const row of await seasonStatRows(season, sid)) {
			if (row.gp === 0) {
				continue;
			}
			const entry = byPid.getOrInsertComputed(row.pid, () => ({
				totals: { gp: 0, ba: 0 },
				rows: [],
			}));
			entry.rows.push(row);
			const line = decodeStatsRow(row);
			entry.totals.gp! += line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				entry.totals[key] = (entry.totals[key] ?? 0) + line[key];
			}
		}
	}
	return byPid;
};

// Career Totals: each player's college lines summed (at the school, if one
// is picked), his last school as his team, as the pros' career page.
const collegeCareerStats = async ({
	statType,
	tid,
}: {
	statType: PlayerStatType;
	tid: number | undefined;
}) => {
	const stats = PLAYER_STATS_TABLES.regular!.stats;
	const byPid = await collegeCareerTotals(
		tid === undefined ? undefined : sidOfTid(tid),
	);
	const schools = await getSchools();
	const players = await idb.merged.players.getAll({ pids: [...byPid.keys()] });
	const season = g.get("season");

	const rows = [];
	for (const p of players) {
		const entry = byPid.get(p.pid);
		if (!entry) {
			continue;
		}
		const lastRow = entry.rows.at(-1)!;
		const ratings = ratingsFor(p, lastRow.season);
		const abbrev = schools.get(lastRow.sid)?.abbrev ?? "";
		const diedYear = p.diedYear;
		rows.push({
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			age: season - p.born.year,
			born: p.born,
			ageAtDeath:
				diedYear !== undefined && diedYear <= season
					? diedYear - p.born.year
					: null,
			// Seasons he played in college.
			experience: new Set(entry.rows.map((row) => row.season)).size,
			injury: p.injury,
			tid: schoolTid(lastRow.sid),
			abbrev,
			hof: p.hof === 1,
			watch: p.watch,
			awards: p.awards,
			pos: ratings?.pos ?? "",
			skills: ratings?.skills ?? [],
			contractValue: undefined,
			stats: {
				...processPlayerStats(entry.totals as any, stats, statType),
				gp: entry.totals.gp,
				abbrev,
				tid: schoolTid(lastRow.sid),
				jerseyNumber: undefined,
			},
		});
	}

	return {
		college: true,
		players: addFirstNameShort(rows),
		team: tid ?? "all",
		season: "career" as const,
		statType,
		playoffs: "regularSeason" as const,
		seriesOptions: [],
		showContractValue: false,
		stats,
		superCols: undefined,
	};
};

const collegeSeasonStats = async ({
	season,
	statType,
	tid,
}: {
	season: number;
	statType: PlayerStatType;
	// A school, or all of them.
	tid: number | undefined;
}) => {
	const stats = PLAYER_STATS_TABLES.regular!.stats;
	const sid = tid === undefined ? undefined : sidOfTid(tid);
	const statRows = (await seasonStatRows(season, sid)).filter(
		(row) => row.gp > 0,
	);
	const schools = await getSchools();
	const playersByPid = new Map(
		(
			await idb.merged.players.getAll({
				pids: statRows.map((row) => row.pid),
			})
		).map((p) => [p.pid, p]),
	);

	const rows = [];
	for (const row of statRows) {
		const p = playersByPid.get(row.pid);
		if (!p) {
			continue;
		}
		const { totals } = totalsOf(row);
		const ratings = ratingsFor(p, season);
		const abbrev = schools.get(row.sid)?.abbrev ?? "";
		rows.push({
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			age: season - p.born.year,
			born: p.born,
			ageAtDeath: null,
			// Seasons in college, this one counted.
			experience:
				p.school !== undefined ? Math.max(1, season - p.school.year0 + 1) : 1,
			injury: p.injury,
			// Still at this school: its "tid", as a pro player's is his team's.
			tid:
				p.school?.sid === row.sid && p.tid === PLAYER.COLLEGE
					? schoolTid(row.sid)
					: p.tid,
			abbrev,
			hof: p.hof === 1,
			watch: p.watch,
			awards: p.awards,
			pos: ratings?.pos ?? "",
			skills: ratings?.skills ?? [],
			contractValue: undefined,
			stats: {
				...processPlayerStats(totals as any, stats, statType),
				abbrev,
				tid: schoolTid(row.sid),
				season,
				jerseyNumber: undefined,
			},
		});
	}

	return {
		college: true,
		players: addFirstNameShort(rows),
		team: tid ?? "all",
		season,
		statType,
		playoffs: "regularSeason" as const,
		seriesOptions: [],
		showContractValue: false,
		stats,
		superCols: undefined,
	};
};

export const collegePlayerStats = async ({
	season,
	statType,
	tid,
	watch = false,
}: {
	// Or "career" (Career Totals), or "all" (every season's lines).
	season: number | "career" | "all";
	statType: PlayerStatType;
	// A school, or all of them.
	tid: number | undefined;
	// Only the watched players (player_stats/college_watch).
	watch?: boolean;
}) => {
	const out = await collegePlayerStatsAll({ season, statType, tid });
	if (!watch) {
		return out;
	}
	return {
		...out,
		team: "watch" as const,
		players: out.players.filter((p) => p.watch !== undefined),
	};
};

const collegePlayerStatsAll = async ({
	season,
	statType,
	tid,
}: {
	season: number | "career" | "all";
	statType: PlayerStatType;
	tid: number | undefined;
}) => {
	if (season === "career") {
		return collegeCareerStats({ statType, tid });
	}
	if (season === "all") {
		const players = [];
		for (let s = firstCollegeSeason(); s <= g.get("season"); s++) {
			const out = await collegeSeasonStats({ season: s, statType, tid });
			players.push(...out.players);
		}
		return {
			college: true,
			players,
			team: tid ?? ("all" as const),
			season: "all" as const,
			statType,
			playoffs: "regularSeason" as const,
			seriesOptions: [],
			showContractValue: false,
			stats: PLAYER_STATS_TABLES.regular!.stats,
			superCols: undefined,
		};
	}
	return collegeSeasonStats({ season, statType, tid });
};

// The pro leader boards that college stat lines have numbers for.
export const LEADER_STATS = new Set([
	"pts",
	"trb",
	"ast",
	"fg",
	"fga",
	"fgp",
	"tp",
	"tpa",
	"tpp",
	"ft",
	"fta",
	"ftp",
	"blk",
	"stl",
	"min",
	"per",
]);

const NUM_LEADERS = 10;

// Qualifying for a leader board as the pros do, scaled to the school's games
// and 40 minute games.
export const collegeRequirementFactors = () => ({
	factor: Math.sqrt(
		COLLEGE_GAME_LENGTH /
			(defaultGameAttributes.numPeriods * defaultGameAttributes.quarterLength),
	),
	minFactor: 1,
	numGames: defaultGameAttributes.numGames[0]!.value,
});

export const collegeLeaders = async ({
	season,
	statType,
}: {
	season: number;
	statType: PlayerStatType;
}) => {
	const { categories: allCategories } = getCategoriesAndStats();
	const categories = allCategories.filter((cat) => LEADER_STATS.has(cat.stat));
	const stats = PLAYER_STATS_TABLES.regular!.stats;

	const statRows = await seasonStatRows(season);
	const schoolGp = schoolGpOf(await getSchoolSeasons(season));
	const perOf = await collegePerOf(season);

	const gamesPlayedCache = {
		get: (_season: number, _type: unknown, tid: number) =>
			schoolGp.get(sidOfTid(tid)) ?? 0,
	} as unknown as GamesPlayedCache;
	const requirementFactors = collegeRequirementFactors();

	const best = categories.map(
		() => [] as { stat: number; row: CollegeStatsRow }[],
	);
	for (const row of statRows) {
		if (row.gp === 0) {
			continue;
		}
		const { line, totals } = totalsOf(row);
		const playerStats: Record<string, any> = {
			...processPlayerStats(totals as any, stats, statType),
			per: perOf(line),
			tid: schoolTid(row.sid),
		};
		for (const [i, cat] of categories.entries()) {
			const value = playerStats[cat.stat];
			if (typeof value !== "number") {
				continue;
			}
			const list = best[i]!;
			const last = list.at(-1)?.stat;
			if (
				last !== undefined &&
				list.length >= NUM_LEADERS &&
				(cat.sortAscending ? value > last : value < last)
			) {
				continue;
			}
			if (
				!playerMeetsCategoryRequirements({
					career: false,
					cat,
					gamesPlayedCache,
					p: undefined,
					playerStats,
					requirementFactors,
					seasonType: "regularSeason",
					season,
					statType,
				})
			) {
				continue;
			}
			list.push({ stat: value, row });
			list.sort((a, b) =>
				cat.sortAscending ? a.stat - b.stat : b.stat - a.stat,
			);
			list.length = Math.min(list.length, NUM_LEADERS);
		}
	}

	const pids = new Set(best.flat().map(({ row }) => row.pid));
	const playersByPid = new Map(
		(await idb.merged.players.getAll({ pids: [...pids] })).map((p) => [
			p.pid,
			p,
		]),
	);
	const schools = await getSchools();

	const outputCategories = categories.map((cat, i) => ({
		titleOverride: cat.titleOverride,
		stat: cat.stat,
		leaders: best[i]!.flatMap(({ stat, row }): Leader[] => {
			const p = playersByPid.get(row.pid);
			if (!p) {
				return [];
			}
			const ratings = ratingsFor(p, season);
			return [
				{
					abbrev: schools.get(row.sid)?.abbrev ?? "",
					hof: p.hof === 1,
					injury: p.injury,
					jerseyNumber: undefined,
					key: p.pid,
					firstName: p.firstName,
					lastName: p.lastName,
					pid: p.pid,
					pos: ratings?.pos ?? "",
					retiredYear: p.retiredYear,
					season: undefined,
					stat,
					skills: ratings?.skills,
					tid: schoolTid(row.sid),
					userTeam: false,
					watch: p.watch ?? 0,
				},
			];
		}),
	}));

	return {
		categories: leadersAddFirstNameShort(outputCategories),
		college: true,
		highlightActiveAndHOF: false,
		playoffs: "regularSeason" as const,
		season,
		statType,
	};
};

// Team and opponent totals for seasons that started before school seasons
// kept them, from the box scores still kept.
const totalsFromBoxScores = async (season: number) => {
	const games =
		season === g.get("season")
			? [
					...(await idb.league.getAllFromIndex(
						"collegeGames",
						"season",
						season,
					)),
					...(await idb.cache.collegeGames.getAll()),
				]
			: await idb.league.getAllFromIndex("collegeGames", "season", season);
	const seen = new Set<number>();
	const out = new Map<
		number,
		{ stats: number[]; oppStats: number[]; overtimes: number }
	>();
	for (const game of games) {
		if (game.season !== season || seen.has(game.gid)) {
			continue;
		}
		seen.add(game.gid);
		for (const [i, t] of game.teams.entries()) {
			const other = game.teams[1 - i]!;
			const row = out.getOrInsertComputed(t.sid, () => ({
				stats: COLLEGE_TEAM_STATS.map(() => 0),
				oppStats: COLLEGE_TEAM_STATS.map(() => 0),
				overtimes: 0,
			}));
			for (const [j, value] of t.stats.entries()) {
				row.stats[j]! += value;
			}
			for (const [j, value] of other.stats.entries()) {
				row.oppStats[j]! += value;
			}
			row.overtimes += game.overtimes;
		}
	}
	return out;
};

export const collegeTeamStats = async ({
	season,
	teamOpponent,
	bornByPid,
}: {
	season: number;
	teamOpponent: "team" | "opponent" | "advanced";
	// Birth years of everyone who played, if already read (League Stats
	// reads them once for every season).
	bornByPid?: Map<number, number>;
}) => {
	const statsTable = TEAM_STATS_TABLES[teamOpponent]!;
	const stats = statsTable.stats as TeamStatAttr[];
	const schools = await getSchools();
	const schoolSeasons = (await getSchoolSeasons(season)).filter(
		(ss) => ss.gp > 0,
	);
	const fromBoxes = schoolSeasons.some((ss) => !ss.stats)
		? await totalsFromBoxScores(season)
		: undefined;

	// Average age of the players who played for each school.
	const ages = new Map<number, number[]>();
	const statRows = await seasonStatRows(season);
	const born =
		bornByPid ??
		new Map(
			(
				await idb.merged.players.getAll({
					pids: statRows.map((row) => row.pid),
				})
			).map((p) => [p.pid, p.born.year]),
		);
	for (const row of statRows) {
		const year = born.get(row.pid);
		if (year !== undefined && row.gp > 0) {
			ages.getOrInsertComputed(row.sid, () => []).push(season - year);
		}
	}

	// processStats counts pace per pro game length.
	const paceScale = COLLEGE_GAME_LENGTH / helpers.effectiveGameLength();

	const teams = [];
	for (const ss of schoolSeasons) {
		const school = schools.get(ss.sid);
		const totals =
			ss.stats && ss.oppStats
				? { stats: ss.stats, oppStats: ss.oppStats, overtimes: ss.overtimes }
				: fromBoxes?.get(ss.sid);
		if (!school || !totals) {
			continue;
		}
		const ts: Record<string, number> = {
			gp: ss.gp,
			min: 5 * (COLLEGE_GAME_LENGTH * ss.gp + 5 * (totals.overtimes ?? 0)),
		};
		for (const [i, key] of COLLEGE_TEAM_STATS.entries()) {
			ts[key] = totals.stats[i] ?? 0;
			ts[`opp${key.charAt(0).toUpperCase()}${key.slice(1)}`] =
				totals.oppStats[i] ?? 0;
		}
		const processed = team.processStats(
			ts as unknown as TeamStats,
			["gp", ...stats],
			false,
			"perGame",
		);
		if (typeof processed.pace === "number") {
			processed.pace *= paceScale;
		}
		const ageList = ages.get(ss.sid) ?? [];
		teams.push({
			tid: schoolTid(ss.sid),
			seasonAttrs: {
				abbrev: school.abbrev,
				region: school.region,
				name: school.name,
				imgURL: schoolLogo(school),
				imgURLSmall: school.imgURLSmall,
				won: ss.won,
				lost: ss.lost,
				tied: 0,
				otl: 0,
				winp: helpers.calcWinp({ won: ss.won, lost: ss.lost }),
				avgAge:
					ageList.length > 0
						? ageList.reduce((sum, age) => sum + age, 0) / ageList.length
						: undefined,
			},
			stats: processed,
		});
	}

	// The college average, for the footer.
	let averages: Record<string, number> | undefined;
	if (teams.length > 0) {
		averages = {};
		for (const key of ["gp", ...stats]) {
			averages[key] =
				teams.reduce((sum, t) => sum + (t.stats[key] ?? 0), 0) / teams.length;
		}
		for (const key of ["won", "lost", "winp", "avgAge"] as const) {
			averages[key] =
				teams.reduce((sum, t) => sum + (t.seasonAttrs[key] ?? 0), 0) /
				teams.length;
		}
	}

	return {
		allStats: {},
		averages,
		college: true,
		playoffs: "regularSeason" as const,
		season,
		stats,
		superCols: statsTable.superCols,
		teamOpponent,
		teams,
		ties: false,
		otl: false,
		usePts: false,
	};
};

// League Stats: each college season's average school (or one school's
// seasons), as the pro page shows each season's average team.
export const collegeLeagueStats = async ({
	team,
	teamOpponent,
}: {
	// A school, or every school.
	team: number | "college";
	teamOpponent: "team" | "opponent" | "advanced";
}) => {
	const lastSeason =
		g.get("phase") >= 0 && g.get("phase") < PHASE.REGULAR_SEASON
			? g.get("season") - 1
			: g.get("season");
	const firstSeason = Math.max(
		g.get("startingSeason"),
		g.get("collegeDraftFrom") ?? -Infinity,
	);

	// Everyone who has played college ball, read once for their ages.
	const pids = new Set<number>();
	for (let season = firstSeason; season <= lastSeason; season++) {
		for (const row of await seasonStatRows(season)) {
			pids.add(row.pid);
		}
	}
	const bornByPid = new Map<number, number>();
	for (const p of await idb.merged.players.getAll({ pids: [...pids] })) {
		bornByPid.set(p.pid, p.born.year);
	}

	const statsTable = TEAM_STATS_TABLES[teamOpponent]!;
	const stats = (statsTable.stats as string[]).filter(
		(stat) => !COLLEGE_LEAGUE_STATS_IGNORE.includes(stat),
	);

	const seasons = [];
	for (let season = firstSeason; season <= lastSeason; season++) {
		const output = await collegeTeamStats({ season, teamOpponent, bornByPid });
		let row: Record<string, number> | undefined;
		if (team === "college") {
			row = output.averages;
		} else {
			const t = output.teams.find((t) => t.tid === team);
			if (t) {
				row = {
					...(t.stats as Record<string, number>),
					won: t.seasonAttrs.won,
					lost: t.seasonAttrs.lost,
					winp: t.seasonAttrs.winp,
					avgAge: t.seasonAttrs.avgAge ?? Number.NaN,
				};
			}
		}
		if (row) {
			seasons.push({
				season,
				numTeams: output.teams.length,
				stats: { ...row, tied: 0, otl: 0 } as Record<string, number | number[]>,
			});
		}
	}

	// (The pro page's superCols count the stats it doesn't drop.)
	const superCols = helpers.deepCopy(statsTable.superCols);
	const dropped = statsTable.stats.length - stats.length;
	if (superCols?.[0] && dropped > 0) {
		superCols[0].colspan -= dropped;
	}

	return {
		college: true as const,
		playoffs: "regularSeason" as const,
		seasons,
		stats,
		superCols,
		team,
		teamOpponent,
		ties: false,
		otl: false,
		usePts: false,
	};
};

// As teamStats.ts ignoreStats.
const COLLEGE_LEAGUE_STATS_IGNORE = ["mov", "pw", "pl"];
