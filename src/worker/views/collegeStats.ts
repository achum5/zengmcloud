import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeLine,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { PHASE, TEAM_STATS_TABLES } from "../../common/constants.ts";
import type { TeamStatAttr, TeamStats } from "../../common/types.ts";
import { team } from "../core/index.ts";
import {
	getCollegeSeasonGames,
	getCollegeSeasonLines,
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";
import { collegeLinesOf } from "../core/collegeLevel/stats.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";

// The college level's Team Stats and League Stats (school seasons, until
// they are saved as pro team seasons), and the college lines read a season
// at a time for the college-only pages. Player Stats and League Leaders run
// the pro views on the players' college rows (playerStats.ts, leaders.ts).

// A college game is two 20 minute halves.
const COLLEGE_GAME_LENGTH = 40;

// The season's college lines, all schools or one (regular season and
// postseason together, collegeLevel/stats.ts).
export const seasonStatRows = (season: number, sid?: number) =>
	getCollegeSeasonLines(season, sid);

export const totalsOf = (line: CollegeLine) => {
	const totals: Record<string, number> = { gp: line.gp, ba: 0 };
	for (const key of COLLEGE_BOX_STATS) {
		totals[key] = line[key];
	}
	return { line, totals };
};

export const schoolGpOf = (schoolSeasons: SchoolSeason[]) => {
	const gp = new Map<number, number>();
	for (const ss of schoolSeasons) {
		gp.set(sidOfTid(ss.tid), ss.won + ss.lost);
	}
	return gp;
};

// The first season the schools played (collegeDraftFrom: when they arrived).
export const firstCollegeSeason = () =>
	Math.max(g.get("startingSeason"), g.get("collegeDraftFrom") ?? -Infinity);

// Every college line (at one school, if given), summed by player.
export const collegeCareerTotals = async (sid?: number) => {
	const byPid = new Map<
		number,
		{ totals: Record<string, number>; rows: CollegeLine[] }
	>();
	const lists = await idb.merged.players.getAll(
		sid === undefined ? { collegePlayers: true } : { statsTid: schoolTid(sid) },
		{
			map: (p) =>
				collegeLinesOf(p).filter(
					(line) => line.gp > 0 && (sid === undefined || line.sid === sid),
				),
		},
	);
	for (const lines of lists) {
		for (const line of lines) {
			const entry = byPid.getOrInsertComputed(line.pid, () => ({
				totals: { gp: 0, ba: 0 },
				rows: [],
			}));
			entry.rows.push(line);
			entry.totals.gp! += line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				entry.totals[key] = (entry.totals[key] ?? 0) + line[key];
			}
		}
	}
	return byPid;
};

// Team and opponent totals for seasons that started before school seasons
// kept them, from the box scores still kept.
const totalsFromBoxScores = async (season: number) => {
	const games = await getCollegeSeasonGames(season);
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
			const row = out.getOrInsertComputed(sidOfTid(t.tid), () => ({
				stats: COLLEGE_TEAM_STATS.map(() => 0),
				oppStats: COLLEGE_TEAM_STATS.map(() => 0),
				overtimes: 0,
			}));
			for (const [j, key] of COLLEGE_TEAM_STATS.entries()) {
				row.stats[j]! += t[key] ?? 0;
				row.oppStats[j]! += other[key] ?? 0;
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
		(ss) => ss.won + ss.lost > 0,
	);
	// Its team stats rows, as a pro team's. Seasons saved before the rows had
	// every stat (only points then) are added up from the box scores kept.
	const teamStatsRows = await getSchoolTeamStats(season);
	const totalsOf = (sid: number) => sumSchoolStats(teamStatsRows.get(sid));
	const fromBoxes = schoolSeasons.some((ss) => {
		const totals = totalsOf(sidOfTid(ss.tid));
		return totals.gp > 0 && !totals.fga;
	})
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
		const school = schools.get(sidOfTid(ss.tid));
		const rowTotals = totalsOf(sidOfTid(ss.tid));
		let ts: Record<string, number> | undefined;
		if (rowTotals.gp > 0 && rowTotals.fga) {
			ts = rowTotals;
		} else {
			const totals = fromBoxes?.get(sidOfTid(ss.tid));
			if (totals) {
				ts = {
					gp: ss.won + ss.lost,
					min:
						5 *
						(COLLEGE_GAME_LENGTH * (ss.won + ss.lost) +
							5 * (totals.overtimes ?? 0)),
				};
				for (const [i, key] of COLLEGE_TEAM_STATS.entries()) {
					ts[key] = totals.stats[i] ?? 0;
					ts[`opp${key.charAt(0).toUpperCase()}${key.slice(1)}`] =
						totals.oppStats[i] ?? 0;
				}
			}
		}
		if (!school || !ts) {
			continue;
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
		const ageList = ages.get(sidOfTid(ss.tid)) ?? [];
		teams.push({
			tid: ss.tid,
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
