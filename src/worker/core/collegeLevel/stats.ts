import {
	COLLEGE_SEASONS,
	collegeStatsRows,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeLine,
	type LegacyCollegeStatsRow,
} from "../../../common/collegeTypes.ts";
import type {
	Player,
	PlayerStats,
	PlayerWithoutKey,
} from "../../../common/types.ts";
import { newStatsRow } from "../player/newStatsRow.ts";

// COLLEGE STAT LINES ARE PRO STATS ROWS on the player (p.stats), as BBGM
// saves a pro's: one per school, season and season type (the postseason in
// a playoffs row), tid = the school's (schoolTid). collegeLevel/sim.ts adds
// each game with the pro writer's math (player/addGameToStatsRow.ts). Pro
// code reads the pro rows (common/college.ts proStatsRows, player.format's
// level), the college pages the school rows.

// His row for this school, season and season type, added (as the pro
// writer's addStatsRow adds one) if it isn't his latest yet.
export const collegeStatsRowFor = (
	p: PlayerWithoutKey,
	season: number,
	tid: number,
	playoffs: boolean,
): PlayerStats => {
	const latest = p.stats.at(-1);
	if (
		latest &&
		latest.tid === tid &&
		latest.playoffs === playoffs &&
		latest.season === season
	) {
		return latest;
	}
	const row = newStatsRow(season, tid, playoffs) as PlayerStats;
	const prev = p.stats.findLast((ps) => !ps.playoffs);
	if (prev && prev.tid === tid) {
		if (prev.season === season) {
			row.yearsWithTeam = prev.yearsWithTeam;
		} else if (prev.season === season - 1) {
			row.yearsWithTeam = prev.yearsWithTeam + 1;
		}
	}
	if (!p.statsTids.includes(tid)) {
		p.statsTids.push(tid);
	}
	p.stats.push(row);
	return row;
};

// A season's college line as the college-only pages read it: regular
// season and postseason rows added up (a college stat line counts every
// game), the box score stats only.
const lineOf = (pid: number, rows: PlayerStats[]): CollegeLine => {
	const first = rows[0]!;
	const line: Record<string, number> = {
		pid,
		season: first.season,
		tid: first.tid,
		sid: sidOfTid(first.tid),
		gp: 0,
	};
	for (const key of COLLEGE_BOX_STATS) {
		line[key] = 0;
	}
	let perMin = 0;
	let perSum = 0;
	for (const row of rows) {
		line.gp! += (row as any).gp ?? 0;
		for (const key of COLLEGE_BOX_STATS) {
			line[key]! += (row as any)[key] ?? 0;
		}
		// (PER is kept once the advanced stats run: 0 on a row before.)
		const min = row.min ?? 0;
		if (typeof row.per === "number" && row.per !== 0 && min > 0) {
			perSum += row.per * min;
			perMin += min;
		}
	}
	if (perMin > 0) {
		line.per = perSum / perMin;
	}
	return line as CollegeLine;
};

// His college lines, one a season (and school), oldest first.
export const collegeLinesOf = (p: Pick<Player, "pid" | "stats">) => {
	const groups = new Map<string, PlayerStats[]>();
	for (const row of collegeStatsRows(p.stats)) {
		groups.getOrInsertComputed(`${row.season}-${row.tid}`, () => []).push(row);
	}
	return [...groups.values()].map((rows) => lineOf(p.pid, rows));
};

// His line for one season, if he played college ball then.
export const collegeLineOf = (
	p: Pick<Player, "pid" | "stats">,
	season: number,
) => {
	const rows = p.stats.filter(
		(row) => row.season === season && isSchoolTid(row.tid),
	);
	return rows.length > 0 ? lineOf(p.pid, rows) : undefined;
};

// Players who can have college rows in a season: freshmen through
// fifth-years then (p.school.year0, the players store's index).
export const collegeYear0Range = (season: number): [number, number] => [
	season - COLLEGE_SEASONS + 1,
	season,
];

// COLLEGE STAT LINES SAVED BEFORE 12-05 (league database version 92): a
// compact row in a store of their own, now the pro stats row it becomes
// (all of a season in one regular season row: the postseason wasn't kept
// apart).
export const isLegacyCollegeStatsRow = (
	row: any,
): row is LegacyCollegeStatsRow =>
	!!row && Array.isArray(row.stats) && typeof row.sid === "number";

export const proStatsRowOfLegacy = (old: LegacyCollegeStatsRow) => {
	const row = newStatsRow(old.season, schoolTid(old.sid), false) as Record<
		string,
		any
	>;
	row.gp = old.gp;
	for (const [i, key] of COLLEGE_BOX_STATS.entries()) {
		row[key] = old.stats[i] ?? 0;
	}
	return row as PlayerStats;
};

// Old rows into the players' own stats, oldest first and before any pro
// rows (a player's college seasons come before his pro ones), with
// yearsWithTeam counted.
export const addLegacyCollegeRows = (
	p: PlayerWithoutKey,
	olds: LegacyCollegeStatsRow[],
) => {
	const rows = olds
		.toSorted((a, b) => a.season - b.season)
		.map(proStatsRowOfLegacy);
	for (const [i, row] of rows.entries()) {
		const prev = rows[i - 1];
		if (prev && prev.tid === row.tid && prev.season === row.season - 1) {
			row.yearsWithTeam = prev.yearsWithTeam + 1;
		}
		if (!p.statsTids.includes(row.tid)) {
			p.statsTids.push(row.tid);
		}
	}
	const existing = p.stats.filter(
		(row) =>
			!isSchoolTid(row.tid) ||
			!rows.some((r) => r.season === row.season && r.tid === row.tid),
	);
	p.stats = [...rows, ...existing].sort((a, b) => a.season - b.season);
};
