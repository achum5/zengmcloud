import { schoolTid, sidOfTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeLine,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { getCollegeSeasonLines } from "../core/collegeLevel/read.ts";
import { collegeLinesOf } from "../core/collegeLevel/stats.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";

// The college lines read a season at a time for the college-only pages
// still to be moved onto their pro views. (Team Stats, League Stats,
// Player Stats and League Leaders run the pro views on schools and the
// players' college rows.)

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
