import { collegeClassLabel, schoolTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { COLLEGE_BOX_STATS } from "../../common/collegeTypes.ts";
import { PHASE, PLAYER, PLAYER_STATS_TABLES } from "../../common/constants.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import type { Player } from "../../common/types.ts";
import type { CollegeStatsRow } from "../../common/collegeTypes.ts";
import { g } from "../util/index.ts";
import { idb } from "../db/index.ts";
import {
	getPlayerCollegeStats,
	getSchools,
} from "../core/collegeLevel/read.ts";

// A player's college career for his page: each season's stat line in the
// shape of a pro stats row (per game, the school as its team), the career
// line, and the school he's at now if he's still in college. Undefined if he
// never played at the college level.
export const playerCollege = async (p: Player) => {
	if (!p.school) {
		return undefined;
	}
	const schools = await getSchools();
	const statRows = await getPlayerCollegeStats(p.pid);
	const school = schools.get(p.school.sid);
	const stats = PLAYER_STATS_TABLES.regular?.stats ?? [];

	const career: Record<string, number> = {};
	const rows = statRows.map((row) => {
		const line = decodeStatsRow(row);
		const totals: Record<string, number> = { gp: line.gp, ba: 0 };
		for (const key of COLLEGE_BOX_STATS) {
			totals[key] = line[key];
		}
		for (const [key, value] of Object.entries(totals)) {
			career[key] = (career[key] ?? 0) + value;
		}
		const s = schools.get(row.sid);
		return {
			...processPlayerStats(totals as any, stats, "perGame"),
			season: row.season,
			tid: schoolTid(row.sid),
			abbrev: s?.abbrev ?? "",
			age: row.season - p.born.year,
			playoffs: false as const,
		};
	});

	// His NIL by season, as a pro's Salaries: what each season paid, this
	// season's in bold and next season's (agreed, or signed out of high
	// school) in italics.
	const season = g.get("season");
	const nil: {
		season: number;
		tid: number;
		abbrev: string;
		amount: number;
		type: "past" | "current" | "future";
	}[] = [];
	const nilRow = (rowSeason: number, sid: number, amount: number) => {
		nil.push({
			season: rowSeason,
			tid: schoolTid(sid),
			abbrev: schools.get(sid)?.abbrev ?? "",
			amount,
			type:
				rowSeason < season
					? "past"
					: rowSeason === season
						? "current"
						: "future",
		});
	};
	for (const row of p.school.paid ?? []) {
		nilRow(row.season, row.sid, row.nil);
	}
	if (
		p.tid === PLAYER.COLLEGE &&
		p.school.exit === undefined &&
		!p.recruit?.transfer
	) {
		const last = nil.at(-1)?.season;
		let next: number | undefined;
		if (p.school.year0 > season) {
			next = p.school.year0;
		} else if (last === undefined || last < season) {
			// (Before the season starts.)
			next = season;
		} else if (
			g.get("phase") > PHASE.PLAYOFFS &&
			g.get("collegeStayOpen") !== season
		) {
			// He's agreed to come back.
			next = season + 1;
		}
		if (next !== undefined && (last === undefined || next > last)) {
			nilRow(next, p.school.sid, p.school.nil ?? 0);
		}
	}

	return {
		nil,
		current:
			p.tid === PLAYER.COLLEGE && school
				? {
						sid: school.sid,
						abbrev: school.abbrev,
						region: school.region,
						name: school.name,
						classLabel: collegeClassLabel(
							{ collegeYear0: p.school.year0 },
							g.get("season"),
						),
					}
				: undefined,
		rows,
		// The school he played for last, once he's left (his College line).
		lastSchool:
			p.tid !== PLAYER.COLLEGE && statRows.length > 0
				? (() => {
						const sid = statRows.at(-1)!.sid;
						const s = schools.get(sid);
						return s
							? {
									tid: schoolTid(sid),
									abbrev: s.abbrev,
									region: s.region,
									name: s.name,
								}
							: undefined;
					})()
				: undefined,
		career:
			rows.length > 0
				? processPlayerStats(career as any, stats, "perGame")
				: { gp: 0 },
	};
};

const pct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0;

// A conference's schools in standings order: conference record first, as
// college standings are, each with its games back in conference play.
export const orderConference = <
	T extends {
		won: number;
		lost: number;
		wonConf: number;
		lostConf: number;
		sid: number;
	},
>(
	rows: T[],
	regionOf: (sid: number) => string,
) => {
	const sorted = [...rows].sort(
		(a, b) =>
			pct(b.wonConf, b.lostConf) - pct(a.wonConf, a.lostConf) ||
			b.wonConf - a.wonConf ||
			pct(b.won, b.lost) - pct(a.won, a.lost) ||
			regionOf(a.sid).localeCompare(regionOf(b.sid)),
	);
	const leader = sorted[0];
	return sorted.map((row) => ({
		row,
		gb: leader
			? (leader.wonConf - row.wonConf + (row.lostConf - leader.lostConf)) / 2
			: 0,
	}));
};

type StatLine = ReturnType<typeof decodeStatsRow>;

const efficiency = (s: StatLine) =>
	s.pts +
	s.orb +
	s.drb +
	s.ast +
	s.stl +
	s.blk -
	(s.fga - s.fg) -
	(s.fta - s.ft) -
	s.tov;

// PER for college stat lines, which have no play-by-play adjustments to go
// on: efficiency per minute scaled so the college average is 15, as PER is.
export const collegePerOf = async (season: number) =>
	collegePerOfRows(
		season === g.get("season")
			? // (The cache holds this season's only.)
				await idb.cache.collegeStats.getAll()
			: await idb.league.getAllFromIndex(
					"collegeStats",
					"season, sid",
					IDBKeyRange.bound([season], [season, Infinity]),
				),
	);

// The same, from a season's rows already read.
export const collegePerOfRows = (rows: CollegeStatsRow[]) => {
	let eff = 0;
	let min = 0;
	for (const row of rows) {
		const s = decodeStatsRow(row);
		eff += efficiency(s);
		min += s.min;
	}
	const avg = min > 0 ? eff / min : 1;
	return (s: StatLine) =>
		s.min > 0 && avg > 0 ? (15 * efficiency(s)) / s.min / avg : 0;
};
