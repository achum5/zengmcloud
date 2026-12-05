import {
	collegeClassLabel,
	collegeStatsRows,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import type { CollegeLine } from "../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import {
	getCollegeSeasonLines,
	getSchools,
} from "../core/collegeLevel/read.ts";

// A player's college career for his page: his college lines (the rows in
// his stats with a school's tid) formatted by the pro formatter exactly as
// his pro rows are (regular season, postseason as playoffs, careers), the
// school he's at now if he's still in college. Undefined if he never went to
// a school. stats: the player page's stat columns.
export const playerCollege = async (p: Player, stats?: string[]) => {
	if (!p.school) {
		return undefined;
	}
	const schools = await getSchools();
	const school = schools.get(p.school.sid);
	const collegeRows = collegeStatsRows(p.stats);
	const formatted: any =
		stats && collegeRows.length > 0
			? await player.format(p, {
					attrs: [],
					ratings: [],
					stats: ["season", "tid", "abbrev", "age", ...stats] as any,
					seasonType: ["regularSeason", "playoffs", "combined"],
					mergeStats: "totAndTeams",
					level: "college",
				})
			: undefined;
	const rows: any[] = (formatted?.stats ?? []).filter(
		(row: any) => (row.gp ?? 0) > 0,
	);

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
			p.tid !== PLAYER.COLLEGE && collegeRows.length > 0
				? (() => {
						const sid = sidOfTid(collegeRows.at(-1)!.tid);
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
		career: (formatted?.careerStats ?? { gp: 0 }) as Record<string, any>,
		careerPlayoffs: (formatted?.careerStatsPlayoffs ?? { gp: 0 }) as Record<
			string,
			any
		>,
		careerCombined: (formatted?.careerStatsCombined ?? { gp: 0 }) as Record<
			string,
			any
		>,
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
		tid: number;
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
			regionOf(sidOfTid(a.tid)).localeCompare(regionOf(sidOfTid(b.tid))),
	);
	const leader = sorted[0];
	return sorted.map((row) => ({
		row,
		gb: leader
			? (leader.wonConf - row.wonConf + (row.lostConf - leader.lostConf)) / 2
			: 0,
	}));
};

type StatLine = CollegeLine;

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

// PER of college stat lines: the pro PER kept on the line
// (collegeLevel/advStats.ts), or for a line saved before it was kept,
// efficiency per minute scaled so the college average is 15, as PER is.
export const collegePerOf = async (season: number) =>
	collegePerOfRows(await getCollegeSeasonLines(season));

// The same, from a season's lines already read.
export const collegePerOfRows = (rows: CollegeLine[]) => {
	let eff = 0;
	let min = 0;
	for (const s of rows) {
		eff += efficiency(s);
		min += s.min;
	}
	const avg = min > 0 ? eff / min : 1;
	return (s: StatLine) =>
		s.per ?? (s.min > 0 && avg > 0 ? (15 * efficiency(s)) / s.min / avg : 0);
};
