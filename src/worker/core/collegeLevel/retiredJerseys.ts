import { isSchoolTid, sidOfTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { maxBy } from "../../../common/utils.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../../util/schoolRoundsWon.ts";
import { playerLink, schoolLink } from "../../util/collegeEventText.ts";
import {
	getValueStatsRow,
	retireJerseyNumber,
} from "../player/checkJerseyNumberRetirement.ts";
import { userSchoolTids } from "./shownSchool.ts";

// CPU SCHOOLS RETIRE JERSEY NUMBERS (Alex 12-08), as BBGM's CPU teams do
// (player/checkJerseyNumberRetirement.ts), by college rules. Real programs
// retire a number for a national Player of the Year, a multiple
// All-American, a conference's best for years, the star of a title team, and
// a pro legend who played there (Durant at Texas, Carmelo at Syracuse);
// big programs only for the very best (Duke: national Player of the Year),
// small ones for their own greats (Lillard at Weber State). Rare: a blue
// blood a number or two a decade, most schools one in decades.
//
// When: his college career ends (to the draft, out of eligibility, leaving
// college basketball: season.ts stayOrLeaveEnd, portal.ts leaveCollege),
// and again when he retires from the pros, in their Hall of Fame (a pro
// legend's school honors him then). The number is the one he wore there,
// off the school's rows; a retired number is never worn there again
// (players.ts numberSchoolRosters). Schools a coach here runs retire their
// own (school History page), as the pros' user teams do.

// What a college career at one school earned, in honor points.
export const HONOR_POINTS = {
	poy: 4,
	aa1: 2,
	aa2: 1,
	aa3: 0.5,
	cpoy: 1.25,
	mop: 1.5,
	// A national title, as a starter on the team.
	title: 1,
} as const;
// A career's (WS + EWA) / 2 at the school, a point per so much.
const VALUE_PER_POINT = 7;
// Short stays count less: one season, two, three or more.
const SEASONS_FACTOR = [0, 0.5, 0.8, 1];
// The bar, from the smallest programs (prestige 1) to the biggest (100):
// the biggest ask for more, having had so many good players.
const BAR_SMALL = 2.75;
const BAR_BIG = 5.25;
// A starter's minutes a game, for a title to count as his.
const TITLE_MPG = 20;
// Most a school keeps (BBGM's pros keep 30): Murray State has 15, Duke 13.
const MAX_PER_SCHOOL = 15;

export type CollegeHonors = {
	tid: number;
	seasons: number;
	value: number;
	poy: number;
	aa1: number;
	aa2: number;
	aa3: number;
	cpoy: number;
	mop: number;
	title: number;
	number: string | undefined;
};

export const honorPoints = (h: CollegeHonors) => {
	let points = h.value / VALUE_PER_POINT;
	for (const key of Object.keys(
		HONOR_POINTS,
	) as (keyof typeof HONOR_POINTS)[]) {
		points += HONOR_POINTS[key] * h[key];
	}
	return points * SEASONS_FACTOR[Math.min(h.seasons, 3)]!;
};

export const honorBar = (prestige: number) =>
	BAR_SMALL +
	((BAR_BIG - BAR_SMALL) * (helpers.bound(prestige, 1, 100) - 1)) / 99;

const AA_TEAMS: Record<string, "aa1" | "aa2" | "aa3"> = {
	"First Team All-America": "aa1",
	"Second Team All-America": "aa2",
	"Third Team All-America": "aa3",
};

// His career at each school he played for: seasons, value, awards won
// there, titles as a starter, and the number he wore most (by value, as
// BBGM picks a pro's).
export const collegeHonors = async (p: Player): Promise<CollegeHonors[]> => {
	const byTid = new Map<number, CollegeHonors>();
	const seasonTid = new Map<number, number>();
	const numberValue = new Map<number, Map<string, number>>();
	const starterSeasons = new Map<number, Set<number>>();
	for (const row of p.stats) {
		if (!isSchoolTid(row.tid)) {
			continue;
		}
		let h = byTid.get(row.tid);
		if (!h) {
			h = {
				tid: row.tid,
				seasons: 0,
				value: 0,
				poy: 0,
				aa1: 0,
				aa2: 0,
				aa3: 0,
				cpoy: 0,
				mop: 0,
				title: 0,
				number: undefined,
			};
			byTid.set(row.tid, h);
		}
		const value = getValueStatsRow(row);
		h.value += value;
		const gp = row.gp ?? 0;
		if (!row.playoffs && gp > 0) {
			h.seasons += 1;
			seasonTid.set(row.season, row.tid);
			if ((row.min ?? 0) / gp >= TITLE_MPG) {
				if (!starterSeasons.has(row.tid)) {
					starterSeasons.set(row.tid, new Set());
				}
				starterSeasons.get(row.tid)!.add(row.season);
			}
		}
		if (row.jerseyNumber !== undefined) {
			if (!numberValue.has(row.tid)) {
				numberValue.set(row.tid, new Map());
			}
			const values = numberValue.get(row.tid)!;
			// (Every season he wore it counts, a little even with no value.)
			values.set(
				row.jerseyNumber,
				(values.get(row.jerseyNumber) ?? 0) + Math.max(value, 0) + 0.01,
			);
		}
	}

	for (const award of p.awards) {
		const tid = seasonTid.get(award.season);
		const h = tid !== undefined ? byTid.get(tid) : undefined;
		if (!h) {
			continue;
		}
		const type = award.type ?? "";
		const aa = AA_TEAMS[type];
		if (type === "College Player of the Year") {
			h.poy += 1;
		} else if (aa) {
			h[aa] += 1;
		} else if (type.endsWith(" Most Outstanding Player")) {
			h.mop += 1;
		} else if (
			type.endsWith(" Player of the Year") &&
			!type.startsWith("College ")
		) {
			h.cpoy += 1;
		}
	}

	for (const h of byTid.values()) {
		const starter = starterSeasons.get(h.tid);
		if (starter && starter.size > 0) {
			// (Only his seasons there: a player leaving school is checked as he
			// goes, and a school's every season is a lot to read each time.)
			const rows = await idb.merged.teamSeasons.getAll({
				tid: h.tid,
				seasons: [Math.min(...starter), Math.max(...starter)],
			});
			for (const ts of rows) {
				if (
					starter.has(ts.season) &&
					ts.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS
				) {
					h.title += 1;
				}
			}
		}
		let best = -Infinity;
		for (const [number, value] of numberValue.get(h.tid) ?? []) {
			if (value > best) {
				best = value;
				h.number = number;
			}
		}
	}

	return [...byTid.values()];
};

// A coach here runs it: its numbers are his to retire.
const coachedHere = (tid: number) =>
	(g.get("collegeUserSids") ?? []).includes(sidOfTid(tid)) &&
	!local.autoPlayUntil &&
	!g.get("spectator");

// His school retires his number if his career there earned it, or if he
// went into the pros' Hall of Fame (p.hof, when he retires from the pros)
// having played a season there. One school, once: the one where he did the
// most (no college player has had his number retired by two schools).
export const checkSchoolJerseyRetirement = async (p: Player) => {
	if (!g.get("aiJerseyRetirement")) {
		return;
	}
	const honors = await collegeHonors(p);
	for (const { tid } of honors) {
		const t = await idb.cache.teams.get(tid);
		if (t?.retiredJerseyNumbers?.some((row) => row.pid === p.pid)) {
			return;
		}
	}
	const h = maxBy(
		honors.filter((h) => h.seasons > 0),
		(h) => honorPoints(h) + h.seasons / 100,
	);
	if (!h || h.number === undefined || coachedHere(h.tid)) {
		return;
	}
	const t = await idb.cache.teams.get(h.tid);
	if (!t) {
		return;
	}
	const points = honorPoints(h);
	const bar = honorBar((t as unknown as { prestige: number }).prestige);
	const legend = p.hof === 1;
	if (points >= bar || legend) {
		await retireJerseyNumber({
			number: h.number,
			p,
			// (Kept as BBGM keeps a pro's: over 1 earned it. A legend's ranks
			// with the best.)
			score: Math.max(points / bar, legend ? 2 : 0),
			tid: h.tid,
			max: MAX_PER_SCHOOL,
			text: `${schoolLink(h.tid, g.get("season"))} retired ${playerLink(p)}'s #${h.number}.`,
			showNotification: userSchoolTids().has(h.tid),
		});
	}
};
