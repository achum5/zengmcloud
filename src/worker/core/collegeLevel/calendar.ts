import {
	addDays,
	makeDate,
	nthWeekday,
	weekdayOf,
} from "../../../common/calendarDates.ts";
import { collegeDayDate, collegeDayOf } from "../../../common/college.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import type { CollegeConf } from "../../../common/collegeTypes.ts";

// THE REAL COLLEGE CALENDAR, worked out for each season from the weekday
// rules real Division I goes by, so a Saturday is a Saturday every year:
// - opening night the first Monday in November (2025: Nov 3)
// - Feast Week the week of Thanksgiving (4th Thursday of November)
// - nobody plays Dec 24-26
// - the title game the first Monday on or after April 2 (2026: Apr 6),
//   Selection Sunday 22 days before it (2026: Mar 15); First Four Tue/Wed,
//   first round Thu/Fri, second round Sat/Sun, regionals Thu-Sun of the
//   next week, Final Four Saturday, title Monday
// - the second tournament (NIT): Tue/Wed, Sat/Sun, Tue/Wed on campus, then
//   semifinals the Thursday and final the Sunday of Final Four week; from
//   2027 (24 teams, every round but the final on campus) the semifinals
//   the Tuesday of Final Four week (2027: Mar 30, final Sunday Apr 4)
// Days count from about the pro opening night, October 21 (collegeDayDate,
// common/college.ts): day 1 is Oct 21.
// Each conference's own rhythm (conference games, when league play starts,
// its game nights, its tournament's field, dates and sites) is its profile
// below, from the real 2025-26 leagues the built-in ones stand for.

// The first season of the second tournament's 24-team format (2026-27).
export const SECOND_24_FROM = 2027;

const MONDAY = 1;
const THURSDAY = 4;

export { collegeDayOf };
// 0 Sunday ... 6 Saturday.
export const collegeWeekday = (season: number, day: number) =>
	weekdayOf(collegeDayDate(season, day));

const firstWeekdayOnOrAfter = (date: string, weekday: number) =>
	addDays(date, (weekday - weekdayOf(date) + 7) % 7);

export type CollegeCalendar = {
	season: number;
	opener: number;
	thanksgiving: number;
	// Monday to Sunday of Thanksgiving week.
	feastWeek: [number, number];
	// December 1, 8 and 17 (the exam lull is the 8th to the 16th), and the
	// nights nobody plays.
	dec1: number;
	examsFrom: number;
	examsTo: number;
	noGames: Set<number>;
	newYear: number;
	selectionSunday: number;
	// The last night any regular season game is played (the Sunday a week
	// before Selection Sunday).
	lastRegularDay: number;
	titleGame: number;
	// Each round's nights, [first half of the bracket, second half].
	national: [number, number][];
	second: [number, number][];
};

const cache = new Map<number, CollegeCalendar>();

export const collegeCalendar = (season: number): CollegeCalendar => {
	const cached = cache.get(season);
	if (cached) {
		return cached;
	}
	const start = season - 1;
	const day = (date: string) => collegeDayOf(season, date);
	const opener = day(firstWeekdayOnOrAfter(makeDate(start, 11, 2), MONDAY));
	const thanksgiving = day(nthWeekday(start, 11, THURSDAY, 4));
	const titleGame = day(firstWeekdayOnOrAfter(makeDate(season, 4, 2), MONDAY));
	const ss = titleGame - 22;
	const christmas = day(makeDate(start, 12, 25));
	const calendar: CollegeCalendar = {
		season,
		opener,
		thanksgiving,
		feastWeek: [thanksgiving - 3, thanksgiving + 3],
		dec1: day(makeDate(start, 12, 1)),
		examsFrom: day(makeDate(start, 12, 8)),
		examsTo: day(makeDate(start, 12, 16)),
		noGames: new Set([christmas - 1, christmas, christmas + 1]),
		newYear: day(makeDate(season, 1, 1)),
		selectionSunday: ss,
		lastRegularDay: ss - 7,
		titleGame,
		national: [
			[ss + 2, ss + 3],
			[ss + 4, ss + 5],
			[ss + 6, ss + 7],
			[ss + 11, ss + 12],
			[ss + 13, ss + 14],
			[titleGame - 2, titleGame - 2],
			[titleGame, titleGame],
		],
		second: [
			[ss + 2, ss + 3],
			[ss + 6, ss + 7],
			[ss + 9, ss + 10],
			// (From 2027 the semifinals are on campus the Tuesday of Final
			// Four week: 2027 Mar 30. Before, the Thursday at the final's
			// site.)
			season >= SECOND_24_FROM
				? [titleGame - 6, titleGame - 6]
				: [titleGame - 4, titleGame - 4],
			[titleGame - 1, titleGame - 1],
		],
	};
	cache.set(season, calendar);
	return calendar;
};

// CONFERENCE PROFILES

// Each conference's league season, measured from the real 2025-26 one it
// stands for (every Division I game of 2024-25 and 2025-26 from ESPN's
// schedule data; the audit tools are in /mnt/project-files/college/calendar/):
// - games: league games per school, in a league of 12 or more (a smaller one
//   plays everybody twice: leagueGames)
// - bySize: what it has really played at another size (2026-27's moves)
// - skips: how many of the others a school doesn't meet
// - early: league rounds before Christmas, each round's nights as days from
//   Thanksgiving (so a Tuesday stays a Tuesday): the Big Ten's two in the
//   first weeks of December, the Big East's two the week before Christmas
// - start: when the rest begins, about New Year's Day + start
// - end: its last night, days from Selection Sunday (the Saturday a week
//   before for the power leagues, the last Saturday of February for most
//   low-majors, a Monday for the Sat/Mon leagues...)
// - weeks: the league's two nights a week as real schedules have them,
//   [first weekday, second weekday, share] (0 Sunday): Tue/Sat and Wed/Sat
//   for the SEC, Wed/Sun and Thu/Sun for the American, Thu/Sat out West,
//   Mon/Sat for the SWAC, Fri/Sun for the MAAC, the Ivy's Fri/Sat
// - single: the night of a week with one league game
// - pods: travel partners (Big Sky, SWAC, Southland, OVC, Conference USA,
//   Ivy, ASUN): two schools visit two others on one trip, the first of these
//   nights at one and the second at the other, then swap
// - field (0 = everyone), days (its nights, days from Selection Sunday)
//   and campus (rounds at the higher seed's floor) of its tournament.
export type ConfProfile = {
	games: number;
	bySize?: Record<number, number>;
	skips?: number;
	early?: number[][];
	start: number;
	end: number;
	weeks: [number, number, number][];
	single?: [number, number][];
	pods?: [number, number];
	field: number;
	days: number[];
	campus?: number;
};

const PROFILES: Record<string, ConfProfile> = {
	// 18 schools
	ACC: {
		games: 18,
		skips: 1,
		start: -1,
		end: -8,
		weeks: [
			[3, 6, 0.49],
			[2, 6, 0.43],
			[1, 6, 0.08],
		],
		single: [
			[6, 0.9],
			[2, 0.1],
		],
		field: 15,
		days: [-5, -4, -3, -2, -1],
	},
	// 18 schools
	B1G: {
		games: 20,
		early: [
			[5, 6, 9],
			[9, 12, 13, 16],
		],
		start: 2,
		end: -7,
		weeks: [
			[3, 6, 0.28],
			[2, 6, 0.24],
			[4, 0, 0.15],
			[3, 0, 0.12],
			[2, 0, 0.12],
			[2, 5, 0.09],
		],
		single: [
			[6, 0.41],
			[5, 0.29],
			[3, 0.1],
			[0, 0.09],
			[4, 0.06],
			[2, 0.05],
		],
		field: 0,
		days: [-5, -4, -3, -2, -1, 0],
	},
	// 16 schools
	B12: {
		games: 18,
		start: 2,
		end: -8,
		weeks: [
			[2, 6, 0.46],
			[3, 6, 0.34],
			[1, 6, 0.11],
			[2, 0, 0.05],
			[3, 0, 0.04],
		],
		single: [[6, 1.0]],
		field: 0,
		days: [-5, -4, -3, -2, -1],
	},
	// 16 schools
	SEC: {
		games: 18,
		start: 2,
		end: -8,
		weeks: [
			[2, 6, 0.52],
			[3, 6, 0.48],
		],
		single: [[6, 1.0]],
		field: 0,
		days: [-4, -3, -2, -1, 0],
	},
	// 11 schools
	BE: {
		games: 20,
		early: [
			[16, 19, 20],
			[22, 23, 24, 26],
		],
		start: -1,
		end: -8,
		weeks: [
			[3, 6, 0.49],
			[2, 6, 0.28],
			[2, 5, 0.12],
			[2, 0, 0.06],
			[3, 0, 0.05],
		],
		single: [
			[6, 0.41],
			[3, 0.36],
			[2, 0.13],
			[5, 0.1],
		],
		field: 0,
		days: [-4, -3, -2, -1],
	},
	// 13 schools
	AAC: {
		games: 18,
		start: -1,
		end: -7,
		weeks: [
			[3, 0, 0.4],
			[3, 6, 0.25],
			[4, 0, 0.21],
			[2, 6, 0.06],
			[2, 0, 0.05],
			[3, 5, 0.03],
		],
		single: [
			[0, 0.29],
			[6, 0.27],
			[3, 0.26],
			[4, 0.12],
			[5, 0.06],
		],
		field: 10,
		days: [-4, -3, -2, -1, 0],
	},
	// 14 schools
	A10: {
		games: 18,
		start: -1,
		end: -8,
		weeks: [
			[3, 6, 0.57],
			[2, 6, 0.2],
			[2, 5, 0.18],
			[3, 0, 0.05],
		],
		single: [
			[3, 0.46],
			[6, 0.33],
			[2, 0.12],
			[5, 0.08],
		],
		field: 0,
		days: [-4, -3, -2, -1, 0],
	},
	// 12 schools
	MWC: {
		games: 20,
		early: [[20, 23]],
		start: -2,
		end: -8,
		weeks: [
			[2, 6, 0.61],
			[3, 6, 0.25],
			[2, 5, 0.14],
		],
		single: [
			[6, 0.71],
			[2, 0.13],
			[3, 0.09],
			[5, 0.07],
		],
		field: 0,
		days: [-4, -3, -2, -1],
	},
	// 12 schools
	WCC: {
		games: 18,
		bySize: { 10: 16 },
		start: -4,
		end: -15,
		weeks: [
			[3, 6, 0.59],
			[4, 6, 0.37],
			[2, 6, 0.04],
		],
		single: [
			[6, 0.47],
			[0, 0.22],
			[4, 0.14],
			[3, 0.11],
			[2, 0.06],
		],
		field: 0,
		days: [-10, -9, -8, -7, -6, -5],
	},
	// 11 schools
	MVC: {
		games: 20,
		early: [
			[16, 19, 20, 21],
			[21, 24],
		],
		start: -3,
		end: -14,
		weeks: [
			[3, 6, 0.59],
			[2, 6, 0.14],
			[3, 0, 0.13],
			[2, 5, 0.1],
			[2, 0, 0.04],
		],
		single: [
			[0, 0.33],
			[3, 0.23],
			[6, 0.23],
			[2, 0.2],
		],
		field: 0,
		days: [-10, -9, -8, -7],
	},
	// 12 schools
	CUSA: {
		games: 20,
		start: -3,
		end: -8,
		weeks: [
			[4, 6, 0.67],
			[3, 6, 0.29],
			[5, 0, 0.04],
		],
		single: [
			[6, 0.74],
			[5, 0.16],
			[0, 0.11],
		],
		pods: [4, 6],
		field: 10,
		days: [-5, -4, -3, -2, -1],
	},
	// 14 schools
	SBC: {
		games: 18,
		skips: 1,
		early: [[20, 21, 23]],
		start: -1,
		end: -16,
		weeks: [
			[4, 6, 0.53],
			[3, 6, 0.34],
			[2, 5, 0.09],
			[3, 5, 0.05],
		],
		single: [
			[3, 0.63],
			[6, 0.25],
			[4, 0.12],
		],
		field: 0,
		days: [-12, -11, -10, -9, -8, -7, -6],
	},
	// 13 schools
	MAC: {
		games: 18,
		bySize: { 12: 22 },
		start: -2,
		end: -9,
		weeks: [
			[2, 6, 0.58],
			[2, 5, 0.35],
			[3, 6, 0.06],
		],
		single: [
			[2, 0.55],
			[6, 0.33],
			[5, 0.12],
		],
		field: 8,
		days: [-3, -2, -1],
	},
	// 11 schools
	BW: {
		games: 20,
		bySize: { 12: 22 },
		early: [[7], [9]],
		start: 0,
		end: -8,
		weeks: [[4, 6, 1.0]],
		single: [
			[6, 0.5],
			[4, 0.5],
		],
		field: 8,
		days: [-4, -3, -2, -1],
	},
	// 7 schools
	WAC: {
		games: 18,
		start: -3,
		end: -8,
		weeks: [
			[4, 6, 0.94],
			[3, 6, 0.06],
		],
		single: [
			[6, 0.5],
			[4, 0.42],
			[3, 0.08],
		],
		field: 0,
		days: [-4, -3, -2, -1],
	},
	// 10 schools
	BSKY: {
		games: 18,
		start: 0,
		end: -13,
		weeks: [
			[4, 6, 0.94],
			[1, 6, 0.06],
		],
		single: [
			[6, 0.58],
			[1, 0.42],
		],
		pods: [4, 6],
		field: 0,
		days: [-8, -7, -6, -5, -4],
	},
	// 9 schools
	SUM: {
		games: 16,
		start: 0,
		end: -15,
		weeks: [
			[4, 6, 0.63],
			[3, 6, 0.29],
			[4, 0, 0.05],
			[3, 0, 0.04],
		],
		single: [
			[6, 0.48],
			[3, 0.29],
			[4, 0.23],
		],
		field: 0,
		days: [-11, -10, -9, -8, -7],
	},
	// 11 schools
	HOR: {
		games: 20,
		early: [
			[6, 7],
			[9, 10],
			[14, 17, 20, 24],
		],
		start: -3,
		end: -15,
		weeks: [
			[3, 6, 0.36],
			[5, 0, 0.21],
			[4, 6, 0.2],
			[4, 0, 0.14],
			[3, 0, 0.09],
		],
		single: [
			[3, 0.26],
			[0, 0.25],
			[4, 0.21],
			[6, 0.17],
			[5, 0.11],
		],
		field: 0,
		days: [-13, -12, -11, -7, -6, -5],
		campus: 2,
	},
	// 12 schools
	ASUN: {
		games: 18,
		start: 0,
		end: -15,
		weeks: [
			[4, 6, 0.64],
			[3, 6, 0.28],
			[1, 3, 0.04],
			[2, 4, 0.04],
		],
		single: [
			[4, 0.5],
			[3, 0.5],
		],
		pods: [4, 6],
		field: 0,
		days: [-11, -9, -8, -7],
	},
	// 12 schools
	SLC: {
		games: 22,
		early: [
			[4, 6, 8, 9, 10, 11],
			[15, 16, 18, 19, 20],
		],
		start: -3,
		end: -13,
		weeks: [
			[1, 6, 0.91],
			[2, 6, 0.09],
		],
		single: [
			[1, 0.78],
			[6, 0.22],
		],
		pods: [6, 1],
		field: 8,
		days: [-7, -6, -5, -4],
	},
	// 12 schools
	SWAC: {
		games: 18,
		start: 2,
		end: -10,
		weeks: [
			[1, 6, 0.81],
			[4, 6, 0.08],
			[2, 4, 0.07],
			[2, 6, 0.04],
		],
		single: [
			[6, 0.83],
			[1, 0.09],
			[4, 0.08],
		],
		pods: [6, 1],
		field: 0,
		days: [-6, -5, -4, -3, -2, -1],
	},
	// 8 schools
	MEAC: {
		games: 14,
		start: 2,
		end: -10,
		weeks: [
			[1, 6, 0.68],
			[1, 4, 0.26],
			[3, 6, 0.06],
		],
		single: [
			[6, 0.87],
			[1, 0.13],
		],
		field: 0,
		days: [-4, -3, -2, -1],
	},
	// 13 schools
	CAA: {
		games: 18,
		start: -3,
		end: -12,
		weeks: [
			[4, 6, 0.92],
			[4, 0, 0.04],
			[1, 6, 0.04],
		],
		single: [
			[4, 0.6],
			[2, 0.22],
			[6, 0.18],
		],
		field: 0,
		days: [-9, -8, -7, -6, -5],
	},
	// 10 schools
	PAT: {
		games: 18,
		start: -1,
		end: -15,
		weeks: [
			[3, 6, 0.77],
			[1, 6, 0.1],
			[3, 0, 0.09],
			[4, 0, 0.04],
		],
		field: 0,
		days: [-12, -10, -7, -4],
		campus: 4,
	},
	// 8 schools
	IVY: {
		games: 14,
		start: 4,
		end: -8,
		weeks: [
			[5, 6, 0.66],
			[1, 6, 0.34],
		],
		single: [
			[6, 0.81],
			[5, 0.19],
		],
		pods: [5, 6],
		field: 4,
		days: [-1, 0],
	},
	// 13 schools
	MAAC: {
		games: 20,
		early: [
			[6, 7, 8],
			[8, 10],
		],
		start: -3,
		end: -14,
		weeks: [
			[5, 0, 0.68],
			[4, 6, 0.26],
			[3, 6, 0.06],
		],
		single: [
			[0, 0.32],
			[5, 0.32],
			[6, 0.18],
			[3, 0.13],
			[4, 0.05],
		],
		field: 10,
		days: [-10, -9, -8, -7, -5],
	},
	// 10 schools
	NEC: {
		games: 18,
		start: 1,
		end: -15,
		weeks: [
			[4, 6, 0.71],
			[5, 0, 0.2],
			[1, 5, 0.09],
		],
		single: [
			[6, 0.92],
			[4, 0.08],
		],
		field: 8,
		days: [-11, -8, -5],
		campus: 3,
	},
	// 11 schools
	OVC: {
		games: 20,
		early: [
			[9, 19, 21],
			[21, 23, 25],
		],
		start: 0,
		end: -15,
		weeks: [
			[4, 6, 0.82],
			[2, 4, 0.09],
			[2, 6, 0.08],
		],
		single: [
			[4, 0.5],
			[2, 0.25],
			[6, 0.25],
		],
		pods: [4, 6],
		field: 8,
		days: [-11, -10, -9, -8],
	},
	// 10 schools
	SOCON: {
		games: 18,
		start: -1,
		end: -15,
		weeks: [
			[3, 6, 0.69],
			[4, 6, 0.22],
			[4, 0, 0.05],
			[3, 0, 0.03],
		],
		single: [[3, 1.0]],
		field: 0,
		days: [-9, -8, -7, -6],
	},
	// 9 schools
	BSO: {
		games: 16,
		start: -1,
		end: -15,
		weeks: [
			[3, 6, 0.58],
			[4, 6, 0.37],
			[3, 5, 0.05],
		],
		single: [
			[6, 0.44],
			[3, 0.33],
			[4, 0.23],
		],
		field: 0,
		days: [-11, -9, -8, -7],
	},
	// 9 schools
	AE: {
		games: 16,
		start: 2,
		end: -12,
		weeks: [[4, 6, 1.0]],
		single: [
			[6, 0.43],
			[4, 0.34],
			[2, 0.23],
		],
		field: 8,
		days: [-8, -5, -1],
		campus: 3,
	},
	// 9 schools, from 2026-27 (a School Info file's conference, by its key
	// there): its first season's schedule.
	PAC12: {
		games: 16,
		start: 5,
		end: -8,
		weeks: [
			[3, 6, 0.55],
			[4, 6, 0.31],
			[3, 0, 0.09],
			[4, 0, 0.05],
		],
		single: [
			[6, 0.41],
			[3, 0.27],
			[4, 0.23],
			[0, 0.09],
		],
		field: 0,
		days: [-5, -4, -3, -2, -1],
	},
};

const BUILT_IN_CONF_ABBREVS = COLLEGE_CONFERENCES.map((conf) => conf.key);
// A built-in conference's real-world key (ACC, SEC...) by its cid.
export const builtInConfKey = (cid: number): string | undefined =>
	BUILT_IN_CONF_ABBREVS[cid];

// League games per school in a conference this size. Realignment grows and
// shrinks conferences, and a real league's games go by its size, not by what
// it played before. In every Division I conference from 2023-24 to 2026-27:
// - up to 11 schools play everybody home and home (three leagues ever fewer,
//   none more: a third regular season meeting is only for a league so small
//   that home and home isn't 14 games, the seven-school WAC of 2025-26)
// - 12 or more play 18 to 22, some opponents once
const MIN_LEAGUE_GAMES = 14;
const BIG_LEAGUE = 12;
export const leagueGames = (
	profile: Pick<ConfProfile, "games" | "bySize">,
	numTeams: number,
) => {
	const others = Math.max(0, numTeams - 1);
	if (2 * others < MIN_LEAGUE_GAMES) {
		return 3 * others;
	}
	const own =
		profile.bySize?.[numTeams] ??
		(numTeams < BIG_LEAGUE ? 2 * others : Math.max(18, profile.games));
	return Math.max(others, Math.min(own, 2 * others));
};

// A conference's profile: its built-in one (by cid, whatever it's been
// renamed to) or a School Info file conference's own (by its key there),
// else one by its tier and size, with the league games its size calls for,
// and travel partners only for an even number of schools playing everyone
// twice or fewer.
export const confProfile = (
	conf: Pick<CollegeConf, "cid" | "tier" | "key"> | undefined,
	numTeams: number,
): ConfProfile => {
	const key = conf ? (BUILT_IN_CONF_ABBREVS[conf.cid] ?? conf.key) : undefined;
	const tier = conf?.tier ?? 3;
	const base: ConfProfile =
		(key !== undefined ? PROFILES[key] : undefined) ??
		(tier <= 2 ? PROFILES.A10! : tier === 3 ? PROFILES.SUM! : PROFILES.NEC!);
	const games = leagueGames(base, numTeams);
	const out: ConfProfile = { ...base, games };
	if (out.skips && (numTeams % 2 === 1 || games < numTeams)) {
		// (Only where there are games left over for rematches; an odd league
		// has a school sitting out every round as it is.)
		delete out.skips;
	}
	if (
		out.pods &&
		(numTeams < 6 ||
			(numTeams % 2 === 1 && games !== 2 * (numTeams - 1)) ||
			games > 2 * (numTeams - 1))
	) {
		delete out.pods;
	}
	return out;
};

// Rounds of a conference tournament of n teams: up to 8 a normal bracket
// (byes for the top seeds), bigger ones a ladder where each four seeds
// down start a round earlier (top 4 straight to the quarterfinals, 5-8 a
// round before, ...), as the real ones go.
export const confTourneyRounds = (n: number) =>
	n <= 1 ? 0 : n <= 8 ? Math.ceil(Math.log2(n)) : 3 + Math.ceil((n - 8) / 4);

// The nights of a conference tournament with this many rounds, each round's
// [first half of the bracket, second half]: when it has more nights than
// rounds, its early rounds are split over two nights in a row (the SWAC's
// first round Monday and Tuesday, its quarterfinals Wednesday and Thursday);
// with fewer, the later rounds on its last nights and the earlier ones
// spread before them.
export const confTourneyDays = (
	calendar: CollegeCalendar,
	profile: Pick<ConfProfile, "days">,
	numRounds: number,
): [number, number][] => {
	const ss = calendar.selectionSunday;
	const days = profile.days;
	if (numRounds <= 0 || days.length === 0) {
		return [];
	}
	let groups = days.map((d) => [ss + d]);
	while (groups.length > numRounds) {
		const pairable = (j: number, nextNight: boolean) =>
			groups[j]!.length === 1 &&
			groups[j + 1]!.length === 1 &&
			(!nextNight || groups[j + 1]![0]! - groups[j]![0]! === 1);
		let i = groups.findIndex(
			(_, j) => j < groups.length - 1 && pairable(j, true),
		);
		if (i < 0) {
			i = groups.findIndex(
				(_, j) => j < groups.length - 1 && pairable(j, false),
			);
		}
		if (i < 0) {
			groups = groups.slice(groups.length - numRounds);
			break;
		}
		groups.splice(i, 2, [groups[i]![0]!, groups[i + 1]![0]!]);
	}
	if (groups.length === numRounds) {
		return groups.map((g) => [g[0]!, g.at(-1)!]);
	}
	const first = days[0]!;
	const last = days.at(-1)!;
	if (numRounds === 1) {
		return [[ss + last, ss + last]];
	}
	const out: number[] = [];
	for (let i = 0; i < numRounds; i++) {
		const back = numRounds - 1 - i;
		out.push(
			ss +
				Math.min(
					last - back,
					Math.round(first + ((last - first) * i) / (numRounds - 1)),
				),
		);
	}
	for (let i = 1; i < out.length; i++) {
		out[i] = Math.max(out[i]!, out[i - 1]! + 1);
	}
	return out.map((d) => [d, d]);
};
