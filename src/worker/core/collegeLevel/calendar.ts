import {
	addDays,
	daysBetween,
	makeDate,
	nthWeekday,
	weekdayOf,
} from "../../../common/calendarDates.ts";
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
//   semifinals the Thursday and final the Sunday of Final Four week
// Days count from about the pro opening night, October 21 (collegeDayDate,
// common/college.ts): day 1 is Oct 21.
// Each conference's own rhythm (conference games, when league play starts,
// its game nights, its tournament's field, dates and sites) is its profile
// below, from the real 2025-26 leagues the built-in ones stand for.

const MONDAY = 1;
const THURSDAY = 4;

export const collegeDayOf = (season: number, date: string) =>
	daysBetween(makeDate(season - 1, 10, 21), date) + 1;
const dateOf = (season: number, day: number) =>
	addDays(makeDate(season - 1, 10, 21), day - 1);
// 0 Sunday ... 6 Saturday.
export const collegeWeekday = (season: number, day: number) =>
	weekdayOf(dateOf(season, day));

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
			[titleGame - 4, titleGame - 4],
			[titleGame - 1, titleGame - 1],
		],
	};
	cache.set(season, calendar);
	return calendar;
};

// CONFERENCE PROFILES

// A conference's two game nights a week: [midweek nights, weekend nights],
// each night with its share. Every pattern leaves a night off between games
// except the Ivy's Friday/Saturday weekends, as the real one does.
type Nights = [number, number][];
export type ConfPattern =
	| "tueSat"
	| "wedSat"
	| "thuSat"
	| "monSat"
	| "friSun"
	| "ivy";
export const PATTERNS: Record<ConfPattern, [Nights, Nights]> = {
	// Tue/Wed (a few Thu) and Sat (some Sun): the power leagues' TV nights.
	tueSat: [
		[
			[2, 0.45],
			[3, 0.4],
			[4, 0.15],
		],
		[
			[6, 0.75],
			[0, 0.25],
		],
	],
	wedSat: [
		[
			[3, 0.65],
			[2, 0.2],
			[4, 0.15],
		],
		[
			[6, 0.85],
			[0, 0.15],
		],
	],
	thuSat: [
		[
			[4, 0.85],
			[3, 0.15],
		],
		[
			[6, 0.9],
			[0, 0.1],
		],
	],
	monSat: [
		[
			[1, 0.85],
			[2, 0.15],
		],
		[[6, 1]],
	],
	friSun: [
		[
			[5, 0.8],
			[4, 0.2],
		],
		[
			[0, 0.7],
			[6, 0.3],
		],
	],
	ivy: [[[5, 1]], [[6, 1]]],
};

// When league play starts: two (or one) games the first week of December
// and the rest from the end of December (Big Ten style), mid-December (Big
// East), the last days of December, or the first days of January.
export type ConfStart = "earlyDec" | "midDec" | "lateDec" | "newYear";

export type ConfProfile = {
	// Conference games each school plays (never more than a double round
	// robin).
	games: number;
	start: ConfStart;
	// League games in early December (start "earlyDec").
	earlyGames?: number;
	pattern: ConfPattern;
	// The tournament: how many teams (0 = all), its round nights as days
	// from Selection Sunday (first round first; if the bracket has a
	// different number of rounds they're spread from the first to the
	// last), and how many rounds the higher seed hosts.
	field: number;
	days: number[];
	campusRounds?: number;
};

// The real 2025-26 leagues, by the built-in conference each stands for.
const PROFILES: Record<string, ConfProfile> = {
	ACC: {
		games: 20,
		start: "earlyDec",
		earlyGames: 1,
		pattern: "tueSat",
		field: 15,
		days: [-5, -4, -3, -2, -1],
	},
	B1G: {
		games: 20,
		start: "earlyDec",
		earlyGames: 2,
		pattern: "tueSat",
		field: 15,
		days: [-4, -3, -2, -1, 0],
	},
	B12: {
		games: 18,
		start: "newYear",
		pattern: "tueSat",
		field: 0,
		days: [-5, -4, -3, -2, -1],
	},
	SEC: {
		games: 18,
		start: "newYear",
		pattern: "tueSat",
		field: 0,
		days: [-4, -3, -2, -1, 0],
	},
	BE: {
		games: 20,
		start: "midDec",
		pattern: "wedSat",
		field: 0,
		days: [-4, -3, -2, -1],
	},
	AAC: {
		games: 18,
		start: "lateDec",
		pattern: "wedSat",
		field: 0,
		days: [-4, -3, -2, -1, 0],
	},
	A10: {
		games: 18,
		start: "lateDec",
		pattern: "wedSat",
		field: 0,
		days: [-4, -3, -2, -1, 0],
	},
	MWC: {
		games: 20,
		start: "lateDec",
		pattern: "tueSat",
		field: 0,
		days: [-4, -3, -2, -1],
	},
	WCC: {
		games: 18,
		start: "lateDec",
		pattern: "thuSat",
		field: 0,
		days: [-10, -9, -8, -6, -5],
	},
	MVC: {
		games: 20,
		start: "earlyDec",
		earlyGames: 2,
		pattern: "wedSat",
		field: 0,
		days: [-10, -9, -8, -7],
	},
	CUSA: {
		games: 18,
		start: "lateDec",
		pattern: "thuSat",
		field: 0,
		days: [-5, -4, -2, -1],
	},
	SBC: {
		games: 18,
		start: "lateDec",
		pattern: "thuSat",
		field: 0,
		days: [-12, -11, -9, -7, -6],
	},
	MAC: {
		games: 18,
		start: "newYear",
		pattern: "tueSat",
		field: 8,
		days: [-3, -2, -1],
	},
	BW: {
		games: 20,
		start: "newYear",
		pattern: "thuSat",
		field: 8,
		days: [-3, -2, -1],
	},
	WAC: {
		games: 12,
		start: "newYear",
		pattern: "thuSat",
		field: 0,
		days: [-4, -2, -1],
	},
	BSKY: {
		games: 18,
		start: "lateDec",
		pattern: "thuSat",
		field: 0,
		days: [-8, -7, -5, -4],
	},
	SUM: {
		games: 16,
		start: "lateDec",
		pattern: "thuSat",
		field: 8,
		days: [-11, -8, -7],
	},
	HOR: {
		games: 20,
		start: "earlyDec",
		earlyGames: 2,
		pattern: "thuSat",
		field: 0,
		days: [-11, -9, -6, -5],
		campusRounds: 2,
	},
	ASUN: {
		games: 18,
		start: "newYear",
		pattern: "thuSat",
		field: 0,
		days: [-11, -9, -8, -7],
	},
	SLC: {
		games: 20,
		start: "earlyDec",
		earlyGames: 2,
		pattern: "monSat",
		field: 8,
		days: [-7, -5, -4],
	},
	SWAC: {
		games: 18,
		start: "newYear",
		pattern: "monSat",
		field: 8,
		days: [-4, -2, -1],
	},
	MEAC: {
		games: 14,
		start: "newYear",
		pattern: "monSat",
		field: 0,
		days: [-3, -2, -1],
	},
	CAA: {
		games: 18,
		start: "newYear",
		pattern: "thuSat",
		field: 0,
		days: [-9, -8, -7, -6, -5],
	},
	PAT: {
		games: 18,
		start: "newYear",
		pattern: "wedSat",
		field: 0,
		days: [-12, -10, -7, -4],
		campusRounds: 4,
	},
	IVY: { games: 14, start: "newYear", pattern: "ivy", field: 4, days: [-1, 0] },
	MAAC: {
		games: 20,
		start: "earlyDec",
		earlyGames: 2,
		pattern: "friSun",
		field: 10,
		days: [-5, -4, -2, -1],
	},
	NEC: {
		games: 16,
		start: "lateDec",
		pattern: "thuSat",
		field: 8,
		days: [-11, -8, -5],
		campusRounds: 3,
	},
	OVC: {
		games: 20,
		start: "midDec",
		pattern: "thuSat",
		field: 8,
		days: [-11, -9, -8],
	},
	SOCON: {
		games: 18,
		start: "lateDec",
		pattern: "wedSat",
		field: 0,
		days: [-9, -8, -7, -6],
	},
	BSO: {
		games: 16,
		start: "newYear",
		pattern: "wedSat",
		field: 0,
		days: [-11, -10, -8, -7],
	},
	AE: {
		games: 16,
		start: "newYear",
		pattern: "thuSat",
		field: 8,
		days: [-8, -5, -1],
		campusRounds: 3,
	},
};

const BUILT_IN_CONF_ABBREVS = COLLEGE_CONFERENCES.map((conf) => conf.abbrev);

// A conference's profile: its built-in one (by cid, whatever it's been
// renamed to), else one by its tier and size. Conference games are kept to
// what its size allows (realignment grows and shrinks conferences), and
// never fewer than a round robin.
export const confProfile = (
	conf: Pick<CollegeConf, "cid" | "tier"> | undefined,
	numTeams: number,
): ConfProfile => {
	const key = conf ? BUILT_IN_CONF_ABBREVS[conf.cid] : undefined;
	const tier = conf?.tier ?? 3;
	const base: ConfProfile = (key !== undefined ? PROFILES[key] : undefined) ?? {
		games: numTeams >= 17 ? 20 : numTeams >= 12 ? 18 : 2 * (numTeams - 1),
		start: tier <= 2 ? "lateDec" : "newYear",
		pattern: tier <= 2 ? "tueSat" : "thuSat",
		field: 0,
		days: tier <= 2 ? [-4, -3, -2, -1, 0] : [-11, -10, -9, -8, -7],
	};
	// (At least everyone once: a conference grown by realignment plays a
	// full round robin.)
	return {
		...base,
		games: Math.max(numTeams - 1, Math.min(base.games, 2 * (numTeams - 1)), 0),
	};
};

// Rounds of a conference tournament of n teams: up to 8 a normal bracket
// (byes for the top seeds), bigger ones a ladder where each four seeds
// down start a round earlier (top 4 straight to the quarterfinals, 5-8 a
// round before, ...), as the real ones go.
export const confTourneyRounds = (n: number) =>
	n <= 1 ? 0 : n <= 8 ? Math.ceil(Math.log2(n)) : 3 + Math.ceil((n - 8) / 4);

// The nights of a conference tournament with this many rounds.
export const confTourneyDays = (
	calendar: CollegeCalendar,
	profile: ConfProfile,
	numRounds: number,
) => {
	const ss = calendar.selectionSunday;
	const days = profile.days;
	if (numRounds <= 0) {
		return [];
	}
	if (days.length === numRounds) {
		return days.map((d) => ss + d);
	}
	const first = days[0]!;
	const last = days.at(-1)!;
	if (numRounds === 1) {
		return [ss + last];
	}
	// Later rounds on the last nights, earlier ones spread before them.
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
	return out;
};
