import { shuffle } from "../../../common/random.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import type { CollegeShowcase } from "../../../common/collegeTourneyNames.ts";
import { collegeDayDate, schoolTid } from "../../../common/college.ts";
import type {
	CollegeConf,
	CollegeRivalry,
	CollegeRivalryWhen,
	CollegeScheduleRow,
	School,
} from "../../../common/collegeTypes.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { schoolLocation } from "../../../common/collegeTowns.ts";
import {
	cityLocation,
	findCity,
	type TeamLocation,
} from "../../../common/teamLocation.ts";
import { g } from "../../util/index.ts";
import type { CollegeDatedSchedule } from "../season/newCalendarSchedule.ts";
import {
	collegeCalendar,
	collegeWeekday,
	confProfile,
	type CollegeCalendar,
} from "./calendar.ts";
import {
	confLastRegularDay,
	confMainStart,
	confRounds,
	leagueSlots,
	pairKey,
	podRounds,
	podSlots,
	weekShares,
	type Pair,
	type Slot,
} from "./leaguePlay.ts";
import { collegeRivalries } from "./rivalries.ts";

export { confLastRegularDay, confRounds } from "./leaguePlay.ts";

// The college season on the pro calendar. Days count from the pro regular
// season's opening night (day 1, October 21), so a college day is a
// calendar date; the season's real dates (opening night, Feast Week,
// Selection Sunday...) are worked out for each season by calendar.ts. The
// pro regular season is about 174 calendar days long and the college one
// is spread over it by how far the pro season has gone (season.ts).
export const PRO_SEASON_CALENDAR_DAYS = 174;
// About the end of the regular season (recruiting weeks; a season's own is
// collegeCalendar(season).lastRegularDay).
export const REGULAR_SEASON_LAST_DAY = 139;

// Every school's regular season: 31 games (28 plus a 3-game early-season
// event, the real D1 limit), conference games by its conference's profile
// (calendar.ts), the rest non-conference.
export const NUM_GAMES = 31;

const weightedPick = <T>(items: [T, number][]): T | undefined => {
	let total = 0;
	for (const [, w] of items) {
		total += w;
	}
	if (total <= 0) {
		return items[0]?.[0];
	}
	let r = Math.random() * total;
	for (const [item, w] of items) {
		r -= w;
		if (r <= 0) {
			return item;
		}
	}
	return items.at(-1)![0];
};

// Who plays which night: a school's nights with a game.
class Nights {
	private days = new Map<number, Set<number>>();
	of(sid: number) {
		let set = this.days.get(sid);
		if (!set) {
			set = new Set();
			this.days.set(sid, set);
		}
		return set;
	}
	add(sid: number, day: number) {
		this.of(sid).add(day);
	}
	remove(sid: number, day: number) {
		this.of(sid).delete(day);
	}
	// Free to play this night: no game that night, nor (unless back-to-backs
	// are allowed) the night before or after.
	free(sid: number, day: number, backToBack = false) {
		const set = this.of(sid);
		return (
			!set.has(day) && (backToBack || (!set.has(day - 1) && !set.has(day + 1)))
		);
	}
	// Nights to the nearest game (99 if none).
	gap(sid: number, day: number) {
		let best = 99;
		for (const d of this.of(sid)) {
			best = Math.min(best, Math.abs(d - day));
		}
		return best;
	}
}

// WHERE SCHOOLS ARE: the campus town if it's on the map, else the middle of
// its state (non-conference opponents are mostly near ones, as real
// schedules go).
const STATE_CENTER: Record<string, [number, number]> = {
	AL: [32.8, -86.8],
	AK: [61.4, -152.3],
	AZ: [33.7, -111.4],
	AR: [35.0, -92.4],
	CA: [36.1, -119.7],
	CO: [39.1, -105.3],
	CT: [41.6, -72.8],
	DE: [39.3, -75.5],
	DC: [38.9, -77.0],
	FL: [27.8, -81.7],
	GA: [33.0, -83.6],
	HI: [21.1, -157.5],
	ID: [44.2, -114.5],
	IL: [40.3, -89.0],
	IN: [39.8, -86.3],
	IA: [42.0, -93.2],
	KS: [38.5, -96.7],
	KY: [37.7, -84.7],
	LA: [31.2, -91.9],
	ME: [44.7, -69.4],
	MD: [39.1, -76.8],
	MA: [42.2, -71.5],
	MI: [43.3, -84.5],
	MN: [45.7, -93.9],
	MS: [32.7, -89.7],
	MO: [38.5, -92.3],
	MT: [46.9, -110.5],
	NE: [41.1, -98.3],
	NV: [38.3, -117.1],
	NH: [43.5, -71.6],
	NJ: [40.3, -74.5],
	NM: [34.8, -106.2],
	NY: [42.2, -74.9],
	NC: [35.6, -79.8],
	ND: [47.5, -99.8],
	OH: [40.4, -82.8],
	OK: [35.6, -96.9],
	OR: [44.6, -122.1],
	PA: [40.6, -77.2],
	RI: [41.7, -71.5],
	SC: [33.9, -80.9],
	SD: [44.3, -99.4],
	TN: [35.7, -86.7],
	TX: [31.1, -97.6],
	UT: [40.2, -111.9],
	VT: [44.0, -72.7],
	VA: [37.8, -78.2],
	WA: [47.4, -121.5],
	WV: [38.5, -81.0],
	WI: [44.3, -89.6],
	WY: [42.8, -107.3],
	PR: [18.2, -66.5],
};
type Place = [number, number];
const placeOf = (school: {
	sid: number;
	location?: TeamLocation;
	region?: string;
	state?: string;
}): Place => {
	const own = schoolLocation(school);
	if (own) {
		return [own.latitude, own.longitude];
	}
	const city = findCity(school.region);
	const loc = city ? cityLocation(city) : undefined;
	if (loc) {
		return [loc.latitude, loc.longitude];
	}
	return STATE_CENTER[school.state ?? ""] ?? [39, -95];
};
const miles = ([la1, lo1]: Place, [la2, lo2]: Place) => {
	const p = Math.PI / 180;
	const x = (lo2 - lo1) * p * Math.cos(((la1 + la2) * p) / 2);
	return 3959 * Math.hypot(x, (la2 - la1) * p);
};

// LEVELS: P power (tier 1), H high-major (2), M mid-major (3), L low-major
// (4). From every non-conference game of 2024-25 and 2025-26:
// - AFFINITY: how often two schools of these levels meet (per pair of
//   schools); real low- and mid-majors also play two or so games against
//   non-Division I schools, which this level has none of, so they fill
//   those dates with each other
// - REACH: how far they go for it (miles; a power school buys games from
//   further away, two low-majors take the bus, half under 150 miles)
// - who hosts: the better level almost always (a power school hosts all but
//   a handful of its games against mid- and low-majors, the buy games), at
//   a neutral floor sometimes (powers among themselves: showcases)
type Level = "P" | "H" | "M" | "L";
const LEVELS: Level[] = ["P", "H", "M", "L"];
const levelOf = (tier: number | undefined): Level =>
	LEVELS[Math.min(3, Math.max(0, (tier ?? 3) - 1))]!;
const levelKey = (a: Level, b: Level) =>
	LEVELS.indexOf(a) <= LEVELS.indexOf(b) ? `${a}${b}` : `${b}${a}`;
const AFFINITY: Record<string, number> = {
	PP: 55,
	PH: 24,
	PM: 22,
	PL: 34,
	HH: 27,
	HM: 28,
	HL: 23,
	MM: 22,
	ML: 20,
	LL: 29,
};
const REACH: Record<string, number> = {
	PP: 800,
	PH: 400,
	PM: 480,
	PL: 450,
	HH: 2000,
	HM: 400,
	HL: 450,
	MM: 260,
	ML: 170,
	LL: 140,
};
const NEUTRAL: Record<string, number> = {
	PP: 0.37,
	PH: 0.16,
	PM: 0.02,
	PL: 0,
	HH: 0.12,
	HM: 0.04,
	HL: 0.02,
	MM: 0.04,
	ML: 0.03,
	LL: 0.06,
};
// The better level's home share of games not on a neutral floor.
const BETTER_HOSTS: Record<string, number> = {
	PH: 0.75,
	PM: 0.99,
	PL: 1,
	HM: 0.78,
	HL: 0.92,
	ML: 0.62,
};

// Big programs host smaller ones of their own level too: the chance the one
// with more prestige is at home, by how far apart they are.
export const bigHostChance = (prestigeA: number, prestigeB: number) =>
	0.5 + 0.42 * Math.tanh((prestigeA - prestigeB) / 25);

// NON-CONFERENCE NIGHTS

// How busy a night is in real Division I before league play (2025-26:
// Mondays to Wednesdays and Saturdays busiest, Thursdays quietest,
// Thanksgiving Day itself about 20 games, the exam lull, holiday week).
const WEEKDAY_SHARE = [0.7, 1, 0.95, 0.85, 0.45, 0.8, 1.3];
// From the Monday after Feast Week on, December's own week (2024-25 and
// 2025-26 alike): Saturday the big night (about 95 games), Tuesday and
// Wednesday about half that, Monday, Thursday and Friday nearly empty.
// The exams thin out the weeknights by a third, not the Saturdays.
const DECEMBER_SHARE = [0.65, 0.35, 0.8, 0.85, 0.35, 0.4, 1.4];
const nightWeight = (cal: CollegeCalendar, day: number) => {
	const weekday = collegeWeekday(cal.season, day);
	const christmas = Math.min(...cal.noGames) + 1;
	if (day === cal.thanksgiving) {
		return 0.25 * WEEKDAY_SHARE[weekday]!;
	}
	if (day < cal.opener + 7) {
		return 1.3 * WEEKDAY_SHARE[weekday]!;
	}
	if (day <= cal.feastWeek[1]) {
		return (day >= cal.feastWeek[0] ? 0.8 : 1) * WEEKDAY_SHARE[weekday]!;
	}
	let w = DECEMBER_SHARE[weekday]!;
	if (
		day >= cal.examsFrom &&
		day <= cal.examsTo &&
		weekday !== 0 &&
		weekday !== 6
	) {
		w *= 0.65;
	} else if (day === christmas - 2) {
		// The night before the break: teams head home (about 10 games).
		w = 0.2;
	} else if (day > christmas - 2 && day < christmas + 7) {
		// After it, a dead night, two busy ones, then New Year's Eve and
		// leagues starting up.
		const after = day - christmas;
		w = after <= 2 ? 0.1 : after <= 4 ? 0.5 : 0.2;
	} else if (day >= christmas + 7) {
		w = 0.1;
	} else if (day > cal.examsTo) {
		// The weekend and Monday before Christmas: a busy stretch.
		w = Math.max(w, 0.9);
	}
	return w;
};
// A night in the middle of a long stretch without a game is wanted most,
// so nobody sits for weeks (real schools play every 3 or 4 nights through
// November and December).
const spacing = (gap: number) =>
	gap >= 4 ? Math.min(gap, 9) / 4 : gap === 3 ? 0.6 : gap === 2 ? 0.25 : 0;

// NO LONG STRETCHES WITHOUT A GAME. Real schools play every 3 or 4 nights
// from opening night on: in 2025-26 no D1 team went more than 10 days
// without a game before the exam lull (98% of them; the longest 15), and
// only the exams and Christmas make longer ones. Placed one pair at a time,
// some schools came out with 3 or 4 November games and two- or three-week
// holes, so afterwards each school's longest stretch is filled by moving
// one of its ordinary non-conference games (and its opponent's) into it,
// as long as that helps both, until nothing more does.
// A stretch counts from the night before opening night to the school's
// first league game; its allowance grows by most of the exam and Christmas
// nights it spans.
export const STRETCH_ALLOWED = 7;
const stretchAllowed = (cal: CollegeCalendar, from: number, to: number) => {
	// (Real teams keep playing through the exams, a game or two less, and
	// stop for Christmas.)
	let quiet = 0;
	for (let day = from + 1; day < to; day++) {
		if (cal.noGames.has(day)) {
			// (Real power schools: Dec 22 or 23, then nothing till league
			// play starts around New Year's.)
			quiet += 1.5;
		} else if (day >= cal.examsFrom && day <= cal.examsTo) {
			quiet += 0.25;
		}
	}
	return STRETCH_ALLOWED + quiet;
};
const stretchCost = (cal: CollegeCalendar, from: number, to: number) => {
	const over = Math.max(0, to - from - stretchAllowed(cal, from, to));
	// (Two nights apart is legal but crowded.)
	return over * over + (to - from === 2 ? 0.5 : 0);
};
const fillGaps = ({
	cal,
	games,
	nights,
	windowEnd,
	sids,
}: {
	cal: CollegeCalendar;
	games: { home: number; away: number; day: number; movable?: boolean }[];
	nights: Nights;
	windowEnd: (sid: number) => number;
	sids: number[];
}) => {
	const movableOf = new Map<number, number[]>();
	for (const [i, game] of games.entries()) {
		if (game.movable) {
			for (const sid of [game.home, game.away]) {
				const list = movableOf.get(sid) ?? [];
				list.push(i);
				movableOf.set(sid, list);
			}
		}
	}
	// A school's nights up to its first league game (its window's end plus
	// what follows it), with opening night's eve in front.
	const daysOf = (sid: number, moved?: [number, number]) => {
		const end = windowEnd(sid);
		const days = [...nights.of(sid)]
			.filter((day) => day !== moved?.[0])
			.concat(moved ? [moved[1]] : [])
			.sort((a, b) => a - b);
		const out = [cal.opener - 1];
		for (const day of days) {
			if (day >= cal.opener) {
				out.push(day);
				if (day > end) {
					break;
				}
			}
		}
		return out;
	};
	const costOf = (days: number[]) => {
		let cost = 0;
		for (let i = 1; i < days.length; i++) {
			cost += stretchCost(cal, days[i - 1]!, days[i]!);
		}
		return cost;
	};
	const worstStretch = (days: number[]) => {
		let worst: [number, number] | undefined;
		let worstCost = 0;
		for (let i = 1; i < days.length; i++) {
			const cost = stretchCost(cal, days[i - 1]!, days[i]!);
			if (cost >= 1 && cost > worstCost) {
				worstCost = cost;
				worst = [days[i - 1]!, days[i]!];
			}
		}
		return worst;
	};

	for (let pass = 0; pass < 30; pass++) {
		let moves = 0;
		for (const sid of sids) {
			const days = daysOf(sid);
			const stretch = worstStretch(days);
			if (!stretch) {
				continue;
			}
			const [from, to] = stretch;
			const before = costOf(days);
			let best: { i: number; day: number; gain: number } | undefined;
			for (const i of movableOf.get(sid) ?? []) {
				const game = games[i]!;
				if (game.day > from && game.day < to) {
					continue;
				}
				const other = game.home === sid ? game.away : game.home;
				const otherDays = daysOf(other);
				const otherBefore = costOf(otherDays);
				const last = Math.min(windowEnd(sid), windowEnd(other), to - 2);
				for (let day = Math.max(from + 2, cal.opener); day <= last; day++) {
					if (
						cal.noGames.has(day) ||
						!nights.free(sid, day) ||
						!nights.free(other, day)
					) {
						continue;
					}
					const gain =
						before -
						costOf(daysOf(sid, [game.day, day])) +
						otherBefore -
						costOf(daysOf(other, [game.day, day])) +
						// (Of equal moves, the busier real night.)
						0.1 * nightWeight(cal, day);
					if (gain > 0.5 && (!best || gain > best.gain)) {
						best = { i, day, gain };
					}
				}
			}
			if (best) {
				const game = games[best.i]!;
				nights.remove(game.home, game.day);
				nights.remove(game.away, game.day);
				game.day = best.day;
				nights.add(game.home, game.day);
				nights.add(game.away, game.day);
				moves += 1;
			}
		}
		if (moves === 0) {
			break;
		}
	}
};

// A rivalry's usual nights.
const rivalryWindow = (
	cal: CollegeCalendar,
	when: CollegeRivalryWhen,
): [number, number] =>
	when === "nov"
		? [cal.opener + 7, cal.feastWeek[0] - 1]
		: when === "holiday"
			? [cal.examsTo + 1, cal.newYear - 3]
			: [cal.feastWeek[1] + 1, cal.examsTo];

// CONFERENCE CHALLENGES (2025-26's, by the built-in conferences they stand
// for): one league's schools against the other's, a game each on the same
// nights. Nights as days from Thanksgiving, the opener (0 = opening night)
// or Selection Sunday.
type Challenge = {
	confs: [string, string];
	rounds: { from: "tg" | "opener" | "ss"; nights: number[] }[];
	// Best against best (TV), else nearest against nearest.
	byRank?: boolean;
};
const CHALLENGES: Challenge[] = [
	// ACC/SEC Challenge: the Tuesday and Wednesday after Thanksgiving.
	{
		confs: ["ACC", "SEC"],
		rounds: [{ from: "tg", nights: [5, 6] }],
		byRank: true,
	},
	// MAC-Sun Belt: opening night, and a Saturday in February in the middle
	// of league play.
	{
		confs: ["MAC", "SBC"],
		rounds: [
			{ from: "opener", nights: [0] },
			{ from: "ss", nights: [-36] },
		],
	},
	// ASUN-SoCon: two November weekends.
	{
		confs: ["ASUN", "SOCON"],
		rounds: [
			{ from: "opener", nights: [12, 11, 13] },
			{ from: "opener", nights: [19, 18, 20] },
		],
	},
	// Big Sky-Summit: the Wednesday and Saturday a week after Thanksgiving.
	{
		confs: ["BSKY", "SUM"],
		rounds: [
			{ from: "tg", nights: [6] },
			{ from: "tg", nights: [9, 10] },
		],
	},
];

// Whether two conferences (built-in abbreviations) meet in one of the
// challenges on `day` of `season` (a game between their schools that night
// is a challenge game: the score bug names it, networks.ts).
export const isChallengeNight = (
	confs: [string, string],
	day: number,
	season: number,
) => {
	const challenge = CHALLENGES.find(
		(c) =>
			(c.confs[0] === confs[0] && c.confs[1] === confs[1]) ||
			(c.confs[0] === confs[1] && c.confs[1] === confs[0]),
	);
	if (!challenge) {
		return false;
	}
	const cal = collegeCalendar(season);
	return challenge.rounds.some((round) => {
		const base =
			round.from === "tg"
				? cal.thanksgiving
				: round.from === "opener"
					? cal.opener
					: cal.selectionSunday;
		return round.nights.some((d) => base + d === day);
	});
};

// SHOWCASES: the same four big programs every season, two games on a
// neutral floor the same night, the pairings in turn (real: the Champions
// Classic, the second Tuesday, Duke, Kansas, Kentucky and Michigan State;
// the CBS Sports Classic, the last Saturday before Christmas, Kentucky,
// St. John's, North Carolina and Ohio State, UCLA's place since it went
// to the Big Ten). The game's own names; a School Info
// file can name them, or list its own (and pair a season itself, where a
// real field changes).
const SHOWCASES: CollegeShowcase[] = [
	{
		name: "Blue Blood Classic",
		schools: ["DUR", "LAW", "LEX", "ELA"],
		when: "nov",
	},
	{
		name: "Holiday Hardwood Classic",
		schools: ["LEX", "QNS", "CHH", "COL"],
		when: "dec",
	},
];
export const collegeShowcases = () =>
	g.get("collegeTourneyNames")?.showcases ?? SHOWCASES;

// A showcase's night and its two games that season (schools as sids, the
// ones not in this league left out).
export const showcaseGames = (showcase: CollegeShowcase, season: number) => {
	const cal = collegeCalendar(season);
	let day: number;
	if (showcase.when === "nov") {
		day = cal.opener + 8;
		while (collegeWeekday(season, day) !== 2) {
			day += 1;
		}
	} else {
		day = Math.min(...cal.noGames) - 1;
		while (collegeWeekday(season, day) !== 6) {
			day -= 1;
		}
	}
	const sidOf = (abbrev: string) => {
		const sid = BUILT_IN_ABBREVS.indexOf(abbrev);
		return sid >= 0 ? sid : undefined;
	};
	const games: Pair[] = [];
	// (A season the file pairs itself.)
	const own = showcase.seasons?.[String(season)];
	if (own) {
		for (const pair of own) {
			const a = sidOf(pair[0]);
			const b = sidOf(pair[1]);
			if (a !== undefined && b !== undefined) {
				games.push(season % 2 === 0 ? [a, b] : [b, a]);
			}
		}
		return { day, games };
	}
	const sids = showcase.schools.map(sidOf);
	// (2025-26: 1st and 2nd, 3rd and 4th; then 1st and 3rd...; then 1st and
	// 4th...)
	const turn = (((2026 - season) % 3) + 3) % 3;
	const pairings = [
		[
			[0, 1],
			[2, 3],
		],
		[
			[0, 2],
			[1, 3],
		],
		[
			[0, 3],
			[1, 2],
		],
	][turn]!;
	for (const [i, j] of pairings) {
		const a = sids[i!];
		const b = sids[j!];
		if (a !== undefined && b !== undefined) {
			games.push(season % 2 === 0 ? [a, b] : [b, a]);
		}
	}
	return { day, games };
};

// The showcase a game of `season` between two schools on `day` is part of.
export const showcaseOf = (
	sids: [number, number],
	day: number,
	season: number,
) =>
	collegeShowcases().find((showcase) => {
		const made = showcaseGames(showcase, season);
		return (
			made.day === day &&
			made.games.some(
				([a, b]) =>
					(a === sids[0] && b === sids[1]) || (a === sids[1] && b === sids[0]),
			)
		);
	});

// THE SCHEDULE: the college level's rules for BBGM's schedule maker
// (season/newCalendarSchedule.ts), which hands its games to setSchedule as
// it does the pros'. Each game comes with its night, as a real NBA season
// comes with its dates (newCalendarSchedule).

// Its teams: the schools (rows of the teams store), with what its rules go
// by: conference, prestige, where they are.
export type CollegeScheduleTeam = Pick<
	School,
	"tid" | "sid" | "cid" | "prestige"
> &
	Partial<Pick<School, "region" | "state" | "location">>;

// The season's rules beyond the schools: each school's early-season event
// nights (postseason.ts makeEvents), and the conferences and rivalries (the
// league's when not given).
export type CollegeScheduleRules = {
	eventDays?: Map<number, number[]>;
	season?: number;
	confs?: CollegeConf[];
	rivalries?: CollegeRivalry[];
};

export const collegeSchedule = (
	schools: CollegeScheduleTeam[],
	{
		eventDays = new Map(),
		season = g.get("season"),
		confs,
		rivalries: rivalriesGiven,
	}: CollegeScheduleRules = {},
): CollegeDatedSchedule => {
	const cal = collegeCalendar(season);
	const confList = confs ?? g.get("collegeConfs") ?? [];
	const confByCid = new Map(confList.map((c) => [c.cid, c]));
	const rivalries = rivalriesGiven ?? collegeRivalries();
	const prestigeBySid = new Map(schools.map((s) => [s.sid, s.prestige]));
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));
	const bySid = new Set(schools.map((s) => s.sid));
	const placeBySid = new Map(schools.map((s) => [s.sid, placeOf(s)]));
	const distance = (a: number, b: number) =>
		miles(placeBySid.get(a)!, placeBySid.get(b)!);
	const levelBySid = new Map(
		schools.map((s) => [s.sid, levelOf(confByCid.get(s.cid)?.tier)]),
	);
	const nights = new Nights();
	for (const [sid, days] of eventDays) {
		for (const day of days) {
			nights.add(sid, day);
		}
	}
	const out: {
		home: number;
		away: number;
		day: number;
		conf: boolean;
		neutral?: boolean;
		// An ordinary non-conference game, free to go to another night.
		movable?: boolean;
	}[] = [];
	const gamesOf = new Map(
		schools.map((s) => [s.sid, eventDays.get(s.sid)?.length ?? 0]),
	);
	const met = new Set<string>();
	const put = (
		home: number,
		away: number,
		day: number,
		conf: boolean,
		neutral?: boolean,
		movable?: boolean,
	) => {
		out.push({ home, away, day, conf, neutral, movable });
		nights.add(home, day);
		nights.add(away, day);
		gamesOf.set(home, gamesOf.get(home)! + 1);
		gamesOf.set(away, gamesOf.get(away)! + 1);
		met.add(pairKey(home, away));
	};

	const byConf = new Map<number, number[]>();
	for (const s of schools) {
		const list = byConf.get(s.cid) ?? [];
		list.push(s.sid);
		byConf.set(s.cid, list);
	}
	const windowEnd = new Map<number, number>();
	const cidOfAbbrev = (abbrev: string) => {
		const i = COLLEGE_CONFERENCES.findIndex((c) => c.key === abbrev);
		return i >= 0 && confByCid.has(i) ? i : undefined;
	};

	// A challenge night in the middle of league play is kept clear of league
	// games (the MAC and Sun Belt leave that Saturday open).
	const held: [number, number][] = [];
	for (const challenge of CHALLENGES) {
		for (const round of challenge.rounds) {
			if (round.from !== "ss") {
				continue;
			}
			for (const abbrev of challenge.confs) {
				const cid = cidOfAbbrev(abbrev);
				for (const sid of cid === undefined ? [] : (byConf.get(cid) ?? [])) {
					for (const d of round.nights) {
						held.push([sid, cal.selectionSunday + d]);
						nights.add(sid, cal.selectionSunday + d);
					}
				}
			}
		}
	}

	// So are showcase nights (the Big East's December league nights move
	// round St. John's).
	for (const showcase of collegeShowcases()) {
		const { day, games } = showcaseGames(showcase, season);
		for (const sid of games.flat()) {
			if (bySid.has(sid) && nights.free(sid, day)) {
				held.push([sid, day]);
				nights.add(sid, day);
			}
		}
	}

	// League play first: every conference on its own nights.
	for (const [cid, sids] of byConf) {
		const profile = confProfile(confByCid.get(cid), sids.length);
		const mainStart = confMainStart(cal, profile);
		for (const sid of sids) {
			windowEnd.set(sid, mainStart - 1);
		}
		if (sids.length < 2 || profile.games === 0) {
			continue;
		}
		const lastDay = confLastRegularDay(cal, profile);
		const rivals = rivalries
			.filter(
				({ sids: [a, b] }) =>
					cidBySid.get(a) === cid && cidBySid.get(b) === cid,
			)
			.map(({ sids: [a, b] }) => [a, b] as Pair);
		shuffle(rivals);
		let rounds: Pair[][] | undefined;
		let slots: Slot[] | undefined;
		if (profile.pods) {
			const pods = podRounds(sids, profile.games, rivals, distance);
			if (pods) {
				slots = podSlots(cal, profile, pods.rounds, pods.podStarts, lastDay);
				rounds = slots ? pods.rounds : undefined;
			}
		}
		if (!rounds || !slots) {
			rounds = confRounds(sids, profile.games, rivals, profile.skips).rounds;
			slots = leagueSlots(cal, profile, rounds.length, lastDay);
		}
		const backToBack = profile.pods?.[0] === 5;
		// A week's second night follows the first as the league's weeks do
		// (Tue then Fri or Sat, Wed then Sat...).
		const { first: firstShare } = weekShares(profile);
		const joint = new Map<string, number>();
		for (const [a, b, share] of profile.weeks) {
			joint.set(`${a}-${b}`, (joint.get(`${a}-${b}`) ?? 0) + share);
		}
		const firstNight = new Map<number, number>();
		for (const [r, round] of rounds.entries()) {
			const slot = slots[Math.min(r, slots.length - 1)]!;
			const prev = r > 0 ? slots[Math.min(r - 1, slots.length - 1)] : undefined;
			const order = [...round];
			shuffle(order);
			for (const [home, away] of order) {
				const ok = (day: number) =>
					day <= lastDay &&
					!cal.noGames.has(day) &&
					nights.free(home, day, backToBack) &&
					nights.free(away, day, backToBack);
				let options = slot.nights.filter(([d]) => ok(d));
				if (slot.pos === "B" && prev?.pos === "A" && prev.week === slot.week) {
					options = options.map(([d, share]) => {
						const b = collegeWeekday(season, d);
						let w = share;
						for (const sid of [home, away]) {
							const day = firstNight.get(sid);
							if (day !== undefined) {
								const a = collegeWeekday(season, day);
								w *=
									((joint.get(`${a}-${b}`) ?? 0) + 0.02) /
									((firstShare.get(a) ?? 0) + 0.02);
							}
						}
						return [d, w] as [number, number];
					});
				}
				let day = weightedPick(options);
				if (day === undefined) {
					// Off the usual nights, as near as it can be.
					const near = slot.nights[0]![0];
					for (const d of [
						near + 1,
						near - 1,
						near + 2,
						near - 2,
						near + 3,
						near - 3,
					]) {
						if (ok(d)) {
							day = d;
							break;
						}
					}
				}
				day ??= slot.nights[0]![0];
				put(home, away, day, true);
				if (slot.pos === "A") {
					firstNight.set(home, day);
					firstNight.set(away, day);
				}
			}
		}
	}

	for (const [sid, day] of held) {
		nights.remove(sid, day);
	}

	const needed = (sid: number) => NUM_GAMES - gamesOf.get(sid)!;

	// Showcases on their night.
	for (const showcase of collegeShowcases()) {
		const { day, games } = showcaseGames(showcase, season);
		for (const [home, away] of games) {
			if (
				bySid.has(home) &&
				bySid.has(away) &&
				cidBySid.get(home) !== cidBySid.get(away) &&
				!met.has(pairKey(home, away)) &&
				needed(home) > 0 &&
				needed(away) > 0 &&
				!cal.noGames.has(day) &&
				day <= Math.min(windowEnd.get(home)!, windowEnd.get(away)!) &&
				nights.free(home, day) &&
				nights.free(away, day)
			) {
				put(home, away, day, false, true);
			}
		}
	}

	// Conference challenges.
	for (const challenge of CHALLENGES) {
		const [ca, cb] = challenge.confs.map(cidOfAbbrev);
		if (ca === undefined || cb === undefined) {
			continue;
		}
		const sideA = [...(byConf.get(ca) ?? [])];
		const sideB = [...(byConf.get(cb) ?? [])];
		if (sideA.length === 0 || sideB.length === 0) {
			continue;
		}
		const played = new Map<number, number>();
		for (const [r, round] of challenge.rounds.entries()) {
			const base =
				round.from === "tg"
					? cal.thanksgiving
					: round.from === "opener"
						? cal.opener
						: cal.selectionSunday;
			const days = round.nights.map((d) => base + d);
			const fewer = (list: number[]) =>
				[...list].sort(
					(x, y) =>
						(played.get(x) ?? 0) - (played.get(y) ?? 0) ||
						(challenge.byRank
							? prestigeBySid.get(y)! - prestigeBySid.get(x)!
							: Math.random() - 0.5),
				);
			// The side with more schools sits some out, those who've played
			// the most first.
			const n = Math.min(sideA.length, sideB.length);
			const a = fewer(sideA).slice(0, n);
			const b = fewer(sideB).slice(0, n);
			const pairs: Pair[] = [];
			if (challenge.byRank) {
				a.sort((x, y) => prestigeBySid.get(y)! - prestigeBySid.get(x)!);
				b.sort((x, y) => prestigeBySid.get(y)! - prestigeBySid.get(x)!);
				// (Not two who've met already, in a showcase.)
				const left = [...b];
				for (const x of a) {
					const k = left.findIndex((y) => !met.has(pairKey(x, y)));
					if (k >= 0) {
						pairs.push([x, left[k]!]);
						left.splice(k, 1);
					}
				}
			} else {
				// Nearest first.
				const left = new Set(b);
				shuffle(a);
				for (const x of a) {
					let best: number | undefined;
					for (const y of left) {
						if (
							!met.has(pairKey(x, y)) &&
							(best === undefined || distance(x, y) < distance(x, best))
						) {
							best = y;
						}
					}
					if (best !== undefined) {
						left.delete(best);
						pairs.push([x, best]);
					}
				}
			}
			for (const [i, [x, y]] of pairs.entries()) {
				const options = days.filter(
					(d) => !cal.noGames.has(d) && nights.free(x, d) && nights.free(y, d),
				);
				// Half each night, in order.
				const day =
					options.length === 0
						? undefined
						: days.length > 1 &&
							  options.includes(
									days[Math.floor((i * days.length) / pairs.length)]!,
							  )
							? days[Math.floor((i * days.length) / pairs.length)]!
							: options[0]!;
				if (day === undefined || needed(x) <= 0 || needed(y) <= 0) {
					continue;
				}
				// Homes split down the middle, the other way round next time.
				const [home, away] = (i + r) % 2 === 0 ? [x, y] : [y, x];
				put(home, away, day, false);
				played.set(x, (played.get(x) ?? 0) + 1);
				played.set(y, (played.get(y) ?? 0) + 1);
			}
		}
	}

	// Non-conference rivals on their usual weekend.
	for (const rivalry of rivalries) {
		const [a, b] = rivalry.sids;
		if (
			!bySid.has(a) ||
			!bySid.has(b) ||
			cidBySid.get(a) === cidBySid.get(b) ||
			met.has(pairKey(a, b)) ||
			needed(a) <= 0 ||
			needed(b) <= 0
		) {
			continue;
		}
		const [from, to] = rivalryWindow(cal, rivalry.when ?? "dec");
		const options: [number, number][] = [];
		for (
			let day = from;
			day <= Math.min(to, windowEnd.get(a)!, windowEnd.get(b)!);
			day++
		) {
			if (!cal.noGames.has(day) && nights.free(a, day) && nights.free(b, day)) {
				const w = collegeWeekday(season, day);
				options.push([day, w === 6 ? 4 : w === 0 ? 1 : 0.4]);
			}
		}
		const day = weightedPick(options);
		if (day === undefined) {
			continue;
		}
		// Home and home in turn by season (the first named hosts in even
		// years), or a neutral floor.
		const [home, away] = season % 2 === 0 ? [a, b] : [b, a];
		put(home, away, day, false, rivalry.neutral ? true : undefined);
	}

	// Non-conference opponents: everyone up to 31 games, against other
	// conferences, nobody twice, by level and distance as real schedules go.
	const pairs = nonConfPairs(
		schools.map((s) => s.sid),
		(sid) => Math.max(0, needed(sid)),
		{
			cidOf: (sid) => cidBySid.get(sid)!,
			levelOf: (sid) => levelBySid.get(sid)!,
			distance,
			met,
			noExtra: (sid) => eventDays.has(sid),
		},
	);

	// Their nights: opening night first (nearly everyone plays on it), then
	// the rest of the opening week, then the most crowded schedules first,
	// each on a night both are free, well spaced, by how busy real nights
	// are.
	const range = (sid: number) => [cal.opener, windowEnd.get(sid)!] as const;
	const openerDone = new Set<number>();
	const dayFor = (a: number, b: number, from: number, to: number) => {
		const options: [number, number][] = [];
		for (let day = from; day <= to; day++) {
			if (
				cal.noGames.has(day) ||
				!nights.free(a, day) ||
				!nights.free(b, day)
			) {
				continue;
			}
			const w =
				nightWeight(cal, day) *
				spacing(nights.gap(a, day)) *
				spacing(nights.gap(b, day));
			if (w > 0) {
				options.push([day, w * w]);
			}
		}
		return weightedPick(options);
	};
	shuffle(pairs);
	const late: Pair[] = [];
	const placeGame = (a: number, b: number, day: number, movable?: boolean) => {
		const { home, away, neutral } = homeAway(a, b);
		put(home, away, day, false, neutral, movable);
	};
	// Opening night.
	for (const [a, b] of pairs) {
		if (
			!openerDone.has(a) &&
			!openerDone.has(b) &&
			nights.free(a, cal.opener) &&
			nights.free(b, cal.opener) &&
			Math.random() < 0.95
		) {
			openerDone.add(a);
			openerDone.add(b);
			placeGame(a, b, cal.opener);
			continue;
		}
		late.push([a, b]);
	}
	for (const s of schools) {
		if (nights.of(s.sid).has(cal.opener)) {
			openerDone.add(s.sid);
		}
	}
	// The rest of the opening week: everyone's first game in it.
	const week: Pair[] = [];
	const firstWeek = new Set(openerDone);
	const rest: Pair[] = [];
	for (const [a, b] of late) {
		if (!firstWeek.has(a) || !firstWeek.has(b)) {
			const day = dayFor(a, b, cal.opener + 1, cal.opener + 6);
			if (day !== undefined) {
				firstWeek.add(a);
				firstWeek.add(b);
				placeGame(a, b, day);
				week.push([a, b]);
				continue;
			}
		}
		rest.push([a, b]);
	}
	// (Games to fit over the nights a school has before league play.)
	const nonConf = new Map<number, number>();
	for (const [a, b] of rest) {
		nonConf.set(a, (nonConf.get(a) ?? 0) + 1);
		nonConf.set(b, (nonConf.get(b) ?? 0) + 1);
	}
	const crowd = (sid: number) =>
		(nonConf.get(sid) ?? 0) / Math.max(1, windowEnd.get(sid)! - cal.opener);
	rest.sort(
		(x, y) =>
			Math.max(crowd(y[0]), crowd(y[1])) - Math.max(crowd(x[0]), crowd(x[1])),
	);
	for (const [a, b] of rest) {
		const to = Math.min(range(a)[1], range(b)[1]);
		let day = dayFor(a, b, cal.opener, to);
		if (day === undefined) {
			// Nowhere well spaced: any night both are free, even back to back.
			for (let d = cal.opener; d <= to; d++) {
				if (
					!cal.noGames.has(d) &&
					!nights.of(a).has(d) &&
					!nights.of(b).has(d)
				) {
					day = d;
					break;
				}
			}
		}
		placeGame(a, b, day ?? cal.opener, true);
	}

	fillGaps({
		cal,
		games: out,
		nights,
		windowEnd: (sid) => windowEnd.get(sid)!,
		sids: schools.map((s) => s.sid),
	});

	// Who hosts: the better level almost always (buy games), equals by
	// prestige, some at a neutral floor (power programs' December
	// showcases).
	function homeAway(a: number, b: number) {
		const la = levelBySid.get(a)!;
		const lb = levelBySid.get(b)!;
		const key = levelKey(la, lb);
		if (Math.random() < (NEUTRAL[key] ?? 0)) {
			const [home, away] = Math.random() < 0.5 ? [a, b] : [b, a];
			return { home, away, neutral: true as const };
		}
		let aHosts: boolean;
		if (la === lb) {
			aHosts =
				Math.random() <
				bigHostChance(prestigeBySid.get(a)!, prestigeBySid.get(b)!);
		} else {
			const aBetter = LEVELS.indexOf(la) < LEVELS.indexOf(lb);
			const better = BETTER_HOSTS[key] ?? 0.5;
			aHosts = Math.random() < (aBetter ? better : 1 - better);
		}
		return aHosts
			? { home: a, away: b, neutral: undefined }
			: { home: b, away: a, neutral: undefined };
	}

	// In night order, each on its date (the college night's, whether or not
	// the league is on the real calendar: setSchedule keeps the night).
	out.sort((x, y) => x.day - y.day);
	return {
		tids: out.map(({ home, away }): [number, number] => [
			schoolTid(home),
			schoolTid(away),
		]),
		dates: out.map(({ day }) => collegeDayDate(season, day)),
		college: out.map(({ conf, neutral }): CollegeScheduleRow => {
			const kind = conf ? "conf" : "reg";
			return neutral ? { kind, neutralSite: true } : { kind };
		}),
	};
};

// Non-conference pairs: each school its number of games against schools of
// other conferences, nobody twice. A first pass pairs the neediest with
// anyone left; then pairs are swapped round (a-b and c-d to a-c and b-d)
// toward the real mix of levels and distances: each pair's weight is its
// levels' affinity times how near they are for those levels, and swaps
// are taken in proportion to the change (Metropolis, a little cooled), so
// the pairs come out about as often as real ones do.
export const nonConfPairs = (
	sids: number[],
	needOf: (sid: number) => number,
	{
		cidOf,
		levelOf: levelOfSid,
		distance,
		met,
		noExtra,
	}: {
		cidOf: (sid: number) => number;
		levelOf: (sid: number) => Level;
		distance: (a: number, b: number) => number;
		met: Set<string>;
		noExtra: (sid: number) => boolean;
	},
) => {
	const need = new Map(sids.map((sid) => [sid, needOf(sid)]));
	const pairs: Pair[] = [];
	const allowed = (a: number, b: number) =>
		a !== b && cidOf(a) !== cidOf(b) && !met.has(pairKey(a, b));
	const take = (a: number, b: number) => {
		pairs.push([a, b]);
		met.add(pairKey(a, b));
		need.set(a, need.get(a)! - 1);
		need.set(b, need.get(b)! - 1);
	};
	for (let pass = 0; pass < NUM_GAMES * 3; pass++) {
		const pending = sids.filter((sid) => need.get(sid)! > 0);
		if (pending.length < 2) {
			break;
		}
		shuffle(pending);
		pending.sort((a, b) => need.get(b)! - need.get(a)!);
		const used = new Set<number>();
		let any = false;
		for (const a of pending) {
			if (used.has(a) || need.get(a)! <= 0) {
				continue;
			}
			const b = pending.find(
				(b) => !used.has(b) && need.get(b)! > 0 && allowed(a, b),
			);
			if (b === undefined) {
				continue;
			}
			used.add(a);
			used.add(b);
			take(a, b);
			any = true;
		}
		if (!any) {
			break;
		}
	}
	// Whoever is still short: swap into a pair already made.
	for (let guard = 0; guard < 2000; guard++) {
		const short = sids.filter((sid) => need.get(sid)! > 0);
		if (short.length === 0) {
			break;
		}
		shuffle(short);
		const a = short[0]!;
		const b = short.find((b) => b !== a && allowed(a, b));
		if (b !== undefined) {
			take(a, b);
			continue;
		}
		// A pair (c, d) becomes (a, c) and (x, d), x another short school
		// (or a again if it's short two).
		const xs = need.get(a)! >= 2 ? [a, ...short.slice(1)] : short.slice(1);
		let done = false;
		const start = Math.floor(Math.random() * pairs.length);
		for (let k = 0; k < pairs.length && !done; k++) {
			const idx = (start + k) % pairs.length;
			const [c, d] = pairs[idx]!;
			for (const [p, q] of [
				[c, d],
				[d, c],
			] as Pair[]) {
				if (!allowed(a, p)) {
					continue;
				}
				const x = xs.find((x) =>
					x === a ? allowed(a, q) && q !== p : allowed(x, q),
				);
				if (x !== undefined) {
					pairs.splice(idx, 1);
					met.delete(pairKey(c, d));
					need.set(c, need.get(c)! + 1);
					need.set(d, need.get(d)! + 1);
					take(a, p);
					take(x, q);
					done = true;
					break;
				}
			}
		}
		if (!done) {
			break;
		}
	}
	// One school left a game short (an odd number of games to go round): a
	// 32nd game for a school that has room, as the 2026-27 limit allows.
	for (const a of sids.filter((sid) => need.get(sid)! > 0)) {
		const b = sids
			.filter((b) => allowed(a, b) && !noExtra(b))
			.sort((x, y) => need.get(y)! - need.get(x)!)[0];
		if (b !== undefined) {
			take(a, b);
		}
	}

	// Toward the real mix. Each level pair's distance weight is taken
	// relative to its average over every pair of schools that could meet,
	// so how near opponents are doesn't change how often levels meet.
	const levels = new Map(sids.map((sid) => [sid, levelOfSid(sid)]));
	const keyOf = (a: number, b: number) =>
		levelKey(levels.get(a)!, levels.get(b)!);
	const near = (a: number, b: number) =>
		0.001 + Math.exp(-distance(a, b) / REACH[keyOf(a, b)]!);
	const sum = new Map<string, number>();
	const count = new Map<string, number>();
	for (let i = 0; i < sids.length; i++) {
		for (let j = i + 1; j < sids.length; j++) {
			const a = sids[i]!;
			const b = sids[j]!;
			if (cidOf(a) !== cidOf(b)) {
				const key = keyOf(a, b);
				sum.set(key, (sum.get(key) ?? 0) + near(a, b));
				count.set(key, (count.get(key) ?? 0) + 1);
			}
		}
	}
	const logWeight = (a: number, b: number) => {
		const key = keyOf(a, b);
		return (
			Math.log(AFFINITY[key]!) +
			Math.log(near(a, b) / (sum.get(key)! / count.get(key)!))
		);
	};
	const n = pairs.length;
	const TEMPERATURE = 0.5;
	for (let it = 0; it < n * 150 && n > 1; it++) {
		const i = Math.floor(Math.random() * n);
		const j = Math.floor(Math.random() * n);
		if (i === j) {
			continue;
		}
		const [a, b] = pairs[i]!;
		let [c, d] = pairs[j]!;
		if (Math.random() < 0.5) {
			[c, d] = [d, c];
		}
		// (a, b), (c, d) -> (a, c), (b, d)
		if (
			a === c ||
			a === d ||
			b === c ||
			b === d ||
			!allowed(a, c) ||
			!allowed(b, d)
		) {
			continue;
		}
		const delta =
			logWeight(a, c) + logWeight(b, d) - logWeight(a, b) - logWeight(c, d);
		if (delta >= 0 || Math.random() < Math.exp(delta / TEMPERATURE)) {
			met.delete(pairKey(a, b));
			met.delete(pairKey(c, d));
			met.add(pairKey(a, c));
			met.add(pairKey(b, d));
			pairs[i] = [a, c];
			pairs[j] = [b, d];
		}
	}
	return pairs;
};
