import {
	addDays,
	daysBetween,
	makeDate,
} from "../../../common/calendarDates.ts";
import type { CollegeDayMap } from "../../../common/types.ts";
import { PHASE } from "../../../common/constants.ts";
import { collegeScheduleGoingIn } from "../../util/liveGameGate.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league, season as seasonCore } from "../index.ts";
import {
	collegeCalendar,
	confProfile,
	confTourneyDays,
	confTourneyRounds,
} from "./calendar.ts";
import { PRO_SEASON_CALENDAR_DAYS } from "./schedule.ts";
import { nbaCalendarLeague } from "../game/calendarTicks.ts";
import { getDayDue } from "../game/dayDue.ts";
import {
	collegeDayDate,
	isCollegeGid,
	schoolTid,
} from "../../../common/college.ts";

// ONE CLOCK FOR THE PROS AND THE COLLEGE LEVEL. A college night is played
// with a pro day, never on its own, so the two seasons run side by side:
// - On the real calendar (the pros' nights have dates) a college night goes
//   with the pro night of its date. A date the pros don't play (Thanksgiving,
//   the All-Star break) is a day of its own, college games only, before
//   their next night (collegeOnlyDates); the map still puts its nights with
//   that next night, where they'd go if they were left over.
// - On days (BBGM's numbered days, about 89 of them) the college's ~145
//   nights are packed onto the pro days in order, about where its date
//   falls in the pro season, with no school playing twice on one pro day:
//   "Day 12" is the same day at both levels.
// The map is made when the season starts and kept (g.collegeDayMaps, by
// season), as the nights' games are made and played as it goes.

// Schools (by tid, and stand-ins for tournament fields not known yet) that
// can play on a college night.
type Night = { day: number; who: Set<number | string> };

// Each night's pro day, by index into proDays. `target`: the index its
// date's share of the season comes to. Nights in order, contiguous blocks,
// no one twice in a block, each block as late as its date and as early as
// the nights after it need.
export const packNights = (
	nights: Night[],
	numProDays: number,
	target: (day: number) => number,
): Map<number, number> => {
	const out = new Map<number, number>();
	if (nights.length === 0 || numProDays <= 0) {
		return out;
	}
	const clash = (block: Set<number | string>, who: Set<number | string>) => {
		for (const x of who) {
			if (block.has(x)) {
				return true;
			}
		}
		return false;
	};

	// The latest pro day each night can go on, the ones after it packed in
	// as tight as they go.
	const latest = new Map<number, number>();
	let j = numProDays - 1;
	let block = new Set<number | string>();
	for (let k = nights.length - 1; k >= 0; k--) {
		const night = nights[k]!;
		if (clash(block, night.who)) {
			j -= 1;
			block = new Set();
		}
		for (const x of night.who) {
			block.add(x);
		}
		latest.set(night.day, j);
	}

	if (j < 0) {
		// More nights that can't share than pro days (a short pro season):
		// packed as tight as they go, then squeezed onto the days there are.
		let i = 0;
		block = new Set();
		const packed = new Map<number, number>();
		for (const night of nights) {
			if (clash(block, night.who)) {
				i += 1;
				block = new Set();
			}
			for (const x of night.who) {
				block.add(x);
			}
			packed.set(night.day, i);
		}
		for (const [day, index] of packed) {
			out.set(day, Math.floor((index * numProDays) / (i + 1)));
		}
		return out;
	}

	let i = 0;
	block = new Set();
	for (const night of nights) {
		const want = Math.min(
			Math.max(target(night.day), i),
			latest.get(night.day)!,
		);
		if (want > i) {
			i = want;
			block = new Set();
		} else if (clash(block, night.who)) {
			i += 1;
			block = new Set();
		}
		for (const x of night.who) {
			block.add(x);
		}
		out.set(night.day, i);
	}
	return out;
};

// Who can play each college night of the season: the games on the schedule,
// each school in an event on all its event nights and in its conference's
// tournament on all of its nights, and a half of each national bracket on
// its nights (its schools not known yet: a half plays once a night at most,
// the two halves of a round can share a day; the national tournament's
// halves are its pods' and regions' nights).
const seasonNights = async (
	season: number,
	eventDays?: Map<number, number[]>,
): Promise<Night[]> => {
	const byDay = new Map<number, Set<number | string>>();
	const at = (day: number) => {
		let who = byDay.get(day);
		if (!who) {
			who = new Set();
			byDay.set(day, who);
		}
		return who;
	};
	for (const game of await idb.cache.collegeSchedule()) {
		at(game.day).add(game.homeTid);
		at(game.day).add(game.awayTid);
	}
	const schools = await idb.cache.schools.getAll();
	for (const [sid, days] of eventDays ?? []) {
		for (const day of days) {
			at(day).add(schoolTid(sid));
		}
	}
	const calendar = collegeCalendar(season);
	for (const conf of g.get("collegeConfs") ?? []) {
		if (conf.retired) {
			continue;
		}
		const members = schools.filter((s) => s.cid === conf.cid);
		if (members.length < 2) {
			continue;
		}
		const profile = confProfile(conf, members.length);
		const field =
			profile.field > 0
				? Math.min(profile.field, members.length)
				: members.length;
		for (const nights of confTourneyDays(
			calendar,
			profile,
			confTourneyRounds(field),
		)) {
			for (const day of new Set(nights)) {
				for (const s of members) {
					at(day).add(schoolTid(s.sid));
				}
			}
		}
	}
	for (const [kind, rounds] of [
		["national", calendar.national],
		["second", calendar.second],
	] as const) {
		for (const [first, second] of rounds) {
			at(first).add(`${kind}0`);
			at(second).add(`${kind}1`);
		}
	}
	// A national region's teams come to its regional from both nights of
	// the round of 32 (its pods play both, postseason.ts), so the round of
	// 32's second night and the regionals' first don't share a day either.
	const [, , [, sunday] = [0, 0], [thursday] = [0, 0]] = calendar.national;
	if (sunday > 0 && thursday > 0) {
		at(sunday).add("nationalRegionals");
		at(thursday).add("nationalRegionals");
	}
	return [...byDay.entries()]
		.map(([day, who]) => ({ day, who }))
		.sort((a, b) => a.day - b.day);
};

// The pro days still to play, in order, with their dates when they have them.
// `played`: the season's days already played first (a college season started
// with the pros' under way, Turn On College mid-season: its first nights go
// with the days the pros already played, catchUpCollegeSeason). Their dates
// come from their box scores; a league without them (not saved, or a file
// exported without them) gets them spread evenly from the season's first
// date to the day before the next one, a pro day being a date with games.
const proDaysLeft = async (played?: boolean) => {
	const dates = new Map<number, string | undefined>();
	const add = (game: { day?: number; date?: string }) => {
		if (game.day !== undefined && dates.get(game.day) === undefined) {
			dates.set(game.day, game.date);
		}
	};
	for (const game of await seasonCore.getSchedule()) {
		add(game);
	}
	if (played && dates.size > 0) {
		const season = g.get("season");
		const firstLeft = Math.min(...dates.keys());
		const firstDate = dates.get(firstLeft);
		for (const game of await idb.cache.games.getAll()) {
			if (
				game.season === season &&
				!isCollegeGid(game.gid) &&
				game.day !== undefined &&
				game.day < firstLeft
			) {
				add(game);
			}
		}
		// (BBGM's days are numbered from 1, one a day with games.)
		const start = collegeDate(season, 1);
		const span =
			firstDate !== undefined ? Math.max(0, daysBetween(start, firstDate)) : 0;
		for (let day = 1; day < firstLeft; day++) {
			if (dates.get(day) === undefined) {
				dates.set(
					day,
					firstDate !== undefined
						? addDays(
								start,
								Math.min(
									span - 1,
									Math.floor(((day - 1) * span) / (firstLeft - 1)),
								),
							)
						: undefined,
				);
			}
		}
	}
	return [...dates.entries()]
		.map(([day, date]) => ({ day, date }))
		.sort((a, b) => a.day - b.day);
};

// The pro days already played this season, in order, with their dates.
export const proDaysPlayed = async () => {
	const schedule = await seasonCore.getSchedule();
	const firstLeft = schedule[0]?.day ?? Infinity;
	return (await proDaysLeft(true)).filter((d) => d.day < firstLeft);
};

// Each pro day's date this season (played or to come), where it has one.
export const proDayDates = async () =>
	new Map((await proDaysLeft(true)).map(({ day, date }) => [day, date]));

const collegeDate = (season: number, day: number) =>
	addDays(makeDate(season - 1, 10, 21), day - 1);

// Makes this season's map, for the college nights still to come onto the
// pro days still to come (nights already played keep the day they had).
// `fresh`: the season is just starting.
export const makeCollegeDayMap = async ({
	eventDays,
	fresh,
}: {
	eventDays?: Map<number, number[]>;
	fresh?: boolean;
} = {}): Promise<CollegeDayMap | undefined> => {
	const season = g.get("season");
	// (A fresh season's nights from the pros' first day: the days already
	// played too, when it starts with theirs under way.)
	const proDays = await proDaysLeft(fresh);
	if (proDays.length === 0) {
		return;
	}
	const nights = await seasonNights(season, eventDays);
	const calendar = collegeCalendar(season);
	const lastDay = Math.max(
		calendar.titleGame,
		...nights.map((night) => night.day),
	);
	const old = g.get("collegeDayMaps")?.[season];
	let firstLeft = Infinity;
	for (const game of await idb.cache.collegeSchedule()) {
		firstLeft = Math.min(firstLeft, game.day);
	}
	if (fresh || !Number.isFinite(firstLeft)) {
		firstLeft = 1;
	}
	const dated =
		nbaCalendarLeague() && proDays.some((d) => d.date !== undefined);
	const proDayOf = new Map<number, number>();
	if (dated) {
		// The pro night of its date, or the next one. (Of a date's days, the
		// last: a trade deadline day comes before its night's games.)
		let date: string | undefined;
		const dates = proDays.map((d) => {
			date = d.date ?? date;
			return date ?? "";
		});
		let k = 0;
		for (let day = 1; day <= lastDay; day++) {
			const night = collegeDate(season, day);
			while (k < proDays.length - 1 && dates[k]! < night) {
				k += 1;
			}
			while (k < proDays.length - 1 && dates[k + 1] === dates[k]) {
				k += 1;
			}
			proDayOf.set(day, proDays[k]!.day);
		}
	} else {
		// Where a night's date falls in what's left of the pro season (it
		// runs from about Oct 21, college day 1, for PRO_SEASON_CALENDAR_DAYS).
		const span = Math.max(1, PRO_SEASON_CALENDAR_DAYS - firstLeft + 1);
		const index = packNights(
			nights.filter((night) => night.day >= firstLeft),
			proDays.length,
			(day) =>
				Math.floor((Math.max(0, day - firstLeft) / span) * proDays.length),
		);
		let next = proDays.at(-1)!.day;
		for (let day = lastDay; day >= 1; day--) {
			const i = index.get(day);
			if (i !== undefined) {
				next = proDays[i]!.day;
			}
			// (A night with nothing on it yet goes with the next one.)
			proDayOf.set(day, next);
		}
	}
	const days: number[] = [];
	for (let day = 1; day <= lastDay; day++) {
		days.push(
			old && day < firstLeft && old.days[day - 1] !== undefined
				? old.days[day - 1]!
				: proDayOf.get(day)!,
		);
	}
	return { dated, days };
};

// Seasons whose maps are kept (their college pages show their days).
const MAPS_KEPT = 4;

export const saveCollegeDayMap = async (map: CollegeDayMap | undefined) => {
	const season = g.get("season");
	const maps: Record<number, CollegeDayMap> = {};
	for (const [key, value] of Object.entries(g.get("collegeDayMaps") ?? {})) {
		if (Number(key) > season - MAPS_KEPT && Number(key) !== season) {
			maps[Number(key)] = value;
		}
	}
	if (map) {
		maps[season] = map;
	}
	await league.setGameAttributes({ collegeDayMaps: maps });
};

export const collegeDayMap = (season: number) =>
	g.get("collegeDayMaps")?.[season];

// The pro day a college night is played with (undefined: a season without a
// map, played before the shared clock).
export const proDayOfCollegeDay = (season: number, day: number) => {
	const map = collegeDayMap(season);
	if (!map || map.days.length === 0) {
		return undefined;
	}
	return map.days[Math.min(day, map.days.length) - 1]!;
};

// Whether a season's college nights show dates (the pros' real calendar, or
// a season from before the shared clock) or the pro day they're played on.
export const collegeNightsDated = (season: number) =>
	collegeDayMap(season)?.dated ?? true;

// The day a college night shows as: its own (dated), else its pro day's.
export const shownCollegeDay = (season: number, day: number) =>
	collegeNightsDated(season) ? day : (proDayOfCollegeDay(season, day) ?? day);

// THE COLLEGE GAMES TO COME as the pro schedule's rows (the schedule, the
// calendar): the college rows of the schedule store in order, each on the
// day it shows as and with its night's date when the season's nights have
// dates, and its own night (one shown day can have several).
export const collegeScheduleShown = async () => {
	const season = g.get("season");
	const dated = collegeNightsDated(season);
	return (await collegeScheduleGoingIn())
		.sort((a, b) => a.day - b.day || a.gid - b.gid)
		.map((game) => ({
			...game,
			day: shownCollegeDay(season, game.day),
			...(dated ? { date: collegeDayDate(season, game.day) } : {}),
			night: game.day,
		}));
};

// The college nights a shown day has.
export const collegeDaysShownAs = (season: number, shown: number) => {
	const map = collegeDayMap(season);
	if (!map || map.dated) {
		return [shown];
	}
	const out: number[] = [];
	for (const [i, proDay] of map.days.entries()) {
		if (proDay === shown) {
			out.push(i + 1);
		}
	}
	return out;
};

// THE COLLEGE NIGHTS OVER BY A PRO DAY: the ones that go with the days before
// it, through which one (all of them past the map's last pro day: a night
// made later goes with that one). A game of theirs still on the schedule
// says nothing of what day it is.
const nightsOverBy = ({ days }: CollegeDayMap, proDay: number) => {
	const lastProDay = days.at(-1);
	return lastProDay === undefined || proDay > lastProDay
		? Infinity
		: days.findLastIndex((day) => day < proDay) + 1;
};

// THE CLOCK: the next pro day to play, the college nights already played
// with the days before it (through playedThrough), and the ones that go with
// it (through tonightThrough) - or, today being a date only college plays
// on (collegeOnly), that night alone. Undefined once the pro regular season
// has no days left. `save`: a season started before the shared clock keeps the
// map made for it (only where a day is played, not where a page is read).
//
// A pro day with its games all played is still today until it has ended
// (game/dayDue.ts): its college nights are played as it ends, so till then
// they're tonight's, to watch or sim. `dayOver`: for the day's end itself,
// that day as done and the next one as today.
export const collegeClock = async ({
	dayOver,
	save,
}: { dayOver?: boolean; save?: boolean } = {}) => {
	const season = g.get("season");
	const schedule = await seasonCore.getSchedule();
	const due = dayOver ? undefined : await getDayDue();
	const proToday = due?.day ?? schedule[0]?.day;
	const proDate = schedule[0]?.date;
	if (proToday === undefined) {
		return;
	}
	let map = collegeDayMap(season);
	if (!map) {
		// (A season started before the shared clock: made now, for what's
		// left of it.)
		map = await makeCollegeDayMap();
		if (!map) {
			return;
		}
		if (save) {
			await saveCollegeDayMap(map);
		}
	}
	const playedThrough = nightsOverBy(map, proToday);
	let tonightThrough = nightsOverBy(map, proToday + 1);
	// A DATE ONLY COLLEGE PLAYS ON, before the pros' next night (the
	// All-Star break, a holiday): today is that date, its night alone
	// (collegeOnlyDates). Alex 2026-12-08: the date said Sun Feb 15 (All-Star
	// Sunday) with Saturday's 155 college games still to play. The first of
	// the nights not over yet: a game of an earlier one left behind here holds
	// nothing back (Alex 2026-12-28: one did, and that device alone had
	// All-Star Sunday as today on the Friday). It is played or swept with
	// the next night.
	let collegeOnly: { night: number; date: string } | undefined;
	if (map.dated && proDate !== undefined && !due) {
		let first = Infinity;
		for (const game of await idb.cache.collegeSchedule()) {
			if (game.day > playedThrough) {
				first = Math.min(first, game.day);
			}
		}
		if (Number.isFinite(first)) {
			const date = collegeDayDate(season, first);
			if (date < proDate) {
				collegeOnly = { night: first, date };
				tonightThrough = first;
			}
		}
	}
	return { proToday, playedThrough, tonightThrough, collegeOnly };
};

// HOW MUCH OF THE COLLEGE REGULAR SEASON IS DONE, during the pros': its
// nights played with the pro days before the next one, of those through its
// last regular season night (daily progs' clock for school players). Before
// the season has its map (the schools arriving with the pros' under way), by
// how far the pros are (`proShare`), as the map would place the nights.
export const collegeSeasonShare = async (proShare: number) => {
	const season = g.get("season");
	const { lastRegularDay } = collegeCalendar(season);
	const map = collegeDayMap(season);
	let nights;
	if (map) {
		const next = (await seasonCore.getSchedule())[0]?.day ?? Infinity;
		nights = map.days.filter((proDay) => proDay < next).length;
	} else {
		nights = proShare * PRO_SEASON_CALENDAR_DAYS;
	}
	return Math.min(1, nights / lastRegularDay);
};

// Whether the college season is on the clock now (the pros' regular season,
// the college level on).
const onTheClock = () =>
	!!g.get("collegeLevel") &&
	__SPORT === "basketball" &&
	(g.get("phase") === PHASE.REGULAR_SEASON ||
		g.get("phase") === PHASE.AFTER_TRADE_DEADLINE);

// THE DATES ONLY COLLEGE PLAYS ON, still to come, in order: on the real
// calendar, dates with college games and none of the pros' (the All-Star
// break, Thanksgiving, Christmas Eve) are sim days of their own, each before
// the pros' next night - One day stops on them, and the days to a stop count
// them (season.getDaysLeftSchedule, proDaysBefore). Before `before` (a date)
// only; never past the pros' last night, whose day takes whatever college
// is left (playCollegeDay), and not the night of a pro day played but not
// ended yet, which is played with its end. None on numbered days.
export const collegeOnlyDates = async (before?: string) => {
	const season = g.get("season");
	const map = collegeDayMap(season);
	if (!onTheClock() || map?.dated !== true) {
		return [];
	}
	const proDates = new Set<string>();
	let last: string | undefined;
	const schedule = await seasonCore.getSchedule();
	for (const game of schedule) {
		if (game.date !== undefined) {
			proDates.add(game.date);
			if (last === undefined || game.date > last) {
				last = game.date;
			}
		}
	}
	if (last === undefined) {
		return [];
	}
	const limit = before !== undefined && before < last ? before : last;
	const over = nightsOverBy(map, schedule[0]!.day);
	const dates = new Set<string>();
	for (const game of await idb.cache.collegeSchedule()) {
		const date = collegeDayDate(season, game.day);
		if (game.day > over && date < limit && !proDates.has(date)) {
			dates.add(date);
		}
	}
	return [...dates].sort();
};

// TODAY'S DATE ON THE ONE CALENDAR (the top bar, a move's date): the pros'
// next night, or a date only college plays on before it (collegeClock).
export const calendarToday = async () => {
	if (
		onTheClock() &&
		collegeDayMap(g.get("season"))?.dated === true &&
		(await seasonCore.getHeldDate()) === undefined
	) {
		const collegeOnly = (await collegeClock())?.collegeOnly;
		if (collegeOnly) {
			return collegeOnly.date;
		}
	}
	return seasonCore.getCalendarDate();
};

// Today's college-only night, when today is a date only college plays on:
// the sim plays it as a day of its own (game/play.ts).
export const collegeOnlyToday = async () => {
	if (!onTheClock() || collegeDayMap(g.get("season"))?.dated !== true) {
		return undefined;
	}
	const clock = await collegeClock({ save: true });
	return clock?.collegeOnly
		? { ...clock.collegeOnly, proDay: clock.proToday }
		: undefined;
};

// WHETHER A COLLEGE NIGHT IS TONIGHT'S: played with the next pro day. A
// night further ahead isn't, even with no college games before it (the
// opener with the pros' first week still to play): the pro days come first.
export const isCollegeTonight = (
	clock: { playedThrough: number; tonightThrough: number },
	night: number,
) => night > clock.playedThrough && night <= clock.tonightThrough;

// The day the college side is on, as a season's pages show its days (see
// shownCollegeDay): the night of the pros' date, or the pro day the clock
// is on. Undefined when the clock has no pro day left.
export const collegeShownToday = async (
	clock: { proToday: number; collegeOnly?: { night: number } } | undefined,
) => {
	if (!clock) {
		return undefined;
	}
	const season = g.get("season");
	if (!collegeNightsDated(season)) {
		return clock.proToday;
	}
	if (clock.collegeOnly && (await seasonCore.getHeldDate()) === undefined) {
		return clock.collegeOnly.night;
	}
	const date = await seasonCore.getCalendarDate();
	return date === undefined
		? undefined
		: daysBetween(collegeDate(season, 1), date) + 1;
};

// Days to play before this college night is tonight's (0 if it is, or is
// past): the days on the pro schedule before its pro day, and the dates
// only college plays on before its own (collegeOnlyDates).
export const proDaysBefore = async (collegeDay: number) => {
	const season = g.get("season");
	const proDay = proDayOfCollegeDay(season, collegeDay);
	if (proDay === undefined) {
		return 0;
	}
	const days = new Set<number>();
	for (const game of await seasonCore.getSchedule()) {
		if (game.day !== undefined && game.day < proDay) {
			days.add(game.day);
		}
	}
	return (
		days.size +
		(await collegeOnlyDates(collegeDayDate(season, collegeDay))).length
	);
};
