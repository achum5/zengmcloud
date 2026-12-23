import { collegeDayDate, isSchoolTid } from "../../../common/college.ts";
import { sameGamesOut } from "../../../common/gamesOut.ts";
import type { GamesOut, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import {
	type CalendarClock,
	daysLeft,
	daysOutHurtTonight,
	ticksBetween,
} from "../game/calendarTicks.ts";
import { countedThrough, getInjuryClock } from "../game/classicDays.ts";
import { countDownInjury } from "../game/countDownInjury.ts";
import { countGamesOut } from "../game/injuryGamesOut.ts";
import { collegeLevelPlayers } from "./players.ts";
import {
	collegeClock,
	collegeDayMap,
	proDayDates,
	proDayOfCollegeDay,
} from "./proDays.ts";
import { userSchoolTids } from "./shownSchool.ts";

// COLLEGE INJURIES HEAL BY DAYS, AS PROS' DO (Alex, 2026-12-08). BBGM counts
// every player's injury down at the end of each day, games or not (game/
// play.ts countDownDay), by the classic days the day comes to
// (calendarTicks.ts). A school player's goes down with the same days, at the
// end of the same pro day his school's nights go with (proDays.ts), so an
// injury keeps him out as long as it would a pro: about 20 days, about 20 of
// a pro team's games (it plays nearly every classic day) and about 8 of a
// school's (every two or three). Before, it went down a game for each game
// his school played (collegeLevel/sim.ts), two and a half times as long.
//
// What the game SHOWS is the days left - on the NBA calendar the calendar
// days, as a pro's (game/refreshCalendarDays.ts); on classic days the days
// themselves, the pro days that are the sim's days (a pro's classic days are
// his team's games, so his show as games; a school's aren't) - and beside
// them the games on his school's schedule those days take in.

// The days the college level's injuries are counted on: the pros' calendar
// count (refreshCalendarDays.ts DayCount), or on classic days none.
type DayCount = { clock: CalendarClock; tonight: string; from: string };

// Players hurt in today's college games for a game or less
// (writePlayerStats' pidsInjuredOneGameOrLess): back with today's countdown,
// never in the healed list (play.ts does the same for the pros').
const hurtOneGameOrLess = new Set<number>();
export const noteCollegeHurtOneGameOrLess = (pids: Iterable<number>) => {
	for (const pid of pids) {
		hurtOneGameOrLess.add(pid);
	}
};

// Each countdown's classic days, for a test to read.
export const collegeInjuryWatch: { onCountDown?: (ticks: number) => void } = {};

// THE END OF THE DAY for the college level's injuries (play.ts
// countDownDay, with the pros'): `ticks` classic days on, the days a team
// with the night off ticks. Your schools' healed pop up on the college side,
// never in the news log (Alex 12-08: college injuries stay out of it).
export const countDownCollegeInjuries = async (ticks: number) => {
	collegeInjuryWatch.onCountDown?.(ticks);
	const mine = userSchoolTids();
	const healedTexts: string[] = [];
	const changed: Player[] = [];
	if (ticks > 0) {
		for (const p of await collegeLevelPlayers()) {
			if (p.injury.gamesRemaining <= 0 && p.injury.type === "Healthy") {
				continue;
			}
			const injury = countDownInjury(p, ticks);
			if (!injury.changed) {
				continue;
			}
			changed.push(p);
			if (injury.healed && mine.has(p.tid) && !hurtOneGameOrLess.has(p.pid)) {
				healedTexts.push(
					`${p.ratings.at(-1)?.pos ?? ""} <a href="${helpers.leagueUrl(["player", p.pid])}">${p.firstName} ${p.lastName}</a>`,
				);
			}
		}
	}
	hurtOneGameOrLess.clear();
	await idb.cache.players.putAll(changed);
	if (healedTexts.length > 0) {
		logEvent({
			type: "healedList",
			text: healedTexts.join("<br>"),
			showNotification: true,
			saveToDb: false,
			level: "college",
		});
	}
};

// THE CLASSIC DAYS COUNTED by the end of the pro day each college night goes
// with: the pro day itself on classic days, on the calendar the clock's
// count through its date (calendarTicks.ts). The days an injury goes down
// between two of a school's games are the difference.
export const classicDaysByNight = async (season: number) => {
	const map = collegeDayMap(season);
	const proDayOf = (night: number) =>
		proDayOfCollegeDay(season, night) ?? night;
	if (!map?.dated) {
		return proDayOf;
	}
	const now = await getInjuryClock();
	if (!now) {
		return proDayOf;
	}
	const dates = await proDayDates();
	return (night: number) =>
		ticksBetween(
			now.clock,
			undefined,
			dates.get(proDayOf(night)) ?? collegeDayDate(season, night),
		);
};

// The games on each school's schedule an injury's days take in: on the
// calendar, its nights after the day the days count from (as a pro team's,
// injuryGamesOut.ts); on classic days, its games on the pro days from `next`
// on. Past the last night on the schedule, a tournament may add more.
// Nothing once the season's schedule is played.
const NONE = () => undefined;
const loadCollegeGamesOut = async (
	count: DayCount | undefined,
	next?: number,
): Promise<(tid: number, days: number) => GamesOut | undefined> => {
	const season = g.get("season");
	const schedule = await idb.cache.collegeSchedule();
	if (schedule.length === 0) {
		return NONE;
	}
	if (count) {
		if (count.from === "") {
			return NONE;
		}
		const byTid = new Map<number, string[]>();
		let last = count.from;
		for (const game of schedule) {
			const date = collegeDayDate(season, game.day);
			if (date <= count.from) {
				continue;
			}
			for (const tid of [game.homeTid, game.awayTid]) {
				byTid.getOrInsert(tid, []).push(date);
			}
			if (date > last) {
				last = date;
			}
		}
		return (tid, days) =>
			countGamesOut(count.from, days, {
				sure: byTid.get(tid) ?? [],
				openAfter: last,
			});
	}
	const from = next ?? (await collegeClock({ dayOver: true }))?.proToday;
	if (from === undefined) {
		return NONE;
	}
	const byTid = new Map<number, number[]>();
	let last = from - 1;
	for (const game of schedule) {
		const proDay = proDayOfCollegeDay(season, game.day);
		if (proDay === undefined || proDay < from) {
			continue;
		}
		for (const tid of [game.homeTid, game.awayTid]) {
			byTid.getOrInsert(tid, []).push(proDay);
		}
		last = Math.max(last, proDay);
	}
	// Out through the pro day `days` from `from` (each day's countdown comes
	// after its nights): his games before then, "+" past the last one.
	return (tid, days) => {
		const through = from + days - 1;
		const n = (byTid.get(tid) ?? []).filter((day) => day <= through).length;
		const more = through > last;
		if (n === 0 && more) {
			return undefined;
		}
		return more ? { n, more: true } : { n };
	};
};

// Sets (or clears) what a college player's injury shows. True if anything
// changed.
const applyCollegeDays = (
	p: Pick<Player, "injury" | "tid">,
	count: DayCount | undefined,
	gamesOutOf: (tid: number, days: number) => GamesOut | undefined,
) => {
	let changed = false;
	const days =
		p.injury.gamesRemaining > 0
			? count
				? daysLeft(p.injury.gamesRemaining, count)
				: p.injury.gamesRemaining
			: undefined;
	if (p.injury.daysRemaining !== days) {
		if (days === undefined) {
			delete p.injury.daysRemaining;
		} else {
			p.injury.daysRemaining = days;
		}
		changed = true;
	}
	const gamesOut =
		days !== undefined && isSchoolTid(p.tid)
			? gamesOutOf(p.tid, days)
			: undefined;
	if (!sameGamesOut(p.injury.gamesOut, gamesOut)) {
		if (gamesOut === undefined) {
			delete p.injury.gamesOut;
		} else {
			p.injury.gamesOut = gamesOut;
		}
		changed = true;
	}
	return changed;
};

// Everyone at the college level's, after a day's countdown or a phase's
// change (refreshCalendarDays.ts), on the pros' calendar count or classic
// days.
export const refreshCollegeInjuryDays = async (count: DayCount | undefined) => {
	const players = (await collegeLevelPlayers()).filter(
		(p) =>
			p.injury.gamesRemaining > 0 ||
			p.injury.daysRemaining !== undefined ||
			p.injury.gamesOut !== undefined,
	);
	if (players.length === 0) {
		return;
	}
	const gamesOutOf = await loadCollegeGamesOut(count);
	const changed = players.filter((p) => applyCollegeDays(p, count, gamesOutOf));
	await idb.cache.players.putAll(changed);
};

// A player hurt in a college game, night `night` (writePlayerStats, the
// college league's injuryDays): the days he's out as they'll read after the
// countdown of the pro day it goes with, and the games they take in.
export const collegeNewInjuryDays = async (
	tid: number,
	gamesRemaining: number,
	night: number,
) => {
	const season = g.get("season");
	const proDay = proDayOfCollegeDay(season, night);
	if (collegeDayMap(season)?.dated) {
		const now = await getInjuryClock();
		if (now) {
			const tonight =
				(proDay !== undefined
					? (await proDayDates()).get(proDay)
					: undefined) ?? collegeDayDate(season, night);
			const daysOut = daysOutHurtTonight({
				gamesRemaining,
				clock: now.clock,
				games: now.games,
				season: now.season,
				tonight,
				countedThrough: countedThrough(),
			});
			const gamesOut = (
				await loadCollegeGamesOut({
					clock: now.clock,
					tonight,
					from: tonight,
				})
			)(tid, daysOut);
			return { daysOut, gamesOut };
		}
	}
	// Classic days: a day off with tonight's countdown.
	const daysOut = Math.max(1, gamesRemaining - 1);
	const gamesOut =
		proDay === undefined
			? undefined
			: (await loadCollegeGamesOut(undefined, proDay + 1))(tid, daysOut);
	return { daysOut, gamesOut };
};
