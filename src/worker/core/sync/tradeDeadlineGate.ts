import { countedThrough } from "../game/classicDays.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getSyncEngine } from "./engineHolder.ts";
import {
	parseSimStopDays,
	stopsOnDay,
	stopsOnNight,
} from "../../../common/simStopDays.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { PHASE } from "../../../common/constants.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import type { ScheduleGame } from "../../../common/types.ts";

// The places the sim stops on purpose.
//
// There are two kinds and they behave identically. The TRADE DEADLINE sits in
// the schedule as a sentinel "game" with both tids set to -3. A DAY STOP is
// just a regular-season day number the league has asked to pause before - day
// 15, say, because that is when the summer's signings become tradeable. Both
// are configured in one League Setting (see common/simStopDays.ts), and an
// empty setting means the sim never stops on its own.
//
// The deadline used to stop the league whether it wanted to or not, and it was
// the only stop that existed. Making it an entry in a list is what lets a room
// pause on the days that actually matter to it, and lets a room that does not
// want the interruption turn it off.
//
// When a stop is configured, it stops:
//
//   - Alone, the sim stops the first time it REACHES the deadline. Pressing
//     play again crosses it, so it costs one click and can never dead-end.
//   - In a shared league it becomes a ready-up gate like the draft or free
//     agency: nobody crosses until every team has said they're done trading,
//     and the crossing is performed by the ready-up evaluator rather than by
//     whoever happens to be simming (see draftReady.ts).
//
// The distinction matters for safety. Gating means the ordinary sim path
// REFUSES to cross, so if the gate were ever active without something able to
// open it the league would be stuck - which is why the gate is armed by
// draftReady itself, from the same lifecycle that runs the evaluator, rather
// than inferred from "is sync connected".

const DEADLINE_TID = -3;

export const isTradeDeadlineGame = (game: ScheduleGame | undefined) =>
	game !== undefined &&
	game.homeTid === DEADLINE_TID &&
	game.awayTid === DEADLINE_TID;

// The deadline sentinel, if it is the very next thing on the schedule.
// getSchedule guarantees the sentinel is alone on its day, so checking the head
// of the day is enough.
export const getTradeDeadlineGame = async (): Promise<
	ScheduleGame | undefined
> => {
	// (Not a row left for a date with no games - season/offDays.ts.)
	const first = (await idb.cache.schedule.getAll()).find(
		(game) => !isOffDay(game.homeTid, game.awayTid),
	);
	return isTradeDeadlineGame(first) ? first : undefined;
};

// What the sim is standing in front of, if anything.
//
// A day stop needs no bookkeeping to say whether it has been crossed: crossing
// it means PLAYING that day, after which the next day on the schedule is a
// different number and the stop is simply no longer pending. That is the whole
// reason a stop is defined as "before day N" rather than "after" - the schedule
// itself remembers, so there is no cleared-list to sync, to migrate, or to get
// out of step between devices.
// `day` is carried on BOTH kinds because the ready-up gate needs a step number
// that increases through the season - see stopStep in draftReady.ts. Without
// it every stop in a season shared one step, and readying up for the first one
// counted as readying up for all of them.
export type SimStopPoint =
	| { kind: "deadline"; gid: number; day: number | undefined }
	// date: its night, on the NBA calendar.
	| { kind: "day"; day: number; date?: string };

// How a stop is named to people: "Trade deadline", "Dec 15", "Day 15".
export const simStopLabel = (stop: SimStopPoint) =>
	stop.kind === "deadline"
		? "Trade deadline"
		: stop.date !== undefined
			? formatGameDate(stop.date, "monthDay")
			: `Day ${stop.day}`;

// The last night played this season, on the NBA calendar (where a date stop
// stands: common/simStopDays.ts) - or a later day with no games already
// lived, in a season built with those (season/offDays.ts).
export const lastNightPlayed = async () => {
	const season = g.get("season");
	let last: string | undefined = countedThrough();
	for (const game of await idb.cache.games.getAll()) {
		if (
			game.season === season &&
			game.date !== undefined &&
			(last === undefined || game.date > last)
		) {
			last = game.date;
		}
	}
	return last;
};

// Whether a day still on the schedule is under way: some of its games played
// already. A day stop is in front of the whole day, so it's behind a day
// that has started (a date stop's lastNightPlayed says the same of a night).
export const dayUnderWay = async (day: number | undefined) => {
	if (day === undefined) {
		return false;
	}
	const season = g.get("season");
	return (await idb.cache.games.getAll()).some(
		(game) =>
			game.season === season && game.day === day && !isCollegeGid(game.gid),
	);
};

// The schedule day of the earliest game still to be played (off-day rows
// aside), or undefined with none left. A day stop's step is its day
// (draftReady's stopStep), so every stop before this day has been played.
export const firstUnplayedDay = async (): Promise<number | undefined> => {
	let first: number | undefined;
	for (const game of await idb.cache.schedule.getAll()) {
		if (
			!isOffDay(game.homeTid, game.awayTid) &&
			game.day !== undefined &&
			(first === undefined || game.day < first)
		) {
			first = game.day;
		}
	}
	return first;
};

export const getPendingSimStop = async (): Promise<
	SimStopPoint | undefined
> => {
	const stops = parseSimStopDays(g.get("simStopDays"));
	if (!stops.deadline && stops.days.length === 0 && stops.dates.length === 0) {
		return undefined;
	}

	// (Not a row left for a date with no games - season/offDays.ts.)
	const schedule = (await idb.cache.schedule.getAll()).filter(
		(game) => !isOffDay(game.homeTid, game.awayTid),
	);
	const first = schedule[0];
	if (!first) {
		return undefined;
	}

	if (isTradeDeadlineGame(first)) {
		return stops.deadline
			? { kind: "deadline", gid: first.gid, day: first.day }
			: undefined;
	}
	if (
		!(stopsOnDay(stops, first.day) && !(await dayUnderWay(first.day))) &&
		!(
			stops.dates.length > 0 &&
			first.day !== undefined &&
			stopsOnNight(stops, first.date, await lastNightPlayed(), g.get("season"))
		)
	) {
		return undefined;
	}

	return {
		kind: "day",
		day: first.day!,
		...(first.date !== undefined ? { date: first.date } : {}),
	};
};

// A one-shot permission to cross the next stop, held on THIS DEVICE only and
// consumed by the first sim that meets one.
//
// Two things need it and both are a deliberate act by a person or by the room:
// the ready-up evaluator, whose way of crossing a day stop is to play that day
// through the ordinary sim path; and a user who was shown exactly who has not
// readied up and chose "Advance anyway" (see ui/util/confirmPlayMenuAdvance).
// Nothing else can set it, and it does not survive the sim it was granted for.
let crossNextStop = false;

export const allowCrossingNextSimStop = () => {
	crossNextStop = true;
};

export const clearCrossingNextSimStop = () => {
	crossNextStop = false;
};

export const consumeCrossingNextSimStop = () => {
	const allowed = crossNextStop;
	crossNextStop = false;
	return allowed;
};

// Armed by setupDraftReady and disarmed by teardownDraftReady, so it is true
// exactly when there is an evaluator able to cross the deadline. Anything less
// direct - "sync is connected", say - risks a state where the sim refuses to
// cross and nothing else can either.
let gateActive = false;

export const setTradeDeadlineGateActive = (active: boolean) => {
	gateActive = active;
	if (!active) {
		lastNotifiedKey = undefined;
	}
};

export const isTradeDeadlineGateActive = () => gateActive;

// THE ROOM HAS READIED UP, AND THE DAY IS LEFT TO THE TIMER.
//
// In the regular season, a stop on a day with games is not played the moment
// the last team readies up. The ready-up goes away, the auto play countdown
// comes back, and the day is played by the room's ordinary sim when it hits
// zero - Alex, 2026-11-25. So once the room has agreed, the ordinary sim path
// must be let across that one stop, by whoever is in charge of simming.
//
// Whether the room has agreed is the ready-up evaluator's to say (it holds
// everyone's ready entries and knows whether a timer is running - see
// timerCrossesStop in draftReady.ts), so it registers the question here rather
// than this module importing it. Asked when the sim is, never cached: nothing
// to go stale or to clear when the day is played, after which the stop is
// simply no longer pending.
let roomAgreedCheck: ((stop: SimStopPoint) => boolean) | undefined;

export const setRoomAgreedToStopCheck = (
	check: ((stop: SimStopPoint) => boolean) | undefined,
) => {
	roomAgreedCheck = check;
};

// FRESH WORD FROM THE SERVER BEFORE A SIM IS TURNED AWAY AT A STOP.
//
// What roomAgreedCheck answers from is the ready-up listener's last delivery -
// and right after connecting (coming back to the app, a reconnect) there is no
// delivery yet, or iOS has parked the stream. Alex 2026-12-06: the whole room
// had readied up, the countdown was back, and Play was refused for about a
// minute with "the league sims on once every team has readied up" until the
// listener spoke. So a sim standing at a stop asks the server first (the
// evaluator registers how, see draftReady.ts). One small read, and only when a
// stop is actually in front of the sim. `force` false asks only while nothing
// is known yet - for the auto play preview, which the screen reads often.
// Answers whether the room's ready-ups are known at all afterwards.
let roomReadyRefresher: ((force: boolean) => Promise<boolean>) | undefined;
let roomReadyKnown: (() => boolean) | undefined;

export const setRoomReadyRefresher = (
	refresher: ((force: boolean) => Promise<boolean>) | undefined,
	known: (() => boolean) | undefined,
) => {
	roomReadyRefresher = refresher;
	roomReadyKnown = known;
};

// True when this device knows where the room's ready-ups stand.
export const refreshRoomReadyForStop = async (
	force: boolean,
): Promise<boolean> => {
	if (!gateActive || !roomReadyRefresher) {
		return true;
	}
	try {
		return await roomReadyRefresher(force);
	} catch {
		// No answer: decide on what the listener last said, as before.
		return roomReadyKnown?.() ?? true;
	}
};

export const roomLeftStopToSim = (stop: SimStopPoint | undefined) =>
	gateActive &&
	stop !== undefined &&
	roomAgreedCheck !== undefined &&
	roomAgreedCheck(stop);

// Should the sim stop rather than cross?
//
// `start` is true only when a play-menu action began this sim, false for the
// recursive day-after-day continuation. Alone, that is the whole rule: stop on
// arrival, cross on the next press. Gated, the answer is always stop unless
// this device has been given the one-shot permission above - so the room
// crosses by readying up, and a person crosses by being told who they are
// stepping over and saying yes anyway. Simming harder, on its own, is still not
// a way around anybody. `stop` is the stop in front of the sim: one the room
// has readied up for and left to the timer is crossed like any other day.
export const shouldStopAtSimStop = (start: boolean, stop?: SimStopPoint) => {
	if (consumeCrossingNextSimStop()) {
		return false;
	}
	if (roomLeftStopToSim(stop)) {
		return false;
	}
	return gateActive || !start;
};

// The same question asked by a SINGLE-GAME sim (Sim one game / Watch game).
//
// A single game is never the act that crosses a stop - crossing is a decision
// about the DAY, made by the room readying up or a person choosing "Advance
// anyway", and the one-shot permission above belongs to the full-day sim that
// decision launched. This deliberately does not consult (and so can never
// CONSUME) that permission: a "Sim my game" press racing the ready-up advance
// used to eat the advance's one-shot, leaving the advance to stop at the very
// gate it was sent to cross - and then falsely complete its claim, sealing the
// step while the whole room showed ready. So: gated, a single game simply
// waits with everyone else; ungated (solo league), it plays - same as before,
// when a fresh press never stopped. Once the room has readied up and left the
// day to the timer, it is a day like any other, own games included.
export const singleGameWaitsAtSimStop = (stop?: SimStopPoint) =>
	gateActive && !roomLeftStopToSim(stop);

// Fires once per stop, from the device that reached it - which is the one
// simming, so there is exactly one of it and no need for the
// smallest-client-id election the holdout nudge uses. Cleared when the gate is
// disarmed so a reconnect in a later season announces again.
//
// Short on purpose (Alex, 2026-11-25): the stop as the title, and the ask.
let lastNotifiedKey: string | undefined;

export const notifySimStopArrived = async (what: string) => {
	const engine = getSyncEngine();
	if (!engine) {
		return;
	}

	const key = `${g.get("lid")}|${g.get("season")}|${what}`;
	if (key === lastNotifiedKey) {
		return;
	}
	lastNotifiedKey = key;

	try {
		await engine.publishNotification({
			title: what,
			body: "Ready up to advance.",
			targetTids: null,
			path: "trade",
		});
	} catch {
		// A missed announcement is harmless, and the ready-up control shows the
		// same thing. Clear the key so a later attempt can retry.
		lastNotifiedKey = undefined;
	}
};

// A sim has just finished on this device: if it left the league standing in
// front of a regular-season stop the room must ready up for, tell everyone.
//
// This is the moment the ready-up appears, and the device that simmed is the
// one sender. Waiting for a sim to be REFUSED at the stop, as it used to,
// meant no push at all under auto play, which pauses in front of a stop
// without asking the sim to run.
export const announcePendingSimStop = async () => {
	if (!gateActive) {
		return;
	}
	const phase = g.get("phase");
	if (phase !== PHASE.REGULAR_SEASON && phase !== PHASE.AFTER_TRADE_DEADLINE) {
		return;
	}
	const stop = await getPendingSimStop();
	if (!stop || roomLeftStopToSim(stop)) {
		return;
	}
	await notifySimStopArrived(simStopLabel(stop));
};
