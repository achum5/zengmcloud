import { PHASE } from "../../../common/constants.ts";
import type { AutoPlayPreviewData } from "../../../common/autoPlayPreview.ts";
import {
	parseSimStopDays,
	stopsOnDay,
	stopsOnNight,
} from "../../../common/simStopDays.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { collegeOnlyDates } from "../collegeLevel/proDays.ts";
import { dueThisSeason } from "../game/dayClose.ts";
import { season } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	dayUnderWay,
	getPendingSimStop,
	lastNightPlayed,
	refreshRoomReadyForStop,
	roomLeftStopToSim,
} from "./tradeDeadlineGate.ts";

// A preview of the upcoming season calendar for the Auto Play scheduler: one
// entry per scheduled day (games on it, plus whether it's the trade deadline or
// All-Star day), the game-days each "sim day/week/month" advances, and a note for
// when the current phase's schedule runs out. The UI overlays the real-clock fire
// schedule on this to show exactly which league days each auto-sim will cover,
// and the league glance (glance.ts) does the same for readers outside the game.
export const getAutoPlayPreview = async (): Promise<AutoPlayPreviewData> => {
	const phase = g.get("phase");

	const schedule = await season.getSchedule();
	const byDay = new Map<
		number,
		{
			day: number;
			date?: string;
			numGames: number;
			tradeDeadline: boolean;
			allStar: boolean;
			// The league has asked the sim to pause before this day - see
			// common/simStopDays.ts. Marked here rather than worked out in the UI so
			// the scheduler and the worker can never disagree about where a stop is.
			simStop: boolean;
			// A date only college plays on, a sim day of its own before the pro
			// day `day` (collegeLevel/proDays.ts collegeOnlyDates).
			collegeOnly?: boolean;
			held?: boolean;
		}
	>();
	const stops = parseSimStopDays(g.get("simStopDays"));
	for (const item of schedule) {
		if (item.day === undefined) {
			continue;
		}
		let entry = byDay.get(item.day);
		if (!entry) {
			entry = {
				day: item.day,
				...(item.date !== undefined ? { date: item.date } : {}),
				numGames: 0,
				tradeDeadline: false,
				allStar: false,
				simStop: stopsOnDay(stops, item.day),
			};
			byDay.set(item.day, entry);
		}
		if (item.homeTid === -3 && item.awayTid === -3) {
			entry.tradeDeadline = true;
			if (stops.deadline) {
				entry.simStop = true;
			}
		} else if (item.homeTid === -1 && item.awayTid === -2) {
			entry.allStar = true;
		} else if (!isOffDay(item.homeTid, item.awayTid)) {
			entry.numGames += 1;
		}
	}
	const proDays = [...byDay.values()].sort((a, b) => a.day - b.day);
	if (proDays[0]?.simStop && (await dayUnderWay(proDays[0].day))) {
		// (The deadline is a day of its own: nothing of it is ever played.)
		proDays[0].simStop = false;
	}
	// A date stop, on the NBA calendar: before the first night on or after it.
	if (stops.dates.length > 0) {
		let lastNight = await lastNightPlayed();
		for (const entry of proDays) {
			if (entry.tradeDeadline || entry.date === undefined) {
				continue;
			}
			if (stopsOnNight(stops, entry.date, lastNight, g.get("season"))) {
				entry.simStop = true;
			}
			lastNight = entry.date;
		}
	}
	// The dates only college plays on, each a day of its own that One Day
	// stops on (game/play.ts), in front of the pro day they come before -
	// so every sim after one lands where the timer really gets to. A stop
	// on that pro day is checked before them too (stopsAtSimStop).
	const upcomingDays: typeof proDays = [];
	// (A day played but not ended yet still has its own college night to come,
	// with its end - not a date only college plays on.)
	const due = dueThisSeason(g.get("dayCloseDue"), g.get("season"))
		? g.get("dayCloseDue")
		: undefined;
	const collegeOnly = (await collegeOnlyDates()).filter(
		(date) => due?.date === undefined || date > due.date,
	);
	let next = 0;
	for (const entry of proDays) {
		while (
			next < collegeOnly.length &&
			entry.date !== undefined &&
			collegeOnly[next]! < entry.date
		) {
			upcomingDays.push({
				day: entry.day,
				date: collegeOnly[next]!,
				numGames: 0,
				tradeDeadline: false,
				allStar: false,
				simStop: entry.simStop,
				collegeOnly: true,
			});
			next += 1;
		}
		upcomingDays.push(entry);
	}
	// The stop in front of the league that every team has readied up for and
	// left to the timer: the next scheduled sim plays it (tradeDeadlineGate.ts).
	const first = upcomingDays[0];
	if (first?.simStop) {
		const pending = await getPendingSimStop();
		// Nothing heard of the room's ready-ups yet (just connected): ask.
		await refreshRoomReadyForStop(false);
		if (pending?.day === first.day && roomLeftStopToSim(pending)) {
			for (const entry of upcomingDays) {
				if (entry.day !== first.day) {
					break;
				}
				entry.simStop = false;
			}
		}
	}

	// A day played but not ended yet (game/dayClose.ts) is still the next one:
	// the next sim ends it.
	if (due) {
		upcomingDays.unshift({
			day: due.day,
			...(due.date !== undefined ? { date: due.date } : {}),
			numGames: 0,
			tradeDeadline: false,
			allStar: false,
			simStop: false,
			held: true,
		});
	}

	// How many game-days each Play Menu amount advances (mirrors playAmount for the
	// current, playable phase). The actual sim is still capped at the days left.
	const amountDays = {
		day: 1,
		week: __SPORT !== "football" ? 7 : 1,
		month: bySport({ football: 4, default: 30 }),
	};

	let phaseEndNote: string | undefined;
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		phaseEndNote = "Regular season ends, playoffs begin";
	} else if (phase === PHASE.PLAYOFFS) {
		phaseEndNote = "Playoffs end";
	}

	const userTid = g.get("userTid");
	const userTeam =
		g.get("userTids").includes(userTid) && !g.get("spectator")
			? await idb.cache.teams.get(userTid)
			: undefined;

	return {
		phase,
		season: g.get("season"),
		upcomingDays,
		amountDays,
		phaseEndNote,
		...(userTeam ? { simAtTip: userTeam.simAtTip ?? false } : {}),
	};
};
