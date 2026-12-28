// THE LEAGUE'S DAY UNDER AUTO PLAY'S REAL CLOCK (common/leagueClock.ts), for
// the device in charge of simming: which day it is and when its games tip
// (getClockDay), the games that have tipped simmed (simTips), and the day
// ended at the clock's midnight (closeClockDay) - or in the playoffs, once
// every user's own game is played and every live one over (ClockWaits). The
// scheduler decides when (ui/util/autoPlayScheduler.ts); nothing here looks at
// the time.

import { PHASE } from "../../../common/constants.ts";
import { isCollegeGid } from "../../../common/college.ts";
import {
	clockFrom,
	playoffClockTo,
	type ClockDay,
	type ClockWaits,
	type LeagueClock,
} from "../../../common/leagueClock.ts";
import type { PreviewDay } from "../../../common/autoPlayPreview.ts";
import type { Conditions, ScheduleGame } from "../../../common/types.ts";
import { orderBy } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import getSchedule from "../season/getSchedule.ts";
import { scheduleTips, setTips } from "../season/setTips.ts";
import { waitedForTids } from "../sync/absentGms.ts";
import { getAutoPlayPreview } from "../sync/autoPlayDays.ts";
import { getLiveHold } from "../sync/liveBroadcastHook.ts";
import { dayUnderWay } from "../sync/tradeDeadlineGate.ts";
import play, { closeDay } from "./play.ts";

// The teams whose games wait for their users: everybody's team without "Sim
// my games at tip", but for GMs nobody waits for.
const waitingTids = async () => {
	const tids = new Set<number>();
	for (const tid of waitedForTids()) {
		if ((await idb.cache.teams.get(tid))?.simAtTip !== true) {
			tids.add(tid);
		}
	}
	return tids;
};

// Today's games still to play, with their tips, and whether each is simmed as
// it tips.
const gamesWithTips = async (today: ScheduleGame[]) => {
	const waiting = await waitingTids();
	const tips = await scheduleTips(today);
	const games: {
		gid: number;
		homeTid: number;
		awayTid: number;
		tip: number;
		atTip: boolean;
	}[] = [];
	for (const { gid, homeTid, awayTid } of today) {
		const tip = tips.get(gid);
		if (tip !== undefined) {
			games.push({
				gid,
				homeTid,
				awayTid,
				tip,
				atTip: !waiting.has(homeTid) && !waiting.has(awayTid),
			});
		}
	}
	return games;
};

const tipsToSim = async (today: ScheduleGame[]) =>
	(await gamesWithTips(today)).filter(({ atTip }) => atTip);

// The games of the day in front of the league still to tip, first to last.
export const getGamesToTip = async (day: PreviewDay | undefined) =>
	!day || day.held || day.collegeOnly || day.tradeDeadline
		? []
		: orderBy(await gamesWithTips(await getSchedule(true)), ["tip", "gid"]);

// What tonight waits for before it ends, in the playoffs.
const nightWaits = async (today: ScheduleGame[]): Promise<ClockWaits> => {
	const users = await waitingTids();
	const tids = new Set(
		today.flatMap(({ homeTid, awayTid }) => [homeTid, awayTid]),
	);
	const live = getLiveHold();
	for (const gid of live?.byHand ?? []) {
		for (const { tid } of (await idb.cache.games.get(gid))?.teams ?? []) {
			tids.add(tid);
		}
	}
	return {
		tids: [...tids].filter((tid) => users.has(tid)),
		live: live !== undefined,
		...(live?.till !== undefined ? { liveTill: live.till } : {}),
	};
};

// Undefined when the league isn't on days of games: out of season, or the
// season's last day over.
export const getClockDay = async (): Promise<ClockDay | undefined> => {
	const phase = g.get("phase");
	const playoffs = phase === PHASE.PLAYOFFS;
	if (
		__SPORT !== "basketball" ||
		(phase !== PHASE.REGULAR_SEASON &&
			phase !== PHASE.AFTER_TRADE_DEADLINE &&
			!playoffs)
	) {
		return undefined;
	}
	const season = g.get("season");
	const day = (await getAutoPlayPreview()).upcomingDays[0];
	if (!day) {
		// (The playoffs' next night is drawn up as the one before it ends. One
		// that wasn't is drawn up at once, as the end of a night is run.)
		return playoffs
			? {
					key: `${season}:next`,
					begun: true,
					due: true,
					atStop: false,
					fromEt: clockFrom([]),
					tips: [],
					waits: await nightWaits([]),
				}
			: undefined;
	}
	const key = `${season}:${day.day}${day.collegeOnly ? `:${day.date}` : ""}`;
	const due = day.held === true;
	const atStop = day.simStop === true;
	if (day.collegeOnly || day.tradeDeadline) {
		return {
			key,
			begun: false,
			due,
			atStop,
			...(day.collegeOnly ? { collegeOnly: true } : {}),
			fromEt: clockFrom([]),
			tips: [],
			...(playoffs ? { waits: await nightWaits([]) } : {}),
		};
	}

	// The clock starts from all of the day's games, played or not, so it's the
	// same all day.
	const today = due ? [] : await getSchedule(true);
	const allTips = [...(await scheduleTips(today)).values()];
	for (const game of await idb.cache.games.getAll()) {
		if (
			game.season === season &&
			game.day === day.day &&
			game.tip !== undefined &&
			!isCollegeGid(game.gid)
		) {
			allTips.push(game.tip);
		}
	}

	return {
		key,
		begun: due || (await dayUnderWay(day.day)),
		due,
		atStop,
		fromEt: clockFrom(allTips),
		...(playoffs ? { toEt: playoffClockTo(allTips) } : {}),
		tips: (await tipsToSim(today)).map(({ tip }) => tip),
		...(playoffs ? { waits: await nightWaits(today) } : {}),
	};
};

// Sims the day's games that have tipped by `through` on the clock, all as one
// slice of the day, into the file and out to the room - nothing opens here.
// The day's end is left for closeClockDay. leaveOut: a game on its way from
// another device. speed3d: how fast the games' 3D plays.
export const simTips = async (
	{
		key,
		through,
		clock,
		speed3d,
		leaveOut,
	}: {
		key: string;
		through: number;
		clock: LeagueClock;
		speed3d?: number;
		leaveOut?: number;
	},
	conditions: Conditions,
) => {
	const day = await getClockDay();
	if (day?.key !== key || day.due || day.atStop) {
		return;
	}
	// (Rows from before tip times get theirs first, for the box scores.)
	await setTips();
	const gids = (await tipsToSim(await getSchedule(true)))
		.filter(({ gid, tip }) => tip <= through && gid !== leaveOut)
		.map(({ gid }) => gid);
	if (gids.length > 0) {
		await play(1, conditions, undefined, false, {
			gids,
			holdDayClose: true,
			clock,
			speed3d,
		});
	}
};

// Ends the day: its last step when its games are all played, or else what's
// left of it and its end in one. Nothing if it has ended already, or is a
// playoff night that isn't over yet.
export const closeClockDay = async (key: string, conditions: Conditions) => {
	const day = await getClockDay();
	if (
		day?.key !== key ||
		(day.waits && (day.waits.live || day.waits.tids.length > 0))
	) {
		return;
	}
	if (day.due) {
		await closeDay(conditions);
	} else {
		await play(1, conditions);
	}
};
