import { PHASE } from "../../../common/constants.ts";
import { league } from "../index.ts";
import { idb } from "../../db/index.ts";
import {
	local,
	lock,
	sim,
	toUI,
	updatePhase,
	updatePlayMenu,
	updateStatus,
	g,
	logEvent,
} from "../../util/index.ts";
import type { Conditions, Phase, PhaseReturn } from "../../../common/types.ts";
import { getGlobalSettings } from "../../util/getGlobalSettings.ts";
import { getPhaseShown } from "../../util/liveGameGate.ts";
import { liveSpoilerGids } from "../../util/liveSpoilers.ts";
import { processScheduledEvents } from "./processScheduledEvents.ts";
import { settleBets } from "../sportsbook/bets.ts";
import { refreshCalendarDaysNow } from "../game/refreshCalendarDays.ts";
import { autoPlayStopsAt, cleanupAutoPlay } from "../league/autoPlay.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { smartColaOptOuts } from "../smartCpu/colaOptOut.ts";
import { smartTradeWindow } from "../smartCpu/market.ts";
import { planPlayThrough } from "../smartCpu/playThrough.ts";

const save = async () => {
	// (An online league's is saved once it is queued for the room, and filled for
	// the new season then: savesWait in db/Cache.ts.)
	if (idb.cache.dirty && !idb.cache.savesWait) {
		await updateStatus("Saving...");
		await idb.cache.flush();
	}
};

/**
 * Common tasks run after a new phrase is set.
 *
 * This updates the phase, executes a callback, and (if necessary) updates the UI. It should only be called from one of the NewPhase* functions defined below.
 *
 * @memberOf core.phase
 * @param {number} phase Integer representing the new phase of the game (see other functions in this module).
 * @param {string=} url Optional URL to pass to api.realtimeUpdate for redirecting on new phase. If undefined, then the current page will just be refreshed.
 * @param {Array.<string>=} updateEvents Array of strings.
 * @return {Promise}
 */
const finalize = async (
	phase: Phase,
	conditions: Conditions,
	{ redirect, updateEvents = [] }: PhaseReturn,
) => {
	// Set phase before saving to database
	await league.setGameAttributes({
		phase,
	});

	// On the NBA calendar: injuries' days and games as the playoffs start,
	// from their first night (refreshCalendarDays.ts).
	if (phase === PHASE.PLAYOFFS) {
		await refreshCalendarDaysNow();
	}

	// The smart CPU's calls on its hurt players for the first games of the
	// stretch now on the schedule, before any line is quoted for them
	// (smartCpu/playThrough.ts).
	if (phase === PHASE.PLAYOFFS || phase === PHASE.REGULAR_SEASON) {
		await planPlayThrough();
	}

	// The smart CPU trades as some offseason phases open, before the
	// save below.
	if (smartVanillaOn()) {
		await smartTradeWindow();
		// COLA: whether each CPU team sits out the draw, before anyone runs it.
		await smartColaOptOuts();
	}

	let saved = false;
	if (phase === PHASE.PRESEASON) {
		// Fill only in preseason, because not much changes before then
		await save();
		saved = true;
		await idb.cache.fill();
	} else if (!local.autoPlayUntil && phase !== PHASE.AFTER_TRADE_DEADLINE) {
		// Flush on other phase changes only outside of auto play, except never for trade deadline one cause who cares
		await save();
		saved = true;
	}

	await lock.set("newPhase", false);
	await updatePhase();

	// If we're still simming games during a trade deadline phase change, no need to update status/menu because the next game will invalidate it. This removes some flicker
	if (phase !== PHASE.AFTER_TRADE_DEADLINE || !sim.isActive()) {
		await updatePlayMenu();
		await updateStatus();
	}

	updateEvents.push("newPhase");

	// Settle any sportsbook futures whose outcome this phase change decided
	// (division/win totals at playoffs, champion/conference after them, awards
	// before the draft). No-op if nothing is bettable. See core/sportsbook.
	try {
		await settleBets(conditions);
	} catch (error) {
		console.error("Sportsbook settlement failed", error);
	}

	if (
		phase === PHASE.PRESEASON ||
		phase === PHASE.DRAFT_LOTTERY ||
		phase === PHASE.FREE_AGENCY
	) {
		// Needs to be here rather than in newPhasePreseason so g.season is set correctly and wrapped game attributes will therefore update correctly.
		await processScheduledEvents(g.get("season"), phase, conditions);
	}

	// Redirect if no auto play and if the user wants this redirect
	let redirectToNewURL = false;
	// (Not while the app is still showing the phase before, for a game being
	// played live: its page would give the game away. The link waits for it.)
	const phaseHeld = (await getPhaseShown()) !== phase;
	if (redirect !== undefined && !local.autoPlayUntil && !phaseHeld) {
		const globalSettings = await getGlobalSettings();

		if (globalSettings.phaseChangeRedirects.includes(phase)) {
			redirectToNewURL = true;
		}
	}

	// await is needed on these toUI calls, otherwise when auto playing two quick phase updates could happen in a row, and then the worker view might not be called until the phase has advanced twice, and then some updateEvents checks for a specific newPhase phase might be missed
	if (redirectToNewURL && redirect !== undefined) {
		await toUI("realtimeUpdate", [updateEvents, redirect.url], conditions);
		// This will refresh the url above inadvertently, because there is no way currently to say "refresh tabs except the one in conditions"
		await toUI("realtimeUpdate", [updateEvents]);
	} else {
		await toUI("realtimeUpdate", [updateEvents]);

		if (redirect !== undefined && !local.autoPlayUntil) {
			await logEvent({
				type: "info",
				text: `<a href="${redirect.url}">${redirect.text}</a>`,
				gids: phaseHeld ? [...liveSpoilerGids()] : undefined,
				saveToDb: false,
			});
		}
	}

	// Save a reference, since local.autoPlayUntil might be cleared during an await below, if the user stops auto play
	const autoPlayUntil = local.autoPlayUntil;
	if (autoPlayUntil) {
		if (autoPlayStopsAt(autoPlayUntil, g.get("season"), phase)) {
			if (!saved) {
				await save();
				await updateStatus();
			}
			console.log(
				`Auto play done in ${(Date.now() - autoPlayUntil.start) / 1000} seconds`,
			);
			cleanupAutoPlay();
			await updatePlayMenu();
		} else if (!autoPlayUntil.byStep) {
			await league.autoPlay(conditions);
		}
	}
};

export default finalize;
