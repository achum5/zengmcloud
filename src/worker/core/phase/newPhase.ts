import { PHASE, WEBSITE_ROOT } from "../../../common/constants.ts";
import { recordPhaseForensics } from "./phaseForensics.ts";
import finalize from "./finalize.ts";
import { refreshCalendarDaysForNewSeason } from "../game/refreshCalendarDays.ts";
import { tradableOnForPreseason } from "../game/tradableOn.ts";
import { nbaCalendarLeague } from "../game/calendarTicks.ts";
import newPhasePreseason from "./newPhasePreseason.ts";
import newPhaseRegularSeason from "./newPhaseRegularSeason.ts";
import newPhaseAfterTradeDeadline from "./newPhaseAfterTradeDeadline.ts";
import newPhasePlayoffs from "./newPhasePlayoffs.ts";
import newPhaseBeforeDraft from "./newPhaseBeforeDraft.ts";
import newPhaseDraft from "./newPhaseDraft.ts";
import newPhaseAfterDraft from "./newPhaseAfterDraft.ts";
import newPhaseResignPlayers from "./newPhaseResignPlayers.ts";
import newPhaseFreeAgency from "./newPhaseFreeAgency.ts";
import newPhaseFantasyDraft from "./newPhaseFantasyDraft.ts";
import newPhaseExpansionDraft from "./newPhaseExpansionDraft.ts";
import {
	g,
	helpers,
	lock,
	logEvent,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { syncDebugLog } from "../sync/debugLog.ts";
import { holdRoomForAdvance } from "../sync/advanceLease.ts";
import type { Conditions, Phase } from "../../../common/types.ts";
import { cleanupAutoPlay } from "../league/autoPlay.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { endOffers } from "../trade/offers.ts";
import { tradesBlocked } from "../../../common/tradesBlocked.ts";
import { beginPhase, endPhase } from "../collegeLevel/speedLog.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { runAfterActionHook } from "../sync/afterActionHook.ts";
import { InvalidPlayoffSettingsError } from "../season/genPlayoffSeries.ts";

// What anything sent in the middle of one goes up as (changeTracker.advanceLabel).
const PHASE_WINDOW = "playMenu.day";

/**
 * Set a new phase of the game.
 *
 * @memberOf core.phase
 * @param {number} phase Numeric phase ID. This should always be one of the PHASE.* variables defined in globals.js.
 * @param {} extra Parameter containing extra info to be passed to phase changing function. Currently only used for newPhaseFantasyDraft.
 * @return {Promise}
 */
const newPhase = async (phase: Phase, conditions: Conditions, extra?: any) => {
	// Prevent at least some cases of code running twice
	if (phase === g.get("phase")) {
		return;
	}

	if (g.get("phase") < 0) {
		throw new Error(
			"Can't call newPhase when expansion/fantasy draft is in progress",
		);
	}

	// The room's busy mark renewed before a phase change: its front offices
	// may hold the worker for minutes (sync/advanceLease.ts).
	await holdRoomForAdvance();

	// Durable forensics BEFORE the work: every local phase change leaves a
	// trace that survives the tab, attributed to the API action that ran it.
	// A remote phase change never comes through here, so an entry means this
	// device did it itself. See phaseForensics.ts for the incident behind this.
	await recordPhaseForensics(phase);

	const doPhaseChange = {
		[PHASE.PRESEASON]: newPhasePreseason,
		[PHASE.REGULAR_SEASON]: newPhaseRegularSeason,
		[PHASE.AFTER_TRADE_DEADLINE]: newPhaseAfterTradeDeadline,
		[PHASE.PLAYOFFS]: newPhasePlayoffs,
		[PHASE.DRAFT_LOTTERY]: newPhaseBeforeDraft,
		[PHASE.DRAFT]: newPhaseDraft,
		[PHASE.AFTER_DRAFT]: newPhaseAfterDraft,
		[PHASE.RESIGN_PLAYERS]: newPhaseResignPlayers,
		[PHASE.FREE_AGENCY]: newPhaseFreeAgency,
		[PHASE.FANTASY_DRAFT]: newPhaseFantasyDraft,
		[PHASE.EXPANSION_DRAFT]: newPhaseExpansionDraft,
	};

	if (lock.get("newPhase")) {
		logEvent(
			{
				type: "error",
				text: "Phase change already in progress.",
				saveToDb: false,
			},
			conditions,
		);
	} else {
		// A phase change is captured for an online league as a sim's days are,
		// whoever runs it: with the way back, for when another device's is in the
		// room first (sync/v2/moves.ts).
		changeTracker.beginSim(PHASE_WINDOW);
		let failed = false;
		try {
			// While this lock is held, don't await toUI("realtimeUpdate") from anywhere in the phase change code, or anywhere else that could block setting the newPhase lock to false. Views wait for the newPhase lock to be released before running and newPhase waits for the views to all finish, so that could deadlock.
			await lock.set("newPhase", true);

			if (phase !== PHASE.AFTER_TRADE_DEADLINE) {
				// After trade deadline is so fast that it's not worth the flicker, maybe applies to others too sometimes
				await updateStatus("Processing...");
			}
			await updatePlayMenu();

			// Trading reopened after the deadline is for that stretch only.
			if (g.get("tradesAfterDeadline")) {
				await setGameAttributes({ tradesAfterDeadline: false });
			}

			if (tradesBlocked(phase, false)) {
				await endOffers();
			}

			if (doPhaseChange[phase]) {
				// (The Speed Log page's log, when on.)
				beginPhase(phase);
				const result = await doPhaseChange[phase](conditions, extra);

				// A late-season signing's three months, run out over the summer.
				if (phase === PHASE.PRESEASON) {
					await tradableOnForPreseason();
				}

				// On the NBA calendar, injuries and trade waits carried through the
				// offseason read as days of the coming season.
				if (phase <= PHASE.PRESEASON || phase > PHASE.PLAYOFFS) {
					await refreshCalendarDaysForNewSeason(nbaCalendarLeague());
				}

				await finalize(phase, conditions, result);
				await endPhase(phase);
			} else {
				throw new Error(`Unknown phase number ${phase}`);
			}
		} catch (error) {
			failed = true;
			const handleError = async ({
				rejectAutoPlay,
				text,
			}: {
				// Rejecting the auto play promise means the error will be logged as unhandled
				rejectAutoPlay: boolean;
				text: string;
			}) => {
				logEvent(
					{
						type: "error",
						text,
						saveToDb: false,
						persistent: true,
					},
					conditions,
				);
				cleanupAutoPlay(rejectAutoPlay ? error : undefined);
				await lock.set("newPhase", false);
				await updatePlayMenu();
				await updateStatus();
			};

			if (error instanceof InvalidPlayoffSettingsError) {
				// Not a bug, the user's settings just don't work for the teams in the league. So tell the user how to fix it, rather than treating it as an unexpected error
				await handleError({
					rejectAutoPlay: false,
					text: `<p>Invalid playoff settings: ${error.message}</p><p>You can change playoff settings on the <a href="${helpers.leagueUrl(["settings"])}">League Settings</a> page.</p>`,
				});
			} else {
				// The toast only shows error.message; mirror the full stack into the
				// page console (via the sync debug log) so a crash in the field is
				// diagnosable from a pasted console log.
				console.error("Critical error during phase change", error);
				syncDebugLog("phase:critical-error", {
					toPhase: phase,
					fromPhase: g.get("phase"),
					season: g.get("season"),
					message: (error as Error).message,
					stack: (error as Error).stack,
				});
				await handleError({
					rejectAutoPlay: true,
					text: `<p>Critical error during phase change:</p><p>${error.message}</p><a href="https://${WEBSITE_ROOT}/manual/debugging/"><b>Read this to learn about debugging.</b></a>`,
				});
				throw error;
			}
		} finally {
			await changeTracker.savesStarted();
			changeTracker.endSim(PHASE_WINDOW);
			if (failed) {
				// An online league doesn't get half of one.
				await runAfterActionHook("playMenu", "day", { failed });
			}
		}
	}
};

export default newPhase;
