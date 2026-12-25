// Phase ready-up: in a synced league, certain shared advances only happen once
// EVERY user-controlled team has readied up. Each device publishes its own
// ready state ("ready through step N of the current stage") to a shared
// control doc; readiness is counted PER TEAM (any of a user's devices covers
// their team), so someone with the app open on two devices can't deadlock or
// double-count the room.
//
// Gated stages, each with its own notion of a "step":
//   - PRESEASON: one step - start the regular season.
//   - DRAFT_LOTTERY: one step - advance past the lottery (the lottery itself
//     still runs, inside the phase change if it wasn't revealed manually). In a
//     league with a server of its own the lottery is a step before that one,
//     and either can be for a time of day or a commissioner instead
//     (draftNight.ts).
//   - DRAFT: each pick is a step (overall pick number). A pick on the clock
//     belonging to a HUMAN team never auto-advances - that user drafting IS
//     their ready (runPicks pauses on user picks regardless, as a second line
//     of defense).
//   - REGULAR_SEASON / AFTER_TRADE_DEADLINE: not gated in general - only when
//     a configured SIM STOP is the next thing on the schedule, which is either
//     a day the league asked to pause before or the trade-deadline sentinel.
//     Each stop is its own gate and its step is the schedule day it sits on,
//     so readying up for one is not readying up for the next (see stopStep).
//     See tradeDeadlineGate.ts for why the ordinary sim path refuses to cross
//     while this is live. A day with games, with the room's auto play timer
//     running, is not run here at all once everyone is ready: it goes back to
//     the timer (see timerCrossesStop).
//   - RESIGN_PLAYERS: one step - start free agency.
//   - FREE_AGENCY: each day is a step, so you can ready through "N days left"
//     or the end of free agency (which rolls into the preseason on its own).
//
// When all teams are ready for the next step, every connected device races for
// an atomic claim (a Firestore transaction); exactly one wins and runs exactly
// one step. The winner re-verifies a live connection and re-fetches the log
// head before claiming, so a device that missed another device's advance can't
// re-run the same step, and the claim carries a lease so a winner that crashes
// mid-advance unblocks the room. Every advance runs inside a capture window
// and publishes through the normal afterAction pipeline - identical to the
// simmer doing it by hand.

import { PHASE } from "../../../common/constants.ts";
import { helpers } from "../../../common/helpers.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { g, local, lock, sim, toUI } from "../../util/index.ts";
import { NotEnoughTeamsError } from "../draft/genOrder.ts";
import getOrder from "../draft/getOrder.ts";
import runPicks from "../draft/runPicks.ts";
import newPhase from "../phase/newPhase.ts";
import freeAgentsPlay from "../freeAgents/play.ts";
import playGames from "../game/play.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { runAfterActionHook } from "./afterActionHook.ts";
import {
	advanceLeaseMs,
	beginRoomAdvance,
	endRoomAdvance,
	holdRoomForAdvance,
} from "./advanceLease.ts";
import { syncDebugLog } from "./debugLog.ts";
import {
	clearReadyPosition,
	clearStepClaim,
	currentStepClaim,
	setReadyPosition,
	setStepClaim,
	stepClaimQuiet,
	type ReadyPosition,
} from "./stepClaim.ts";
import { onTheClockNews, teamPlace } from "./newsNotices.ts";
import { hasDiscord } from "./discordRoom.ts";
import { nudgeId, stageKeyNow } from "./nudgeId.ts";
import { stillSyncOwner, syncRunId } from "./instanceOwner.ts";
import { runIsGone } from "./runAlive.ts";
import { StepTurns, type TurnOutcome } from "./stepTurn.ts";
import { claimBeatWatch } from "./claimBeat.ts";
import { startStepBeat, stopStepBeat } from "./stepBeat.ts";
import type { StepHold } from "./v2/stepHold.ts";
import { deviceAway } from "./pageVisibility.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import {
	allowCrossingNextSimStop,
	clearCrossingNextSimStop,
	firstUnplayedDay,
	getPendingSimStop,
	getTradeDeadlineGame,
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
	type SimStopPoint,
} from "./tradeDeadlineGate.ts";
import { isWaitedFor, nobodyIsWaitedFor, waitedForTids } from "./absentGms.ts";
import {
	getRoomAutoPlay,
	getRoomAutoPlayNextRunAt,
	TIMER_OVERDUE_GRACE_MS,
} from "./roomAutoPlayClock.ts";
import {
	draftHeld,
	draftStartsBy,
	holdLottery,
	isServed,
	lotteryAhead,
	setDraftNow,
	skipPick,
} from "./draftNight.ts";
import { scheduleGlance } from "./glance.ts";
import { simmedByServer, wakeIfWaiting } from "./leagueServer.ts";
import type { DraftReadyEntry, SyncTransport } from "./types.ts";
import type { DraftPick, MpPhaseReady, Phase } from "../../../common/types.ts";

const EVALUATE_INTERVAL_MS = 2000;

// How often the server is asked for the ready doc while a stage is gated (see
// probeReady), how long that read may take, how long after a dead listener a
// new one is built, and how long after this device publishes its own ready
// the server's copy is let catch up before it is compared.
const READY_PROBE_MS = 15_000;
// Sooner while nothing has been heard at all (just connected): until then the
// ready-up is off the screen and a sim at a stop is turned away.
const READY_UNKNOWN_PROBE_MS = 3000;
const READY_PROBE_TIMEOUT_MS = 8000;
const READY_RESUBSCRIBE_MS = 5000;
const READY_PUBLISH_SETTLE_MS = 5000;

// How long an advance claim blocks other devices from claiming the same step.
// Generous vs a single step (a second or two) so it only matters as crash
// recovery for a claimant that died mid-advance. Longer with the smart CPU,
// whose front offices can hold the worker for minutes within one step - a
// draft pick, a free agency day, a phase's market (advanceLease.ts).
const CLAIM_LEASE_MS = 90_000;

// How long a step that ran waits for the room to take its version before the
// turn ends with it still to go up (stepTurn.ts "unsent"). The page beats
// meanwhile; a version the room takes after that still saves the step.
const STEP_ACCEPT_WAIT_MS = 2 * 60_000;

// Free-agency steps are derived from daysLeft (which counts DOWN) so they
// increase as days sim; the base just keeps them positive.
const FA_STEP_BASE = 1000;

// A SIM STOP'S STEP NUMBER, AND WHY IT IS NOT JUST 1.
//
// A ready entry says "ready through step N of this stage", and a team counts as
// ready while N >= the step in front of the room. Every other stage keeps that
// honest by making steps INCREASE - draft picks, free-agency days - so an entry
// stops covering once the room moves past what you actually agreed to.
//
// The regular season used 1 for every stop, and a stage key is only
// season-and-phase, so one ready entry satisfied every stop for the rest of the
// season: a league that paused on day 15 and again at the deadline arrived at
// the deadline with everybody already showing ready, having agreed to nothing.
// Reported from a live league, and the reason this function exists.
//
// The schedule day is the monotonic number that was already there. Day stops
// use it directly; the deadline uses the day its sentinel sits on, which is
// always past every day stop that can still be pending in the same phase
// (crossing it changes phase). The sentinel is alone on its day, so a day stop
// and the deadline can never collide on one number.
const DEADLINE_STEP_FALLBACK = 1_000_000;

export const stopStep = (stop: SimStopPoint): number => {
	if (stop.kind === "day") {
		return stop.day;
	}
	// A sentinel with no day is a legacy schedule row. Every device reads the
	// same shared row, so they all fall back to the same number - which is what
	// actually matters here.
	return stop.day ?? DEADLINE_STEP_FALLBACK;
};

// WHEN EVERYONE IS READY FOR A REGULAR-SEASON STOP, WHO PLAYS THE DAY?
//
// It used to be this evaluator, the moment the last team readied up. Alex
// (2026-11-25) would rather the ready-up just went away and the auto play
// countdown came back, with the day played when it hits zero, the way every
// other day of the season is. So a stop is left to the room's ordinary sim
// when:
//
//   - it is a day stop. The trade deadline plays no games, so there is
//     nothing to wait for: it is crossed here, at once, as before.
//   - the room's timer is running: a next sim time is published and not long
//     overdue (the same grace the header countdown gets before it hides - see
//     ui/util/autoPlayCountdownVisible.ts). With no timer there is no
//     countdown to go back to, and nothing would play the day until someone
//     in charge of simming pressed Play, so the day is played here as before.
//
// Asked again on every evaluation and every sim, so a timer switched off after
// the room readied up hands the day straight back to this evaluator.
export const timerCrossesStop = (
	stop: SimStopPoint,
	nextRunAt: number | undefined = getRoomAutoPlayNextRunAt(),
	now: number = roomNow(),
): boolean =>
	stop.kind === "day" &&
	nextRunAt !== undefined &&
	now < nextRunAt + TIMER_OVERDUE_GRACE_MS;

// The overall pick number (1-based across the whole draft) used as the
// "ready through" comparator during the draft.
export const overallPickNumber = (
	dp: { round: number; pick: number },
	numActiveTeams: number,
): number => (dp.round - 1) * numActiveTeams + dp.pick;

// "UNREADY IF A TRADE IS MADE."
//
// A ready is consent to advance from the league as it stood when it was
// given. A league mate's trade can change what that consent was for - the
// pick you were waiting on now belongs to a CPU team that will make it the
// moment the room is ready, with you wanting a word with that team first -
// so a device can ask for its ready to be taken back by the next trade a
// person's team makes (Alex, 12-21). Every ready-up stage, the draft or not.
//
// The entry holds the league's userTradeMark from when it was given
// (DraftReadyEntry.tradeMark), and each trade a person's team makes writes a
// new one in the trade's own change (trade/processTrade.ts). So the entry is
// judged against the league each device has: one that shows the trade -
// the claimant after its catch-up included - sees the new mark with it, and
// no device can count that ready for a step the trade came before. Nothing
// has to reach anyone in time. Trades between CPU teams leave the mark
// alone: they happen inside the steps the room agreed to.
export const leagueTradeMark = (): string => {
	try {
		return g.get("userTradeMark") ?? "";
	} catch {
		return "";
	}
};

// Does a ready entry still stand, trade-wise? Exported for tests.
export const entryStands = (
	entry: DraftReadyEntry,
	tradeMark: string,
): boolean =>
	typeof entry.tradeMark !== "string" || entry.tradeMark === tradeMark;

// Which user teams are covered by a ready entry valid for this stage and the
// next step. Exported for tests.
export const readyTeamTids = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	userTids: number[],
	stageKey: string,
	nextStep: number,
	tradeMark: string = leagueTradeMark(),
): number[] => {
	const covered = new Set<number>();
	for (const entry of Object.values(ready ?? {})) {
		if (
			entry &&
			entry.draftKey === stageKey &&
			typeof entry.untilPick === "number" &&
			entry.untilPick >= nextStep &&
			typeof entry.tid === "number" &&
			userTids.includes(entry.tid) &&
			entryStands(entry, tradeMark)
		) {
			covered.add(entry.tid);
		}
	}
	return [...covered].sort((a, b) => a - b);
};

// The entry behind how far a team is ready (teamReadyThrough), for whoever
// republishes it: it carries the team's choice about trades.
const teamReadyEntry = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	tid: number,
	stageKey: string,
	tradeMark: string = leagueTradeMark(),
): DraftReadyEntry | undefined => {
	let furthest: DraftReadyEntry | undefined;
	for (const entry of Object.values(ready ?? {})) {
		if (
			entry &&
			entry.draftKey === stageKey &&
			entry.tid === tid &&
			typeof entry.untilPick === "number" &&
			entryStands(entry, tradeMark) &&
			(furthest === undefined || entry.untilPick > furthest.untilPick)
		) {
			furthest = entry;
		}
	}
	return furthest;
};
// How far a team is ready: the furthest step any of its devices readied
// through in this stage, and that still stands, or undefined if none has.
const teamReadyThrough = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	tid: number,
	stageKey: string,
): number | undefined => teamReadyEntry(ready, tid, stageKey)?.untilPick;

// The ready map in a form two copies of it can be compared by: every live
// entry, by device, in one order (Firestore hands fields back in any).
export const readyMapKey = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
): string =>
	JSON.stringify(
		Object.entries(ready ?? {})
			.flatMap(([uid, e]) =>
				e
					? [
							[
								uid,
								e.draftKey,
								e.tid,
								e.untilPick,
								e.tradeMark ?? null,
							] as const,
						]
					: [],
			)
			.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
	);

// Everything the evaluator needs to know about the current gated stage:
// UI state pieces plus how to run one step.
type StageInfo = {
	nextStep: number;
	nextLabel: string;
	// The same as what the room is waiting to do: "to start free agency".
	waitingTo: string;
	// Once every team is ready, this step is left to the room's ordinary sim
	// (the auto play timer) instead of being run here - see timerCrossesStop.
	timerCrosses?: boolean;
	onClockUser: boolean;
	// Draft only: the pick on the clock, and its team (may be an AI team).
	onClock?: DraftPick;
	onClockTid?: number;
	waypoints: { step: number; label: string }[];
	options: { step: number; label: string; mine?: boolean }[];
	// What starts with it, where that can be for a time of day or a commissioner
	// (draftNight.ts).
	starts?: "lottery" | "draft";
	// The draft is paused.
	held?: boolean;
	// (`evenTheirs`: a GM's pick too, as the CPU makes one.)
	advance: (evenTheirs?: boolean) => Promise<void>;
};

// The phase advance the draft lottery leads to - mirrors autoPlay's branching
// for repeat-season leagues.
const afterLotteryPhase = (): Phase => {
	const type = g.get("repeatSeason")?.type;
	if (type === "playersAndRosters" || g.get("forceHistoricalRosters")) {
		return PHASE.PRESEASON;
	}
	if (type === "players") {
		return PHASE.RESIGN_PLAYERS;
	}
	return PHASE.DRAFT;
};

// Run a phase change as a ready-up advance: captured + published like any
// other bulk change.
const advancePhase = async (phase: Phase) => {
	changeTracker.beginSim("playMenu.day");
	try {
		await newPhase(phase, {});
	} finally {
		changeTracker.endSim("playMenu.day");
	}
	await runAfterActionHook("playMenu", "day");
};

const asSim = async (
	type: string,
	name: string,
	run: () => Promise<unknown>,
) => {
	changeTracker.beginSim();
	try {
		await run();
	} finally {
		changeTracker.endSim();
	}
	await runAfterActionHook(type, name);
};

const startFantasyDraft = () =>
	asSim("main", "draftPause", () => setDraftNow("started"));

const advanceLottery = async () => {
	try {
		await asSim("main", "draftLottery", holdLottery);
	} catch (error) {
		if (!(error instanceof NotEnoughTeamsError)) {
			throw error;
		}
		// (There's none with so few teams.)
		await advancePhase(PHASE.DRAFT);
	}
};

// A pick by its place in the draft. Those that were skipped come after all of
// the others.
const SKIPPED_STEP_BASE = 100_000;
const pickStep = (dp: DraftPick) =>
	overallPickNumber(dp, g.get("numActiveTeams")) +
	(dp.skipped ? SKIPPED_STEP_BASE : 0);

// The draft order from the pick on the clock on, and that pick being made.
const pickStage = async () => {
	const order = await getOrder();
	const next = order[0];
	if (!next) {
		return undefined;
	}
	return {
		order,
		onClock: next,
		held: (await draftHeld()) !== undefined,
		nextStep: pickStep(next),
		nextLabel: helpers.draftSlot(next.round, next.pick),
		waitingTo: "get to the next pick",
		onClockUser: isWaitedFor(next.tid),
		onClockTid: next.tid,
		advance: async (evenTheirs?: boolean) => {
			changeTracker.beginSim();
			try {
				// The pick this step was claimed for, and only it: if "Sim one
				// pick" on the device in charge made it a moment ago, the step
				// is done, and the pick after it is the room's to agree to.
				await runPicks({ type: "onePick", dpid: next.dpid, evenTheirs });
			} finally {
				changeTracker.endSim();
			}
			await runAfterActionHook("actions", "onePick");
		},
	};
};

const getStageInfo = async (): Promise<StageInfo | undefined> => {
	const phase = g.get("phase");

	if (phase === PHASE.PRESEASON) {
		return {
			nextStep: 1,
			nextLabel: "Start regular season",
			waitingTo: "start the season",
			onClockUser: false,
			waypoints: [],
			options: [],
			advance: () => advancePhase(PHASE.REGULAR_SEASON),
		};
	}

	// Both halves of the regular season. AFTER_TRADE_DEADLINE is the same stage
	// as far as stops are concerned - a league that pauses on a day past the
	// deadline is in that phase when it gets there - and leaving it out armed
	// the gate (which is on whenever the evaluator is running) with nothing able
	// to open it, so the room could only get past such a day via "Advance
	// anyway". The deadline sentinel cannot exist in this phase, so only day
	// stops reach the second branch below.
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		// The regular season is not a gated stage in general - it becomes one for
		// exactly as long as a configured stop is the next thing on the schedule.
		// Reading the schedule is a cache hit, so this is cheap enough for the 2s
		// evaluate tick.
		const stop = await getPendingSimStop();
		if (!stop) {
			return undefined;
		}

		if (stop.kind === "day") {
			const day =
				stop.date !== undefined
					? formatGameDate(stop.date, "monthDay")
					: `day ${stop.day}`;
			return {
				nextStep: stopStep(stop),
				nextLabel: `Play ${day}`,
				waitingTo: `play ${day}`,
				onClockUser: false,
				waypoints: [],
				options: [],
				timerCrosses: timerCrossesStop(stop),
				// A day stop is crossed by PLAYING that day through the ordinary sim
				// path, which is also what makes it stop being pending - the next day
				// on the schedule is a different number. The one-shot permission is
				// what stops that sim meeting the very stop it was sent to cross.
				advance: async () => {
					allowCrossingNextSimStop();
					try {
						await playGames(1, {});
					} finally {
						clearCrossingNextSimStop();
					}
				},
			};
		}

		const gid = stop.gid;
		return {
			nextStep: stopStep(stop),
			nextLabel: "Cross the trade deadline",
			waitingTo: "get past the trade deadline",
			onClockUser: false,
			waypoints: [],
			options: [],
			advance: async () => {
				// Re-read rather than trusting the gid captured above: between the
				// claim and here, a catch-up may have applied another device's
				// crossing, and deleting a gid that has been reused would take a real
				// game out of the schedule.
				const stillThere = await getTradeDeadlineGame();
				if (!stillThere || stillThere.gid !== gid) {
					return;
				}
				// Same order as the sim path in play.ts: drop the sentinel, then
				// change phase, then tell the UI.
				changeTracker.beginSim("playMenu.day");
				try {
					await idb.cache.schedule.delete(gid);
					await newPhase(PHASE.AFTER_TRADE_DEADLINE, {});
				} finally {
					changeTracker.endSim("playMenu.day");
				}
				await toUI("deleteGames", [[gid]]);
				await runAfterActionHook("playMenu", "day");
			},
		};
	}

	if (phase === PHASE.DRAFT_LOTTERY) {
		const next = afterLotteryPhase();
		const single = { onClockUser: false, waypoints: [], options: [] };
		if (isServed() && next === PHASE.DRAFT) {
			return (await lotteryAhead())
				? {
						...single,
						nextStep: 1,
						nextLabel: "Hold the lottery",
						waitingTo: "hold the lottery",
						starts: "lottery",
						advance: advanceLottery,
					}
				: {
						...single,
						nextStep: 2,
						nextLabel: "Start the draft",
						waitingTo: "start the draft",
						starts: "draft",
						advance: () => advancePhase(next),
					};
		}
		return {
			...single,
			nextStep: 1,
			nextLabel: "Advance past the lottery",
			waitingTo: "get past the lottery",
			advance: () => advancePhase(next),
		};
	}

	if (phase === PHASE.FANTASY_DRAFT && (await draftHeld()) === "start") {
		return {
			// (Ahead of its picks'.)
			nextStep: 0,
			nextLabel: "Start the draft",
			waitingTo: "start the draft",
			starts: "draft",
			onClockUser: false,
			waypoints: [],
			options: [],
			advance: startFantasyDraft,
		};
	}

	if (phase === PHASE.DRAFT) {
		const pick = await pickStage();
		if (!pick) {
			return undefined;
		}
		const { order, ...stage } = pick;
		const userTid = g.get("userTid");
		const next = order[0]!;

		// Team abbrevs so each pick in the list shows who owns it.
		let abbrevByTid = new Map<number, string>();
		try {
			const teams = await idb.cache.teams.getAll();
			abbrevByTid = new Map(teams.map((t) => [t.tid, t.abbrev]));
		} catch {
			// Labels just omit the team.
		}

		// EVERY remaining pick, so "ready through R1 P16" works no matter how far
		// out it is. The UI scrolls the list.
		const options = order.map((dp) => {
			const abbrev = abbrevByTid.get(dp.tid);
			return {
				step: pickStep(dp),
				label: `${helpers.draftSlot(dp.round, dp.pick)}${abbrev ? ` · ${abbrev}` : ""}`,
			};
		});
		const myNext = order.find((dp) => dp.tid === userTid);
		const lastInRound = [...order]
			.filter((dp) => dp.round === next.round && dp.skipped === next.skipped)
			.at(-1);
		const endOfDraftStep = pickStep(order.at(-1)!);
		const endOfRoundStep = lastInRound ? pickStep(lastInRound) : undefined;

		// One waypoint per distinct step: in the final round "through this round"
		// IS "through end of draft", so only the latter shows (a duplicate step
		// also duplicated React keys and rendered the same label twice).
		const waypoints: { step: number; label: string }[] = [];
		if (myNext) {
			waypoints.push({
				step: pickStep(myNext),
				label: "Until my pick",
			});
		}
		if (endOfRoundStep !== undefined && endOfRoundStep !== endOfDraftStep) {
			waypoints.push({ step: endOfRoundStep, label: "Through this round" });
		}
		waypoints.push({ step: endOfDraftStep, label: "Through end of draft" });
		const seenSteps = new Set<number>();
		const uniqueWaypoints = waypoints.filter((w) => {
			if (seenSteps.has(w.step)) {
				return false;
			}
			seenSteps.add(w.step);
			return true;
		});

		return { ...stage, waypoints: uniqueWaypoints, options };
	}

	if (phase === PHASE.RESIGN_PLAYERS) {
		return {
			nextStep: 1,
			nextLabel: "Start free agency",
			waitingTo: "start free agency",
			onClockUser: false,
			waypoints: [],
			options: [],
			advance: () => advancePhase(PHASE.FREE_AGENCY),
		};
	}

	if (phase === PHASE.FREE_AGENCY) {
		const daysLeft = g.get("daysLeft");
		if (typeof daysLeft !== "number" || daysLeft <= 0) {
			return undefined;
		}

		// Step for simming the NEXT day. "Ready through X days left" = the step
		// of the day whose sim lands on X.
		const nextStep = FA_STEP_BASE - daysLeft + 1;
		const options: { step: number; label: string }[] = [];
		for (let target = daysLeft - 1; target >= 0; target--) {
			options.push({
				step: FA_STEP_BASE - target,
				label:
					target === 0
						? "End of free agency"
						: `${target} ${target === 1 ? "day" : "days"} left`,
			});
		}

		return {
			nextStep,
			// Label with the days left AFTER this day sims, so it reads continuously
			// with the "ready through…" list below it (28 left, 27 left, …).
			nextLabel:
				daysLeft - 1 === 0 ? "Final day" : `Next day (${daysLeft - 1} left)`,
			waitingTo: "play the next day of free agency",
			onClockUser: false,
			waypoints: [],
			options,
			// freeAgents.play brackets + publishes itself (same as the play menu),
			// and the day settles everyone's free agency boards before the AI
			// teams sign (faBoard.ts): a day that doesn't run settles none.
			advance: async () => {
				await freeAgentsPlay(1, {});
			},
		};
	}

	return undefined;
};

// THE LEAGUE'S OWN SERVER TAKES THE STEPS, where there is one (server/host.ts):
// what the ready-ups are for just now, and its `run` once every team has.
// Undefined: nothing here waits for them. (Nothing to claim either: the server
// saves a step on the version it was played on, or not at all.)
export const stepForServer = async (
	readyUps: () => Promise<Record<string, DraftReadyEntry | null>>,
): Promise<{ key: string; run?: () => Promise<void> } | undefined> => {
	const stage = await getStageInfo();
	if (
		!stage ||
		stage.timerCrosses ||
		(stage.starts && draftStartsBy() !== "ready")
	) {
		return undefined;
	}
	const stageKey = stageKeyNow();
	const key = `ready:${stageKey}:${stage.nextStep}`;
	if (stage.onClockUser || stage.held) {
		return { key };
	}
	const tids = waitedForTids();
	const ready =
		tids.length > 0 &&
		readyTeamTids(await readyUps(), tids, stageKey, stage.nextStep).length ===
			tids.length;
	return ready ? { key, run: () => stage.advance(true) } : { key };
};

// What the league has in front of it that isn't a day of games, whoever is
// ready for it: what the server gives a time limit (server/steps.ts).
export type StepInFront = {
	// (As devices tell it too: MpPhaseReady.stepKey.)
	key: string;
	stageKey: string;
	step: number;
	// (As in StageInfo.)
	waitingTo: string;
	phase: Phase;
	// The lottery or the draft starts with it.
	starts?: "lottery" | "draft";
	// The draft's: whose pick it is, in which round, and whether it's paused.
	onClockTid?: number;
	round?: number;
	held?: boolean;
	// A day of games the timer plays once nobody is waited for.
	dayStop?: true;
	run: () => Promise<void>;
};
export const stepInFront = async (): Promise<StepInFront | undefined> => {
	const phase = g.get("phase");
	const stageKey = stageKeyNow();
	if (phase === PHASE.AFTER_DRAFT) {
		// (Nothing to ready up for: it's the draft's end.)
		return {
			key: `${stageKey}:1`,
			stageKey,
			step: 1,
			waitingTo: "go on from the draft",
			phase,
			run: () => advancePhase(PHASE.RESIGN_PLAYERS),
		};
	}
	// (Nobody readies up for a fantasy draft's picks.)
	const stage: Omit<StageInfo, "waypoints" | "options"> | undefined =
		(await getStageInfo()) ??
		(phase === PHASE.FANTASY_DRAFT ? await pickStage() : undefined);
	const onClock = stage?.onClock;
	const inSeason =
		phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE;
	return (
		stage && {
			key: `${stageKey}:${stage.nextStep}`,
			stageKey,
			step: stage.nextStep,
			waitingTo: stage.waitingTo,
			phase,
			...(stage.starts ? { starts: stage.starts } : {}),
			...(onClock
				? {
						onClockTid: onClock.tid,
						round: onClock.round,
						...(stage.held ? { held: true } : {}),
					}
				: {}),
			...(inSeason && (await getPendingSimStop())?.kind === "day"
				? { dayStop: true as const }
				: {}),
			run:
				onClock &&
				!onClock.skipped &&
				isWaitedFor(onClock.tid) &&
				g.get("draftTimeOut") === "skip"
					? () => asSim("actions", "onePick", () => skipPick(onClock.dpid))
					: () => stage.advance(true),
		}
	);
};

// Did an advance actually move the world past the step it was claimed for?
//
// An advance can resolve WITHOUT doing anything: play() declines cleanly when
// the sim lock is already held (someone simming their own game on this
// device), when the roster is illegal, when the room's day fence refuses the
// claim - and a declined newPhase/runPicks looks the same. Treating "the
// promise resolved" as "the step ran" and completing the claim then SEALS the
// step: every device shows the whole room ready and nothing ever advances
// again. A live league wedged exactly this way at a day-15 stop. So the claim
// is completed only when the re-derived stage says the step is behind us:
// the stage is gone, the phase moved, or the next step is a different number.
// Pure and exported for tests.
export const advanceTookEffect = ({
	phaseBefore,
	stepBefore,
	phaseAfter,
	stageAfter,
}: {
	phaseBefore: number;
	stepBefore: number;
	phaseAfter: number;
	stageAfter: { nextStep: number } | undefined;
}): boolean =>
	stageAfter === undefined ||
	phaseAfter !== phaseBefore ||
	stageAfter.nextStep !== stepBefore;

let currentTransport: SyncTransport | undefined;
let unsubscribe: (() => void) | undefined;
let evaluateTimer: ReturnType<typeof setInterval> | undefined;
let latestReady: Record<string, DraftReadyEntry | null> | undefined;
// The step the league's own server was last called for, and when. Whoever
// readied up last called it, and their device may have been gone before it got
// through: every device open calls it for a step it hasn't taken after a while.
const CALL_SERVER_AFTER_MS = 10_000;
let serverStep: { key: string; at: number } | undefined;
const callServerFor = (key: string) => {
	const now = Date.now();
	if (serverStep?.key !== key) {
		serverStep = { key, at: now };
	} else if (now >= serverStep.at + CALL_SERVER_AFTER_MS) {
		serverStep.at = now;
		wakeIfWaiting();
	}
};
// This device's turns at ready-up steps (stepTurn.ts).
const turns = new StepTurns();
let lastPushed: string | undefined;
let lastPushedState: MpPhaseReady | undefined;

// What this device knows of everyone's ready entries, and how fresh: whether
// anything has said yet (until then there is no count to show - "0/3" from
// knowing nothing is how a room with two teams ready looked empty), how many
// times the listener has delivered, and when the server was last asked or
// this device last published (see probeReady).
let readyKnown = false;
let readyDeliveries = 0;
let readyProbedAt = 0;
let readyProbing = false;
let readyPublishedAt = 0;
let resubscribeTimer: ReturnType<typeof setTimeout> | undefined;

// The (stage, step) last handed back to the timer, logged once like a
// refused claim (stepTurn.ts).
let lastHandedToTimerKey: string | undefined;

// The (stage, step, holdout) we last nudged, so the sole-holdout notification
// fires ONCE per stuck-state instead of every 2s evaluate tick.
let lastHoldoutNotifKey: string | undefined;

// Same, for the "you're on the clock" push: one per pick, not one per tick.
let lastOnClockNotifKey: string | undefined;

// WHO SENDS A NUDGE, AND HOW THE ROOM GETS ONE COPY.
//
// The "everyone's ready but you" and "you're on the clock" pushes used to be
// sent by ONE device, picked from the ready doc by smallest client id. The ready
// doc says nothing about which devices are open, so the one picked was often a
// phone in a pocket: Dom's ready was taken back by a league mate's trade at
// 1:27 AM (his "Unready if a trade is made" box), the league mate readied
// again from the device that traded, and the push waited seven hours for the
// picked phone - Alex's - to be opened. Meanwhile two open devices that both
// thought they were the one sent the on-the-clock push twice.
//
// So every open, caught-up device that sees the state may send, and the push
// names the state it is about (nudgeId): the notification doc is written under
// that id, the rules let a notification be created but never rewritten, and the
// Cloud Function sends on create - so the first device to write it is the one
// that sends, whichever that is, and everyone after is turned away. Once per
// state for the room, not once per device or per page load.

// Should THIS device nudge the sole holdout, and which team is it? Undefined
// when: there's no lone holdout, a human is on the clock (that's a "make your
// pick" moment, not a "ready up" one), it's not a genuine multi-team room, or
// this device's own team isn't one of the ready ones (the holdout's own
// devices, a spectator). Pure and exported for tests; the caller owns the
// push.
export const lastHoldoutToNotify = ({
	userTids,
	readyTids,
	onClockUser,
	myTid,
}: {
	userTids: number[];
	readyTids: number[];
	onClockUser: boolean;
	myTid: number;
}): number | undefined => {
	if (onClockUser || userTids.length < 2) {
		return undefined;
	}
	const holdouts = userTids.filter((tid) => !readyTids.includes(tid));
	if (holdouts.length !== 1) {
		return undefined;
	}
	const holdoutTid = holdouts[0]!;
	if (myTid === holdoutTid || !readyTids.includes(myTid)) {
		return undefined;
	}
	return holdoutTid;
};

// Was a team's ready for this step taken back by a trade (its "Unready if a
// trade is made" box)? It has an entry for the step that only the trade mark
// keeps from counting. Exported for tests.
export const readyTakenBackByTrade = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	tid: number,
	stageKey: string,
	nextStep: number,
	tradeMark: string = leagueTradeMark(),
): boolean => {
	let takenBack = false;
	for (const entry of Object.values(ready ?? {})) {
		if (
			entry &&
			entry.draftKey === stageKey &&
			entry.tid === tid &&
			typeof entry.untilPick === "number" &&
			entry.untilPick >= nextStep
		) {
			if (entryStands(entry, tradeMark)) {
				return false;
			}
			takenBack = true;
		}
	}
	return takenBack;
};

// Should THIS device tell the team on the clock that the draft is waiting on
// them? The room genuinely stops on a human pick - the evaluator refuses to
// advance past one (see the advance guard below) - so the person on the clock
// is the only one who can move it, and they are the one most likely to have
// the app closed. Any user team's device but the on-clock team's own may send
// it (the Cloud Function skips the author, which would drop the push). Returns
// the on-clock tid, else undefined. Pure and exported for tests.
export const onClockTeamToNotify = ({
	userTids,
	onClockTid,
	myTid,
}: {
	userTids: number[];
	onClockTid: number | undefined;
	myTid: number;
}): number | undefined => {
	if (
		onClockTid === undefined ||
		!userTids.includes(onClockTid) ||
		userTids.length < 2 ||
		myTid === onClockTid ||
		!userTids.includes(myTid)
	) {
		return undefined;
	}
	return onClockTid;
};

// The page a holdout notification deep-links to for the current gated phase.
const holdoutNotifPath = (phase: number): string => {
	switch (phase) {
		case PHASE.PRESEASON:
			return "roster";
		// The gated moments in the regular season are the trade deadline and any
		// configured day stop, both of which are about making moves.
		case PHASE.REGULAR_SEASON:
		case PHASE.AFTER_TRADE_DEADLINE:
			return "trade";
		case PHASE.DRAFT_LOTTERY:
			return "draft_lottery";
		case PHASE.DRAFT:
			return "draft";
		case PHASE.RESIGN_PLAYERS:
			return "negotiation";
		case PHASE.FREE_AGENCY:
			return "free_agents";
		default:
			return "";
	}
};

// Push the sole-holdout nudge if this device is the designated publisher and
// we haven't already nudged this exact stuck-state. Fire-and-forget on the
// separate notifications channel - fully decoupled from the changeset/outbox
// pipeline, so it can never affect sync.
const maybeNotifyLastHoldout = async (
	engine: NonNullable<ReturnType<typeof getSyncEngine>>,
	stage: StageInfo,
	stageKey: string,
	userTids: number[],
	readyTids: number[],
) => {
	// Don't nudge off a stale view of the world while still catching up.
	if (!engine.isCaughtUp()) {
		return;
	}
	const holdoutTid = lastHoldoutToNotify({
		userTids,
		readyTids,
		onClockUser: stage.onClockUser,
		myTid: g.get("userTid"),
	});
	if (holdoutTid === undefined) {
		return;
	}

	// A holdout blocks the step from advancing, so the state is stable while
	// the room is stuck: asked once here, not every tick, and sent once for
	// the room (nudgeId).
	const tradeMark = leagueTradeMark();
	const key = nudgeId(
		"holdout",
		stageKey,
		stage.nextStep,
		holdoutTid,
		tradeMark,
	);
	if (key === lastHoldoutNotifKey) {
		return;
	}
	lastHoldoutNotifKey = key;
	const byTrade = readyTakenBackByTrade(
		latestReady,
		holdoutTid,
		stageKey,
		stage.nextStep,
		tradeMark,
	);

	let teamName: string | undefined;
	try {
		teamName = teamPlace(await idb.cache.teams.getAll(), holdoutTid).text;
	} catch {
		// The name is a nicety; a generic body still delivers the nudge.
	}

	try {
		const sent = await engine.publishNotification({
			title: "Everyone's ready but you",
			body: `${
				byTrade ? "A trade took back your ready. " : ""
			}The league is waiting on ${teamName ?? "you"} to ${stage.waitingTo}.`,
			targetTids: [holdoutTid],
			path: holdoutNotifPath(g.get("phase")),
			onceId: key,
			post: {
				title: `The league is waiting on ${teamName ?? "one more GM"}`,
				body: `${
					byTrade ? "A trade took back their ready. " : ""
				}Everyone else is ready to ${stage.waitingTo}.`,
				color: holdoutTid,
				asks: [holdoutTid],
			},
		});
		syncDebugLog(
			sent === false
				? "phaseReady:holdout-sent-elsewhere"
				: "phaseReady:holdout-notified",
			{ stageKey, step: stage.nextStep, holdoutTid, byTrade },
		);
	} catch (error) {
		// A failed push is harmless - clear the key so a later tick can retry.
		lastHoldoutNotifKey = undefined;
		syncDebugLog("phaseReady:holdout-notify-failed", { error });
	}
};

// Tell the team on the clock that the draft is waiting on them. One push per
// pick for the room - see onClockTeamToNotify. Fire-and-forget on the
// notifications channel, like the holdout nudge.
const maybeNotifyOnTheClock = async (
	engine: NonNullable<ReturnType<typeof getSyncEngine>>,
	stage: StageInfo,
	stageKey: string,
	userTids: number[],
) => {
	if (!stage.onClockUser || !engine.isCaughtUp()) {
		return;
	}
	const tid = onClockTeamToNotify({
		userTids,
		onClockTid: stage.onClockTid,
		myTid: g.get("userTid"),
	});
	if (tid === undefined) {
		return;
	}

	// The pick itself is the state that makes this news, so it is the key.
	const key = nudgeId("clock", stageKey, stage.nextStep, tid);
	if (key === lastOnClockNotifKey) {
		return;
	}
	lastOnClockNotifKey = key;

	try {
		const news = await onTheClockNews(stage.nextStep, tid, {
			discord: hasDiscord(),
		});
		const [sent] = await Promise.all(
			news.map((one) => engine.publishNotification(one)),
		);
		syncDebugLog(
			sent === false
				? "phaseReady:on-clock-sent-elsewhere"
				: "phaseReady:on-clock-notified",
			{ stageKey, step: stage.nextStep, tid },
		);
	} catch (error) {
		// A failed push is harmless - clear the key so a later tick can retry.
		lastOnClockNotifKey = undefined;
		syncDebugLog("phaseReady:on-clock-notify-failed", { error });
	}
};

const pushToUI = (state: MpPhaseReady | undefined) => {
	const key = JSON.stringify(state ?? null);
	if (key === lastPushed) {
		return;
	}
	lastPushed = key;
	const wasReady = !!lastPushedState?.ready;
	lastPushedState = state;
	void toUI("updateLocal", [{ mpPhaseReady: state }]);
	// The league glance shows who the room is waiting on, and this device's
	// own ready just changed it (glance.ts).
	if (wasReady !== !!state?.ready) {
		scheduleGlance();
	}
};

// What the header was last told. Exported for tests.
export const shownPhaseReady = () => lastPushedState;

// The last state again, past the dedup: the UI's resetLeague() zeroes
// mpPhaseReady behind the worker's back, and the same state is never sent
// twice. Called with the rest of the sync UI state (pushSyncStateFull).
export const reassertPhaseReady = () => {
	if (lastPushed !== undefined) {
		void toUI("updateLocal", [{ mpPhaseReady: lastPushedState }]);
	}
};

const withTimeout = <T>(promise: Promise<T>, ms: number): Promise<T> =>
	new Promise((resolve, reject) => {
		const id = setTimeout(() => {
			reject(new Error(`Timed out after ${ms}ms`));
		}, ms);
		promise.then(
			(value) => {
				clearTimeout(id);
				resolve(value);
			},
			(error) => {
				clearTimeout(id);
				reject(error);
			},
		);
	});

// The live listener on everyone's ready entries. One that errors is dead for
// good - Firestore does not retry it - so a new one is built after a pause.
const subscribeReady = (transport: SyncTransport) => {
	unsubscribe?.();
	unsubscribe = transport.subscribeDraftReady?.(
		(ready) => {
			if (currentTransport !== transport) {
				return;
			}
			readyKnown = true;
			readyDeliveries += 1;
			latestReady = ready;
			void evaluate();
		},
		() => {
			if (currentTransport !== transport) {
				return;
			}
			clearTimeout(resubscribeTimer);
			resubscribeTimer = setTimeout(() => {
				resubscribeTimer = undefined;
				if (currentTransport === transport) {
					syncDebugLog("phaseReady:listener-restarted", {});
					subscribeReady(transport);
				}
			}, READY_RESUBSCRIBE_MS);
		},
	);
};

// A listener can also stop delivering WITHOUT erroring (iOS parks the stream
// while the app is in the background), and then nothing here finds out: the
// count it last heard stays up - "0/3" with two teams ready - until a refresh.
// So while a stage is gated, every READY_PROBE_MS (and at once on connecting
// or coming back to the app) the server is asked, and a listener whose map is
// not the server's is overruled and rebuilt.
const probeReady = async (transport: SyncTransport) => {
	const now = Date.now();
	if (
		!transport.fetchDraftReady ||
		readyProbing ||
		now - readyProbedAt <
			(readyKnown ? READY_PROBE_MS : READY_UNKNOWN_PROBE_MS) ||
		// Our own ready may still be on its way up: the listener shows it, the
		// server doesn't yet.
		now - readyPublishedAt < READY_PUBLISH_SETTLE_MS
	) {
		return;
	}
	readyProbing = true;
	readyProbedAt = now;
	const deliveries = readyDeliveries;
	try {
		const ready = await withTimeout(
			transport.fetchDraftReady(),
			READY_PROBE_TIMEOUT_MS,
		);
		// Gone, or the listener spoke while this was out - its word is newer.
		if (currentTransport !== transport || readyDeliveries !== deliveries) {
			return;
		}
		const wasKnown = readyKnown;
		readyKnown = true;
		if (readyMapKey(ready) === readyMapKey(latestReady)) {
			if (!wasKnown) {
				void evaluate();
			}
			return;
		}
		syncDebugLog("phaseReady:listener-missed", {
			listener: readyMapKey(latestReady),
			server: readyMapKey(ready),
		});
		latestReady = ready;
		subscribeReady(transport);
		void evaluate();
	} catch {
		// No answer - the next probe asks again.
	} finally {
		readyProbing = false;
	}
};

// A sim (or the auto play preview) standing at a regular-season stop asks the
// server for everyone's ready entries before it is decided - see
// refreshRoomReadyForStop in tradeDeadlineGate.ts. Not forced: only while
// nothing is known yet. Short timeout, because a press of Play waits on it.
const READY_REFRESH_TIMEOUT_MS = 4000;
let refreshInFlight: Promise<boolean> | undefined;
const refreshReadyForStop = (force: boolean): Promise<boolean> => {
	if (!force && readyKnown) {
		return Promise.resolve(true);
	}
	// One read at a time, shared by whoever asks meanwhile.
	refreshInFlight ??= refreshReadyFromServer().finally(() => {
		refreshInFlight = undefined;
	});
	return refreshInFlight;
};
const refreshReadyFromServer = async (): Promise<boolean> => {
	const transport = currentTransport;
	if (!transport?.fetchDraftReady) {
		return readyKnown;
	}
	// Our own ready may still be on its way up: the listener is newer.
	if (readyKnown && Date.now() - readyPublishedAt < READY_PUBLISH_SETTLE_MS) {
		return true;
	}
	const deliveries = readyDeliveries;
	const ready = await withTimeout(
		transport.fetchDraftReady(),
		READY_REFRESH_TIMEOUT_MS,
	);
	if (currentTransport !== transport) {
		return readyKnown;
	}
	readyProbedAt = Date.now();
	if (readyDeliveries !== deliveries) {
		// The listener spoke while this was out - its word is newer.
		readyKnown = true;
		return true;
	}
	const wasKnown = readyKnown;
	readyKnown = true;
	if (wasKnown && readyMapKey(ready) === readyMapKey(latestReady)) {
		return true;
	}
	syncDebugLog("phaseReady:refreshed-for-sim", {
		wasKnown,
		listener: readyMapKey(latestReady),
		server: readyMapKey(ready),
	});
	latestReady = ready;
	if (wasKnown) {
		// The listener had it wrong: rebuild it, as probeReady does.
		subscribeReady(transport);
	}
	void evaluate();
	return true;
};

// Coming back to the app: ask the server now, not at the next probe.
export const nudgeDraftReady = () => {
	readyProbedAt = 0;
	void evaluate();
};

// WHY THE READY-UP IS OFF THE SCREEN, in the log whenever the reason changes.
// "The ready button isn't there" was reported often with nothing to say why
// (Alex, 12-21): a Copy sync logs from that phone now says which of these it
// was, and since when.
let lastHiddenReason: string | undefined;
const noteHidden = (reason: string, data: Record<string, unknown> = {}) => {
	if (reason !== lastHiddenReason) {
		lastHiddenReason = reason;
		syncDebugLog("phaseReady:hidden", { reason, ...data });
	}
};
const hide = (reason: string) => {
	noteHidden(reason);
	pushToUI(undefined);
};

// One evaluation pass: refresh the UI state and, if everything lines up,
// attempt to claim + run the next step.
const evaluate = async () => {
	const engine = getSyncEngine();
	const transport = currentTransport;
	if (!engine || !transport) {
		hide("not-connected");
		return;
	}
	void readQuietClaim(transport);

	let stage: StageInfo | undefined;
	try {
		if (!local.leagueLoaded) {
			hide("league-not-loaded");
			return;
		}
		stage = await getStageInfo();
		await notePosition(stage);
	} catch (error) {
		// (The screen keeps what it had.)
		noteHidden("stage-failed", { error: String(error) });
		return;
	}
	if (!stage) {
		turns.notDue();
		hide("not-gated");
		return;
	}

	// A phase moved on at the tip-off of a game still being played live (the
	// Finals' last game, which ended the season): the ready-up for it is the
	// final score. Not shown, nudged or advanced here till that game is over on
	// the screen playing it (see util/liveGameGate.ts).
	try {
		if ((await getLiveGate()).phase !== undefined) {
			hide("live-game");
			return;
		}
	} catch {
		// (getLiveGate never throws.)
	}

	if (stage.held) {
		hide("draft-paused");
		return;
	}
	if (stage.starts && draftStartsBy() !== "ready") {
		hide("starts-by-itself");
		return;
	}

	void probeReady(transport);
	if (!readyKnown) {
		hide("ready-unknown");
		return;
	}

	const userTids = waitedForTids();
	const stageKey = stageKeyNow();
	const phase = g.get("phase");

	const readyTids = readyTeamTids(
		latestReady,
		userTids,
		stageKey,
		stage.nextStep,
	);

	// Readiness is counted PER TEAM, so the button must reflect the TEAM's
	// state, not just this device's own entry - with the same team open on two
	// devices, readying up on one shows ready on both. The team's ready-through
	// step is the furthest any of its devices committed to.
	const myTid = g.get("userTid");
	const myThrough = teamReadyThrough(latestReady, myTid, stageKey);
	const myUntilStep =
		myThrough !== undefined && myThrough >= stage.nextStep
			? myThrough
			: undefined;

	// Everyone is ready for a day the timer will play: the ready-up goes away,
	// which brings the countdown back (AutoPlayCountdown hides exactly while
	// this is up), and the room's next scheduled sim crosses the stop - see
	// roomReadyForTimerStop, which lets it.
	if (
		stage.timerCrosses &&
		userTids.length > 0 &&
		readyTids.length === userTids.length
	) {
		hide("handed-to-timer");
		const key = `${stageKey}:${stage.nextStep}`;
		if (key !== lastHandedToTimerKey) {
			lastHandedToTimerKey = key;
			syncDebugLog("phaseReady:handed-to-timer", {
				stageKey,
				step: stage.nextStep,
			});
		}
		return;
	}

	// Per-team ready status for the roster popover next to the button.
	const readySet = new Set(readyTids);
	let teamsStatus: MpPhaseReady["teams"] = g.get("userTids").map((tid) => ({
		tid,
		name: `Team ${tid}`,
		ready: readySet.has(tid),
		onClock: stage.onClockTid === tid,
		...(isWaitedFor(tid) ? {} : { away: true }),
		...(!readySet.has(tid) &&
		readyTakenBackByTrade(latestReady, tid, stageKey, stage.nextStep)
			? { takenBackByTrade: true }
			: {}),
	}));
	try {
		const allTeams = await idb.cache.teams.getAll();
		const byTid = new Map(allTeams.map((t) => [t.tid, t]));
		teamsStatus = teamsStatus.map((row) => {
			const t = byTid.get(row.tid);
			return t ? { ...row, name: `${t.region} ${t.name}` } : row;
		});
	} catch {
		// Names are cosmetic; the tid fallback still shows ready/not-ready.
	}

	// (Who it waits for first.)
	const place = ({ away, onClock, ready }: MpPhaseReady["teams"][number]) =>
		onClock ? 0 : away ? 3 : ready ? 2 : 1;
	teamsStatus.sort((a, b) => place(a) - place(b));

	// When the league goes on without whoever isn't ready, if it does.
	const timed = getRoomAutoPlay()?.step;
	const isTimed = timed?.key === `${stageKey}:${stage.nextStep}`;

	if (lastHiddenReason !== undefined) {
		syncDebugLog("phaseReady:shown", { after: lastHiddenReason });
		lastHiddenReason = undefined;
	}
	pushToUI({
		phase,
		readyTeams: readyTids.length,
		totalTeams: userTids.length,
		...(isTimed ? { till: timed.till } : {}),
		ready: myUntilStep !== undefined,
		myUntilStep,
		nextStep: { number: stage.nextStep, label: stage.nextLabel },
		onClockUser: stage.onClockUser,
		waypoints: stage.waypoints.filter((w) => w.step > stage.nextStep),
		options: stage.options.filter((o) => o.step > stage.nextStep),
		teams: teamsStatus,
	});

	// Nudge the SOLE remaining holdout (before the advance early-returns below, so
	// a queued-upload backpressure return can't skip it). Safe + spam-proof: see
	// maybeNotifyLastHoldout.
	void maybeNotifyLastHoldout(engine, stage, stageKey, userTids, readyTids);
	// And the other half of "the room is waiting on you": a human pick on the
	// clock, which no amount of readying up by anyone else can move.
	void maybeNotifyOnTheClock(engine, stage, stageKey, userTids);

	// ---- Advance? ----
	if (turns.busy) {
		return;
	}
	const everyoneReady =
		!stage.onClockUser &&
		userTids.length > 0 &&
		readyTids.length === userTids.length;
	if (simmedByServer()) {
		// The league's own server takes the step.
		if (everyoneReady && engine.isCaughtUp()) {
			callServerFor(`${stageKey}:${stage.nextStep}`);
		}
		turns.notDue();
		return;
	}
	if (
		!everyoneReady ||
		!engine.isCaughtUp() ||
		!transport.claimDraftAdvance ||
		// This device can't run an advance right now: a sim or phase change is
		// already in flight here (e.g. this user watching their own game).
		// Racing for the claim anyway means winning it and then being refused
		// by the lock - let a device that can actually sim win instead.
		sim.isActive() ||
		lock.get("newPhase") ||
		// Someone in charge of simming is advancing the league right now (a
		// sim, a phase change from the Play menu), or another device is running
		// this very step (stepClaim.ts): its result isn't published yet.
		engine.isRoomBusy()
	) {
		turns.notDue();
		return;
	}

	// Backpressure: never advance while this device still has uploads queued.
	// Without this, a failing/slow connection let chained advances keep simming
	// steps while entries piled up in the outbox by the hundreds - each step's
	// data was safe (durable outbox), but the backlog grew unboundedly and the
	// room fell far behind. Advancing only from a drained outbox paces the chain
	// to what the connection can actually deliver.
	try {
		if ((await engine.pendingUploadCount()) > 0) {
			void engine.drainOutbox();
			return;
		}
	} catch {
		return;
	}

	const run = syncRunId();
	const step = stage.nextStep;
	// This turn's step hold, once its claim is granted (v2/stepHold.ts).
	let hold: StepHold | undefined;
	let label = stage.nextLabel;
	let advance = stage.advance;
	const result = await turns.take(
		{ stageKey, step, label },
		{ hidden: deviceAway(), now: Date.now() },
		{
			ensureReady: () => engine.ensureReady(),
			verifyConnection: () => engine.verifyConnection(true),
			catchUp: () => engine.catchUp(),
			stillDue: async () => {
				// Re-derived after the catch-up: someone else may have advanced
				// already.
				const stage2 = await getStageInfo();
				if (
					!stage2 ||
					g.get("phase") !== phase ||
					stage2.nextStep !== step ||
					stage2.onClockUser ||
					!engine.isCaughtUp() ||
					readyTeamTids(latestReady, waitedForTids(), stageKey, step).length <
						waitedForTids().length
				) {
					return false;
				}
				label = stage2.nextLabel;
				advance = stage2.advance;
				// Only the copy of the game that syncs on this device - an older
				// copy still alive behind it has its own, out-of-date picture of
				// the league.
				return stillSyncOwner();
			},
			claim: async () =>
				transport.claimDraftAdvance!(
					stageKey,
					step,
					advanceLeaseMs(CLAIM_LEASE_MS),
					run,
					await goneOwnRun(stageKey, step, run, transport.clientId),
				),
			claimRejection: () => transport.lastAdvanceClaimRejection,
			claimed: async () => {
				// Nothing of the step is saved until the room takes it
				// (v2/stepHold.ts), and the page beats for it while it runs.
				hold = engine.beginStepHold(stageKey, step);
				await startStepBeat(transport, {
					stageKey,
					step,
					run,
					leaseMs: advanceLeaseMs(CLAIM_LEASE_MS),
				});
			},
			turnEnded: () => {
				stopStepBeat();
			},
			run: async () => {
				// With the smart CPU a step can take minutes (its front offices
				// at a pick, a free agency day, a phase's market): held busy while
				// it runs, if this device is in charge of simming
				// (advanceLease.ts). Without it a step takes a second or two, not
				// worth two writes a pick.
				const holdsRoom = g.get("smartCpu");
				if (holdsRoom) {
					beginRoomAdvance();
				}
				try {
					if (holdsRoom) {
						await holdRoomForAdvance();
					}
					await advance();
				} finally {
					if (holdsRoom) {
						endRoomAdvance();
					}
					engine.stepHoldRan();
				}
			},
			// Only a step the world actually moved past is done - see
			// advanceTookEffect for the wedge this prevents.
			outcome: async (): Promise<TurnOutcome> => {
				// Done only once the room has it: a "done" mark ahead of the
				// step's version seals a step that a phone closed in between
				// never delivers (its unsaved step is dropped on the next start).
				const held = await engine.awaitStepHold(hold, STEP_ACCEPT_WAIT_MS);
				if (held === "discarded") {
					return "discarded";
				}
				const moved = advanceTookEffect({
					phaseBefore: phase,
					stepBefore: step,
					phaseAfter: g.get("phase"),
					stageAfter: await getStageInfo(),
				});
				if (!moved) {
					return "stalled";
				}
				if (held === "pending") {
					return "unsent";
				}
				return engine.isRestoringAfterDiscard() ? "discarded" : "moved";
			},
			complete: async () => {
				await transport.completeDraftAdvance?.(stageKey, step, run);
			},
			release: async () => {
				await transport.releaseDraftAdvance?.(stageKey, step, run);
			},
			log: syncDebugLog,
		},
	);
	if (result !== "busy" && result !== "waiting") {
		// Re-evaluate soon - with everyone still ready, the next step chains.
		setTimeout(() => {
			void evaluate();
		}, 500);
	}
};

// A claim that has looked still for nearly HOLDER_QUIET_MS is read from the
// server: whether its holder is gone is only ever judged from an answer the
// server gave (claimBeat.ts), never from a listener that may itself have gone
// quiet.
let quietReadInFlight = false;
const readQuietClaim = async (transport: SyncTransport) => {
	if (
		quietReadInFlight ||
		!transport.fetchDraftAdvance ||
		!claimBeatWatch.wantsFreshRead(currentStepClaim(), Date.now()) ||
		currentStepClaim()?.holderId === transport.clientId
	) {
		return;
	}
	quietReadInFlight = true;
	try {
		const claim = await transport.fetchDraftAdvance();
		if (currentTransport === transport) {
			setStepClaim(claim, advanceLeaseMs(CLAIM_LEASE_MS), true);
			if (stepClaimQuiet()) {
				syncDebugLog("phaseReady:holder-quiet", {
					stageKey: claim?.draftKey,
					step: claim?.pick,
					beat: claim?.beat?.n,
				});
			}
		}
	} catch {
		// The next pass asks again.
	} finally {
		quietReadInFlight = false;
	}
};

// The run of the app on this device that holds this very step, open, when
// that run is gone (the app was closed or reloaded while it ran the step): it
// is handed to the claim, which then lets this run take the step over at once
// rather than after the lease (advanceClaimPolicy.ts isGoneOwnDeviceClaim).
const goneOwnRun = async (
	stageKey: string,
	step: number,
	run: string,
	clientId: string,
): Promise<string | undefined> => {
	const claim = currentStepClaim();
	if (
		!claim ||
		claim.holderId !== clientId ||
		claim.holderRun === undefined ||
		claim.holderRun === run ||
		claim.draftKey !== stageKey ||
		claim.pick !== step ||
		claim.completed ||
		claim.released
	) {
		return undefined;
	}
	if (!(await runIsGone(claim.holderRun))) {
		return undefined;
	}
	syncDebugLog("phaseReady:gone-run-claim", {
		stageKey,
		step,
		goneRun: claim.holderRun,
	});
	return claim.holderRun;
};

// Where this device's league stands in ready-up order, noted for the busy
// check (stepClaim.ts) - only while it is caught up with the room, the one
// state in which its league says which steps are done.
const notePosition = async (stage: StageInfo | undefined) => {
	const engine = getSyncEngine();
	if (!engine?.isCaughtUp() || engine.isRestoringAfterDiscard()) {
		clearReadyPosition();
		return;
	}
	setReadyPosition(await readyPosition(stage));
};

// How far along its stage the league is: the next step when one is up for a
// ready-up, and otherwise what can be told for certain.
const readyPosition = async (
	stage: StageInfo | undefined,
): Promise<ReadyPosition> => {
	const season = g.get("season");
	const phase = g.get("phase");
	if (stage) {
		return { season, phase, step: stage.nextStep };
	}
	// Out of free agency days, or of draft picks: every step of the stage ran.
	if (phase === PHASE.FREE_AGENCY || phase === PHASE.DRAFT) {
		return { season, phase, step: Number.POSITIVE_INFINITY };
	}
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		// A day stop's step is its day. A schedule read, so only when a claim
		// from this stage stands to be judged.
		const claim = currentStepClaim();
		if (
			claim &&
			!claim.completed &&
			!claim.released &&
			claim.draftKey === stageKeyNow()
		) {
			return { season, phase, step: await firstUnplayedDay() };
		}
	}
	return { season, phase };
};

// Where a team's own ready-ups for the current stage are kept.
export const readyEntriesOf = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	tid: number,
) => {
	const stageKey = stageKeyNow();
	return Object.entries(ready ?? {})
		.filter(([, entry]) => entry?.draftKey === stageKey && entry.tid === tid)
		.map(([key]) => key);
};

// A team's ready-up as the room keeps it, given the ones there are (see
// setDraftReady).
export const readyEntry = (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	{
		tid,
		name,
		untilStep,
		unreadyOnTrade,
	}: {
		tid: number;
		name: string;
		untilStep: number | null;
		unreadyOnTrade?: boolean;
	},
): DraftReadyEntry | null => {
	if (untilStep === null) {
		return null;
	}
	const draftKey = stageKeyNow();
	const dropOnTrade =
		unreadyOnTrade ??
		typeof teamReadyEntry(ready, tid, draftKey)?.tradeMark === "string";
	return {
		untilPick: untilStep,
		draftKey,
		tid,
		name,
		tradeMark: dropOnTrade ? leagueTradeMark() : null,
	};
};

// Publish this device's ready state: ready through step `untilStep` of the
// current stage, or null to clear. Called from the UI via the worker API.
// `unreadyOnTrade`: taken back by the next trade a person's team makes (see
// entryStands) - this device's box, sent with every ready. Left out, the
// team's standing ready keeps its choice.
export const setDraftReady = async (
	untilStep: number | null,
	unreadyOnTrade?: boolean,
) => {
	const engine = getSyncEngine();
	const transport = currentTransport;
	if (!engine || !transport?.publishDraftReady) {
		throw new Error("Connect to a shared league first.");
	}

	// Readiness is per TEAM, so this action supersedes anything the same team
	// published from another device: the team's current coverage is the max of
	// its devices' entries, and the write below clears those other entries so
	// the team's LATEST action wins (otherwise "Not ready" on this device
	// couldn't revoke a ready published from the phone).
	const tid = g.get("userTid");
	const sameTeamUids = readyEntriesOf(latestReady, tid).filter(
		(uid) => uid !== engine.clientId,
	);

	// ANY CHANGE, ANY TIME - pulling back included.
	//
	// Revoking or reducing used to be refused while this device was catching
	// up or the room was mid-advance. But a stretch of picks the room agreed to
	// is exactly that the whole way through: each pick claimed by a device and
	// running, then arriving here to be caught up on. So the refusal held for
	// the whole stretch, and at the one moment a league mate needed to stop it
	// ("Ready for" the next pick, or "Not ready", with a player they wanted
	// still on the board) it couldn't be stopped, and ran on to their pick.
	// A team's readiness only ever consents for that team: taking it back can
	// halt the room, never advance it, and a halt is one tap to undo. The pick
	// already running finishes; the next one waits.
	const entry = readyEntry(latestReady, {
		tid,
		name: engine.localName,
		untilStep,
		unreadyOnTrade,
	});
	readyPublishedAt = Date.now();
	await transport.publishDraftReady(entry, sameTeamUids);
	readyPublishedAt = Date.now();
	wakeIfWaiting();
	void evaluate();
};

// A hand on the Play menu's "One pick" (or the Draft page's "Sim one pick"),
// on the device in charge of simming: ONE pick, then the room waits. A
// ready-up this team published earlier that reaches past it - "Until my
// pick", "Through this round" - would otherwise carry the draft on after the
// pick, every team being ready, as if the click had been "to your next
// pick". So the team's readiness is cut back to the pick asked for: `dpid`,
// the one the page showed on the clock, or the one up now. Asked for one
// that is already made (the room got there first), the team is ready for
// nothing further. Only ever cuts back, never readies a team up.
export const capDraftReadyForOnePick = async (dpid: number | undefined) => {
	if (getSyncEngine() && currentTransport?.publishDraftReady) {
		const capStep = await onePickCap(latestReady, g.get("userTid"), dpid);
		if (capStep !== undefined) {
			await setDraftReady(capStep);
		}
	}
};

// (Undefined: the team is ready for nothing past it.)
export const onePickCap = async (
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
	tid: number,
	dpid: number | undefined,
) => {
	const next =
		g.get("phase") === PHASE.DRAFT ? (await getOrder())[0] : undefined;
	if (!next) {
		return;
	}
	const nextStep = pickStep(next);
	const capStep =
		dpid === undefined || dpid === next.dpid ? nextStep : nextStep - 1;
	const untilStep = teamReadyThrough(ready, tid, stageKeyNow());
	return untilStep !== undefined && untilStep > capStep ? capStep : undefined;
};

// May the ordinary sim cross this stop? Only once every team has readied up for
// it, and only a stop the timer plays (timerCrossesStop) - the rest are crossed
// by the evaluator. Registered with the gate while the evaluator runs.
const roomReadyForTimerStop = (stop: SimStopPoint): boolean =>
	currentTransport !== undefined &&
	readyKnown &&
	timerCrossesStop(stop) &&
	everyTeamReadyFor(stop, latestReady);

export const everyTeamReadyFor = (
	stop: SimStopPoint,
	ready: Record<string, DraftReadyEntry | null | undefined> | undefined,
) => {
	const tids = waitedForTids();
	return (
		nobodyIsWaitedFor() ||
		(tids.length > 0 &&
			readyTeamTids(ready, tids, stageKeyNow(), stopStep(stop)).length ===
				tids.length)
	);
};

// The claim document, watched so every device knows when another is running
// a step (stepClaim.ts). Rebuilt after a pause if it errors, like the ready
// listener.
let unsubscribeClaim: (() => void) | undefined;
let reclaimTimer: ReturnType<typeof setTimeout> | undefined;
const subscribeClaim = (transport: SyncTransport) => {
	unsubscribeClaim?.();
	unsubscribeClaim = transport.subscribeDraftAdvance?.(
		(claim) => {
			if (currentTransport === transport) {
				setStepClaim(claim, advanceLeaseMs(CLAIM_LEASE_MS));
			}
		},
		() => {
			clearStepClaim();
			clearTimeout(reclaimTimer);
			reclaimTimer = setTimeout(() => {
				reclaimTimer = undefined;
				if (currentTransport === transport) {
					subscribeClaim(transport);
				}
			}, READY_RESUBSCRIBE_MS);
		},
	);
};

export const setupDraftReady = (transport: SyncTransport) => {
	teardownDraftReady();
	currentTransport = transport;
	subscribeClaim(transport);
	// Arm the deadline gate from the same lifecycle that runs the evaluator, and
	// only when this transport can actually run a step. Gating means the ordinary
	// sim path refuses to cross, so an armed gate with nothing able to open it
	// would wedge the league.
	setTradeDeadlineGateActive(
		Boolean(transport.claimDraftAdvance && transport.publishDraftReady),
	);
	setRoomAgreedToStopCheck(roomReadyForTimerStop);
	setRoomReadyRefresher(refreshReadyForStop, () => readyKnown);
	latestReady = undefined;
	lastHoldoutNotifKey = undefined;
	lastOnClockNotifKey = undefined;
	lastHandedToTimerKey = undefined;
	lastHiddenReason = undefined;
	// (A transport with no listener has nothing to wait for.)
	readyKnown = !transport.subscribeDraftReady;
	readyDeliveries = 0;
	readyProbedAt = 0;
	readyPublishedAt = 0;
	subscribeReady(transport);
	evaluateTimer = setInterval(() => {
		void evaluate();
	}, EVALUATE_INTERVAL_MS);
};

export const teardownDraftReady = () => {
	setTradeDeadlineGateActive(false);
	setRoomAgreedToStopCheck(undefined);
	setRoomReadyRefresher(undefined, undefined);
	unsubscribe?.();
	unsubscribe = undefined;
	unsubscribeClaim?.();
	unsubscribeClaim = undefined;
	clearTimeout(reclaimTimer);
	reclaimTimer = undefined;
	clearStepClaim();
	clearTimeout(resubscribeTimer);
	resubscribeTimer = undefined;
	if (evaluateTimer !== undefined) {
		clearInterval(evaluateTimer);
		evaluateTimer = undefined;
	}
	currentTransport = undefined;
	latestReady = undefined;
	lastHoldoutNotifKey = undefined;
	lastOnClockNotifKey = undefined;
	pushToUI(undefined);
};
