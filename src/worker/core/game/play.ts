import { dailyProgsDay } from "../player/dailyProgsLeague.ts";
import { measurePlayoffStrengths } from "../sportsbook/playoffStrength.ts";
import {
	collegeDayEnd,
	collegeGidsTonight,
	playCollegeDay,
} from "../collegeLevel/index.ts";
import {
	collegeLevelOn,
	playCollegeGameNight,
	playCollegeOnlyDay,
	playOwnCollegeGame,
} from "../collegeLevel/season.ts";
import { collegeOnlyToday } from "../collegeLevel/proDays.ts";
import {
	countDownCollegeInjuries,
	refreshCollegeInjuryDays,
} from "../collegeLevel/injuryDays.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { beginPlay, endPlay, noteProDay } from "../collegeLevel/speedLog.ts";
import {
	ALL_STAR_GAME_ONLY,
	PHASE,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_DRAMATIC,
} from "../../../common/constants.ts";
import { advanceCollegeConfTourneys } from "../college/tournaments.ts";
import { collegeRecruitingDay } from "../college/recruiting.ts";
import { collegePollDay } from "../college/polls.ts";
import {
	GameSim,
	allStar,
	freeAgents,
	phase,
	player,
	season,
	team,
	trade,
} from "../index.ts";
import loadTeams from "./loadTeams.ts";
import {
	gameLengthFactor,
	getGameSpread,
} from "../../../common/getGameSpread.ts";
import {
	BASKETBALL_MARGIN_KEY_SIGMA,
	postedSpread,
} from "../../../common/sportsbookOdds.ts";
import {
	getTeamSpreadBias,
	spreadBiasAdjustment,
	type SpreadBiasEntry,
} from "../../util/getTeamSpreadBias.ts";
import { pregameLineupSynergy } from "../GameSim.basketball/synergy.ts";
import { dayAlreadyCounted } from "./dailyCountdownGate.ts";
import { nightTick } from "./calendarTicks.ts";
import { duringNight } from "../../util/eventDate.ts";
import { classicDaysTo, keptTradableOn } from "./tradableOn.ts";
import { refreshCalendarDays } from "./refreshCalendarDays.ts";
import { countDownInjury } from "./countDownInjury.ts";
import { countedThrough } from "./classicDays.ts";
import { ensureClassicDays } from "./saveClassicDays.ts";
import {
	RECAP_REELS_ON,
	saveRecapReels,
	wantsRecapReel,
} from "./saveRecapReels.ts";
import { recordInjuryForensics } from "../sync/injuryForensics.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { recordAwardRaces } from "../awards/awardRacePulses.ts";
import updatePlayoffSeries from "./updatePlayoffSeries.ts";
import writeGameStats from "./writeGameStats.ts";
import writePlayerStats, {
	P_FATIGUE_DAILY_REDUCTION,
} from "./writePlayerStats.ts";
import writeTeamStats from "./writeTeamStats.ts";
import { takeReplayLooks } from "./replayLooks.ts";
import { ratingsAtTipOff } from "../../util/courtRatings.ts";
import {
	clearRosterBlockNotice,
	notifyRosterBlockedSim,
} from "../sync/simBlockedNotify.ts";
import {
	announcePendingSimStop,
	getPendingSimStop,
	isTradeDeadlineGame,
	isTradeDeadlineGateActive,
	refreshRoomReadyForStop,
	shouldStopAtSimStop,
	singleGameWaitsAtSimStop,
} from "../sync/tradeDeadlineGate.ts";
import { settleBets } from "../sportsbook/bets.ts";
import { idb } from "../../db/index.ts";
import { env } from "../../util/env.ts";
import { updateTickerItems } from "../../util/updateTickerItems.ts";
import { hideLiveResults } from "../../util/liveSpoilers.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { nationalTagsPlayed } from "../../views/nationalBroadcast.ts";
import { setTips } from "../season/setTips.ts";
import {
	g,
	helpers,
	lock,
	sim,
	logEvent,
	toUI,
	toUIWithoutWaiting,
	updatePlayMenu,
	updateStatus,
	local,
} from "../../util/index.ts";
import type { SimRun } from "../../util/sim.ts";
import type {
	Conditions,
	FrozenRatings,
	GameResults,
	LocalStateUI,
	ScheduleGame,
	UpdateEvents,
} from "../../../common/types.ts";
import allowForceTie from "../../../common/allowForceTie.ts";
import getWinner from "../../../common/getWinner.ts";
import { beforeClockResults } from "./beforeClockResults.ts";
import { beforeLiveResult } from "./beforeLiveResult.ts";
import {
	getUpcomingGamesForUI,
	recomputeLocalUITeamOvrs,
} from "../../util/recomputeLocalUITeamOvrs.ts";
import { last } from "../../../common/utils.ts";
import {
	runAfterActionHook,
	beforeSim,
	beginSingleGameSim,
	resetSingleGameSims,
} from "../sync/afterActionHook.ts";
import { beginLiveSimNotificationHold } from "../sync/liveSimNotificationHold.ts";
import {
	claimSimDayFence,
	completeClaimedSimDayFence,
	outboxIsEmpty,
	lastSimDayRejection,
	releaseUnplayedSlices,
	sliceBeingWritten,
	slicePlayed,
	type SimDayRejection,
} from "../sync/simDayFence.ts";
import { ROSTER_SIZES } from "../sync/actionLabels.ts";
import { syncDebugLog } from "../sync/debugLog.ts";
import { settleBeforeGames } from "../sync/faBoard.ts";
import { getSyncEngine } from "../sync/engineHolder.ts";
import {
	advancesHere,
	beginRoomAdvance,
	endRoomAdvance,
	holdRoomForAdvance,
} from "../sync/advanceLease.ts";
import { scheduleForSim } from "./singleGameSchedule.ts";
import {
	DAY_CLOSE_GID,
	dueThisSeason,
	pidsPlayedOn,
	type DayStep,
} from "./dayClose.ts";
import { getDayDue } from "./dayDue.ts";
import { orphanedScheduleGids } from "./orphanedSchedule.ts";
import {
	runClockGamesSimmed,
	runLiveBroadcastStart,
} from "../sync/liveBroadcastHook.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { advStats } from "../../util/advStats.ts";
import { isAllStarGame, isOffDay } from "../../../common/specialGames.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { sweepOffDays } from "../season/offDays.ts";
import { pickShotSpots } from "../../../common/shotSpots.ts";
import { planPlayThrough } from "../smartCpu/playThrough.ts";
import { clockReaches, msPerClockMinute } from "../../../common/leagueClock.ts";
import { roomClockEndsDay } from "../sync/roomAutoPlayClock.ts";
import { roomNow } from "../../../common/roomClock.ts";

// Why the room's fence turned a sim away, and what there is to do about it.
// Only a game that is really on its way is promised.
const refusedText = ({
	rejection,
	wholeDay,
	dayName,
}: {
	rejection: SimDayRejection | undefined;
	wholeDay: boolean;
	dayName: string;
}) => {
	const what = wholeDay ? "this day" : "this game";
	switch (rejection?.reason) {
		// This device still lists the day as unplayed, so nobody's result is
		// about to arrive: the league played past it and this copy kept the old
		// schedule. Promising "a moment" here left a field user clicking Sim game
		// for good.
		case "day-already-run":
			return `The league has already played past ${dayName}, but this device still has it scheduled, so it can't sim here. Let someone whose schedule is current sim, and re-import a fresh export of the league on this device.`;
		case "games-already-simmed":
			return wholeDay
				? "Another device already simmed this day, so this sim was skipped. Catching up to the cloud now."
				: "Another device already simmed this game. Catching up to the cloud now.";
		// Being simmed right now - or left behind by a device that was closed in
		// the middle of it, which can't be told apart till its time is up.
		case "lease-held": {
			const minutes = Math.max(
				1,
				Math.ceil(((rejection.until ?? 0) - roomNow()) / 60_000),
			);
			return `Another device is simming ${wholeDay ? "a game of this day" : "this game"}. If it doesn't finish, you can sim it in ${minutes} ${helpers.plural("minute", minutes)}.`;
		}
		case "waiting-here":
			return `This device already simmed ${what}, and it's still uploading to the cloud.`;
		default:
			return `The cloud didn't answer, so ${what} wasn't simmed. Try again in a moment.`;
	}
};

const sliceOf = (gidOneGame: number | undefined, dayStep: DayStep) =>
	gidOneGame !== undefined ? [gidOneGame] : dayStep.gids;

// A college game of the day waiting for its end (dayDue.ts): part of that day,
// so it's played before the day ends, not after.
const isOfDayDue = async (gid: number | undefined) =>
	gid !== undefined &&
	isCollegeGid(gid) &&
	(await collegeGidsTonight()).includes(gid);

// Plays one day, then calls itself for the next day, until run is finished
const playDays = async (
	run: SimRun,
	numDays: number,
	conditions: Conditions,
	// The first day of this run (true) or a later one (false)
	start: boolean,
	gidOneGame?: number,
	playByPlay?: boolean,
	// Closes this call's single-game-sim window (see beginSingleGameSim).
	closeSingleGameSim?: () => void,
	// The day's end as a step of its own (dayClose.ts): held after the last
	// game rather than run with it, or (closeOnly) a held one run alone.
	dayStep: DayStep = {},
): Promise<boolean> => {
	// DID A LIVE PLAYBACK ACTUALLY REACH THE SCREEN?
	//
	// The live game page is navigated to BEFORE this runs, so it sits on
	// "Loading..." until the play-by-play arrives - and there are five ways out
	// of here that never send one: the lock is held, the game is not on the
	// schedule any more, the roster is illegal, the trade deadline stops the
	// sim, or the room's fence refuses the day. Every one of them used to leave
	// that page loading forever. The caller needs a plain answer.
	let liveSimDelivered = false;
	// A SLICE of today rather than the day: the one game asked for, or (by the
	// clock, dayStep.gids) the games that have tipped. Everything about a
	// single game holds for a slice - it's no advance of the league, it's
	// claimed, published and kept quiet as its own games - bar watching it,
	// which is one game's (gidOneGame).
	const slice = sliceOf(gidOneGame, dayStep);
	// The days after this one in the run hold their ends as this one does.
	const nextDayStep: DayStep = { holdDayClose: dayStep.holdDayClose };
	// This is called when there are no more games to play, either due to the user's request (e.g. 1 week) elapsing or at the end of the regular season
	const cbNoGames = async (playoffsOver: boolean = false) => {
		// Settle any sportsbook game bets whose games just finished (no-op if
		// nothing is bet). Wallet changes ride the sim's sync window to the room.
		// This used to sit behind a flush; it doesn't need one - idb.merged.games
		// merges the cache with the database, so games just simmed are visible,
		// and settlement flushes for itself after a wallet change. The flush
		// upstream kept is below, skipped when a phase change is about to do it.
		try {
			await settleBets(conditions);
		} catch (error) {
			console.error("Sportsbook settlement failed", error);
		}

		await run.finish();

		// Check to see if the season is over
		let schedule = await season.getSchedule();
		let newPhaseCalled = false;
		let collegeTourneyScheduled = false;
		// A league mate's own game that ends the regular season or the playoffs
		// leaves the phase change to the device in charge of simming - its next
		// sim, with no games left, runs it - rather than running the season's
		// end on this phone, unheld (sync/advanceLease.ts).
		//
		// Nor with the last day's end still held (dayClose.ts): the season
		// moves on after its last day has ended, in the step that ends it.
		const phaseChangeHere =
			(slice === undefined || advancesHere()) &&
			!dueThisSeason(g.get("dayCloseDue"), g.get("season"));
		if (phaseChangeHere && g.get("phase") < PHASE.PLAYOFFS) {
			if (
				schedule.length === 0 &&
				g.get("college") &&
				(await advanceCollegeConfTourneys(conditions))
			) {
				collegeTourneyScheduled = true;
				schedule = await season.getSchedule(true);
			} else if (schedule.length === 0) {
				await phase.newPhase(PHASE.PLAYOFFS, conditions, slice !== undefined);
				newPhaseCalled = true;
			}
		} else if (phaseChangeHere && playoffsOver) {
			await phase.newPhase(
				PHASE.DRAFT_LOTTERY,
				conditions,
				slice !== undefined,
			);
			newPhaseCalled = true;
		}

		// The award races as they stand now, for the league hub's moves (see
		// core/awards/awardRacePulses.ts): by the device in charge of simming,
		// once a sim, in the regular season.
		if (
			!newPhaseCalled &&
			!local.autoPlayUntil &&
			slice === undefined &&
			!g.get("college") &&
			g.get("phase") >= PHASE.REGULAR_SEASON &&
			g.get("phase") < PHASE.PLAYOFFS
		) {
			try {
				await recordAwardRaces();
			} catch (error) {
				console.error("Award races not kept", error);
			}
		}

		// (An online league's is saved once it is queued for the room, below:
		// savesWait in db/Cache.ts.)
		if (
			!local.autoPlayUntil &&
			!newPhaseCalled &&
			idb.cache.dirty &&
			!idb.cache.savesWait
		) {
			await updateStatus("Saving...");
			await idb.cache.flush();
		}
		await updateStatus();

		if (schedule.length > 0 && !playoffsOver) {
			// (Not with a date only college plays on still before it: that's
			// the next day.)
			const allStarNext =
				(await allStar.nextGameIsAllStar(schedule)) &&
				(await collegeOnlyToday()) === undefined;

			// (Nor when the league's clock ended the day: nothing opens by
			// itself then, and that game tips like any other.)
			if (allStarNext && slice === undefined && !roomClockEndsDay()) {
				toUIWithoutWaiting(
					"realtimeUpdate",
					[
						[],
						helpers.leagueUrl(
							ALL_STAR_GAME_ONLY ? ["all_star", "teams"] : ["all_star"],
						),
					],
					conditions,
				);
			}
		}

		await updatePlayMenu();

		// Auto play only picks up again on a phase change, and a conference
		// tournament round isn't one.
		if (
			collegeTourneyScheduled &&
			local.autoPlayUntil &&
			!local.autoPlayUntil.byStep
		) {
			setTimeout(() => {
				void play(10, conditions);
			}, 0);
		}

		// The sim has finished. Publish everything it changed to the cloud NOW.
		// Multi-day sims ("week", "until playoffs", "until end of round", …) run
		// game.play fire-and-forget, so the dispatched action already resolved and
		// its afterAction ran with nothing to send - without this, the sim's changes
		// sat unpublished until the next unrelated worker call happened to drain the
		// tracker. Routed through a hook to avoid a static import cycle between the
		// game engine and the sync layer. Drain is atomic, so for a blocking
		// day/week sim (whose dispatched afterAction also runs) this doesn't
		// double-send.
		//
		// A single-game sim (Sim one game / live game) publishes its results the
		// same way - the room must stay in sync - but must NOT push a notification:
		// you deliberately simmed just one game with the rest of the day still to
		// play, so pinging phones with a "game done" would be noise.
		//
		// A single game publishes under its OWN label. The sync engine discards a
		// timeline advance that loses a race to another device's edit (a day
		// re-derived over a world that moved is how v1 leagues forked) - and one
		// game with the rest of the day still to play is not that: it is a
		// disjoint slice the schedule-day fence already protects, and it must
		// rebase like an edit rather than vanish. See isTimelineAdvanceLabel.
		const synced = await runAfterActionHook(
			"playMenu",
			slice !== undefined ? "simGame" : "sim",
			{ silent: slice !== undefined },
		);
		// Synced: the results are durably queued AND confirmed in the room, so the
		// claimed slice's crash-recovery window can close now. Not synced: a day
		// sim is left to its lease (completing it with unpublished results could
		// fence the day forever while the room never receives it), but a single
		// game's completion is DEFERRED to the moment its queued upload lands -
		// see completeClaimedSimDayFence for why the two differ.
		//
		// A single game closes exactly its own gid, and only once the room has
		// its result: a second "Sim game" clicked while this one was uploading
		// can have its records swept into this call's drain, leaving its own
		// drain nothing to send - which is not the same as having arrived.
		// (And only what this sim played: one that was refused a game marks
		// nothing.)
		completeClaimedSimDayFence({
			synced: synced && (slice === undefined || (await outboxIsEmpty())),
			owner: run,
		});
		// (A league mate's game waiting out a sim elsewhere goes up as soon as that
		// is over: nothing is wrong, and the header says it's waiting.)
		if (!synced && getSyncEngine()?.isHeldForSim() !== true) {
			logEvent(
				{
					type: "error",
					text: `Cloud sync did not finish uploading this sim. The sim is still queued locally and will be retried after your connection works again.`,
					persistent: true,
					saveToDb: false,
				},
				conditions,
			);
		}

		// The single-game-sim window is over (its changeset is drained). Close it
		// so the next full day/week sim notifies normally.
		closeSingleGameSim?.();

		// Standing in front of a stop the room must ready up for: push it to
		// everyone, now that the day that led here has reached the room. One
		// game of a day is never what arrives at a stop.
		if (slice === undefined) {
			void announcePendingSimStop().catch((error) => {
				console.error("Sim stop announcement failed", error);
			});
		}

		// Last word on the ticker, after any phase change above has landed. The
		// per-day refreshes inside the sim read a memoized slate and award race;
		// this one is the fresh read the user is actually about to look at.
		try {
			await updateTickerItems({ fresh: true });
		} catch (error) {
			console.error("Ticker refresh after sim failed", error);
		}
	};

	// When this call's live sim was simmed (see LiveGamePlayByPlay.liveAt).
	const liveAt = roomNow();
	// A rewatchable replay of a game - stamped live if it is being watched.
	const saveReplay = async (
		result: GameResults,
		live?: number,
		ratings?: FrozenRatings,
	) => {
		const tids = [result.team[0].id, result.team[1].id];
		const pids = [...result.team[0].player, ...result.team[1].player].map(
			(p: { id: number }) => p.id,
		);
		await idb.cache.liveGamePlayByPlay.put({
			gid: result.gid,
			season: g.get("season"),
			playByPlay: result.playByPlay,
			looks: await takeReplayLooks(tids, pids),
			...(live === undefined ? {} : { liveAt: live }),
			...(ratings ? { ratings } : {}),
		});
	};

	// The results to the screen. A live sim: the UI routed to the live game
	// with its play-by-play and (in a sync room) broadcast, so every follower
	// watches in lockstep.
	const showResults = async (
		updateEvents: UpdateEvents,
		livePlayByPlay: unknown[] | undefined,
	) => {
		if (gidOneGame !== undefined && playByPlay) {
			let raw;
			let url;
			if (livePlayByPlay !== undefined) {
				raw = {
					gidOneGame,
					playByPlay: livePlayByPlay,
				};
				url = helpers.leagueUrl(["live_game"]);
				liveSimDelivered = true;
				runLiveBroadcastStart(gidOneGame, livePlayByPlay as any[]);
			}

			// This is not ideal... it means no event will be sent to other open tabs. But I don't have a way of saying "send this update to all tabs except X" currently
			await toUI("realtimeUpdate", [updateEvents, url, raw], conditions);
		} else {
			await toUI("realtimeUpdate", [updateEvents]);
		}
	};

	// THE END OF A DAY: injuries heal, trade waits run down, front offices
	// deal and sign - once a day, after its games. (On the NBA calendar, the
	// dates since the last night with games, those with none included - see
	// calendarTicks.ts.)
	//
	// See dailyCountdownGate.ts: everything in here has per-day semantics, a
	// shared league can end up deciding "the day is over" on more than one
	// device, and a double run is a player healing a day early (a real
	// incident), doubled tragic-death odds, and doubled AI signing/trade
	// evaluations. The day's identity is stamped into a replicated game
	// attribute in the same write as the countdown, so a counted day is never
	// counted again anywhere.
	const countDownDay = async ({
		simmedDay,
		pidsInjuredOneGameOrLess,
		updateEvents,
		phaseOfDay = g.get("phase"),
	}: {
		simmedDay: number | undefined;
		pidsInjuredOneGameOrLess: Set<number>;
		updateEvents: UpdateEvents;
		// The phase the day was played in (a held day's, dayClose.ts).
		phaseOfDay?: number;
	}) => {
		const countdownDay =
			simmedDay === undefined
				? undefined
				: { season: g.get("season"), phase: phaseOfDay, day: simmedDay };
		if (dayAlreadyCounted(g.get("lastDailyCountdownDay"), countdownDay)) {
			syncDebugLog("sim:daily-countdown-skipped", { day: simmedDay });
			void recordInjuryForensics({
				source: "day-tick-skipped",
				detail: `day=${simmedDay} already counted, countdown not run`,
			});
			return;
		}

		// THE COLLEGE LEAGUE'S GAMES OF THE DAY: its nights that go with this
		// pro day (collegeLevel/proDays.ts), each played as a day of its own
		// (collegeLevel/season.ts playCollegeDay) - the day's games, both
		// leagues', before the day is counted down, so a night's injuries heal
		// after its games, as the pros' do. Behind the gate above, as the rest
		// of the day's end: a day's college games are played once.
		await playCollegeDay();

		local.minFractionDiffs = undefined;

		const healedTexts: string[] = [];
		const injuryTickNotes: string[] = [];

		// On a calendar, the night counts the calendar's days at the classic
		// rate - see calendarTicks.ts.
		// (Not a row left for a date with no games - season/offDays.ts.)
		const scheduleLeft = (await idb.cache.schedule.getAll()).filter(
			(game) => !isOffDay(game.homeTid, game.awayTid),
		);
		// The next night with games (a wait to a date over by then is over
		// now, tradableOn.ts).
		let nextNight: string | undefined;
		for (const game of scheduleLeft) {
			if (
				game.date !== undefined &&
				(nextNight === undefined || game.date < nextNight)
			) {
				nextNight = game.date;
			}
		}
		const tick = nightTick({
			games: await idb.cache.games.getAll(),
			schedule: scheduleLeft,
			season: g.get("season"),
			day: simmedDay,
			phase: g.get("phase"),
			classicDays:
				g.get("phase") === PHASE.PLAYOFFS
					? undefined
					: await ensureClassicDays(),
			countedThrough: countedThrough(),
		});

		// Everything the night brings is dated that night (util/eventDate.ts).
		await duringNight(tick.tonight, async () => {
			// Injury countdown - This must be after games are saved, of there is a race condition involving new injury assignment in writeStats. Free agents are handled in decreaseDemands.
			const players = await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			]);

			const playersToSave = [];
			for (const p of players) {
				let changed = false;

				// How many days this night is for the player's team: none if it had
				// the night off.
				const ticks =
					tick.ticksByTid === undefined
						? 1
						: (tick.ticksByTid.get(p.tid) ?? tick.restTicks ?? 0);
				// A wait to one of the NBA's dates goes by the date, whatever
				// classic days tonight came to (tradableOn.ts).
				const tradableOn = keptTradableOn(p);
				if (tradableOn !== p.tradableOn) {
					p.tradableOn = tradableOn;
					changed = true;
				}
				const tradableIn =
					tradableOn !== undefined &&
					p.gamesUntilTradable > 0 &&
					tick.clock !== undefined &&
					tick.tonight !== undefined
						? classicDaysTo(tradableOn, tick.clock, tick.tonight, nextNight)
						: undefined;
				if (ticks === 0) {
					if (
						tradableIn !== undefined &&
						(changed || tradableIn !== p.gamesUntilTradable)
					) {
						p.gamesUntilTradable = tradableIn;
						if (tradableIn === 0) {
							delete p.tradableOn;
						}
						playersToSave.push(p);
					}
					continue;
				}

				const before = p.injury.gamesRemaining;
				const injury = countDownInjury(p, ticks);
				if (before > 0) {
					injuryTickNotes.push(
						`p${p.pid}:${before}>${p.injury.gamesRemaining}`,
					);
				}
				changed ||= injury.changed;

				if (
					__SPORT === "baseball" &&
					p.pFatigue !== undefined &&
					p.pFatigue > 0
				) {
					p.pFatigue = helpers.bound(
						p.pFatigue - P_FATIGUE_DAILY_REDUCTION,
						0,
						80,
					);
					changed = true;
				}

				// Is it already over?
				if (injury.healed) {
					const { score } = injury.healed;
					const healedText = `${
						last(p.ratings).pos
					} <a href="${helpers.leagueUrl(["player", p.pid])}">${p.firstName} ${
						p.lastName
					}</a>`;

					if (
						p.tid === g.get("userTid") &&
						!pidsInjuredOneGameOrLess.has(p.pid)
					) {
						healedTexts.push(healedText);
					}

					logEvent(
						{
							type: "healed",
							text: `${healedText} has recovered from ${helpers.pronoun(
								g.get("gender"),
								"his",
							)} injury.`,
							showNotification: false,
							pids: [p.pid],
							tids: [p.tid],
							score,
						},
						conditions,
					);
				}

				// Also check for gamesUntilTradable
				if (p.gamesUntilTradable === undefined) {
					p.gamesUntilTradable = 0; // Initialize for old leagues

					changed = true;
				} else if (p.gamesUntilTradable > 0) {
					p.gamesUntilTradable =
						tradableIn ?? Math.max(0, p.gamesUntilTradable - ticks);
					if (p.gamesUntilTradable === 0) {
						delete p.tradableOn;
					}
					changed = true;
				}

				if (changed) {
					playersToSave.push(p);
				}
			}
			await idb.cache.players.putAll(playersToSave);

			if (healedTexts.length > 0) {
				logEvent(
					{
						type: "healedList",
						text: healedTexts.join("<br>"),
						showNotification: true,
						saveToDb: false,
					},
					conditions,
				);
			}

			// The college level's injuries, the same days on (a school's nights
			// aren't the pros', so its players tick as a team with the night
			// off does): collegeLevel/injuryDays.ts.
			if (collegeLevelOn()) {
				await countDownCollegeInjuries(
					tick.ticksByTid === undefined ? 1 : (tick.restTicks ?? 0),
				);
			}

			// Daily progs: every player's year on to today (pros and the
			// college level alike), before the day's trades and signings read
			// ratings, and what moved on each row today in its season's log.
			await dailyProgsDay({ day: simmedDay, date: tick.tonight });

			for (let run = 0; run < tick.leagueRuns; run++) {
				// Tragic deaths only happen during the regular season!
				if (
					g.get("phase") !== PHASE.PLAYOFFS &&
					Math.random() < g.get("tragicDeathRate") &&
					!g.get("repeatSeason") &&
					!g.get("forceHistoricalRosters")
				) {
					await player.killOne(conditions);

					if (g.get("stopOnInjury")) {
						sim.requestStop();
					}

					updateEvents.push("playerMovement");
				}

				// Do this stuff after injuries, so autoSign knows the injury status of players for the next game
				const phase = g.get("phase");
				if (g.get("college")) {
					// College: no in-season signings or trades, but recruiting goes on
					// all season.
					await collegeRecruitingDay();
					if (phase !== PHASE.PLAYOFFS) {
						await collegePollDay();
					}
				} else {
					if (
						phase === PHASE.REGULAR_SEASON ||
						phase === PHASE.AFTER_TRADE_DEADLINE
					) {
						await freeAgents.decreaseDemands();
						await freeAgents.autoSign();
					}
					if (phase === PHASE.REGULAR_SEASON) {
						await trade.betweenAiTeams();
					}
				}
			}

			// The college league's end of the day (its Top 25, bracketology,
			// recruiting, rosters), as BBGM's college mode does its recruiting
			// and poll days above.
			await collegeDayEnd(conditions);

			// On a calendar: the days each injury and trade wait has left, as
			// the game shows them. (The college level's show days on classic
			// days too.)
			if (tick.clock && tick.tonight !== undefined) {
				await refreshCalendarDays(tick.clock, tick.tonight);
			} else if (collegeLevelOn()) {
				await refreshCollegeInjuryDays(undefined);
			}

			// The smart CPU's market keeps its own clock - a moment every so many
			// games, and one on each of the deadline's last nights
			// (smartCpu/market.ts) - so it is asked every night, a calendar night
			// that ends no round of games too.
			if (
				tick.leagueRuns === 0 &&
				!g.get("college") &&
				g.get("phase") === PHASE.REGULAR_SEASON
			) {
				await trade.betweenAiTeams({ smartOnly: true });
			}

			// The smart CPU's calls on its hurt players for the games ahead, so
			// the lines and the night's games read the same ones.
			await planPlayThrough();

			// The sportsbook's own playoff games for the night: a few, played by
			// the engine under the playoffs' rules, to measure each team's
			// playoff strength (sportsbook/playoffStrength.ts). Best effort - the
			// book must never fail a sim.
			if (!g.get("college")) {
				try {
					await measurePlayoffStrengths();
				} catch (error) {
					console.error("Sportsbook playoff measurement failed", error);
				}
			}

			// The night to come's tips, its national games final now (and any
			// game still without one - season/setTips.ts).
			await setTips({ nextNight: true });

			// One compact durable line for the whole league's countdown this day -
			// the record that distinguishes "the tick ran twice" from "a remote row
			// wiped the injury" next time a countdown loses days it should not.
			if (injuryTickNotes.length > 0) {
				void recordInjuryForensics({
					source: "day-tick",
					detail: `day=${simmedDay ?? "?"} ${injuryTickNotes.join(" ")}`,
				});
			}

			// Stamped LAST, so a crash mid-block re-counts the day rather than
			// marking it counted without counting. Rides the same capture window
			// as the countdown itself, so the whole room learns of both together.
			if (countdownDay !== undefined) {
				await setGameAttributes({
					lastDailyCountdownDay:
						tick.tonight === undefined
							? countdownDay
							: { ...countdownDay, date: tick.tonight },
				});
			}
		});
	};

	// Saves a vector of results objects for a day, as is output from cbSimGames.
	// simmedDay identifies the schedule day for the once-per-day gate below.
	const cbSaveResults = async (
		results: GameResults[],
		dayOver: boolean,
		simmedDay: number | undefined,
	) => {
		// Each man's 3D ratings at tip-off, kept with the game's replay and
		// recap plays - read before its injuries are written (see
		// courtRatings.ts's ratingsAtTipOff).
		let tipOff = new Map<number, FrozenRatings>();
		if (__SPORT === "basketball") {
			try {
				tipOff = await ratingsAtTipOff(
					results
						.filter((result) => result.playByPlay !== undefined)
						.map((result) => ({
							gid: result.gid,
							pids: [...result.team[0].player, ...result.team[1].player].map(
								(p: { id: number }) => p.id,
							),
						})),
					g.get("season"),
					g.get("threePointTendencyFactor"),
				);
			} catch (error) {
				console.error("Failed to read the 3D ratings at tip-off", error);
			}

			// Where every shot was taken from, on its line, by who takes it,
			// before anything is saved, uploaded or shown (see shotSpots.ts).
			for (const result of results) {
				if (result.playByPlay !== undefined) {
					pickShotSpots(result.playByPlay, result.gid, {
						ratings: tipOff.get(result.gid),
						era: g.get("threePointTendencyFactor"),
					});
				}
			}
		}

		sliceBeingWritten(run);

		// A game being watched: what comes before its result is written
		// (beforeLiveResult.ts), its replay row among it.
		if (gidOneGame !== undefined && playByPlay) {
			const liveResult = results.find((result) => result.gid === gidOneGame);
			await beforeLiveResult(
				gidOneGame,
				results,
				liveResult?.playByPlay !== undefined
					? () => saveReplay(liveResult, liveAt, tipOff.get(liveResult.gid))
					: undefined,
			);
		} else {
			// In case a live sim is still open in another tab
			local.liveSimRatingsStatsPopoverPlayers = undefined;
		}
		beforeClockResults(results);

		// Before writeGameStats, so injury is set correctly
		const { injuryTexts, pidsInjuredOneGameOrLess, stopPlay } =
			await writePlayerStats(results, conditions);

		let gameToUi: LocalStateUI["games"][number] | undefined;

		for (const result of results) {
			const att = await writeTeamStats(result);

			const maybeGameToUi = await writeGameStats(result, att, conditions);
			if (maybeGameToUi) {
				gameToUi = maybeGameToUi;
			}
		}

		// Delete finished games from schedule
		for (const { gid } of results) {
			await idb.cache.schedule.delete(gid);
		}
		slicePlayed(run);

		// Invalidate leaders cache, if it exists
		local.seasonLeaders = undefined;

		if (g.get("phase") === PHASE.PLAYOFFS) {
			// Update playoff series W/L
			await updatePlayoffSeries(results, conditions);
		} else {
			// Update clinchedPlayoffs, only if there are games left in the schedule. Otherwise, this would be inaccurate (not correctly accounting for tiebreakers) and redundant (going to be called again on phase change)
			const schedule = await season.getSchedule();
			if (schedule.length > 0) {
				await team.updateClinchedPlayoffs(false, conditions);
			}
		}

		if (injuryTexts.length > 0) {
			logEvent(
				{
					type: "injuredList",
					text: injuryTexts.join("<br>"),
					gids: results
						.filter((result) => result.onClock)
						.map((result) => result.gid),
					showNotification: true,
					persistent: stopPlay,
					saveToDb: false,
				},
				conditions,
			);
		}

		const updateEvents: UpdateEvents = ["gameSim"];

		// The day's last game: its end now, or (held) as a step of its own -
		// the day kept as due, in the same write as its last game, so every
		// device that has the game knows the day still has to end.
		const closeHeld = dayOver && dayStep.holdDayClose === true;
		if (closeHeld) {
			const lastDate = results.find((result) => result.date)?.date;
			await setGameAttributes({
				dayCloseDue: {
					season: g.get("season"),
					phase: g.get("phase"),
					day: simmedDay!,
					...(lastDate !== undefined ? { date: lastDate } : {}),
					quiet: [...pidsInjuredOneGameOrLess],
				},
			});
			syncDebugLog("sim:day-close-held", { day: simmedDay });
		} else if (dayOver) {
			await countDownDay({
				simmedDay,
				pidsInjuredOneGameOrLess,
				updateEvents,
			});
		}

		// More stuff for LeagueTopBar - update ovrs based on injuries, and (if user just played a game) update the score of the user's last game and add their next game
		// This is safe to do down here because injuries have been processed (if necessary) and games have been deleted from the schedule
		if (gameToUi && !env.onServer) {
			// (On the NBA calendar, the network it was on, for its day on the bar.)
			if (gameToUi.date !== undefined) {
				const tag = (await nationalTagsPlayed([gameToUi.gid])).get(
					gameToUi.gid,
				);
				if (tag) {
					gameToUi = { ...gameToUi, national: tag };
				}
			}
			const gamesToUi = [gameToUi];

			// Also show the next game (and on the NBA calendar, the coming nights')
			gamesToUi.push(...(await getUpcomingGamesForUI()));

			// (This device's own live game reads as not played yet till it has
			// played out - see liveSpoilers.ts.)
			await toUI("mergeGames", [
				hideLiveResults(gamesToUi, (await getLiveGate()).hidden),
			]);
		} else {
			// This loads next game and calls mergeGames internally
			await recomputeLocalUITeamOvrs();
		}

		// The bottom ticker is league-wide, so a day of games changes it even when
		// the user's team did not play. mergeGames only carries their own games, so
		// the ticker is rebuilt separately here. Best effort - decoration must
		// never fail a sim.
		try {
			await updateTickerItems();
		} catch (error) {
			console.error("Ticker refresh after sim failed", error);
		}

		// Everyone's, once the day's last game is in: each man's are measured
		// against the whole league's numbers. After a game with more of the day
		// to come, those who were in it: writing every player in the league again
		// for each game of a night was most of what a league mate's catch-up had
		// to apply (2026-12-23: ~535 records a game, 110 games).
		await advStats(
			dayOver
				? undefined
				: {
						onlyPids: new Set(
							results.flatMap((result) =>
								result.team.flatMap((t: any) =>
									t.player.map((p: { id: number }) => p.id),
								),
							),
						),
					},
		);

		// (With the day's end a step of its own, the next playoff night is set
		// there - and what's left of tonight stays as it is till then.)
		const playoffsOver =
			g.get("phase") === PHASE.PLAYOFFS &&
			dayStep.holdDayClose !== true &&
			(await season.newSchedulePlayoffsDay());

		// Persist a rewatchable replay for every game that generated play-by-play
		// this batch and still qualifies. Keyed by each game's own gid, written
		// inside the sim's capture window so it syncs to the whole room like the
		// game itself. Best-effort: a replay is a nicety, never fail the sim over
		// it.
		//
		// "Still qualifies" is for the dramatic-games option, which generates
		// play-by-play for the whole slate and only KEEPS the games that earned
		// it: a statistical feat (the same standard as the Statistical Feats
		// page - results.team[t].playerFeat, set by checkStatisticalFeat), or a
		// game winner/tyer (clutchPlays - the shot that won it, tied it, or
		// forced overtime). Everything a pre-sim rule asked for is saved
		// unconditionally, exactly as before.
		{
			const saveReplaysTids = new Set(g.get("saveReplaysTids"));
			const saveAllPlayoffGames =
				saveReplaysTids.has(SAVE_REPLAYS_ALL_PLAYOFFS) &&
				g.get("phase") === PHASE.PLAYOFFS;
			for (const result of results) {
				if (result.playByPlay === undefined) {
					continue;
				}
				const wantedBeforeSim =
					result.gid === gidOneGame ||
					saveAllPlayoffGames ||
					saveReplaysTids.has(result.team[0].id) ||
					saveReplaysTids.has(result.team[1].id);
				const dramatic =
					saveReplaysTids.has(SAVE_REPLAYS_DRAMATIC) &&
					(result.team[0].playerFeat ||
						result.team[1].playerFeat ||
						result.clutchPlays.length > 0);
				if (!wantedBeforeSim && !dramatic) {
					continue;
				}
				// (The live game's went in first - see above.)
				if (result.gid === gidOneGame && playByPlay) {
					continue;
				}
				try {
					await saveReplay(result, undefined, tipOff.get(result.gid));
				} catch (error) {
					console.error("Failed to save game play-by-play", error);
				}
			}
		}

		// The games just tipped on the league's clock, for whoever watches one
		// (sync/clockLive.ts). Best-effort too.
		try {
			await runClockGamesSimmed(
				results.flatMap(({ gid, onClock, playByPlay: events }) =>
					onClock && events
						? [
								{
									gid,
									playByPlay: events,
									frozenRatings: tipOff.get(gid),
								},
							]
						: [],
				),
			);
		} catch (error) {
			console.error("Failed to share the clock's games", error);
		}

		// The night's recap plays (see saveRecapReels.ts), in the same capture
		// window. Best-effort too.
		if (RECAP_REELS_ON) {
			try {
				await saveRecapReels(results, tipOff);
			} catch (error) {
				console.error("Failed to save recap plays", error);
			}
		}

		await showResults(
			updateEvents,
			results.find((result) => result.gid === gidOneGame)?.playByPlay,
		);

		if (numDays - 1 <= 0 || playoffsOver) {
			await cbNoGames(playoffsOver);
		} else {
			await playDays(
				run,
				numDays - 1,
				conditions,
				false,
				undefined,
				undefined,
				undefined,
				nextDayStep,
			);
		}
	};

	// The per-team form correction, refreshed once per simulated day rather than
	// once per game: it is a season-long average, so a few games of staleness
	// inside one day changes nothing, and sweeping the season's games for every
	// game of it would not be free.
	let spreadBiases: Map<number, SpreadBiasEntry> | undefined;

	// Home minus away pregame lineup synergy, from processed teams. Basketball
	// only; undefined anywhere it cannot be read, which makes getGameSpread fall
	// back to its ovr-only model.
	const pregameSynergyDiff = (teams: [any, any]): number | undefined => {
		const s0 = pregameLineupSynergy(teams[0].player ?? []);
		const s1 = pregameLineupSynergy(teams[1].player ?? []);
		return s0 === undefined || s1 === undefined ? undefined : s0 - s1;
	};

	const getResult = ({
		gid,
		day,
		teams,
		doPlayByPlay = false,
		homeCourtFactor = 1,
		neutralSite = false,
	}: {
		gid: number;
		day: number | undefined;
		teams: [any, any];
		doPlayByPlay?: boolean;
		homeCourtFactor?: number;
		neutralSite?: boolean;
	}) => {
		let dh;
		if (__SPORT === "baseball") {
			const dhSetting = g.get("dh");
			const cidHome = teams[0].cid;
			dh =
				dhSetting === "all" ||
				(Array.isArray(dhSetting) && dhSetting.includes(cidHome));
		}

		// In FBGM, need to do depth chart generation here (after deepCopy in forceWin case) to maintain referential integrity of players (same object in depth and team).
		for (const t of teams) {
			if (t.depth !== undefined) {
				t.depth = team.getDepthPlayers(t.depth, t.player, dh);
			}
		}

		let baseInjuryRate;
		const allStarGame = isAllStarGame(teams[0].id, teams[1].id);
		if (allStarGame) {
			// Fewer injuries in All-Star Game, and no injuries in playoffs All-Star Game
			if (g.get("phase") === PHASE.PLAYOFFS) {
				baseInjuryRate = 0;
			} else {
				baseInjuryRate = g.get("injuryRate") / 4;
			}
		} else {
			baseInjuryRate = g.get("injuryRate");
		}

		// The pregame spread, computed and REMEMBERED here - before the sim, which
		// mutates these teams' composite ratings in place (home-court advantage),
		// and from the exact rosters it is about to be handed. Stored on the game
		// so the recap and ATS pages can quote the same number ScoreBox showed
		// before tipoff; the synergy input cannot be rebuilt from a box score.
		let pregameSpread;
		let pregameSpreadModel;
		if (!allStarGame) {
			pregameSpreadModel = getGameSpread({
				ovr0: teams[0].ovr,
				ovr1: teams[1].ovr,
				homeCourtAdvantage: g.get("homeCourtAdvantage"),
				neutralSite,
				numPeriods: g.get("numPeriods"),
				quarterLength: g.get("quarterLength"),
				synergyDiff: pregameSynergyDiff(teams),
				// The same rule GameSim itself applies its playoff parameters by.
				playoffs: g.get("phase") === PHASE.PLAYOFFS,
			});
			// What was actually quoted for this game: the model plus what the
			// season has shown about these two teams, matching the sportsbook and
			// ScoreBox exactly. Both numbers are kept - see Game.spreadModel.
			//
			// ROUNDED TO A HALF POINT, because this is the QUOTED line and a
			// quoted line is a half point. The model already is one; the bias
			// correction is a shrunk average of residuals and is not, so their
			// sum is a raw float - which the schedule page rounds before showing
			// (see its getSpread) and this did not. So the number stored on the
			// game disagreed with the one the user was shown before tipoff, and
			// every consumer of the stored one quoted the float: the recap
			// announced a team as "12.595296547950777-point underdogs".
			pregameSpread =
				pregameSpreadModel === undefined
					? undefined
					: postedSpread(
							pregameSpreadModel +
								spreadBiasAdjustment(spreadBiases, teams[0].id, teams[1].id),
							BASKETBALL_MARGIN_KEY_SIGMA *
								Math.sqrt(
									gameLengthFactor(g.get("numPeriods"), g.get("quarterLength")),
								),
						);
		}

		// GameResults is untyped (`any`) everywhere downstream; the sport unions
		// returned by run() don't know about the field this attaches.
		const result: any = new GameSim({
			gid,
			day,
			teams,
			doPlayByPlay,
			homeCourtFactor,
			neutralSite: neutralSite || allStarGame,
			allStarGame,
			baseInjuryRate,

			// @ts-expect-error
			dh,
		}).run();
		result.pregameSpread = pregameSpread;
		result.pregameSpreadModel = pregameSpreadModel;
		return result;
	};

	// Simulates a day of games (whatever is in schedule) and passes the results to cbSaveResults
	const cbSimGames = async (
		schedule: ScheduleGame[],
		teams: Record<number, unknown>,
		dayOver: boolean,
	) => {
		const results = [];

		// Teams whose every game auto-saves a rewatchable replay. Generating
		// play-by-play is extra work, so this is only done for the flagged teams'
		// games (plus the one game being live-watched, as before). The -2 sentinel
		// means "every playoff game", regardless of team.
		//
		// The -3 sentinel is "any game with a statistical feat or a game
		// winner/tyer" - which can only be known AFTER a game is simmed, so it
		// works the other way round from the rules above: play-by-play is
		// generated for EVERY game, and the ones that turn out not to qualify are
		// simply not saved (see cbSaveResults). That is the whole day paying the
		// live-sim game's generation cost, which is the price of the option.
		//
		// Every game the Nightly Recap cuts (see saveRecapReels.ts) needs it
		// too. Generating it rolls no dice, so no result changes for it.
		const saveReplaysTids = new Set(g.get("saveReplaysTids"));
		const saveAllPlayoffGames =
			saveReplaysTids.has(-2) && g.get("phase") === PHASE.PLAYOFFS;
		const saveDramaticGames = saveReplaysTids.has(SAVE_REPLAYS_DRAMATIC);

		for (const game of schedule) {
			const doPlayByPlay =
				(gidOneGame === game.gid && playByPlay) ||
				saveAllPlayoffGames ||
				saveDramaticGames ||
				saveReplaysTids.has(game.homeTid) ||
				saveReplaysTids.has(game.awayTid) ||
				// (On the league's clock: anyone may watch it.)
				dayStep.clock !== undefined ||
				(RECAP_REELS_ON && wantsRecapReel(game.homeTid, game.awayTid));

			const teamsInput = [teams[game.homeTid], teams[game.awayTid]] as any;

			const forceTie = game.forceWin === "tie";
			const invalidForceTie =
				forceTie &&
				!allowForceTie({
					homeTid: game.homeTid,
					awayTid: game.awayTid,
					ties: season.hasTies("current"),
					phase: g.get("phase"),
					elam: g.get("elam"),
					elamASG: g.get("elamASG"),
				});

			if (g.get("godMode") && game.forceWin !== undefined && !invalidForceTie) {
				const NUM_TRIES = 2000;
				const START_CHANGING_HOME_COURT_ADVANTAGE = NUM_TRIES / 4;

				const forceWinHome = game.forceWin === game.homeTid;
				let homeCourtFactor = 1;

				let found = false;
				let homeWonLastGame = false;
				let homeWonCounter = 0;
				for (let i = 0; i < NUM_TRIES; i++) {
					if (i >= START_CHANGING_HOME_COURT_ADVANTAGE) {
						if (!forceTie) {
							// Scale from 1x to 3x linearly, after staying at 1x for some time
							homeCourtFactor =
								1 +
								(2 * (i - START_CHANGING_HOME_COURT_ADVANTAGE)) /
									(NUM_TRIES - START_CHANGING_HOME_COURT_ADVANTAGE);

							if (!forceWinHome) {
								homeCourtFactor = 1 / homeCourtFactor;
							}
						} else {
							// Keep track of homeWonCounter only after START_CHANGING_HOME_COURT_ADVANTAGE
							if (homeWonLastGame) {
								homeWonCounter += 1;
							} else {
								homeWonCounter -= 1;
							}

							// Scale from 1 to 3, where 3 happens when homeWonCounter is 1000
							homeCourtFactor =
								1 + Math.min(2, (Math.abs(homeWonCounter) * 2) / 1000);

							if (homeWonCounter > 0) {
								homeCourtFactor = 1 / homeCourtFactor;
							}
						}
					}

					const result = getResult({
						gid: game.gid,
						day: game.day,
						teams: helpers.deepCopy(teamsInput), // So stats start at 0 each time
						doPlayByPlay,
						homeCourtFactor,
					});

					const winner = getWinner([result.team[0].stat, result.team[1].stat]);
					let wonTid: number | undefined;
					if (winner === 0) {
						wonTid = result.team[0].id;
						homeWonLastGame = true;
					} else if (winner === 1) {
						wonTid = result.team[1].id;
						homeWonLastGame = false;
					}

					if (
						(forceTie && wonTid === undefined) ||
						(!forceTie && wonTid === game.forceWin)
					) {
						found = true;
						(result as any).forceWin = i + 1;
						results.push(result);
						break;
					}
				}

				if (!found) {
					const teamInfoCache = g.get("teamInfoCache");

					let suffix: string;
					if (game.forceWin === "tie") {
						const t = teamInfoCache[game.homeTid]!;
						const t2 = teamInfoCache[game.awayTid]!;

						suffix = `the ${t.region} ${t.name} tied the ${t2.region} ${
							t2.name
						}`;
					} else {
						const otherTid = forceWinHome ? game.awayTid : game.homeTid;
						const t = teamInfoCache[game.forceWin]!;
						const t2 = teamInfoCache[otherTid]!;

						suffix = `the ${t.region} ${t.name} beat the ${t2.region} ${
							t2.name
						}`;
					}

					logEvent(
						{
							type: "error",
							text: `Could not find a simulation in ${helpers.numberWithCommas(
								NUM_TRIES,
							)} tries where ${suffix}.`,
							showNotification: true,
							persistent: true,
							saveToDb: false,
						},
						conditions,
					);
					sim.requestStop();
				}
			} else {
				// Only do neutralSite when not forcing a win, since forcing a win uses homeCourtFactor and I don't want to worry about how that interacts with neutralSite
				const neutralSite =
					g.get("phase") === PHASE.PLAYOFFS &&
					(g.get("neutralSite") === "playoffs" ||
						(g.get("neutralSite") === "finals" && game.finals));

				const result = getResult({
					gid: game.gid,
					day: game.day,
					teams: teamsInput,
					doPlayByPlay,
					neutralSite,
				});
				results.push(result);
			}
		}

		// The night each game was played, on a calendar schedule, and its tip.
		const rowByGid = new Map(schedule.map((game) => [game.gid, game]));
		for (const result of results) {
			// (Played live, on every device in the room.)
			if (dayStep.clock || (gidOneGame === result.gid && playByPlay === true)) {
				result.shownLive = true;
			}
			const row = rowByGid.get(result.gid);
			if (row?.date !== undefined) {
				result.date = row.date;
			}
			if (row?.tip !== undefined) {
				result.tip = row.tip;
				if (dayStep.clock) {
					result.onClock = {
						tipAt: Math.round(clockReaches(dayStep.clock, row.tip)),
						msPerMinute: msPerClockMinute(dayStep.clock),
						...(dayStep.speed3d !== undefined
							? { speed3d: dayStep.speed3d }
							: {}),
					};
				}
			}
		}

		await cbSaveResults(results, dayOver, schedule[0]?.day);
	};

	// Server-side fence: exactly one device per (season, day, games) may sim,
	// no matter what the advisory authority doc says. Without this, an
	// authority-handoff race lets two devices sim the same day - their game
	// records collide by gid (one sim survives) while every incremental
	// aggregate (team records, headToHeads, player stats) double-applies and
	// permanently diverges from the game log. Claim BEFORE any timeline
	// mutation; a rejection means someone else already simmed these games, so
	// skip and catch up instead. No-op outside a sync room.
	const claimSliceOrBail = async (
		day: number,
		gids: number[],
		date?: string,
		// The day's end is run with it (always, of a day's sim).
		endsDay = slice === undefined,
	) => {
		// A day (or more) holds the room busy, renewed before each day: its
		// front offices may hold the worker past any lease stamped earlier
		// (advanceLease.ts).
		if (slice === undefined) {
			await holdRoomForAdvance();
		}
		const granted = await claimSimDayFence(day, gids, {
			singleGame: slice !== undefined,
			endsDay,
			owner: run,
		});
		if (!granted) {
			logEvent(
				{
					type: "error",
					text: refusedText({
						rejection: lastSimDayRejection(),
						wholeDay: slice === undefined,
						dayName:
							date !== undefined
								? formatGameDate(date, "monthDay")
								: `day ${day}`,
					}),
					persistent: true,
					saveToDb: false,
				},
				conditions,
			);
		} else {
			// (A claim is granted to a device that has all the room has.)
			changeTracker.simReadsAfresh();
		}
		return granted;
	};

	// Whether this sim stops here, at a configured stop (said why, if so).
	const stopsAtSimStop = async () => {
		const stop = await getPendingSimStop();
		if (stop) {
			// A configured stop is the one place a sim deliberately does not run
			// straight through. Alone that costs one extra press, and in a shared
			// league it is the ready-up gate: the evaluator crosses once every team
			// has said they are done, so simming harder can't skip the room.
			// Checked BEFORE claiming the day, so bailing leaves the day unconsumed
			// and - at the deadline - the sentinel in place for whoever does cross.
			// A single-game sim asks its own question, which never touches the
			// one-shot crossing permission - see singleGameWaitsAtSimStop.
			const decideStop = () =>
				slice === undefined
					? shouldStopAtSimStop(start, stop)
					: singleGameWaitsAtSimStop(stop);
			let stopHere = decideStop();
			// Turned away by a room whose ready-ups this device may not have
			// heard yet (just connected, or a parked listener): ask the server,
			// then decide again. A first answer of "stop" consumed no one-shot
			// permission, so asking twice is safe.
			let readyHeard = true;
			if (stopHere && isTradeDeadlineGateActive()) {
				readyHeard = await refreshRoomReadyForStop(true);
				stopHere = decideStop();
			}
			if (stopHere) {
				// Say why, or a press of Sim Day looks like it did nothing.
				const what =
					stop.kind === "deadline"
						? "Trade Deadline"
						: stop.date !== undefined
							? formatGameDate(stop.date, "long")
							: `Day ${stop.day}`;
				// The push to the room goes from cbNoGames, below.
				if (isTradeDeadlineGateActive()) {
					logEvent(
						{
							type: "info",
							text: readyHeard
								? `${what}. The league sims on once every team has readied up.`
								: `${what}. Still checking who has readied up. Try again in a moment.`,
							saveToDb: false,
						},
						conditions,
					);
				} else {
					logEvent(
						{
							type: "info",
							text: `${what}. Make your moves — simming again crosses it.`,
							saveToDb: false,
						},
						conditions,
					);
				}
				return true;
			}
		}
		return false;
	};

	// The game asked for isn't there to play. Say so. This is the ordinary way
	// a Watch click fails now that auto play sims the day on a timer: the
	// countdown ran out, the day went, and the button on screen is a second
	// stale. Silence here is what left the live game page loading forever.
	const sayGameAlreadyPlayed = () => {
		logEvent(
			{
				type: "error",
				text: "That game has already been played, so there's nothing to watch. Its box score is in your game log.",
				saveToDb: false,
			},
			conditions,
		);
	};

	// A SCHOOL'S GAME, watched or simmed alone (gidOneGame a college game's):
	// one of tonight's college games, the ones that go with the next pro day.
	// The college level plays it, on this game sim by the college rules, and
	// saves it (collegeLevel/season.ts); everything around it is a pro game's.
	// In a shared league its games are claimed first, as a slice of the pro
	// day tonight's college nights go with (the day's own claim takes them
	// too), so no game is ever played on two devices; and a league mate not in
	// charge of simming plays his school's game alone, as a pro team's own
	// game (sync/ownGameSimGate.ts).
	const cbPlayCollegeGame = async (gid: number) => {
		await updateStatus(`Playing (${helpers.daysLeft(false, numDays)})`);
		// (A stop is the next day's: a day waiting for its end is past it.)
		const due = await getDayDue();
		if (due === undefined && (await stopsAtSimStop())) {
			return cbNoGames();
		}
		if (!playByPlay) {
			// In case a live sim is still open in another tab
			local.liveSimRatingsStatsPopoverPlayers = undefined;
		}
		let refused = false;
		const fence = async (proDay: number, gids: number[]) => {
			const granted = await claimSliceOrBail(
				proDay,
				gids,
				due?.date ?? (await season.getSchedule())[0]?.date,
			);
			if (granted) {
				// (Its games are written as they are played, a night at a time.
				// Closed in cbNoGames once they all are.)
				sliceBeingWritten(run);
			} else {
				refused = true;
			}
			return granted;
		};
		const inRoom = getSyncEngine() !== undefined;
		const played = advancesHere()
			? await playCollegeGameNight(
					gid,
					!!playByPlay,
					inRoom ? fence : undefined,
				)
			: await playOwnCollegeGame(gid, !!playByPlay, fence);
		if (!played) {
			if (!refused) {
				syncDebugLog("sim:live-game-already-played", { gid });
				if (
					(await idb.cache.collegeSchedule()).some((game) => game.gid === gid)
				) {
					logEvent(
						{
							type: "error",
							text: "That game isn't up yet: its night comes after the next one.",
							saveToDb: false,
						},
						conditions,
					);
				} else {
					sayGameAlreadyPlayed();
				}
			}
			return cbNoGames();
		}
		slicePlayed(run);
		await showResults(["gameSim"], played.playByPlay);
		return cbNoGames();
	};

	// Simulates a day of games. If there are no games left, it calls cbNoGames.
	// Promise is resolved after games are run
	const cbPlayGames = async () => {
		if (gidOneGame !== undefined && isCollegeGid(gidOneGame)) {
			return cbPlayCollegeGame(gidOneGame);
		}
		noteProDay();
		await updateStatus(`Playing (${helpers.daysLeft(false, numDays)})`);

		// ROWS LEFT FOR DATES WITH NO GAMES, in a season built while those
		// were days (season/offDays.ts): the sim skips them now. Off the
		// schedule before the night is read, riding this sim's changeset so
		// the whole room drops them together. Their days are counted at the
		// next night's countdown (calendarTicks.ts nightTick).
		const sweptOffDays = await sweepOffDays();
		if (sweptOffDays.length > 0) {
			syncDebugLog("schedule:off-days-swept", { gids: sweptOffDays });
		}

		let schedule = await season.getSchedule(true);

		// Which of the scheduled games already have a final result saved. The
		// games cache holds this season's games keyed by gid, so a hit means a
		// completed game.
		const playedGids = new Set<number>();
		for (const game of schedule) {
			if ((await idb.cache.games.get(game.gid)) !== undefined) {
				playedGids.add(game.gid);
			}
		}

		// SWEEP ORPHANS FIRST - scheduled games that already have a saved result
		// (see orphanedSchedule.ts for the field incident). Deleting the row is
		// what the sim that produced the result would have done; doing it here
		// un-wedges the day, and the deletions ride this sim's changeset so the
		// whole room heals from one device pressing Sim. Done BEFORE
		// scheduleForSim so a single-game sim of an orphan falls into the honest
		// requestedGameMissing path ("already been played") rather than the
		// fence's "someone else got there first, the result will appear in a
		// moment" - which, for an orphan, never comes true.
		const orphaned = orphanedScheduleGids(schedule, (gid) =>
			playedGids.has(gid),
		);
		if (orphaned.length > 0) {
			syncDebugLog("schedule:orphans-swept", {
				day: schedule[0]?.day,
				gids: orphaned,
			});
			for (const gid of orphaned) {
				await idb.cache.schedule.delete(gid);
			}
			// Tell the page. The sweep's most common trigger is someone pressing
			// Sim on the dead card from the Daily Schedule, a path that then bails
			// without simming anything - and with no update event, that page kept
			// rendering the card it had just deleted until something unrelated
			// refreshed it. A field report confirmed exactly that: the log showed
			// orphans-swept and the publish, and the screen showed no change.
			await toUI("realtimeUpdate", [["gameSim"]]);
			schedule = await season.getSchedule(true);
		}

		// Refreshed here so every game simmed today is priced off the same
		// correction, and so a multi-day sim picks up what each day taught it.
		spreadBiases = await getTeamSpreadBias(g.get("season"));

		// If live game sim, only do that one game, not the whole day.
		const plan = scheduleForSim(schedule, slice);
		schedule = plan.games;
		const dayOver = plan.dayOver;

		// THE GAME ASKED FOR IS NOT ON THE SCHEDULE - already played, by this
		// device moments ago or by another one. Nothing to sim, and stopping is
		// the only safe move.
		//
		// Falling through was catastrophic in the playoffs. Below, an empty
		// schedule during PHASE.PLAYOFFS is read as "the next playoff day hasn't
		// been generated yet", so it generates one - and then re-reads the
		// schedule WITHOUT the single-game filter and sims every game on it. Ask
		// to watch one game that is already over and the whole next day of the
		// playoffs runs behind you: exactly the "I live-simmed game 5, and when I
		// left, game 6 had already been played" report. A request to play one
		// game must never be able to advance the timeline.
		if (plan.requestedGameMissing) {
			syncDebugLog("sim:live-game-already-played", { gid: gidOneGame });
			sayGameAlreadyPlayed();
			return cbNoGames();
		}

		// A day takes tonight's college games with it (playCollegeDay plays
		// them after its own): claimed with it, so a league mate's own
		// college game can't be played here as well.
		const claimDayOrBail = async (games: ScheduleGame[]) => {
			const { day, date } = games[0]!;
			const gids = games.map((game) => game.gid);
			const endsDay = dayOver && dayStep.holdDayClose !== true;
			const college =
				endsDay && !isTradeDeadlineGame(games[0])
					? await collegeGidsTonight()
					: [];
			if (slice === undefined) {
				gids.push(...college);
			}
			if (!(await claimSliceOrBail(day, gids, date, endsDay))) {
				return false;
			}
			// The day's last game, played on its own, ends the day, its college
			// games with it. Unless a league mate is playing one of those right
			// now: then the end waits, for a step of its own.
			if (
				slice !== undefined &&
				college.length > 0 &&
				!(await claimSimDayFence(day, college, {
					singleGame: true,
					endsDay,
					owner: run,
				}))
			) {
				syncDebugLog("sim:day-close-waits", { day });
				dayStep = { ...dayStep, holdDayClose: true };
			}
			return true;
		};

		if (await stopsAtSimStop()) {
			return cbNoGames();
		}

		// A DATE ONLY COLLEGE PLAYS ON before the pros' next night (the
		// All-Star break, a holiday): a day of its own, its college games
		// only (collegeLevel/proDays.ts collegeOnlyDates). Claimed as a slice
		// of the pro day it comes before, as one of tonight's college games
		// is (cbPlayCollegeGame); the pro day claims the rest.
		const collegeOnly =
			slice === undefined ? await collegeOnlyToday() : undefined;
		if (collegeOnly) {
			const gids = (await idb.cache.collegeSchedule())
				.filter((game) => game.day <= collegeOnly.night)
				.map((game) => game.gid);
			if (
				!(await claimSliceOrBail(collegeOnly.proDay, gids, collegeOnly.date))
			) {
				return cbNoGames();
			}
			sliceBeingWritten(run);
			await playCollegeOnlyDay(collegeOnly.night, conditions);
			slicePlayed(run);
			await showResults(["gameSim"], undefined);
			if (numDays - 1 <= 0) {
				return cbNoGames();
			}
			await playDays(
				run,
				numDays - 1,
				conditions,
				false,
				undefined,
				undefined,
				undefined,
				nextDayStep,
			);
			return;
		}

		if (isTradeDeadlineGame(schedule[0])) {
			if (!(await claimDayOrBail(schedule))) {
				return cbNoGames();
			}
			sliceBeingWritten(run);
			await season.deleteScheduledTradeDeadline(schedule[0]!.gid);
			await phase.newPhase(PHASE.AFTER_TRADE_DEADLINE, conditions);
			slicePlayed(run);
			await playDays(
				run,
				numDays - 1,
				conditions,
				false,
				undefined,
				undefined,
				undefined,
				nextDayStep,
			);
		} else {
			// This should also call cbNoGames after the playoffs end, because g.get("phase") will have been incremented by season.newSchedulePlayoffsDay after the previous day's games
			// College: when the regular season runs out, the conference
			// tournaments go on, a round at a time.
			if (
				schedule.length === 0 &&
				g.get("phase") !== PHASE.PLAYOFFS &&
				g.get("college") &&
				(await advanceCollegeConfTourneys(conditions))
			) {
				schedule = await season.getSchedule(true);
			}

			if (schedule.length === 0 && g.get("phase") !== PHASE.PLAYOFFS) {
				return cbNoGames();
			}

			const tids = new Set<number>();

			// Will loop through schedule and simulate all games
			if (schedule.length === 0 && g.get("phase") === PHASE.PLAYOFFS) {
				// Sometimes the playoff schedule isn't made the day before, so make it now
				// This works because there should always be games in the playoffs phase. The next phase will start before reaching this point when the playoffs are over.
				await season.newSchedulePlayoffsDay();
				schedule = await season.getSchedule(true);
			}

			if (schedule.length > 0 && !(await claimDayOrBail(schedule))) {
				return cbNoGames();
			}

			for (const matchup of schedule) {
				tids.add(matchup.homeTid);
				tids.add(matchup.awayTid);
			}

			// The smart CPU's calls on its hurt players, for tonight's games
			// (made after last night's as well; only again if games were played
			// since - one watched live, say).
			await planPlayThrough();

			// Whoever played earlier today (a game watched first, games at their
			// tips) and was traded since sits tonight out (dayClose.ts).
			const playedToday = pidsPlayedOn(
				await idb.cache.games.getAll(),
				g.get("season"),
				schedule[0]?.day,
			);
			const teams = await loadTeams(
				Array.from(tids),
				conditions,
				undefined,
				playedToday,
			); // Play games

			await cbSimGames(schedule, teams, dayOver);
		}
	};

	// A HELD DAY'S END, run (dayClose.ts): before anything of the next day,
	// where the league's advances run, claimed on the room's fence as its
	// own slice of the day. "none": no day was waiting; "closed": it ended
	// (playoffsOver: the night it set was none - the playoffs are over);
	// "refused": it can't end here now (said why).
	const closeHeldDay = async (): Promise<
		| { outcome: "none" | "refused" }
		| { outcome: "closed"; playoffsOver: boolean }
	> => {
		const kept = g.get("dayCloseDue");
		if (kept !== undefined && kept.season !== g.get("season")) {
			syncDebugLog("sim:day-close-dropped", { season: kept.season });
			await setGameAttributes({ dayCloseDue: undefined });
		}
		const due = await getDayDue();
		if (due === undefined) {
			return { outcome: "none" };
		}
		if (!advancesHere()) {
			syncDebugLog("sim:day-close-not-here", { day: due.day });
			return { outcome: "refused" };
		}
		// (With the day's college games, played as it ends: a league mate may be
		// playing his school's right now.)
		if (
			!(await claimSliceOrBail(
				due.day,
				[DAY_CLOSE_GID, ...(await collegeGidsTonight())],
				due.date,
			))
		) {
			return { outcome: "refused" };
		}

		sliceBeingWritten(run);
		const updateEvents: UpdateEvents = ["gameSim"];
		await countDownDay({
			simmedDay: due.day,
			pidsInjuredOneGameOrLess: new Set(due.quiet),
			updateEvents,
			phaseOfDay: due.phase,
		});
		await setGameAttributes({ dayCloseDue: undefined });
		slicePlayed(run);
		syncDebugLog("sim:day-closed", { day: due.day });

		// What the day's end changed, on the bars and the ticker, as after a
		// day's games.
		await recomputeLocalUITeamOvrs();
		try {
			await updateTickerItems();
		} catch (error) {
			console.error("Ticker refresh after day close failed", error);
		}

		const playoffsOver =
			g.get("phase") === PHASE.PLAYOFFS &&
			(await season.newSchedulePlayoffsDay());

		await toUI("realtimeUpdate", [updateEvents]);
		return { outcome: "closed", playoffsOver };
	};

	// The held day a single game can't be played past: it ends first, in a
	// step of its own (game.play runs it before a single game where it can),
	// so a game of the next day waits for it.
	const sayDayNotClosed = () => {
		logEvent(
			{
				type: "error",
				text: "The last day hasn't finished yet. Try again in a moment.",
				saveToDb: false,
			},
			conditions,
		);
	};

	// This simulates a day, including game simulation and any other bookkeeping that needs to be done
	const cbRunDay = async () => {
		// An online league's free agents, before anybody's roster is looked at.
		// (Not for one GM's own game: that's no hour anybody else knows of.)
		if (
			start &&
			numDays > 0 &&
			gidOneGame === undefined &&
			!dayStep.closeOnly
		) {
			await settleBeforeGames();
		}

		const userTeamSizeError = await team.checkRosterSizes("user");

		if (!userTeamSizeError) {
			// A sim ran (or is about to): reset the roster-block dedup so a future
			// block - even the same team going over again - announces fresh.
			clearRosterBlockNotice();
			await updatePlayMenu();

			// The day before's end first, if it was held (dayClose.ts). A
			// single game never runs it - its publish is no advance - and
			// waits for it.
			// (One no device ended, worked out from the league (dayDue.ts), is
			// for a day's sim to end: a league mate's own game goes ahead.)
			if (
				slice === undefined
					? (await getDayDue()) !== undefined
					: dueThisSeason(g.get("dayCloseDue"), g.get("season")) &&
						!(await isOfDayDue(gidOneGame))
			) {
				if (slice !== undefined) {
					syncDebugLog("sim:game-waits-day-close", { gid: gidOneGame });
					sayDayNotClosed();
					await cbNoGames();
					return;
				}
				const closed = await closeHeldDay();
				if (closed.outcome === "refused") {
					await cbNoGames();
					return;
				}
				if (
					closed.outcome === "closed" &&
					(dayStep.closeOnly || closed.playoffsOver)
				) {
					await cbNoGames(closed.playoffsOver);
					return;
				}
			} else if (dayStep.closeOnly) {
				// (A stale due, from a season gone, is let go here too.)
				await closeHeldDay();
				await cbNoGames();
				return;
			}

			if (numDays > 0) {
				// Keep playing, unless a stop was requested
				if (run.shouldContinue(numDays)) {
					// (A long sim's box scores and replays, before there are too
					// many to hold.)
					await idb.cache.flushIfHeavy();

					if (g.get("phase") !== PHASE.PLAYOFFS) {
						await team.checkRosterSizes("other", {
							only: slice && (await teamsPlaying(slice)),
						});
					}

					await cbPlayGames();
				} else {
					// Update UI if stopped
					await cbNoGames();
				}
			} else {
				// Not sure why we get here sometimes, but we do
				const playoffsOver =
					g.get("phase") === PHASE.PLAYOFFS &&
					(await season.newSchedulePlayoffsDay());
				await cbNoGames(playoffsOver);
			}
		} else {
			await run.finish();
			await updatePlayMenu();
			await updateStatus();
			logEvent(
				{
					type: "error",
					text: userTeamSizeError,
					saveToDb: false,
				},
				conditions,
			);
			// In a synced league the sim only runs on the simmer's device, so the
			// error above is local to it - a follower just sees the timer come and
			// go. Announce to the room why the sim was skipped (no-op offline).
			void notifyRosterBlockedSim();
		}
	};

	await cbRunDay();

	return liveSimDelivered;
};

/**
 * Play one or more days of games, if no other sim is running.
 *
 * This also handles the case where there are no more games to be played by switching the phase to either the playoffs or before the draft, as appropriate.
 *
 * @memberOf core.game
 * @param {number} numDays An integer representing the number of days to be simulated. If numDays is larger than the number of days remaining, then all games will be simulated up until either the end of the regular season or the end of the playoffs, whichever happens first.
 * @param {number?} gidOneGame Game ID number if we just want to sim one game rather than the whole day. Must be defined if playByPlay is true.
 * @param {boolean?} playByPlay When true, an array of strings representing the play-by-play game simulation are included in the api.realtimeUpdate raw call.
 * @param dayStep holdDayClose: a day's last game leaves its end for a step of its own (dayClose.ts, closeDay). gids: just these of today's games; clock: the clock they tipped on (leagueClock.ts); speed3d: how fast their 3D plays.
 * @returns Whether a live playback reached the screen (see liveSimDelivered).
 */
const play = async (
	numDays: number,
	conditions: Conditions,
	gidOneGame?: number,
	playByPlay?: boolean,
	dayStep: Pick<DayStep, "holdDayClose" | "gids" | "clock" | "speed3d"> = {},
): Promise<boolean> => {
	const slice = sliceOf(gidOneGame, dayStep);
	// With the room's auto play on the real clock, a day ends at the clock's
	// midnight, however early its last game is played (a league mate's own).
	if (slice !== undefined && roomClockEndsDay()) {
		dayStep = { ...dayStep, holdDayClose: dayStep.holdDayClose ?? true };
	}

	// A single game of the next day comes after the held end of the day
	// before (dayClose.ts): that first, as its own step, where it can run.
	if (
		slice !== undefined &&
		advancesHere() &&
		(await getDayDue()) !== undefined &&
		!(await isOfDayDue(gidOneGame)) &&
		!lock.get("newPhase") &&
		!sim.isActive()
	) {
		await runPlay(1, conditions, undefined, undefined, { closeOnly: true });
	}
	return runPlay(numDays, conditions, gidOneGame, playByPlay, dayStep);
};

// THE END OF A HELD DAY, as a step of its own (dayClose.ts): nothing when no
// day is waiting to end. (A playoff night never drawn up is drawn up.)
export const closeDay = async (conditions: Conditions) => {
	if (g.get("dayCloseDue") !== undefined || (await getDayDue()) !== undefined) {
		await runPlay(1, conditions, undefined, undefined, { closeOnly: true });
	} else if (
		g.get("phase") === PHASE.PLAYOFFS &&
		(await season.getSchedule()).length === 0
	) {
		await runPlay(0, conditions, undefined, undefined, {});
	}
};

// The pro teams in these games.
const teamsPlaying = async (gids: readonly number[]) =>
	(await season.getSchedule())
		.filter(({ gid }) => gids.includes(gid))
		.flatMap(({ homeTid, awayTid }) => [homeTid, awayTid]);

// THE ROSTERS OF THE TEAMS IN A GAME, within the limits before it is played:
// theirs only, as the rest of the day's teams may be playing on a league mate's
// device at this moment. And as a change of its own (beforeSim). Every device
// used to cut and fill every computer team's as a part of the game it played,
// so two that let the same player go at the same moment were two moves of him,
// and the game of whoever was second was taken back with it - one he had just
// watched. A whole day's are the day's: only one of those can be played.
const fixRosterSizes = async (slice: readonly number[]) => {
	await beforeSim(["main", ROSTER_SIZES], async () => {
		// (A GM's too, where the game no longer waits for him. If it does, the
		// sim itself says so.)
		await team.checkRosterSizes("user", { sort: false });
		if (g.get("phase") !== PHASE.PLAYOFFS) {
			await team.checkRosterSizes("other", {
				only: await teamsPlaying(slice),
				sort: false,
			});
		}
	});
};

const runPlay = async (
	numDays: number,
	conditions: Conditions,
	gidOneGame: number | undefined,
	playByPlay: boolean | undefined,
	dayStep: DayStep,
): Promise<boolean> => {
	const slice = sliceOf(gidOneGame, dayStep);
	if (slice !== undefined && !lock.get("newPhase") && !sim.isActive()) {
		await fixRosterSizes(slice);
	}

	// A single-game sim (gidOneGame set: a live sim or "Sim one game") must
	// never push a phone notification - only a full day/week/month sim does.
	// Flag the whole window up front (before any game is written or the live
	// game navigates) so afterAction stays silent no matter what drains the
	// changeset; a day sim (gidOneGame undefined) clears it so it notifies.
	// (The clock's tips as well: the day's end tells everyone.)
	let closeSingleGameSim: (() => void) | undefined;
	if (slice !== undefined) {
		closeSingleGameSim = beginSingleGameSim();
	} else {
		resetSingleGameSims();
	}

	// A game being WATCHED is different from one silently simmed: the room
	// should hear about it, just not while the watcher is still on Q1. Hold
	// its pushes here and release them when the playback ends. Without this
	// they were dropped outright, which is why a playoff run watched game by
	// game announced nothing to anyone.
	if (gidOneGame !== undefined && playByPlay) {
		beginLiveSimNotificationHold();
	}

	// The same check sim.run makes before starting, made here first so a
	// refused sim can say why. Nothing is awaited between here and sim.run.
	const canStartGames = !lock.get("newPhase") && !sim.isActive();

	// A silently-refused sim reads as a broken button. Name the reason.
	//
	// Unconditional, not just in a synced room: the play menu disables itself
	// while a sim runs, but the Watch/Sim buttons on the daily schedule do
	// not, and auto play can take the sim between the page rendering and the
	// click landing. That is now the most likely press to be refused, and it
	// used to be refused in complete silence.
	if (!canStartGames) {
		syncDebugLog("sim:cannot-start", {
			sim: sim.getState(),
			newPhase: lock.get("newPhase"),
		});
		logEvent(
			{
				type: "error",
				text: lock.get("newPhase")
					? "Can't sim: a phase change is still finishing (or a previous one didn't finish cleanly). If this persists, reload the page."
					: "Can't sim: a sim is already running (or a previous one didn't finish cleanly). If this persists, reload the page.",
				persistent: true,
				saveToDb: false,
			},
			conditions,
		);
	}

	let liveSimDelivered = false;
	try {
		if (canStartGames) {
			// Bracket the whole sim (all days, including the recursive continuations
			// nested inside cbRunDay) so a concurrent runSuppressed call can't swallow
			// the sim's interleaved writes and leave its delta unpublished.
			// (A whole day or more is a timeline advance, published as one -
			// see changeTracker.advanceLabel.)
			const advance = slice === undefined ? "playMenu.sim" : undefined;
			changeTracker.beginSim(advance);
			// The room held busy from the first day to the last, however long
			// after the call that started it (advanceLease.ts).
			if (advance) {
				beginRoomAdvance();
			}
			// (The Speed Log page's log, when on.)
			const startPhase = g.get("phase");
			beginPlay();
			let failed = true;
			try {
				await sim.run(async (run) => {
					try {
						liveSimDelivered = await playDays(
							run,
							numDays,
							conditions,
							true,
							gidOneGame,
							playByPlay,
							closeSingleGameSim,
							dayStep,
						);
					} finally {
						// Claimed and never simmed (an error on the way): nobody
						// has to wait for it.
						releaseUnplayedSlices(run);
					}
				});
				failed = false;
			} finally {
				await changeTracker.savesStarted();
				endPlay(startPhase);
				changeTracker.endSim(advance);
				if (advance) {
					endRoomAdvance();
				}
				if (failed) {
					// (What it had played and sent before stands.)
					await runAfterActionHook("playMenu", advance ? "sim" : "simGame", {
						failed,
					});
				}
			}
		}
	} finally {
		// The force-silent window must NEVER outlive this call. Its normal end
		// is in cbNoGames (right after the sim's silent drain), but a refused
		// start (canStartGames false) or an error before cbNoGames used to
		// leave the flag stuck on - silencing EVERY notification from this
		// device (phase changes included) until a page refresh, while sync
		// itself kept working so nothing looked wrong.
		closeSingleGameSim?.();
	}

	return liveSimDelivered;
};

export default play;
