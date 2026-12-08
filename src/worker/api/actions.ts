import { PHASE } from "../../common/constants.ts";
import { draft, game, season, trade } from "../core/index.ts";
import { idb } from "../db/index.ts";
import {
	g,
	helpers,
	local,
	lock,
	logEvent,
	sim,
	toUI,
	toUIWithoutWaiting,
	updateStatus,
} from "../util/index.ts";
import { changeTracker } from "../db/changeTracker.ts";
import { isCollegeGid } from "../../common/college.ts";
import { shownCollegeDay } from "../core/collegeLevel/proDays.ts";
import type { Conditions, TradeTeams } from "../../common/types.ts";
import {
	collegeTonightThrough,
	playCollegeGameNight,
	playOwnCollegeGame,
	proDaysToCollegeDay,
} from "../core/collegeLevel/season.ts";
import { getSyncEngine } from "../core/sync/engineHolder.ts";
import {
	claimSimDayFence,
	completeClaimedSimDayFence,
	lastSimDayRejection,
	outboxIsEmpty,
} from "../core/sync/simDayFence.ts";
import {
	beginSingleGameSim,
	runAfterActionHook,
} from "../core/sync/afterActionHook.ts";

type TradeForOptions = {
	dpid?: number;
	pid?: number;
	otherDpids?: number[];
	otherPids?: number[];
	tid?: number;
	userDpids?: number[];
	userPids?: number[];
};

const tradeFor = async (arg: TradeForOptions, conditions: Conditions) => {
	let teams: TradeTeams | undefined;

	if (arg.pid !== undefined) {
		const p = await idb.cache.players.get(arg.pid);

		if (!p || p.tid < 0) {
			return;
		}

		// Start new trade for a single player, like a Trade For button
		teams = [
			{
				tid: g.get("userTid"),
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
			{
				tid: p.tid,
				pids: [arg.pid],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
		];
	} else if (arg.dpid !== undefined) {
		const dp = await idb.cache.draftPicks.get(arg.dpid);

		if (!dp) {
			return;
		}

		// Start new trade for a single player, like a Trade For button
		teams = [
			{
				tid: g.get("userTid"),
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
			{
				tid: dp.tid,
				pids: [],
				pidsExcluded: [],
				dpids: [arg.dpid],
				dpidsExcluded: [],
			},
		];
	} else if (
		arg.userPids &&
		arg.userDpids &&
		arg.otherPids &&
		arg.otherDpids &&
		arg.tid !== undefined
	) {
		// Start a new trade with everything specified, from the trading block
		teams = [
			{
				tid: g.get("userTid"),
				pids: arg.userPids,
				pidsExcluded: [],
				dpids: arg.userDpids,
				dpidsExcluded: [],
			},
			{
				tid: arg.tid,
				pids: arg.otherPids,
				pidsExcluded: [],
				dpids: arg.otherDpids,
				dpidsExcluded: [],
			},
		];
	} else if (arg.tid !== undefined) {
		// Start trade with team, like from League Finances
		teams = [
			{
				tid: g.get("userTid"),
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
			{
				tid: arg.tid,
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
		];
	}

	// Start a new trade based on a list of pids and dpids, like from the trading block
	if (teams) {
		await trade.create(teams);
		toUIWithoutWaiting(
			"realtimeUpdate",
			[[], helpers.leagueUrl(["trade"])],
			conditions,
		);
	}
};

export const runDraft = async (
	action: Parameters<typeof draft.runPicks>[0],
	conditions: Conditions,
) => {
	if (
		g.get("phase") === PHASE.DRAFT ||
		g.get("phase") === PHASE.FANTASY_DRAFT ||
		g.get("phase") === PHASE.EXPANSION_DRAFT
	) {
		await updateStatus("Draft in progress...");
		await draft.runPicks(action, conditions);
	}
};

const untilPick = async (dpid: number, conditions: Conditions) => {
	await runDraft({ type: "untilPick", dpid }, conditions);
};

const addToTradingBlock = (
	// Require at least one of pids or dpids
	param:
		| {
				pids: number[];
				dpids?: number[];
		  }
		| {
				pids?: number[];
				dpids: number[];
		  },
	conditions: Conditions,
) => {
	toUIWithoutWaiting(
		"realtimeUpdate",
		[[], helpers.leagueUrl(["trading_block"]), param],
		conditions,
	);
};

const liveGame = async (gid: number, conditions: Conditions) => {
	if (isCollegeGid(gid)) {
		await playCollegeGame(gid, true, conditions);
		return;
	}
	await toUI(
		"realtimeUpdate",
		[
			[],
			helpers.leagueUrl(["live_game"]),
			{
				fromAction: true,
			},
		],
		conditions,
	);
	// Awaited, unlike upstream. In a sync room the api layer stamps the room's
	// position when this call RESOLVES - fire-and-forget meant the stamp was
	// written before the game had simulated, so a live sim of the season's final
	// game left the room stamped one day (and one phase) in the past. Every
	// caught-up device then read as "ahead of the room" and ground through
	// full-log replays forever. The page navigation above has already happened,
	// so awaiting costs the UI nothing.
	const delivered = await game.play(1, conditions, gid, true);

	// THE SIM DID NOT HAPPEN, AND THE PAGE IS ALREADY THERE.
	//
	// Navigating first is what makes the button feel instant, but it means every
	// way game.play can decline - the lock held by an auto-play day, the game
	// already played, an illegal roster, the trade deadline, the room's fence -
	// strands the user on a live game page that says "Loading..." and never
	// stops. Each of those explains itself in a toast; this is what stops the
	// screen lying about it. Back to the day's schedule, where the game they
	// wanted is listed with whatever actually became of it.
	if (!delivered) {
		toUI(
			"realtimeUpdate",
			[[], helpers.leagueUrl(["daily_schedule"])],
			conditions,
		);
	}
};

// A college game (a school's), watched or simmed: its night played here and
// now (collegeLevel/season.ts playCollegeGameNight); a watched one then
// plays out on the pro live game page, 3D court and all, as a pro game does
// (play.ts).
const playCollegeGame = async (
	gid: number,
	live: boolean,
	conditions: Conditions,
) => {
	// In a shared league, a league mate not in charge of simming: his
	// school's game alone (worker/index.ts let it through as his own game,
	// sync/ownGameSimGate.ts), as the pros' own game (Alex 12-08).
	const engine = getSyncEngine();
	const ownOnly = engine !== undefined && !engine.isAuthority();
	// The next college night a pro day or more ahead (no college games
	// tonight): the pro days before it first, as Sim to day plays them.
	const through = await collegeTonightThrough();
	const scheduled = (await idb.cache.collegeSchedule()).find(
		(game) => game.gid === gid,
	);
	if (
		!ownOnly &&
		through !== undefined &&
		scheduled &&
		scheduled.day > through &&
		!sim.isActive()
	) {
		await simToCollegeDay(
			shownCollegeDay(g.get("season"), scheduled.day),
			conditions,
		);
	}
	// Whatever drains the changes while it plays: published as one game
	// (sync/afterAction.ts), as play.ts does a pro one's.
	const closeSingleGameSim = engine ? beginSingleGameSim() : undefined;
	if (live) {
		// Held from before the page changes, so the scores bar keeps the
		// school's games (with tonight's results to come) as it showed them.
		await toUI("updateLocal", [{ liveGameInProgress: true }]);
		await toUI(
			"realtimeUpdate",
			[[], helpers.leagueUrl(["live_game"]), { fromAction: true }],
			conditions,
		);
	}
	// In a shared league, the games it plays are claimed first, a slice of
	// the pro day tonight's nights go with (sync/simDayFence.ts): no game is
	// ever played on two devices. Refused, it says why and plays nothing.
	let claimed: number[] | undefined;
	let refused = false;
	const fence = engine
		? async (proDay: number, gids: number[]) => {
				const granted = await claimSimDayFence(proDay, gids, {
					singleGame: true,
				});
				if (granted) {
					claimed = gids;
				} else {
					refused = true;
					logEvent(
						{
							type: "error",
							text:
								lastSimDayRejection() === "day-already-run"
									? "The league has already played past this night, but this device still has it scheduled, so it can't sim here."
									: "Someone else got to this game first, so it wasn't simmed here. Catching up to the cloud now — the result will appear in a moment.",
							persistent: true,
						},
						conditions,
					);
				}
				return granted;
			}
		: undefined;
	let played: Awaited<ReturnType<typeof playCollegeGameNight>>;
	if (sim.isActive() || lock.get("newPhase")) {
		logEvent(
			{
				type: "error",
				text: "Can't sim: a sim is already running (or a previous one didn't finish cleanly). If this persists, reload the page.",
				persistent: true,
			},
			conditions,
		);
	} else {
		await sim.run(async () => {
			changeTracker.beginSim();
			try {
				await updateStatus("Playing...");
				played = ownOnly
					? await playOwnCollegeGame(gid, live, fence!)
					: await playCollegeGameNight(gid, live, fence);
			} finally {
				changeTracker.endSim();
			}
		});
	}
	if (claimed) {
		// Up to the room now, and the slice closed once the room has it (or,
		// queued, when its upload lands), as play.ts closes a pro game's.
		// Claimed but not played (it broke off): left to its lease, never
		// closed, or its games would be fenced off unplayed for good.
		const synced = await runAfterActionHook(
			"actions",
			live ? "liveGame" : "simGame",
			{ silent: true },
		);
		if (played) {
			completeClaimedSimDayFence({
				synced: synced && (await outboxIsEmpty()),
				singleGame: true,
				gids: claimed,
			});
		}
	}
	closeSingleGameSim?.();
	if (ownOnly && !played && !refused) {
		logEvent(
			{
				type: "error",
				text: "That game isn't up yet: its night comes after the next one.",
				saveToDb: false,
			},
			conditions,
		);
	}
	if (!live || !played?.playByPlay) {
		if (live) {
			await toUI("updateLocal", [{ liveGameInProgress: false }]);
		}
		toUI(
			"realtimeUpdate",
			[
				["gameSim"],
				live ? helpers.leagueUrl(["daily_schedule", "college"]) : undefined,
			],
			conditions,
		);
		return;
	}
	// Only this game's page can say it's over (onLiveSimOver).
	local.liveSimGid = gid;
	await toUI("updateLocal", [{ liveGameInProgress: true, ownLiveSim: true }]);
	await toUI(
		"realtimeUpdate",
		[
			["gameSim"],
			helpers.leagueUrl(["live_game"]),
			{ gidOneGame: gid, playByPlay: played.playByPlay },
		],
		conditions,
	);
};

const simGame = async (gid: number, conditions: Conditions) => {
	if (isCollegeGid(gid)) {
		await playCollegeGame(gid, false, conditions);
		return;
	}
	await game.play(1, conditions, gid);
};

// TODAY'S GAMES WITHOUT A HUMAN TEAM IN THEM, simmed so the user games are
// left to play: every team in userTids sits out - all the teams picked in
// multi team mode, and in a cloud room every league mate's. Each one just as
// "Sim game" sims it (game.play for its gid alone: its own claim on the room's
// fence, published as a single game), one after another. Stops at the first
// one that doesn't go - play has already said why.
const simCpuGames = async (_param: unknown, conditions: Conditions) => {
	const userTids = new Set(g.get("userTids"));
	const isCpuGame = (game: { homeTid: number; awayTid: number }) =>
		game.homeTid >= 0 &&
		game.awayTid >= 0 &&
		!userTids.has(game.homeTid) &&
		!userTids.has(game.awayTid);
	const gids = (await season.getSchedule(true))
		.filter(isCpuGame)
		.map((game) => game.gid);
	for (const gid of gids) {
		const stillToPlay = async () =>
			(await season.getSchedule(true)).some((game) => game.gid === gid);
		if (!(await stillToPlay())) {
			continue;
		}
		await game.play(1, conditions, gid);
		if (await stillToPlay()) {
			break;
		}
	}
};

const simToGame = async (gid: number, conditions: Conditions) => {
	// A school's game: pro days until its college night is next.
	if (isCollegeGid(gid)) {
		const game = (await idb.cache.collegeSchedule()).find(
			(game) => game.gid === gid,
		);
		if (game) {
			await simToCollegeDay(
				shownCollegeDay(g.get("season"), game.day),
				conditions,
			);
		}
		return;
	}
	const numDays = await season.getDaysLeftSchedule(gid);
	await updateStatus("Playing..."); // For quick UI updating, before game.play
	await game.play(numDays, conditions);
};

// The college Daily Schedule's Sim to day: pro days until that day's college
// nights are tonight's (college nights come with the pro days they're
// played with).
const simToCollegeDay = async (day: number, conditions: Conditions) => {
	if (
		g.get("phase") !== PHASE.REGULAR_SEASON &&
		g.get("phase") !== PHASE.AFTER_TRADE_DEADLINE
	) {
		return;
	}
	const numDays = await proDaysToCollegeDay(day);
	if (numDays > 0) {
		await updateStatus("Playing...");
		await game.play(numDays, conditions);
	}
};

export default {
	addToTradingBlock,
	liveGame,
	simCpuGames,
	simGame,
	simToCollegeDay,
	simToGame,
	tradeFor,
	untilPick,
};
