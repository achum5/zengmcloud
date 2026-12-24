import "../common/polyfills.ts";
import api from "./api/index.ts";
import * as common from "../common/constants.ts";
import * as core from "./core/index.ts";
import * as db from "./db/index.ts";
import * as util from "./util/index.ts";
import * as random from "../common/random.ts";
import { promiseWorker } from "./util/promiseWorker.ts";
import { changeTracker } from "./db/changeTracker.ts";
import { afterAction } from "./core/sync/afterAction.ts";
import { beginEdit } from "./core/sync/editTurns.ts";
import {
	ALLSTAR_SIM_AUTHORITY_LOCKED,
	isPlayoffDayAdvanceCall,
	isSimAuthorityLockedCall,
	PLAY_MENU_SIM_AUTHORITY_EXEMPT,
} from "./core/sync/actionLabels.ts";
import { playGameOnServer } from "./core/sync/gameOnServer.ts";
import {
	askServerToCall,
	isCommissioner,
	leagueServer,
	simmedByServer,
} from "./core/sync/leagueServer.ts";
import {
	decideOwnGameSimCall,
	isOwnGameSimCall,
} from "./core/sync/ownGameSimGate.ts";
import { beginAction } from "./util/actionContext.ts";
import { syncDebugLog } from "./core/sync/debugLog.ts";
import { setAfterActionHook } from "./core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveBroadcastStartHook,
} from "./core/sync/liveBroadcastHook.ts";
import { getSyncEngine } from "./core/sync/engineHolder.ts";
import { waitForCatchUp } from "./core/sync/catchUpWait.ts";
import { stillSyncOwner } from "./core/sync/instanceOwner.ts";
import type { Conditions } from "../common/types.ts";
import { getLeaguePosition } from "./core/sync/leaguePosition.ts";
import {
	beginOwnLiveSimRequest,
	getSimSafety,
	getSyncRequired,
	liveGameHoldingDay,
	mateLiveCallFor,
	restoreSyncRequiredFromMeta,
	shareClockGames,
	startLiveBroadcast,
	watchLiveBroadcast,
} from "./core/sync/connect.ts";

// Let the game engine trigger a publish when a multi-day (fire-and-forget) sim
// finishes, without a static import cycle from game core into the sync layer.
setAfterActionHook(afterAction);

// Same pattern for starting a live-sim broadcast the instant a live single-game
// sim's play-by-play is ready (a no-op unless connected). The simmer's game
// broadcasts as the room's watch-party; anyone else's own-game live sim
// broadcasts as opt-in - a header pill on every other device.
setLiveBroadcastStartHook((gid, playByPlay) => {
	void startLiveBroadcast(gid, playByPlay);
});
setClockGamesSimmedHook(shareClockGames);
import { registerGlobal } from "../common/registerGlobal.ts";
import { getCopies, getCopy } from "./db/deprecatedConsoleApi.ts";

// Old functions that people used from the console. They are added to the idb object itself so bbgm.idb.league etc. still work, but they are not in the type of idb, so the app can't use them.
Object.assign(db.idb, { getCopies, getCopy });

registerGlobal({
	...common,
	...core,
	...db,
	...util,
	random,
});

if (__NODE_ENV === "development") {
	import("./core/debug/index.ts").then(({ default: debug }) => {
		registerGlobal({ debug });
	});

	// Turn on cloud-sync change tracking so we can watch changesets in the
	// console as we play. Dev only - no effect on production.
	changeTracker.enable();
}

// Calls we never want to changeset-log: bulk league import, and read-only view
// fetches that run on every navigation and produce no changes anyway. These are
// also allowed while cloud sync is not ready because they do not publish shared
// league changes.
const SKIP_CHANGESET_CAPTURE = new Set([
	// The page's hello as it loads and its setup (ui/index.tsx): no league
	// change, and the loading screen waits on them. Captured, a page opened
	// beside another tab of a shared league sent its hello through every sync
	// check - a server round trip, catching up to the room - before it could
	// get past "Loading backend...".
	"ping",
	"init",
	"createStream",
	// Creating/importing a league writes the WHOLE league (its entire baseline -
	// ~1000+ records). That is never a delta to sync: every device gets the initial
	// league by importing the same file, and the room only ever syncs changes made
	// AFTER that. Without this, creating/importing while a session is active would
	// publish the whole league to the room (spamming every follower) and fire a
	// bogus notification (e.g. "the bracket is set", from the imported phase). All
	// its writes are awaited inside the createLeague call, so suppressing the call
	// suppresses the entire creation.
	"createLeague",
	"beforeView",
	"runBeforeLeague",
	"runBeforeGlobal",
	// Sync room control/status calls do not mutate the league DB. They must remain
	// available so reconnect/readiness recovery can work while the dot is red.
	"claimSyncAuthority",
	"checkSyncReady",
	"connectSharedLeague",
	"deleteSyncRoom",
	"disconnectSharedLeague",
	"endLeagueOnServer",
	// An online league looked at from its link, downloaded (as a league of its
	// own, not the open one), and its team taken: none of it is a change to the
	// open league.
	"getLeagueAgain",
	"joinLeague",
	"lookInLeague",
	"readyForLink",
	// (The old one of a league downloaded again, deleted from inside the new.)
	"removeLeague",
	"takeTeam",
	"whoIsHere",
	"connectDiscord",
	"disconnectDiscord",
	"getSyncActivity",
	// The debug snapshot is FOR diagnosing a broken device - it must never be
	// eaten by the not-caught-up guard (which is the exact state being diagnosed).
	"getSyncDebugSnapshot",
	// Pure read (builds a text report); no league writes.
	"getTradeHistoryDump",
	// Pure read: the Auto Play times and schedule, asked again on every
	// league move (leagueRefresh.ts) on every device - including the moves a
	// trade or a signing announces halfway through itself (processTrade's
	// playerMovement refresh). Captured, its drain took that action's writes
	// so far and published them as a version of its own: the owner's capture
	// (2026-11-30) had 28 "main.getAutoPlayPreview" versions of 1-14 records,
	// a trade going up as preview(11) then proposeTrade(12). (And as a
	// captured call it was turned away while reconnecting or catching up.)
	"getAutoPlayPreview",
	"getClockDay",
	// (A push, and no league write.)
	"notifyNightWaits",
	// The popover's fetch was the one read of its kind NOT listed further down,
	// so during any catch-up the guard answered undefined, the caller
	// dereferenced it, and the popover opened blank and never recovered.
	"ratingsStatsPopoverInfo",
	// A link's quick look, and a live game's box score as it stands, asked
	// again every second while one is up: pure reads too.
	"linkPreview",
	"liveBoxAt",
	// (And the Sportsbook's live lines, every few seconds.)
	"sportsbookLive",
	"sportsbookLiveGame",
	// Live game chat: a cloud write and a UI push, no league mutation. It must
	// also stay available WHILE catching up - chat during a live sim is exactly
	// when a device is busiest applying the sim it is watching.
	"sendLiveChatMessage",
	// Pure read: the game a popup is asking this device to watch, to stage its
	// 3D court ahead of the answer - while the device is busiest catching up.
	"liveFollowPreview",
	"getSyncEngine",
	"getSyncStatus",
	// The Multiplayer page's reads (this device's name, the teams it
	// manages). Refused while reconnecting, they left the page blank - a league
	// in a room shown as one that had never been in one.
	"getSyncTeams",
	"getSyncDeviceName",
	"markSyncRequired",
	"publishAutoPlayState",
	// (To the league's own server, which plays by it.)
	"setServerAutoPlay",
	"refreshSyncUIState",
	// Foreground sync kick from the UI (probe + drain): cloud reads/writes
	// only, no league mutations, and it must run even mid-catch-up.
	"syncNudge",
	// A page put away or back in use: device-local, no league writes.
	"setSyncPageAway",
	"resyncSharedLeague",
	// Draft ready-up: writes only the cloud ready doc, never the league DB. Must
	// stay available while catching up so a device can ready up mid-draft.
	"draftSetReady",
	// Debug-log toggle: no league writes.
	"setSyncDebugLogging",
	// This device's 3D switches, kept in memory for the games it sims: no
	// league writes.
	"setCourtSwitches",
	// Live lottery-reveal heartbeat: cloud-only write, fires per revealed pick.
	"lotteryRevealUpdate",
	// Play-menu stop commands just halt local autoplay; they don't publish a
	// shared league change and must remain available if sync is reconnecting.
	"stop",
	"stopAuto",
	// Generates AI trade offers and saves your personal shopping list
	// (savedTradingBlock) - local-only, not something to sync live.
	"getTradingBlockOffers",
	// Live-sim broadcast control. These only write the cloud broadcast docs - they
	// never mutate league state, so they must not run afterAction. Critically, the
	// broadcaster heartbeats updateLiveBroadcast every ~400ms; without this, one
	// landing in the window between a live sim writing its game and that sim's own
	// SILENT drain would drain the game changeset under a non-silent label and push
	// a "final score" notification - exactly what a live sim must never do.
	"updateLiveBroadcast",
	"endLiveBroadcast",
	"watchLiveBroadcast",
	// The picture on today's page, up or stopped, and its game: this device's
	// own note, and a read.
	"setAllLiveOpen",
	"liveWatchFree",
	// Which live games are on screen, for who is watching each: a cloud-only
	// note, like the chat.
	"gamesOnScreen",
	"followedLiveGame",
	"hopLiveGame",
	// The answer to "Watch PHO @ DAL live?" - this device's own record, like
	// leaving one.
	"answerLiveOffer",
	// Walking out of a league-mate's broadcast only changes this device's own
	// record of it. Refused by the guard (still catching up, a slow ping), it
	// never registered - and the next heartbeat stepped the page on through
	// their game, over whatever this device went to watch instead.
	"leaveLiveBroadcast",
	// Only this device's own note that a watch is still playing on.
	"liveWatchAlive",
	// A live game's page reporting the game over: it only lets go of this
	// device's own spoiler hold, repaints, and sends the notifications held
	// back - no league write. Refused while catching up - a league opened as
	// a live game was being played, the page jumping to its final at once -
	// the header said "Live game in progress" for good.
	"onLiveSimOver",
	// The watch/star list and the "untouchable" trade flag are PERSONAL
	// preferences (the watch ones fan out via same-device crossTabEmit, not the
	// league). They happen to live on the shared `players` record, so they can't
	// be excluded at the store level like `trade` - but these actions only ever
	// mutate the `watch` / `untouchableTid` field, so suppressing their capture
	// keeps a toggle from spamming the room a whole-player changeset (and from
	// forcing everyone else's UI to show your stars / untouchables).
	"updatePlayerWatch",
	"updatePlayersWatch",
	"clearWatchList",
	"updatePlayerUntouchable",
	// Read-only fetches the UI fires automatically while rendering (player faces
	// and watch flags in every table, popover lookups, recap panels). Treating
	// these as cloud-tracked mutations broke things two ways: the sync guard
	// refused them mid-catch-up (they resolved undefined and crashed the UI's
	// caches), and their capture window drained a CONCURRENT sim's pending
	// changes - publishing giant mid-sim changesets under labels like
	// "main.getPlayerWatch" while the sim was still running.
	"getPlayerFaces",
	"getPlayerWatch",
	// League Settings' checks of a formula and of the playoff settings as
	// they are typed. Captured, they took Apply Team Info's writes while it
	// was still making them and published them as their own (the owner's
	// capture, 2026-11-30: 382 replays as "main.validatePlayoffSettings",
	// 5,842 as "main.validatePointsFormula").
	"validatePlayoffSettings",
	"validatePointsFormula",
	// The Nightly Recap's reads, fired as its page shows.
	"getNightlyRecap",
	"gameStoryNight",
	"getRecapFeed",
	// Read-only, asked by the page as the league moves on - often while a sim
	// is still running, whose writes so far they'd take and send as their own.
	"getLatestHeadlines",
	"getEarlierNews",
	"getTopPlays",
	"getTeamDay",
	"getTeamDayScene",
	"getRosterComposition",
	"getSeasonReview",
	"getPlayerAllTime",
	"getTradeTrees",
	"getTradeMood",
	"getLeagueTrophy",
	"getTeamBanners",
	"getBornLoc",
	"getDiamondInfo",
	"getSavedTrade",
	"getDayGamesForRecap",
	"getSeasonRecapData",
	"getLocal",
	"getLeagues",
	"getPlayersCommandPalette",
	"getLeagueName",
	"getExportFilename",
	// Read-only fetch of a player/team image gallery (see api getImages).
	"getImages",
	// Read-only fetch of teams' 3D uniform pictures.
	"getJerseySkins",
	"getPortraitJerseys",
	// Read-only fetch of teams' colors, asked as soon as the top bar shows -
	// while a shared league is still reconnecting. Refused then, it answered
	// undefined and no team colors showed anywhere for the rest of the visit.
	"getTeamColorsUI",
	"getAllTeamColorsUI",
	// Read-only lookup of a saved live-game replay.
	"getLiveGamePlayByPlay",
	"getLiveGameChat",
	"hasLiveGameReplay",
	// Reads fired by a play button or as a panel shows: the 3D press
	// conference, draft-night scenes and clock, a replay's plays, player
	// recaps, graphs, the player page's stat footers and trading cards. Turned
	// away mid-catch-up, the press conference's play button answered "Still
	// catching up to the cloud" (2026-11-24).
	"getPressConference",
	"getHeadlineScene",
	"getDraftClock",
	"getReplayFeed",
	// And the 3D court's, for the games it stages ahead of being watched -
	// asked as a night's games come in, a sim's writes still on their way.
	"courtGamesAhead",
	// (Asked by itself a moment after a shared league opens, still
	// reconnecting: turned away, no head was made ahead of its game.)
	"courtGamesNext",
	"getCourtFeed",
	// (And a smaller picture's game, the same way.)
	"getLiveGame",
	"getPlayerRecapData",
	"getProjectedAttendance",
	"getPlayerGraphStat",
	"getTeamGraphStat",
	"getPlayerSelectedStats",
	"getPlayerTeamStats",
	"getGoatBreakdown",
	"getPlayerTradingCards",
	"getCardTemplates",
	// Read-only sync-checkpoint lookup for league exports.
	"getSyncCheckpoint",
	// Trivia games: pure reads that generate a puzzle/round from league
	// history. Never mutate the league, and must stay playable on a
	// multiplayer follower device (mid-catch-up included).
	"triviaNewGrid",
	"triviaGridCatalog",
	"triviaCustomGrid",
	"triviaPlayerCard",
	"triviaNewTeamRound",
	"trivia82Options",
	"triviaPlayerProfile",
	"triviaRemoteScores",
	"triviaFaces",
	"triviaTeamCatalog",
	"triviaSpinQuestion",
	// What a form or a settings page fills itself in from: pure reads, asked
	// as it shows.
	"getAutoPos",
	"getDefaultInjuries",
	"getDefaultJerseyNumbers",
	"getDefaultNewLeagueSettings",
	"getDefaultTragicDeaths",
	"getJerseyNumberConflict",
	"getLeagueInfo",
	"getNumPlayoffTeams",
	"getPlayersForScheduledEvents",
	"realTeamInfoListed",
	"realPlayerPhotosListed",
	"realGearListed",
	"schoolInfoListed",
	// Cloud-only write of this team's free-agency board (no league data).
	"faBoardSet",
	// Which of this device's teams it controls (userTid). userTid is per-device
	// and never synced (see the changeset NEVER_SYNC set), so - unlike the general
	// updateGameAttributes, which is sim-authority-locked - every league-mate must
	// be able to pick their own team even while someone else is in charge of
	// simming or this device is still catching up. Suppressing capture keeps it
	// out of both the authority guard and the changeset.
	"setUserTidLocal",
	// (And this device's own team flipped between exact and the tens digit: a
	// device-local display choice, see the changeset's device-local list.)
	"setUserTeamCoarse",
	// Persists the in-memory cache to disk (the export calls it first). It
	// creates no new deltas, and it must neither steal a running sim's pending
	// changes nor be refused mid-catch-up (which would silently export stale
	// data).
	"idbCacheFlush",
]);

const isChangesetSuppressedCall = (type: string, name: string): boolean =>
	type === "leagueFileUpload" ||
	// Dropping an expired undo entry is in-memory bookkeeping, fired by a
	// notification timing out, never a league write.
	(type === "undoLog" && name === "remove") ||
	SKIP_CHANGESET_CAPTURE.has(name);

const isCloudTrackedCall = (type: string, name: string): boolean =>
	!isChangesetSuppressedCall(type, name);

// Multiplayer "sim authority" classification lives in core/sync/actionLabels.ts,
// shared with the sync engines (which use it to tell a timeline advance from an
// ordinary edit on the publish path).

// Edits that rewrite shared game-state records (player rows, team-seasons) and so
// would COLLIDE with a sim if made on a stale copy while a sim is in flight. On a
// follower these are refused while the sim authority is advancing, or while this
// device hasn't yet caught up, so a whole-record overwrite can't silently clobber
// the sim's results (or vice versa). draftUser is intentionally excluded - making
// your own on-the-clock pick is expected to happen during the (sim-authority-advanced)
// draft and has its own turn logic.
const SIM_CONFLICT_GATED = new Set([
	"proposeTrade",
	"revertTrade",
	"revertTransaction",
	"acceptContractNegotiation",
	"reSignAll",
	"releasePlayer",
	"reorderRosterDrag",
	"reorderDepthDrag",
	// The rotation plan is read by the sim exactly as the depth chart is.
	"updateRotation",
]);

// A refusal's message (the guard below): not a saved event - logEvent throws
// for want of pids or tids before anything shows, and the person who pressed
// the button sees nothing at all - and the same one once in half a minute: a
// reconnect turns away every call the screen makes on its own, several at
// once.
const refusalShownAt = new Map<string, number>();
const showRefusal = (
	event: { type: "error" | "info"; text: string; persistent: boolean },
	conditions: Conditions,
) => {
	const now = Date.now();
	if (now - (refusalShownAt.get(event.text) ?? -Infinity) < 30_000) {
		return;
	}
	refusalShownAt.set(event.text, now);
	void util.logEvent({ ...event, saveToDb: false }, conditions);
};

// How each call that moves players says no: what its own screen shows then. Any
// other one gets a message.
const TURNED_DOWN: Record<string, (text: string) => unknown> = {
	"main.acceptContractNegotiation": (text) => text,
	"main.reSignAll": (text) => text,
	"main.releasePlayer": (text) => text,
	"main.revertTrade": (text) => text,
	"main.revertTransaction": (text) => text,
	"main.proposeTrade": (text) => ({ accepted: false, message: text }),
};

// API functions should have at most 2 arguments. First argument is passed here from toWorker. If you need to pass multiple variables, use an object/array. Second argument is Conditions.
const handleCall: Parameters<typeof promiseWorker.register>[0] = async (
	[type, name, param]: any,
	hostID,
) => {
	const conditions = {
		hostID,
	};

	// @ts-expect-error
	if (!api[type] || !Object.hasOwn(api[type], name)) {
		throw new Error(
			`API call to nonexistent worker function "${type}.${name}"`,
		);
	}

	// Multiplayer guard. Before any cloud-tracked change, require that this device
	// is ACTUALLY ready to upload to the cloud - not just holding a stale engine
	// object. Timeline advances also require being the person in charge of simming.
	// Blocking here (before the action runs) is what stops a device from mutating
	// locally and diverging when it only looks connected.
	const simAuthorityLocked = isSimAuthorityLockedCall(type, name);
	const syncEngine = getSyncEngine();
	const cloudTracked = isCloudTrackedCall(type, name);
	if (cloudTracked) {
		await restoreSyncRequiredFromMeta();
	}
	const syncSessionIntended = syncEngine !== undefined || getSyncRequired();
	const needsConnection = syncSessionIntended && cloudTracked;

	// Cheap lag tripwire (only logs when sync debug logging is opted in): any
	// call whose pre-action guard blocked noticeably gets named, so "the UI
	// feels slow" is diagnosable from a console paste instead of guesswork.
	const guardStart = Date.now();

	// Every timeline-advance click leaves a breadcrumb BEFORE any guard runs.
	// A sim click that produces nothing on screen and nothing in the log is
	// undiagnosable; with this, the capture always shows the click happened,
	// and whatever follows (or doesn't) names where it died.
	if (simAuthorityLocked && syncEngine) {
		syncDebugLog("api:sim-call", { type, name });
	}

	// (Stop, in a commissioner's menu while the league's server sims.)
	const asksServerToStop =
		type === "playMenu" &&
		PLAY_MENU_SIM_AUTHORITY_EXEMPT.has(name) &&
		param !== "here" &&
		util.local.serverDoing !== undefined;
	const turnedDownByServer = (text: string) => {
		showRefusal({ type: "error", text, persistent: true }, conditions);
	};
	if (asksServerToStop) {
		const { why } = await askServerToCall(type, name, param, conditions);
		if (why !== undefined) {
			turnedDownByServer(why);
		}
		return undefined;
	}

	if (needsConnection) {
		// Another copy of the game on this device has taken over syncing (see
		// core/sync/instanceOwner.ts): nothing from this one goes to the room.
		if (syncEngine && !(await stillSyncOwner())) {
			syncDebugLog("api:guard-refused", { type, name, step: "owner" });
			return undefined;
		}
		if (syncEngine) {
			// The very game a league-mate is simming live right now (both teams
			// the room's, so it is this device's own game too): Watch joins
			// their broadcast, in step with them, and Sim is refused - never a
			// second playback here at this device's own pace.
			const mateLive = isOwnGameSimCall(type, name)
				? mateLiveCallFor(name, param)
				: undefined;
			if (mateLive) {
				syncDebugLog("api:guard-refused", { type, name, step: "mate-live" });
				if (mateLive.action === "join") {
					await watchLiveBroadcast(
						typeof param === "number" ? param : undefined,
					);
				} else {
					showRefusal(
						{
							type: "error",
							text: `${mateLive.byName} is simming this game live. Watch it with them instead.`,
							persistent: true,
						},
						conditions,
					);
				}
				return undefined;
			}
			// The playoffs wait for every game being played live: the next day's
			// games, a series ending, the title - all worked out at a day's last
			// tip-off - are not to be seen till its final (util/liveGameGate.ts).
			// A single game (own, CPU, live) is not a day, so still goes.
			const waitsForLiveGame = () => {
				const holding =
					simAuthorityLocked && isPlayoffDayAdvanceCall(type, name)
						? liveGameHoldingDay()
						: undefined;
				if (holding === undefined) {
					return false;
				}
				syncDebugLog("api:guard-refused", { type, name, step: "live-game" });
				showRefusal(
					{
						type: "error",
						text: `${holding} is still being played. The league waits for its final.`,
						persistent: true,
					},
					conditions,
				);
				return true;
			};

			// One carve-out from who may sim: your OWN team's single game. A
			// one-gid sim is a disjoint slice of the day and simDayClaimPolicy's
			// fence refuses any overlapping claim atomically, so this cannot
			// double-sim a game whatever the UI allows. See
			// core/sync/ownGameSimGate.ts. (And for a commissioner of a league
			// with a server of its own, any game: see right below.)
			let ownGameSimAllowed = false;
			if (
				simAuthorityLocked &&
				!syncEngine.isAuthority() &&
				isOwnGameSimCall(type, name)
			) {
				const decision = await decideOwnGameSimCall(param);
				ownGameSimAllowed = decision.allow;
				if (!decision.allow) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "own-game",
					});
					showRefusal(
						{
							type: "error",
							text: decision.reason,
							persistent: true,
						},
						conditions,
					);
					return undefined;
				}
			}

			// The league has a server of its own: that plays every game
			// (core/sync/gameOnServer.ts), and does whatever else a commissioner
			// asks for (core/sync/leagueServer.ts).
			if (ownGameSimAllowed && leagueServer()) {
				const { why } = await playGameOnServer(
					param,
					name === "liveGame",
					conditions,
				);
				if (why !== undefined) {
					syncDebugLog("api:guard-refused", { type, name, step: "server" });
					turnedDownByServer(why);
				}
				return undefined;
			}
			if (simAuthorityLocked && isCommissioner()) {
				if (waitsForLiveGame()) {
					return undefined;
				}
				const { value, why } = await askServerToCall(
					type,
					name,
					param,
					conditions,
				);
				if (why !== undefined) {
					syncDebugLog("api:guard-refused", { type, name, step: "server" });
					turnedDownByServer(why);
				}
				return value;
			}

			if (
				simAuthorityLocked &&
				!syncEngine.isAuthority() &&
				!ownGameSimAllowed
			) {
				syncDebugLog("api:guard-refused", { type, name, step: "authority" });
				// "You" is the pre-rename placeholder some rooms still have stored;
				// reading it back at another device would say "You is in charge".
				const holderName = syncEngine.getAuthority()?.holderName;
				const holder =
					holderName === undefined || holderName === "You"
						? "Another device"
						: holderName;
				showRefusal(
					{
						type: "error",
						text: simmedByServer()
							? "The league's server is in charge of simming."
							: `${holder} is in charge of simming. Go to Multiplayer to sim here.`,
						persistent: true,
					},
					conditions,
				);
				return undefined;
			}

			if (waitsForLiveGame()) {
				return undefined;
			}

			// A step a league mate's device claimed and is running (a pick, a
			// phase change): not run here alongside it (stepClaim.ts).
			if (syncEngine.stepClaimedElsewhere()) {
				syncDebugLog("api:guard-refused", { type, name, step: "step-claimed" });
				showRefusal(
					{
						type: "error",
						text: "A league mate's device is running the next step. Try again when it's done.",
						persistent: true,
					},
					conditions,
				);
				return undefined;
			}

			// Behind the room: a league mate's change is still arriving. It
			// takes a moment, so wait for it rather than turning the tap away
			// (catchUpWait.ts).
			if (
				!syncEngine.isCaughtUp() &&
				!(await waitForCatchUp(syncEngine, {
					current: () => getSyncEngine() === syncEngine,
				}))
			) {
				syncDebugLog("api:guard-refused", { type, name, step: "caught-up" });
				showRefusal(
					{
						type: "error",
						text: `Still catching up to the cloud, so this wasn't done. Try again in a moment.`,
						persistent: true,
					},
					conditions,
				);
				return undefined;
			}

			// Timeline advances (sims, phase changes, draft advancers) fork the room
			// if they run on a half-dead connection, so they pay for FORCED probes:
			// a fresh ping plus a genuine server round-trip, every time. Ordinary
			// edits don't: their deltas are durable-first (queued in the outbox and
			// guaranteed to upload), so they use the CACHED checks - instant while
			// recent contact is confirmed, probing only once contact goes stale.
			// Forcing both round-trips on every call made every interactive screen
			// (each Trade click, roster toggle, etc.) block on the network for
			// hundreds of ms and feel broken.
			try {
				await syncEngine.ensureReady(simAuthorityLocked);
			} catch (error) {
				syncDebugLog("api:guard-refused", {
					type,
					name,
					step: "ensure-ready",
					error: String(error),
				});
				showRefusal(
					{
						type: "error",
						text: `Cloud sync is not ready right now, so this wasn't done. Check your connection and try again.`,
						persistent: true,
					},
					conditions,
				);
				return undefined;
			}

			// NOT forced, even for a timeline advance.
			//
			// Forcing it made every sim wait on a getDocFromServer round-trip, and
			// on a phone that read times out (6s) often enough to be the thing
			// standing between the user and a working Sim button - clicked, waited,
			// nothing, "Not connected to the cloud right now". The connection was
			// fine; one probe was slow.
			//
			// It was inherited from the old protocol, where a half-dead connection
			// could fork a room because a sim was merged from stale state. The chain
			// cannot fork that way: an advance is published as version N+1 by
			// compare-and-set, and one authored on a base the room has moved past is
			// discarded rather than merged. And the check immediately below is a
			// real server read that must reach the head before anything advances -
			// strictly better evidence than "a document was readable a moment ago".
			const live = await syncEngine.verifyConnection();
			if (!live) {
				syncDebugLog("api:guard-refused", { type, name, step: "verify" });
				showRefusal(
					{
						type: "error",
						text: `Not connected to the cloud right now, so this wasn't done — it wouldn't reach your league-mates. Check your connection and try again in a moment.`,
						persistent: true,
					},
					conditions,
				);
				return undefined;
			}

			// A timeline advance must run on the room's LATEST state, not on the
			// "seen-relative" caught-up flag checked above. isCaughtUp() is relative to
			// what THIS device has seen, so a silently-stalled changes listener (the
			// socket is live - verifyConnection passes - but the changes onSnapshot has
			// quietly stopped delivering) reports caught-up while game data stops
			// arriving. An advance run then reads a stale whole-record aggregate - most
			// dangerously playoffSeries, a single per-season record rewritten wholesale
			// on every game - and, under record-level last-write-wins, clobbers a result
			// another device just recorded. That's the mid-day simmer-handoff hazard:
			// device B takes over and live-sims ITS game off a playoffSeries that's
			// missing the series win device A just recorded, then publishes the stale
			// record over A's. So, exactly like the draft-advance preflight
			// (core/sync/draftReady.ts), force a real change-log drain to the head here.
			// catchUp() returns true ONLY when this pass reached the head; false means a
			// fetch failed, more pages remain, or another drain is already in flight - in
			// any of those the device isn't provably current, so it doesn't advance:
			// it runs passes until one reaches the head, and only refuses if none has
			// by the end of the wait (catchUpWait.ts). Only timeline advances pay this
			// extra round-trip; ordinary edits are durable-first deltas that can't
			// re-derive shared state from stale reads.
			if (simAuthorityLocked) {
				const drained = await waitForCatchUp(syncEngine, {
					drain: true,
					current: () => getSyncEngine() === syncEngine,
				});
				if (!drained) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "advance-catchup",
						drained,
					});
					showRefusal(
						{
							type: "error",
							text: `Still catching up to the cloud, so this wasn't done. Try again in a moment.`,
							persistent: true,
						},
						conditions,
					);
					return undefined;
				}

				// Everything above says the CONNECTION is healthy; none of it says
				// the DEVICE is. A device whose local state was corrupted (parked at
				// a phantom phase by a bad replay) has its watermark at the head and
				// drains clean - and then sims its corruption into the shared log
				// for the whole room. Health is judged against evidence the broken
				// state can't vouch for: a pending repair, or disagreeing with the
				// room's stamped position.
				// A THROW here used to be the one fully-silent death left in the
				// guard (it escaped every toast and log). Treat it as unsafe.
				let safety: Awaited<ReturnType<typeof getSimSafety>>;
				try {
					safety = await getSimSafety();
				} catch (error) {
					safety = {
						safe: false,
						reason: `the sim preflight failed (${
							error instanceof Error ? error.message : String(error)
						}). Try again in a moment.`,
					};
				}
				if (!safety.safe) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "sim-safety",
						reason: safety.reason,
					});
					showRefusal(
						{
							type: "error",
							text: `This wasn't done: ${safety.reason}`,
							persistent: true,
						},
						conditions,
					);
					return undefined;
				}
			}
		} else if (getSyncRequired()) {
			// Meant to be synced but not connected (reconnecting after a refresh,
			// or offline). Pause so this device can't advance while offline and
			// diverge from everyone else - without a word (the owner, 2026-11-24:
			// "get rid of the disconnect from multiplayer message entirely"): it
			// clears itself, and the header already says it's reconnecting.
			syncDebugLog("api:guard-refused", { type, name, step: "reconnecting" });
			return undefined;
		}
	}

	// Concurrency gate: refuse a conflict-prone edit while the sim authority is
	// mid-advance (a sim/phase/draft running or still uploading), or while this
	// device hasn't caught up on what's already in the log. Both are windows where
	// acting would author a whole-record write on a stale world and clobber the
	// sim's results (or lose the edit) under last-write-wins. Skipped for the
	// sim authority itself, which is the one doing the advancing.
	// An undo rewrites the same records its action did, so it is gated the same.
	// (Not an undo entry dropped as its message times out: bookkeeping only.)
	if (
		(type === "main" && SIM_CONFLICT_GATED.has(name)) ||
		(type === "undoLog" && name !== "remove")
	) {
		const syncEngine = getSyncEngine();
		// Only behind (a change arrived since the wait above): wait again.
		if (
			syncEngine &&
			!syncEngine.isAuthority() &&
			!syncEngine.isRoomBusy() &&
			!syncEngine.stepClaimedElsewhere() &&
			!syncEngine.isCaughtUp()
		) {
			await waitForCatchUp(syncEngine, {
				current: () => getSyncEngine() === syncEngine,
			});
		}
		if (
			syncEngine &&
			((!syncEngine.isAuthority() &&
				(syncEngine.isRoomBusy() || !syncEngine.isCaughtUp())) ||
				// A step a league mate's device is running (stepClaim.ts).
				syncEngine.stepClaimedElsewhere())
		) {
			showRefusal(
				{
					type: "error",
					text: `The league is simming right now, so this wasn't done — it would collide with the sim. Try again in a moment.`,
					persistent: true,
				},
				conditions,
			);
			return undefined;
		}
	}

	const guardMs = Date.now() - guardStart;
	if (guardMs > 100) {
		syncDebugLog("api:guard-slow", { type, name, guardMs });
	}

	// https://github.com/microsoft/TypeScript/issues/21732
	// @ts-expect-error
	// Stamp which action is running so deep side effects (a phase change
	// several calls down) can attribute themselves to the click that caused
	// them. Cleared in a finally: a stale label would blame the wrong action.
	const call = async () => {
		const end = beginAction(`${type}.${name}`);
		try {
			return await api[type][name](param, conditions);
		} finally {
			end();
		}
	};

	// When change tracking is off (normal single-player, non-dev), behave
	// exactly as before - zero overhead. It's turned on in dev (for the console
	// logger) and once a shared-league sync session is connected.
	if (!changeTracker.isEnabled()) {
		return call();
	}

	// Bulk/local-only calls (league import, AI trade-offer generation, read-only
	// view fetches) never open a capture window, so on their own they record
	// nothing.
	if (isChangesetSuppressedCall(type, name)) {
		return changeTracker.runSuppressed(() => Promise.resolve(call()));
	}

	// A sim-authority-locked advance by the current holder marks the room "busy", so
	// followers hold off on colliding edits until the resulting changeset is
	// published (in afterAction) - after which the caught-up check takes over.
	const syncEngineForBusy = getSyncEngine();
	// All-Star contest steps fire ~once a second and are tiny; lock them to the
	// person in charge of simming without driving the busy lease (it would flicker
	// the follower's "simming" indicator and spam the control doc).
	const marksBusy =
		simAuthorityLocked &&
		!ALLSTAR_SIM_AUTHORITY_LOCKED.has(name) &&
		!!syncEngineForBusy?.isAuthority();
	if (marksBusy) {
		syncEngineForBusy!.markRoomBusy();
		// Held until the last advance under way here ends - a multi-day sim
		// started by this call runs on after it returns (advanceLease.ts).
		syncEngineForBusy!.beginAdvance();
	}

	// Cloud-tracked call: open a capture window for its whole duration, so its
	// writes are recorded even while non-tracked calls (view loads, heartbeats)
	// run concurrently. Fire-and-forget continuations that outlive the call
	// (multi-day sims, autoplay, free agency) keep recording via their own
	// beginSim/endSim brackets.
	// An edit's turn, from here till its changes are queued: no league mate's
	// version is written in the middle of it (editTurns.ts).
	const turn =
		syncEngineForBusy && !simAuthorityLocked ? await beginEdit() : undefined;

	return changeTracker
		.runCaptured(() => Promise.resolve(call()))
		.then(
			async (value) => {
				if (turn && !turn.done()) {
					// Another edit is still writing: it sends this one's too.
					turn.end();
					return value;
				}
				// Wait for the sync handoff for every cloud-tracked mutation. The local
				// action has already happened; before reporting success, make sure its
				// changeset was either confirmed uploaded or durably retained for retry.
				// Otherwise a plain roster/depth edit can vanish while the connection dot
				// still looks green.
				let synced = false;
				let turnedDown: string | undefined;
				try {
					synced = await afterAction(type, name, {
						onQueued: turn?.end,
						onTurnedDown: (text) => {
							turnedDown = text;
						},
					});
				} finally {
					turn?.end();
					// Released however the handoff went - one that threw used to
					// leave followers held for the rest of the lease.
					if (marksBusy) {
						// Stamp where the league now sits along with the lease release,
						// so followers have a second opinion on how far the room has
						// got - one that doesn't come from their own change log, which
						// is exactly the thing that fails silently when a day goes
						// missing. Not if the advance is only queued, NOT in the cloud:
						// that would announce a day whose data followers cannot fetch,
						// and every one of them would grind recovery against a gap
						// that is not there to download. The outbox drain that finally
						// lands the upload restamps (SyncEngine.doDrain).
						const position = synced
							? await getLeaguePosition().catch(() => undefined)
							: undefined;
						syncEngineForBusy!.endAdvance(position);
						// (Reconnected meanwhile: the engine now connected clears it.)
						const current = getSyncEngine();
						if (current && current !== syncEngineForBusy) {
							current.clearRoomBusy(position);
						}
					}
				}
				if (turnedDown !== undefined) {
					// The room had it go to somebody else first, and it was taken
					// back here (core/sync/v2/moves.ts): this call says so instead of
					// yes.
					const answer = TURNED_DOWN[`${type}.${name}`];
					if (answer) {
						return answer(turnedDown);
					}
					showRefusal(
						{ type: "error", text: turnedDown, persistent: true },
						conditions,
					);
					return value;
				}
				if (!synced) {
					// Held on purpose while the league is simming is not a failure,
					// and calling it one sends people looking for a connection
					// problem that isn't there.
					const held = getSyncEngine()?.isHeldForSim() ?? false;
					showRefusal(
						{
							type: held ? "info" : "error",
							text: held
								? `The league is simming, so this will go to the room as soon as the sim finishes.`
								: `This change is saved and queued for the cloud — it will upload automatically when the connection recovers.`,
							persistent: true,
						},
						conditions,
					);
				}
				return value;
			},
			(error) => {
				if (turn) {
					// What an edit that finished meanwhile left for this one to send.
					if (turn.done() && changeTracker.size() > 0) {
						void afterAction(type, name);
					}
					turn.end();
				}
				// The advance threw, so nothing will publish - drop the lease now rather
				// than making followers wait it out. No position: nothing moved.
				if (marksBusy) {
					syncEngineForBusy!.endAdvance();
				}
				// A thrown action used to die silently (the UI never awaits these
				// rejections): no toast, no log, a button that "does nothing". Say
				// what happened in both places, then rethrow.
				if (getSyncEngine()) {
					syncDebugLog("api:call-failed", {
						type,
						name,
						error: String(error),
					});
					showRefusal(
						{
							type: "error",
							text: `That didn't finish: ${
								error instanceof Error ? error.message : String(error)
							}`,
							persistent: true,
						},
						conditions,
					);
				}
				throw error;
			},
		);
};

promiseWorker.register(async (message: any, hostID) => {
	// A request to watch one of this device's own games live counts from the
	// click, not from whenever the guard in handleCall finishes its round trips
	// to the cloud - see beginOwnLiveSimRequest.
	if (message?.[0] === "actions" && message?.[1] === "liveGame") {
		const done = beginOwnLiveSimRequest();
		try {
			return await handleCall(message, hostID);
		} finally {
			done();
		}
	}
	return handleCall(message, hostID);
});
