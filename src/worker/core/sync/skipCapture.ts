// Which calls a page makes change nothing of a shared league (worker/index.ts).
// Pure data, like actionLabels.ts.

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
	"rewindLeague",
	"getDeviceSaves",
	"openDeviceSave",
	// An online league looked at from its link, downloaded (as a league of its
	// own, not the open one), and its team taken: none of it is a change to the
	// open league.
	"getLeagueAgain",
	"joinLeague",
	"joinServerLeague",
	"askOfPeople",
	"lookInLeague",
	"readyForLink",
	// (The old one of a league downloaded again, deleted from inside the new.)
	"removeLeague",
	"takeTeam",
	"whoIsHere",
	"connectDiscord",
	"disconnectDiscord",
	"setGmAlerts",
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
	"giveMoreTime",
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
	"saveTradingBlock",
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
	"getProspectReport",
	"getTeamDay",
	"getTeamDayScene",
	"getRosterComposition",
	"getSeasonReview",
	"getPlayerAllTime",
	"getPlayerPantheon",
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
	"realHandsListed",
	"schoolInfoListed",
	// Cloud-only write of this team's free-agency board (no league data).
	"draftBoardSet",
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
	// What the league's database on this device is called, for the export.
	"getLeagueDatabaseName",
	// A 3D picture is up on this device.
	"noteCourtUp",
]);

export const isChangesetSuppressedCall = (
	type: string,
	name: string,
): boolean =>
	type === "leagueFileUpload" ||
	// Dropping an expired undo entry is in-memory bookkeeping, fired by a
	// notification timing out, never a league write.
	(type === "undoLog" && name === "remove") ||
	SKIP_CHANGESET_CAPTURE.has(name);
