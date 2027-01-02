import { recapRowOf } from "../core/game/gameStories.ts";
import { topPlaysOf } from "../views/dailyScheduleHub.ts";
import { clearUpNow } from "../util/clearUp.ts";
import { prospectReport } from "../util/prospectReport.ts";
import { standingsThrough } from "../util/standingsThrough.ts";
import { gamesLikeliestWatched } from "../util/courtGamesAhead.ts";
import { clockGamesWritten, liveClockGame } from "../util/clockGames.ts";
import { replayBuilding, replayTeamBugs } from "../util/replayRealLooks.ts";
import { coarseRules, collegeLine } from "../util/proCollege.ts";
import { knownFor } from "../util/knownFor.ts";
import { lookBefore } from "../util/looksBefore.ts";
import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import { playThroughCalendar } from "../core/game/classicDays.ts";
import { getTeamDay, getTeamDayScene } from "../util/teamDay.ts";
import {
	applyCalendarDays,
	currentDayCount,
	refreshCalendarDaysForNewSeason,
} from "../core/game/refreshCalendarDays.ts";
import { nbaCalendarLeague } from "../core/game/calendarTicks.ts";
import { parseCourtDecals } from "../../common/courtDecals.ts";
import {
	boxScoreToLiveSim,
	followedLiveGame,
	liveSimOf,
	loadLiveGame,
	looksThatNight,
} from "../views/liveGame.ts";
import { parseScoreBug, scoreBugPictureIds } from "../../common/scoreBug.ts";
import {
	courtPictureIds,
	decalPictureIds,
	FONT_TYPES,
	leagueTrophy,
	pictureById,
	prunePictures,
	resolveScoreBug,
	scoreBugOfGame,
	stadiumPictureIds,
	storePicture,
} from "../util/courtPictures.ts";
import { portraitJerseys } from "../util/portraitJerseys.ts";
import { takeArenaLooks } from "../core/game/replayLooks.ts";
import {
	draftClock as getDraftClock,
	headlineScene as getHeadlineScene,
} from "../util/headlineScene.ts";
import { getPressConference } from "../util/pressConference.ts";
import { sanitizeRotation, type TeamRotation } from "../../common/rotation.ts";
import { prospectUniform } from "../../common/prospectColors.ts";
import { completeFace } from "../../common/faceSlots.ts";
import { csvFormat, csvFormatRows } from "d3-dsv";
import type { FaceConfig } from "facesjs";
import type {
	Contract,
	FlatContractInfo,
	GamesOut,
	PlayerStatAttr,
	ScoreBugStyle,
	SavedTradingBlock,
} from "../../common/types.ts";
import { cleanHelmet, cleanStadium } from "../../common/stadiumLook.ts";
import {
	GAME_ACRONYM,
	PHASE,
	PHASES_WHERE_TEAMS_CAN_BE_DISABLED,
	PHASE_TEXT,
	PLAYER,
	PLAYER_STATS_TABLES,
	RATINGS,
	DEFAULT_JERSEY,
	DEFAULT_TEAM_COLORS,
	POSITIONS,
	LEAGUE_DATABASE_VERSION,
	REAL_PLAYERS_INFO,
	DEFAULT_RECAP_MAX_PLAYERS,
	getPlayerStatsTableStats,
	DEFAULT_REAL_DRAFT_RATINGS,
} from "../../common/constants.ts";
import { DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS } from "../../common/ownGameSim.ts";
import { canReleasePlayers } from "../../common/transactionPhases.ts";
import { isGoldActive } from "../../common/isGoldActive.ts";
import actions from "./actions.ts";
import * as awardSettings from "./awardSettings.ts";
import leagueFileUpload from "./leagueFileUpload.ts";
import { createStreamReadsKey } from "../core/league/createStream.ts";
import {
	type LeagueFileRow,
	leagueFileRows,
} from "../core/league/leagueFileRows.ts";
import { leagueFileStream } from "../core/league/leagueFileStream.ts";
import type {
	PickedPlayer,
	PlayersFile,
} from "../core/league/pickedPlayers.ts";
import { getImportSeason } from "../../common/playerList.ts";
import {
	makeLeague,
	removeUnfinishedLeagues,
} from "../core/league/unfinishedLeagues.ts";
import {
	allStar,
	contractNegotiation,
	draft,
	finances,
	league,
	phase,
	player,
	team,
	trade,
	expansionDraft,
	realRosters,
	freeAgents,
	season,
} from "../core/index.ts";
import { idb } from "../db/index.ts";
import { getActiveSeasonSelector } from "../db/merged/players.ts";
import {
	exhibitionPlayer,
	exhibitionUniform,
	isExhibitionPid,
	playersShown,
} from "../util/exhibitionPlayers.ts";
import { coarsenPlayerForDisplay } from "../../common/coarsenRating.ts";
import {
	achievement,
	g,
	helpers,
	local,
	lock,
	sim,
	updatePlayMenu,
	updateStatus,
	ignoreHostClosedError,
	toUI,
	toUIWithoutWaiting,
	updatePhase,
	logEvent,
} from "../util/index.ts";
import * as views from "../views/index.ts";
import {
	type Conditions,
	type Env,
	type GameAttributesLeague,
	type Local,
	type Player,
	type PlayerWithoutKey,
	type UpdateEvent,
	type UpdateEvents,
	type TradeTeams,
	type MinimalPlayerRatings,
	type Relative,
	type Options,
	type ExpansionDraftSetupTeam,
	type GetLeagueOptions,
	type TeamSeasonWithoutKey,
	type ScheduledEventGameAttributes,
	type ScheduledEventTeamInfo,
	type ScheduleGameWithoutKey,
	type Conf,
	type Div,
	type DunkAttempt,
	type AllStarPlayer,
	type League,
	type View,
	type NonEmptyArray,
	type CourtStyle,
	type Image,
	type JerseySkinIds,
	realPlayerPhotosSchema,
	type RealSchoolInfo,
	type Awards,
} from "../../common/types.ts";
import { getScore } from "../core/player/checkJerseyNumberRetirement.ts";
import {
	jerseyNumberHold,
	preRetireJerseyNumber as preRetireJerseyNumberCore,
	mustPreRetireJerseyNumber,
	setPreRetiredJerseyNumber,
} from "../core/player/preRetiredJerseyNumbers.ts";
import {
	claimSyncAuthority,
	checkSyncReady,
	connectSharedLeague,
	deleteSyncRoom,
	endLiveBroadcast,
	disconnectSharedLeague,
	getConnectedLid,
	getSyncActivity,
	getSimSafety,
	getSyncDebugSnapshot,
	liveBoxAt,
	getSyncEngine,
	getSyncRequired,
	getSyncStatus,
	loadSyncDeviceName,
	refreshSyncLocalName,
	resolveSyncLocalName,
	beginLotteryReveal,
	answerLiveOffer,
	clockGamePayload,
	getOfferedBroadcastPayload,
	flushDeferredRefreshAfterLive,
	followerHoldsLiveFlag,
	recheckLiveSpoilers,
	noteLiveWatchAlive,
	leaveLiveBroadcast,
	markFollowedBroadcastOver,
	markSyncRequired,
	publishAutoPlayState,
	publishLotteryRevealState,
	refreshSyncUIState,
	setGamesOnScreen,
	setPageAway,
	syncNudge,
	liveWatchFree,
	setAllLiveOpen,
	watchLiveBroadcast,
	pushUnsyncedDays,
	reportUnsyncedDays,
	resyncSharedLeague,
	sendLiveChatMessage,
	setDraftReady,
	setFaBoard,
	teardownSharedLeague,
	updateLiveBroadcast,
} from "../core/sync/index.ts";
import { applySyncRepair } from "../core/sync/applyRepair.ts";
import {
	getLeagueAgain,
	joinLeague,
	joinServerLeague,
	lookInLeague,
	openDeviceSave,
} from "../core/sync/joinLeague.ts";
import {
	connectDiscord,
	disconnectDiscord,
	keepRoom,
	letGoOfTeam,
	readyForLink,
	sayNameInRoom,
	stopKeepingRoom,
	takeTeam,
	whoIsHere,
	setGmAlerts,
} from "../core/sync/roomKeeper.ts";
import type { FaWants } from "../core/sync/types.ts";
import { deviceSaves } from "../core/sync/deviceSaves.ts";
import { startOnServer } from "../core/sync/serverStart.ts";
import { inOnlineLeague } from "../core/sync/inOnlineLeague.ts";
import { resetSingleGameSims } from "../core/sync/afterActionHook.ts";
import { endLiveSimNotificationHold } from "../core/sync/liveSimNotificationHold.ts";
import { liveSimBlocksDaySim } from "../core/sync/liveSimDayCollision.ts";
import { setSyncDebugLogging, syncDebugLog } from "../core/sync/debugLog.ts";
import { decompressSerialized } from "../core/sync/serialize.ts";
import { getDayGamesForRecap } from "../util/getDayGamesForRecap.ts";
import { getSeasonRecapData } from "../util/getSeasonRecapData.ts";
import {
	getPlayerRecapData,
	getRecapPool,
	type RecapFilter,
} from "../util/getPlayerRecapData.ts";
import {
	dropProspectReports,
	removeSeasonNote,
	upsertSeasonNote,
} from "../../common/seasonNote.ts";
import { recordInjuryForensics } from "../core/sync/injuryForensics.ts";
import type { NewLeagueTeam } from "../../ui/views/NewLeague/types.ts";
import { PointsFormulaEvaluator } from "../core/team/evaluatePointsFormula.ts";
import type { NewLeagueSettings, Settings } from "../views/settings.ts";
import {
	getActualAttendance,
	getAutoTicketPriceByTid,
	getBaseAttendance,
} from "../core/game/attendance.ts";
import goatFormula, {
	defaultFormulaFor,
	type GoatInfo,
} from "../util/goatFormula.ts";
import { goatLeaves, variablesUsed } from "../../common/goatTerms.ts";
import { isCountVariable, labelForTerm } from "../../common/goatLabels.ts";
import getRandomTeams from "./getRandomTeams.ts";
import { withState } from "../core/player/name.ts";
import { initDefaults, loadNames } from "../util/loadNames.ts";
import type { PlayerRatings } from "../../common/types.basketball.ts";
import type { IDBPIndex, IDBPObjectStore } from "@dumbmatter/idb";
import {
	upgradeGamesVersion65,
	type LeagueDB,
	type LeagueDBStoreNames,
} from "../db/connectLeague.ts";
import playMenu, { getUntilFreeAgencyWarning } from "./playMenu.ts";
import toolsMenu from "./toolsMenu.ts";
import eightyTwoZeroDraft from "./eightyTwoZeroDraft.ts";
import {
	addScheduledEventsUndo,
	deleteScheduledEvent,
	getPlayersForScheduledEvents,
	normalizeScheduledEventsAfterChange,
	upsertScheduledEvent,
} from "./scheduledEvents.ts";
import statsBaseball from "../core/team/stats.baseball.ts";
import { extraRatings } from "../views/playerRatings.ts";
import {
	groupByUnique,
	last,
	maxBy,
	omit,
	orderBy,
	assertDefined,
} from "../../common/utils.ts";
import {
	finalizePlayersRelativesList,
	formatPlayerRelativesList,
} from "../views/customizePlayer.ts";
import { TOO_MANY_TEAMS_TOO_SLOW } from "../core/season/getInitialNumGamesConfDivSettings.ts";
import { advancedPlayerSearch } from "./advancedPlayerSearch.ts";
import { getTradeHistoryDump } from "./tradeHistoryDump.ts";
import * as exhibitionGame from "./exhibitionGame.ts";
import { simIntrasquadGame } from "./intrasquad.ts";
import { statTypes } from "../views/playerGraphs.ts";
import {
	getStats as teamGetStats,
	statTypes as teamStatTypes,
} from "../views/teamGraphs.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import getWinner from "../../common/getWinner.ts";
import formatScoreWithShootout from "../../common/formatScoreWithShootout.ts";
import { getStats } from "../../common/advancedPlayerSearch.ts";
import type { LookingFor, TradeValuer } from "../core/trade/makeItWork.ts";
import { thirdTeamSearch } from "../core/trade/thirdTeam.ts";
import { hashSavedTrade } from "../../common/hashSavedTrade.ts";
import { isMultiTeam } from "../../common/tradeSides.ts";
import { getTradeMood as getTradeMoodCore } from "../core/trade/tradeMood.ts";
import { searchProgress } from "../util/searchProgress.ts";
import type { LookingForState } from "../../ui/views/TradingBlock/useLookingForState.ts";
import {
	isWanted,
	paidTooMuch,
	wantsPlayer,
	type PlayerWanted,
} from "../core/trade/lookingForPlayer.ts";
import { getPlayer } from "../views/player.ts";
import { latestHeadlines, newsPage } from "../views/news.ts";
import { nationalBroadcastOf } from "../views/nationalBroadcast.ts";
import { setTips } from "../core/season/setTips.ts";
import { nightlyRecap } from "../util/nightlyRecap.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { shownCollegeDay } from "../core/collegeLevel/proDays.ts";
import {
	collegeBroadcastOf,
	collegeBugLine,
} from "../core/collegeLevel/networks.ts";
import { addTourney } from "../core/collegeLevel/tourneyGames.ts";
import {
	nationalPictureIds,
	parseNationalBroadcasts,
} from "../../common/nationalBroadcasts.ts";
import { leagueGearFor } from "../util/realGear.ts";
import {
	parseRealTeamInfo,
	realTeamInfoChecked,
	refreshRealTeamInfo,
} from "../core/league/realTeamInfoFile.ts";
import { putHands } from "../util/courtHands.ts";
import { leagueShoeFor } from "../util/realShoes.ts";
import {
	placeBet as sportsbookPlaceBetCore,
	placeBetSlip as sportsbookPlaceBetSlipCore,
	settleBetsIfAuthority as sportsbookSettleCore,
} from "../core/sportsbook/bets.ts";
import {
	liveLines,
	noteLiveSeen,
	type LiveSeen,
} from "../core/sportsbook/liveGames.ts";
import { liveBoard } from "../core/sportsbook/liveProps.ts";
import { quoteParlayLinks } from "../core/sportsbook/parlayLinks.ts";
import type { ParlayLinks } from "../../common/sameGameParlay.ts";
import {
	buildCustomGrid,
	generateTriviaGrid,
	getGridCatalog,
	getTriviaFaces,
	getTriviaPlayerCard,
	type GridCriterionRef,
} from "../core/trivia/grid.ts";
import {
	getOptions,
	getPoolAndTeams,
	type EightyTwoZeroPosition,
} from "../core/trivia/eightyTwoZero.ts";
import { simulateEightyTwoZeroSeason } from "../core/trivia/eightyTwoZeroSim.ts";
import {
	generateTeamTriviaRound,
	getTeamTriviaCatalog,
	type TeamTriviaOptions,
} from "../core/trivia/teamTrivia.ts";
import { getTriviaPlayerProfile } from "../core/trivia/playerProfile.ts";
import {
	generateSpinQuestion,
	type SpinDifficulty,
} from "../core/trivia/spinStreak.ts";
import {
	getRemoteTriviaScores,
	publishTriviaScores,
} from "../core/sync/triviaScores.ts";
import type { CourtSwitches, SportsbookMarket } from "../../common/types.ts";
import { setCourtSwitches } from "../util/courtRatings.ts";
import type { NoteInfo } from "../../ui/views/Player/Note.tsx";
import { beforeLeague, beforeNonLeague } from "../util/beforeView.ts";
import loadData from "../core/realRosters/loadData.basketball.ts";
import loadStatsBasketball from "../core/realRosters/loadStats.basketball.ts";
import formatPlayerFactory from "../core/realRosters/formatPlayerFactory.ts";
import { applyRealPlayerPhotos } from "../core/league/processPlayerNewLeague.ts";
import type { SocialAccount } from "../../common/socialAccounts.ts";
import { clearSocialFeedCache } from "../util/socialFeed.ts";
import { confsDivsTeamsProblem } from "../../common/confs.ts";
import { actualPhase } from "../util/actualPhase.ts";
import isValidJersey from "../core/team/isValidJersey.ts";
import { getCol } from "../../common/getCol.ts";
import { getCols } from "../../common/getCols.ts";
import { formatPlayerAwardName } from "../../common/awards.ts";
import { formatScheduleForEditor } from "../views/scheduleEditor.ts";
import type { KeyboardShortcutsLocal } from "../../ui/util/keyboardShortcuts.ts";
import { getNumPlayoffTeamsRaw } from "../core/season/getNumPlayoffTeams.ts";
import {
	collegeRecruitAction,
	collegeSetAutoRecruit,
	type RecruitAction,
} from "../core/college/recruiting.ts";
import {
	collegeRetentionAction,
	type RetentionAction,
} from "../core/college/retention.ts";
import {
	collegeExportDraftClass,
	collegeSendToLinkedLeague,
} from "../core/college/handoff.ts";
import { getNumPlayersTradedAwayNormalizedAll } from "../core/player/getNumPlayersTradedAwayNormalized.ts";
import { getAdjustedTicketPrice } from "../../common/getAdjustedTicketPrice.ts";
import { gameAttributesArrayToObject } from "../../common/gameAttributesArrayToObject.ts";
import { hurtsOf, type Hurt } from "../../common/hurtGear.ts";
import {
	cleanPlayerGear,
	cleanTeamGear,
	piecesOf,
	type PlayerGear,
} from "../../common/playerGear.ts";
import { generateContractOptions } from "../core/contractNegotiation/generateContractOptions.ts";
import { smartVanillaOn } from "../core/realisticFrontOffice/isOn.ts";
import { ValueChangeCalculator } from "../core/team/ValueChangeCalculator.ts";
import {
	smartOnDemandPhase,
	smartTradeOnDemand,
} from "../core/smartCpu/market.ts";
import {
	ownReadValuer,
	smartGuardOffer,
} from "../core/smartCpu/humanTrades.ts";
import { afterPick as realisticFrontOfficeAfterPick } from "../core/realisticFrontOffice/draft.ts";
import { convertLegacyContracts } from "../core/contract/convertLegacyContracts.ts";
import { randomizeContracts as randomizeContractsCore } from "../core/contract/randomizeContracts.ts";
import {
	addContract,
	createContract,
	getContractSummaryOrThrow,
	endContract,
	isReleasedContractOwed,
	updateOwedByTids,
	type ContractInput,
	fillContractDefaults,
} from "../core/contract/index.ts";
import { getCurrentContract } from "../../common/contracts.ts";
import { getContractStartSeason } from "../util/getContractStartSeason.ts";
import getRealTeamPlayerData from "../core/league/create/getRealTeamPlayerData.ts";
import * as z from "zod";
import { defaultTragicDeaths } from "../util/defaultTragicDeaths.ts";
import { defaultInjuries } from "../util/defaultInjuries.ts";
import { defaultJerseyNumbers } from "../core/player/defaultJerseyNumbers.ts";
import { checkNaNs } from "../util/checkNaNs.ts";
import { checkChanges } from "../util/checkChanges.ts";
import { checkCloudChanges } from "../util/checkCloudChanges.ts";
import { findCity } from "../../common/teamLocation.ts";
import { checkAccount } from "../util/checkAccount.ts";
import { generateFace } from "../util/face.ts";
import { getPlayoffsByConfFromSettings } from "../core/season/getPlayoffsByConf.ts";
import { choice } from "../../common/random.ts";
import { env } from "../util/env.ts";
import { recomputeLocalUITeamOvrs } from "../util/recomputeLocalUITeamOvrs.ts";
import { initUILocalGames } from "../util/initUILocalGames.ts";
import { allowCrossingNextSimStop } from "../core/sync/tradeDeadlineGate.ts";
import {
	askServerForAutoPlay,
	askServerForMoreTime,
	askServerOfPeople,
	askServerToRewind,
	endLeagueOnServer,
	simmedByServer,
} from "../core/sync/leagueServer.ts";
import type { PeopleAsk } from "../../common/leaguePeople.ts";
import type { CommissionerAutoPlay } from "../../common/leagueServer.ts";
import {
	latestAppearanceSeason,
	revertAppearance,
} from "../../common/playerAppearance.ts";
import undoLog from "./undoLog.ts";
import revertTransaction, {
	revertLastPick,
} from "../core/player/revertTransaction.ts";
import {
	draftHeld,
	holdLottery,
	isServed,
	pickOf,
	setDraftNow,
} from "../core/sync/draftNight.ts";
import { updatePlayerAwards } from "../core/awards/awardsByPlayer.ts";
import { registerGlobal } from "../../common/registerGlobal.ts";
import { getTeamInfoCache } from "../core/team/getTeamInfoCache.ts";
import { getPlayerCards } from "../util/tradingCards.ts";
import {
	parseCardTemplates,
	type CardTemplate,
} from "../../common/cardTemplate.ts";
import {
	applyRealTeamInfoNow,
	realTeamInfoListed,
} from "../core/league/realTeamInfoNow.ts";
import {
	applyRealPlayerPhotosNow,
	realPlayerPhotosListed,
} from "../core/league/realPlayerPhotosNow.ts";
import {
	applyRealGearNow,
	realGearListed,
} from "../core/league/realGearNow.ts";
import {
	applyRealHandsNow,
	realHandsListed,
} from "../core/league/realHandsNow.ts";
import { realHandOf } from "../core/league/realHand.ts";
import {
	applySchoolInfo,
	schoolInfoListed,
} from "../core/collegeLevel/schoolInfo.ts";
import { databaseName } from "../db/leagueDatabase.ts";
import { getMetaAttribute, putMetaAttribute } from "../db/metaAttributes.ts";
import {
	ALL_STAR_GAME_TIDS,
	isAllStarGame,
	isTradeDeadline,
} from "../../common/specialGames.ts";
import { augmentOffers } from "../views/trade.ts";
import { addMissingAssets } from "../views/savedTrades.ts";
import { getTeamColors } from "../util/getTeamColors.ts";
import { setAutoSave } from "../core/league/setAutoSave.ts";
import {
	catchUpCollegeSeason,
	enableCollegeLevelNow,
} from "../core/collegeLevel/index.ts";
import { startCollegeLeague } from "../core/collegeLevel/newLeague.ts";
import {
	collegeHistoryInfo,
	playCollegeHistorySeason as playCollegeHistoryNow,
} from "../core/collegeLevel/history.ts";
import { getAutoPlayPreview } from "../core/sync/autoPlayDays.ts";
import { getClockDay } from "../core/game/clockDay.ts";
import { notifyNightWaits } from "../core/sync/nightWaitsNotify.ts";
import {
	collegeStarsNeedFix,
	fixCollegeStars as fixCollegeStarsNow,
} from "../core/collegeLevel/starsRepair.ts";
import {
	collegeClassesNeedFit,
	fitCollegeClasses as fitCollegeClassesNow,
} from "../core/collegeLevel/classesFit.ts";
import {
	type SchoolEdit,
	updateCollegeConfs,
	updateSchools,
} from "../core/collegeLevel/manage.ts";
import type { SchoolRecruitAction } from "../core/collegeLevel/recruiting.ts";
import { collegeBoardAction } from "../core/collegeLevel/actions.ts";
import { applyForJob } from "../core/collegeLevel/carousel.ts";
import { updateCollegeAwards } from "../core/collegeLevel/awards.ts";
import { updateAwards as updateAwardsCore } from "../core/awards/updateAwards.ts";
import {
	forgetSchoolAhead,
	lineupChanged,
} from "../core/collegeLevel/helper.ts";
import { withCollegeRules } from "../core/collegeLevel/sim.ts";
import { isUserTeam } from "../util/rosterOf.ts";
import {
	schoolProjectedAttendance,
	updateSchoolBudget,
} from "../core/collegeLevel/budget.ts";
import {
	atLevel,
	COLLEGE_SEASONS,
	collegeClassLabel,
	createdPlayerYear0,
	isCollegeGid,
	isCollegeTid,
	isSchoolTid,
	SCHOOL_TID_OFFSET,
	sidOfTid,
	type StatsLevel,
	statsRowsAt,
	followRatingsTillDrafted,
} from "../../common/college.ts";
import { refreshSideBarGames } from "../core/collegeLevel/topBar.ts";
import { collegeWatchOnly } from "../core/collegeLevel/watchScope.ts";
import { updateTickerItems } from "../util/updateTickerItems.ts";
import {
	collegeStayAction,
	type CollegeStayAction,
} from "../core/collegeLevel/stay.ts";
import {
	getSpeedLog,
	line as speedLogLine,
	clearSpeedLog,
} from "../core/collegeLevel/speedLog.ts";
import { getPlayerAllTime } from "../util/allTimeRanks.ts";
import { getPlayerPantheon } from "../util/pantheonPlayer.ts";
import { getTradeTrees } from "../util/tradeTree.ts";
import { getSeasonReview } from "../util/seasonReview.ts";
import {
	getEightyTwoZeroDraftPlayer,
	ratingsStatsPopoverInfo,
} from "./ratingsStatsPopoverInfo.ts";
import { linkPreview } from "./linkPreview.ts";

const acceptContractNegotiation = async ({
	pid,
	amount,
	exp,
}: {
	pid: number;
	amount: number;
	exp: number;
}) => {
	const negotiation = await contractNegotiation.get(pid);
	if (typeof negotiation === "string") {
		return negotiation;
	}

	const response = await contractNegotiation.accept({
		negotiation,
		amount,
		exp,
		dryRun: false,
	});

	// string response is an error message
	if (typeof response === "string") {
		return response;
	}

	// Only do this if there was no error. Awaited: it sorts the roster, and what
	// is written after this call returns is never sent to the league mates.
	await contractNegotiation.afterAccept(negotiation.tid);

	return local.undoLog.add(response, [
		"advanceDay",
		"leagueChange",
		"newPhase",
	]);
};

const addTeam = async () => {
	const did = g.get("divs")[0].did;

	const t = await team.addNewTeamToExistingLeague({
		did,
		region: "Region",
		name: "Name",
		abbrev: "ZZZ",
		pop: 1,
		imgURL: undefined,
	});

	await idb.cache.flush();

	// Team format used in ManageTemas
	return {
		tid: t.tid,
		abbrev: t.abbrev,
		region: t.region,
		name: t.name,
		imgURL: t.imgURL,
		imgURLSmall: t.imgURLSmall ?? "",
		did: t.did,
		disabled: t.disabled,
		jersey: t.jersey ?? DEFAULT_JERSEY,
		pop: t.pop, // See comment in types.ts about upgrade
		stadiumCapacity: t.stadiumCapacity, // See comment in types.ts about upgrade
		colors: t.colors,
	};
};

const allStarDraftAll = async () => {
	const pids = await allStar.draftAll();
	return pids;
};

const allStarDraftOne = async () => {
	const { finalized, pid } = await allStar.draftOne();
	return {
		finalized,
		pid,
	};
};

const allStarDraftUser = async (pid: number) => {
	const finalized = await allStar.draftUser(pid);
	return finalized;
};

const allStarDraftReset = async () => {
	const allStars = await idb.cache.allStars.get(g.get("season"));
	if (allStars) {
		allStars.finalized = false;

		// Ideally it would put them back in the same order it started, but that's hard, so just assume draft was old order
		const oldRemaining = allStars.remaining;
		allStars.remaining = [];

		// Interleave teams
		const maxIndex = Math.max(
			allStars.teams[0].length,
			allStars.teams[1].length,
		);
		for (let i = 1; i < maxIndex; i++) {
			for (const t of [0, 1] as const) {
				const p = allStars.teams[t][i];
				if (p) {
					allStars.remaining.push(p);
				}
			}
		}

		allStars.remaining.push(...oldRemaining);

		allStars.teams = [[allStars.teams[0][0]!], [allStars.teams[1][0]!]];

		await idb.cache.allStars.put(allStars);

		await toUI("realtimeUpdate", [["playerMovement"]]);
	}
};

const allStarDraftSetPlayers = async (
	players: {
		teams: [AllStarPlayer[], AllStarPlayer[]];
		remaining: AllStarPlayer[];
	},
	conditions: Conditions,
) => {
	const allStars = await idb.cache.allStars.get(g.get("season"));
	if (allStars) {
		const prevPids = [
			...allStars.teams[0],
			...allStars.teams[1],
			...allStars.remaining,
		].map((p) => p.pid);

		const newPlayers = [
			...players.teams[0],
			...players.teams[1],
			...players.remaining,
		];

		const newPids = newPlayers.map((p) => p.pid);

		const pidsToDelete = prevPids.filter((pid) => !newPids.includes(pid));

		// Delete old awards
		const awardsToDelete = pidsToDelete.map((pid) => ({
			pid,
			award: { type: "All-Star" },
		}));

		// Add new awards
		const awardsToSave = newPlayers
			.filter((p) => !prevPids.includes(p.pid))
			.map((p) => ({
				pid: p.pid,
				tid: p.tid,
				name: p.name,
				award: { type: "All-Star" },
			}));
		await updatePlayerAwards({
			awardsToDelete,
			awardsToSave,
			logEventInfo: {
				conditions,
			},
			season: g.get("season"),
		});

		// Save new All-Stars
		allStars.teams = players.teams;
		allStars.remaining = players.remaining;
		if (allStars.type === "draft") {
			for (const i of [0, 1] as const) {
				const p = await idb.cache.players.get(allStars.teams[i][0]!.pid);
				if (p) {
					allStars.teamNames[i] = `Team ${p.firstName}`;
				}
			}
		}
		await idb.cache.allStars.put(allStars);

		await toUI("realtimeUpdate", [["playerMovement"]]);
	}
};

const allStarGameNow = async () => {
	const currentPhase = g.get("phase");
	if (
		currentPhase !== PHASE.REGULAR_SEASON &&
		currentPhase !== PHASE.AFTER_TRADE_DEADLINE
	) {
		return;
	}

	let schedule = (await season.getSchedule()).map((game) => {
		const newGame: ScheduleGameWithoutKey = {
			...game,
		};
		// Delete gid, so ASG added to beginning will be in order
		delete newGame.gid;
		return newGame;
	});

	// Does ASG exist in schedule? If so, delete it.
	schedule = schedule.filter(
		(game) => !isAllStarGame(game.homeTid, game.awayTid),
	);

	// Add 1 to each day, so we can fit in ASG
	for (const game of schedule) {
		game.day += 1;
	}

	// Add new ASG to front of schedule, and adjust days
	schedule.unshift({
		homeTid: ALL_STAR_GAME_TIDS[0],
		awayTid: ALL_STAR_GAME_TIDS[1],
		day: schedule[0] ? schedule[0].day - 1 : 0,
		// On a calendar, tonight.
		...(schedule[0]?.date !== undefined ? { date: schedule[0].date } : {}),
	});

	await idb.cache.schedule.clear();
	await idb.cache.schedule.addAll(schedule);
	// The game's tip.
	await setTips();

	await initUILocalGames();
	await updatePlayMenu();
	await toUI("realtimeUpdate", [["gameSim"]]);
};

const autoSortRoster = async ({
	pos,
	tids,
}: {
	pos?: string;
	tids?: number[];
} = {}) => {
	const tids2 = tids ?? [g.get("userTid")];

	for (const tid of tids2) {
		await team.rosterAutoSort(
			tid,
			false,
			typeof pos === "string" ? pos : undefined,
		);
		lineupChanged(tid);
	}
	await toUI("realtimeUpdate", [["playerMovement"]]);

	// The starting five moved, and the spread reads it (see
	// recomputeLocalUITeamOvrs) - so the top bar's next game too.
	await recomputeLocalUITeamOvrs();
};

const beforeView = async (
	{
		inLeague,
		lidCurrent,
		lidUrl,
	}: {
		inLeague: boolean;
		lidCurrent: number | undefined;
		lidUrl: number | undefined;
	},
	conditions: Conditions,
) => {
	if (inLeague) {
		// idb.league check is for Safari weirdness - seems we need to reinitialize state sometimes because it is lost? idk
		if (
			lidUrl !== undefined &&
			(lidUrl !== lidCurrent || idb.league === undefined)
		) {
			await beforeLeague(lidUrl, conditions);
		}
	} else {
		// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line no-lonely-if
		if (lidCurrent !== undefined) {
			await beforeNonLeague(conditions);
		}
	}
};

const cancelContractNegotiation = async (pid: number) => {
	await contractNegotiation.cancel(pid);

	const tid = g.get("userTid");

	await toUI("realtimeUpdate", [["playerMovement"]]);

	return local.undoLog.add(async () => {
		await idb.cache.negotiations.add({
			pid,
			tid,
			resigning: true,
		});

		void toUI("realtimeUpdate", [["playerMovement"]]);

		return true;
	}, ["advanceDay", "leagueChange", "newPhase"]);
};

// A page of the game put away (hidden on a phone or tablet) or back in use
// (core/sync/pageVisibility.ts).
const setSyncPageAway = async (away: boolean, conditions: Conditions) => {
	setPageAway(away, conditions.hostID);
};

// The live games a page has on screen (core/sync/liveWatchers.ts).
const gamesOnScreen = async (gids: number[], conditions: Conditions) => {
	setGamesOnScreen(gids, conditions.hostID);
};

const checkAccount2 = (param: unknown, conditions: Conditions) =>
	checkAccount(conditions);

const changeProgs = async ({
	pid,
	type,
}: {
	pid: number;
	type: "reroll" | "clear";
}) => {
	const p = await idb.cache.players.get(pid);
	if (!p) {
		throw new Error("Invalid pid");
	}

	await player.changeProgs(p, type);
	await idb.cache.players.put(p);

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();
};

// Returns the number of players changed
const changeProgsBulk = async (
	options: Parameters<typeof player.changeProgsBulk>[0],
) => {
	const players = await player.changeProgsBulk(options);
	await idb.cache.players.putAll(players);

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();

	return players.length;
};

const checkParticipationAchievement = async (
	force: boolean,
	conditions: Conditions,
) => {
	if (force) {
		await achievement.add(["participation"], conditions, "normal");
	} else {
		const achievements = await achievement.getAll();
		const participationAchievement = achievements.find(
			({ slug }) => slug === "participation",
		);

		if (participationAchievement && participationAchievement.normal === 0) {
			await achievement.add(["participation"], conditions, "normal");
		}
	}
};

// An injury's logged games (on the NBA calendar) when what's left of it is
// edited: its games left before, `was`, swapped for `now`.
const adjustGamesOut = (
	entry: Player["injuries"][number],
	now: GamesOut | undefined,
	was: GamesOut | undefined,
) => {
	if (entry.gamesOut) {
		entry.gamesOut.n = Math.max(
			0,
			entry.gamesOut.n + (now?.n ?? 0) - (was?.n ?? 0),
		);
		if (now?.more) {
			entry.gamesOut.more = true;
		} else if (was?.more) {
			delete entry.gamesOut.more;
		}
	}
};

const clearInjuries = async (pids: number[] | "all") => {
	const players = (
		pids === "all"
			? await idb.cache.players.getAll()
			: await idb.merged.players.getAll({ pids })
	).filter((p) => p.injury.gamesRemaining > 0);

	for (const p of players) {
		// Adjust injuries log
		const lastInjuriesEntry = p.injuries.at(-1);
		if (lastInjuriesEntry?.type === p.injury.type) {
			lastInjuriesEntry.games -= p.injury.gamesRemaining;
			if (lastInjuriesEntry.days !== undefined) {
				lastInjuriesEntry.days = Math.max(
					0,
					lastInjuriesEntry.days - (p.injury.daysRemaining ?? 0),
				);
			}
			adjustGamesOut(lastInjuriesEntry, undefined, p.injury.gamesOut);
			if (lastInjuriesEntry.games <= 0) {
				// Injury was cleared before any days were simmed
				p.injuries.pop();
			}
		}

		p.injury = {
			type: "Healthy",
			gamesRemaining: 0,
		};
	}
	await idb.cache.players.putAll(players);

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();
};

const noteUpdateEvents: Record<NoteInfo["type"], UpdateEvents> = {
	draftPick: ["notes", "playerMovement"],
	game: ["notes"],
	player: ["notes", "playerMovement"],
	teamSeason: ["notes", "team"],
	// A day recap lives on a game record but shows on the Daily Schedule; "notes"
	// is what that view refreshes on.
	day: ["notes"],
};

const clearNotes = async (
	// (The college side's: its games and school seasons. A bare type is the
	// pro side's, as older builds send it.)
	arg: NoteInfo["type"] | { type: NoteInfo["type"]; college?: boolean },
) => {
	const { type, college = false } =
		typeof arg === "string" ? { type: arg } : arg;
	if (type === "day") {
		// Day recaps live on game records (Game.dayNote), not their own store, and
		// the Notes page never bulk-clears them, so there's nothing to sweep here.
		// An individual day recap is cleared by re-filing an empty note via setNote.
		return undefined;
	}
	const storeName = `${type}s` as const;
	const rows =
		storeName === "games"
			? await idb.merged.games.getAll(
					college ? { collegeNote: true } : { note: true },
				)
			: storeName === "teamSeasons"
				? await idb.merged.teamSeasons.getAll({ note: true, college })
				: await idb.merged[storeName].getAll({
						note: true,
					});

	const primaryKeyField = (
		{
			draftPicks: "dpid",
			games: "gid",
			players: "pid",
			teamSeasons: "rid",
		} as const
	)[storeName];
	const toUndo = new Map<number, string>();

	for (const row of rows) {
		toUndo.set((row as any)[primaryKeyField], row.note!);

		delete row.note;
		delete row.noteBool;
		await idb.cache[storeName].put(row as any);
	}

	await toUI("realtimeUpdate", [noteUpdateEvents[type]]);

	return local.undoLog.add(async () => {
		for (const [key, note] of toUndo) {
			let row;
			if (storeName === "draftPicks") {
				row = await idb.cache[storeName].get(key);
			} else if (storeName === "games") {
				row = await idb.merged.games.get(key);
			} else if (storeName === "players") {
				row = await idb.merged.players.get(key);
			} else {
				row = await idb.merged.teamSeasons.get(key);
			}
			if (row) {
				row.note = note;
				row.noteBool = 1;
				await idb.cache[storeName].put(row as any);
			}
		}
		void toUI("realtimeUpdate", [noteUpdateEvents[type]]);

		return true;
	}, ["leagueChange"]);
};

const getUpdateWatch = (players: Player[]) => {
	const updateWatch: Record<number, number> = {};
	for (const p of players) {
		updateWatch[p.pid] = p.watch ?? 0;
	}
	return updateWatch;
};

// With Watch List only on, the college side's scores bar and ticker are the
// flagged players' (collegeLevel/watchScope.ts): after a flag changes, as
// they now stand.
const refreshWatchScoped = async () => {
	if (collegeWatchOnly()) {
		await refreshSideBarGames();
		await updateTickerItems({ fresh: true });
	}
};

// The Watch List only switch on the college side, on this device.
const setCollegeWatchOnly = async (on: boolean) => {
	if (!g.get("collegeLevel")) {
		return;
	}
	await league.setGameAttributes({ collegeWatchOnly: on });
	await refreshSideBarGames();
	await updateTickerItems({ fresh: true });
	await toUI("realtimeUpdate", [["watchList"]]);
};

const clearWatchList = async (type: "all" | number) => {
	const players = await idb.merged.players.getAll({ watch: true });

	const toUndo = new Map<number, number>();

	for (const p of players) {
		if (type === "all" || p.watch === type) {
			toUndo.set(p.pid, p.watch!);
			delete p.watch;
			await idb.cache.players.put(p);
		}
	}

	await Promise.all([
		toUI("crossTabEmit", [["updateWatch", getUpdateWatch(players)]]),
		toUI("realtimeUpdate", [["playerMovement", "watchList"]]),
	]);
	await refreshWatchScoped();

	return local.undoLog.add(async () => {
		const players = await idb.merged.players.getAll({
			pids: Array.from(toUndo.keys()),
		});

		for (const p of players) {
			const watch = toUndo.get(p.pid);
			if (watch !== undefined) {
				p.watch = watch;
				await idb.cache.players.put(p);
			}
		}

		void Promise.all([
			toUI("crossTabEmit", [["updateWatch", getUpdateWatch(players)]]),
			toUI("realtimeUpdate", [["playerMovement", "watchList"]]),
			refreshWatchScoped(),
		]);

		return true;
	}, ["leagueChange"]);
};

const createLeague = async (
	{
		name,
		tid,
		file,
		shuffleRosters,
		importLid,
		getLeagueOptions,
		keptKeys,
		confs,
		divs,
		teamsFromInput,
		settings,
		fromFile,
		startingSeasonFromInput,
		leagueCreationID,
		collegeLevel,
		collegeSid,
	}: {
		name: string;
		tid: number;
		file: Blob | undefined;
		shuffleRosters: boolean;
		importLid: number | undefined | null;
		getLeagueOptions: GetLeagueOptions | undefined;
		keptKeys: string[];
		confs: Conf[];
		divs: Div[];
		teamsFromInput: NewLeagueTeam[];
		settings: NewLeagueSettings;
		fromFile: {
			gameAttributes: Record<string, unknown> | undefined;
			hasRookieContracts: boolean;
			// True when the file's meta carries a syncCheckpoint - a machine-generated
			// export of a synced league. createStream then PRESERVES autoincrement
			// primary keys instead of renumbering them, so this device addresses
			// records by the same keys as the rest of the sync room (renumbering is
			// what let synced writes land on - and overwrite - unrelated rows).
			hasSyncCheckpoint?: boolean;
			teamRidsUnique?: boolean;
			maxGid: number | undefined;
			startingSeason: number | undefined;
			teams: any[] | undefined;
			version: number | undefined;
		};
		startingSeasonFromInput: string | undefined;
		leagueCreationID: string;
		// New League's college page, or its College switch: the league runs
		// its college level from the start, and the user coaches collegeSid's
		// school (none: every school is the computer's).
		collegeLevel?: boolean;
		collegeSid?: number;
	},
	conditions: Conditions,
): Promise<number> => {
	// (The college speed log tells how long a college league took to make.)
	const createdAt = performance.now();
	const keys = new Set([
		...keptKeys,
		"startingSeason",
		"version",
	]) as Set<LeagueDBStoreNames>;

	const setLeagueCreationStatus = (status: string) => {
		toUIWithoutWaiting(
			"updateLocal",
			[
				{
					leagueCreation: {
						id: leagueCreationID,
						status,
					},
				},
			],
			conditions,
		);
	};

	setLeagueCreationStatus("Initializing...");

	// Global Settings' Team Info as its link has it now, if its page started
	// checking (realTeamInfoFile.ts).
	await realTeamInfoChecked();

	// A sync session belongs to ONE league file. Kill any live session BEFORE the
	// import starts - not when the new league later loads - or the old room keeps
	// applying its deltas into (and capturing changes from) the new file's cache
	// for the whole (possibly long) import. The old league's persisted session is
	// kept, so reopening it reconnects.
	await teardownSharedLeague({ clearPersisted: false });

	// What a crash left of a league takes up room this one may need
	await removeUnfinishedLeagues();

	// Close the currently open league (if any) BEFORE streaming the new one in.
	// On a SharedWorker (desktop keeps ONE worker across every tab and league),
	// leaving it open means its cache auto-flush, background view loads, and -
	// when importing over the same league slot - the mid-import remove() all
	// keep transacting on a handle that then gets closed underneath them, which
	// surfaced as repeated "Failed to execute 'transaction' on 'IDBDatabase':
	// The database connection is closing" failures that killed the import. The
	// import ends by navigating to the new league anyway, so there is nothing
	// the old league still needs to do; close it cleanly (flushes dirty cache)
	// while it is still coherent.
	if (g.get("lid") !== undefined) {
		await league.close();
		await toUI("resetLeague", []);
	}

	// A file exported from a synced league carries a checkpoint in its meta
	// object: the room fingerprint it belongs to plus the change-log position
	// its data already includes. Note it (and which stores the file contains)
	// while the file is read, and apply it to the new league's meta row below -
	// so re-importing an up-to-date export joins its room and catches up from
	// the checkpoint instead of replaying the entire room history from zero.
	let syncCheckpoint: { leagueId: string; watermark: number } | undefined;
	const fileStoreKeys = new Set<string>();
	const readFile = async function* (
		stream: ReadableStream<Uint8Array>,
	): AsyncGenerator<LeagueFileRow[]> {
		for await (const rows of leagueFileRows(stream, {
			keysToRead: (key) => key === "meta" || createStreamReadsKey(key, keys),
			onKey: (key) => {
				if (key !== "meta") {
					fileStoreKeys.add(key);
				}
			},
		})) {
			for (const { key, value } of rows) {
				if (key === "meta") {
					const cp = value?.syncCheckpoint;
					if (
						cp &&
						typeof cp.leagueId === "string" &&
						typeof cp.watermark === "number"
					) {
						syncCheckpoint = { leagueId: cp.leagueId, watermark: cp.watermark };
					}
				}
			}
			yield rows;
		}
	};

	try {
		let actualTid = tid;
		let leagueData: AsyncIterable<LeagueFileRow[]> | Record<string, unknown>;
		if (getLeagueOptions) {
			const realLeague = await realRosters.getLeague(getLeagueOptions);

			if (getLeagueOptions.type === "real") {
				if (getLeagueOptions.realStats === "all") {
					keys.add("awards");
					keys.add("playoffSeries");
				}

				if (getLeagueOptions.phase >= PHASE.PLAYOFFS) {
					keys.add("awards");
					keys.add("draftLotteryResults");
					keys.add("draftPicks");
					keys.add("playoffSeries");
				}
			}

			// Since inactive teams are included if realStats=="all", need to translate tid and overwrite fromFile.teams
			if (
				getLeagueOptions.type === "real" &&
				getLeagueOptions.realStats === "all"
			) {
				const srID = fromFile.teams![tid].srID;
				actualTid = realLeague.teams.findIndex((t) => t.srID === srID);
				if (!srID || actualTid < 0) {
					throw new Error("Error finding tid");
				}
			}

			// Definitely need this for realStats=="all", but maybe elsewhere too. This is needed because we don't know if we're keeping history or not when we call getLeagueInfo to display the team/settings in the UI.
			fromFile.gameAttributes = realLeague.gameAttributes;
			fromFile.startingSeason = realLeague.startingSeason;
			fromFile.teams = realLeague.teams;

			leagueData = realLeague;
		} else if (file) {
			leagueData = readFile(
				await leagueFileStream(file, leagueCreationID, conditions),
			);
		} else {
			leagueData = {};
		}

		const lid = await makeLeague(async (lid) => {
			await league.createStream(leagueData, {
				conditions,
				confs,
				divs,
				fromFile,
				getLeagueOptions,
				lid,
				keptKeys: keys,
				name,
				setLeagueCreationStatus,
				settings,
				shuffleRosters,
				startingSeasonFromInput,
				teamsFromInput,
				tid: actualTid,
			});

			// A (re)created league is a NEW file: it must never inherit a previous file's
			// room session, watermark, or room binding.
			const metaLeague = await idb.meta.get("leagues", lid);
			if (metaLeague) {
				delete metaLeague.syncCode;
				delete metaLeague.syncIsHost;
				delete metaLeague.syncWatermark;
				delete metaLeague.syncLeagueId;

				// If the file carried a sync checkpoint AND this import faithfully kept
				// everything the file contains (no dropped stores, no roster shuffling),
				// the new league IS the state that checkpoint describes - stamp the room
				// fingerprint and watermark so joining the room catches up from there
				// instead of replaying the whole history. Any deviation falls back to a
				// full replay, which is slower but always converges (idempotent).
				const missingStores = [...fileStoreKeys].filter(
					(key) =>
						key !== "gameAttributes" &&
						key !== "startingSeason" &&
						key !== "version" &&
						!keys.has(key as any),
				);
				const keptEverything = missingStores.length === 0;
				const applied =
					!!syncCheckpoint &&
					keptEverything &&
					!shuffleRosters &&
					!settings.giveMeWorstRoster;
				if (applied) {
					metaLeague.syncLeagueId = syncCheckpoint!.leagueId;
					metaLeague.syncWatermark = syncCheckpoint!.watermark;
				}

				// One-time line so a re-import that still catches up from zero shows
				// exactly why the checkpoint fast-forward was (not) applied.
				syncDebugLog("import:checkpoint", {
					applied,
					hasCheckpoint: !!syncCheckpoint,
					checkpointWatermark: syncCheckpoint?.watermark,
					keptEverything,
					missingStores,
					fileStores: [...fileStoreKeys],
					shuffleRosters,
					worstRoster: !!settings.giveMeWorstRoster,
				});

				// In place of an old league (removed once this one is all here)
				const oldLeague =
					importLid === undefined || importLid === null
						? undefined
						: await idb.meta.get("leagues", importLid);
				if (oldLeague) {
					metaLeague.created = oldLeague.created;
					metaLeague.starred = oldLeague.starred;
				}

				await idb.meta.put("leagues", metaLeague);
			} else {
				// No meta row at this point means the checkpoint can't be stamped - the
				// re-import would replay from zero. Logged so this case is distinguishable.
				syncDebugLog("import:checkpoint", {
					applied: false,
					outcome: "no-meta-row",
					hasCheckpoint: !!syncCheckpoint,
					lid,
				});
			}

			if (settings.giveMeWorstRoster) {
				await league.swapWorstRoster(false);
			}

			if (collegeLevel || collegeSid !== undefined) {
				setLeagueCreationStatus("Adding schools...");
				const schoolsAt = performance.now();
				await startCollegeLeague(collegeSid);
				speedLogLine(
					`New college league: ${((performance.now() - createdAt) / 1000).toFixed(1)} s (schools ${((performance.now() - schoolsAt) / 1000).toFixed(1)} s)`,
				);
			}
		});

		if (importLid !== undefined && importLid !== null) {
			await league.remove(importLid);
		}

		return lid;
	} finally {
		toUIWithoutWaiting(
			"updateLocal",
			[
				{
					leagueCreation: undefined,
				},
			],
			conditions,
		);
	}
};

const deleteOldData = async (options: {
	boxScores: boolean;
	events: boolean;
	teamStats: boolean;
	teamHistory: boolean;
	retiredPlayersUnnotable: boolean;
	retiredPlayers: boolean;
	playerStatsUnnotable: boolean;
	playerStats: boolean;
}) => {
	// This prunes via raw IndexedDB transactions, which the sync change tracker
	// cannot see - on a shared league the deletions would apply on this device
	// only and permanently fork the room. Refuse rather than diverge.
	if (getSyncRequired() || getSyncEngine() !== undefined) {
		throw new Error("Delete Old Data is not available in a synced league.");
	}

	const tx = idb.league.transaction(
		[
			"allStars",
			"draftLotteryResults",
			"events",
			"games",
			"headToHeads",
			"liveGamePlayByPlay",
			"recapReels",
			"gameStories",
			"teams",
			"teamSeasons",
			"teamStats",
			"players",
		],
		"readwrite",
	);

	if (options.boxScores) {
		tx.objectStore("games").clear();
		// Saved live-sim replays and recap plays go with the box scores they
		// belong to.
		tx.objectStore("liveGamePlayByPlay").clear();
		tx.objectStore("recapReels").clear();
		tx.objectStore("gameStories").clear();
	}

	if (options.teamHistory) {
		for await (const cursor of tx.objectStore("teamSeasons")) {
			if (cursor.value.season < g.get("season")) {
				await cursor.delete();
			}
		}

		tx.objectStore("draftLotteryResults").clear();

		tx.objectStore("headToHeads").clear();

		for await (const cursor of tx.objectStore("allStars")) {
			if (cursor.value.season < g.get("season")) {
				await cursor.delete();
			}
		}

		// (Pro teams: schools' rows come after them.)
		for await (const cursor of tx
			.objectStore("teams")
			.iterate(IDBKeyRange.upperBound(SCHOOL_TID_OFFSET, true))) {
			const t = cursor.value;
			t.retiredJerseyNumbers = [];
			await cursor.update(t);
		}
	}

	if (options.teamStats) {
		for await (const cursor of tx.objectStore("teamStats")) {
			if (cursor.value.season < g.get("season")) {
				await cursor.delete();
			}
		}
	}

	// Retired players who are still owed money by a team that released them are kept, because their contracts still count in payroll
	if (options.retiredPlayers) {
		for await (const cursor of tx
			.objectStore("players")
			.index("tid")
			.iterate(PLAYER.RETIRED)) {
			if (!cursor.value.owedByTids) {
				await cursor.delete();
			}
		}
	} else if (options.retiredPlayersUnnotable) {
		for await (const cursor of tx
			.objectStore("players")
			.index("tid")
			.iterate(PLAYER.RETIRED)) {
			const p = cursor.value;
			if (
				p.awards.length === 0 &&
				!p.statsTids.includes(g.get("userTid")) &&
				!p.owedByTids
			) {
				await cursor.delete();
			}
		}
	}

	const deletePlayerStats = (p: Player) => {
		let updated = false;
		if (p.ratings.length > 1) {
			updated = true;
			const latestSeason = last(p.ratings).season;
			p.ratings = p.ratings.filter((row) => row.season >= latestSeason) as any;
		}
		if (p.stats.length > 0) {
			updated = true;
			let latestSeason = g.get("season");
			if (g.get("phase") === PHASE.PRESEASON) {
				latestSeason -= 1;
			}
			p.stats = p.stats.filter((row) => row.season >= latestSeason);
		}
		if (p.injuries.length > 0) {
			if (
				p.injuries.length >= 1 &&
				(p.injury.gamesRemaining > 0 || p.injury.type !== "Healthy")
			) {
				if (p.injuries.length > 1) {
					p.injuries = [p.injuries.at(-1)!];
					updated = true;
				}
			} else {
				p.injuries = [];
				updated = true;
			}
		}
		// Keep the last contract, even if it's expiring and already fully paid, because it still matters until it's replaced (payroll, rookie contracts for re-signing). Also keep released contracts that are still owed.
		const lastContract = p.contracts.at(-1);
		const contracts = p.contracts.filter(
			(contract) =>
				contract === lastContract || isReleasedContractOwed(contract),
		);
		if (contracts.length < p.contracts.length) {
			p.contracts = contracts;

			// A released contract that was fully paid after the regular season can be removed before clearPaidReleasedContracts runs
			updateOwedByTids(p);

			updated = true;
		}

		if (updated) {
			return p;
		}
	};

	if (options.playerStats) {
		for await (const cursor of tx.objectStore("players")) {
			const p = cursor.value;
			const p2 = deletePlayerStats(p);
			if (p2) {
				await cursor.update(p2);
			}
		}
	} else if (options.playerStatsUnnotable) {
		for await (const cursor of tx.objectStore("players")) {
			const p = cursor.value;
			if (p.awards.length === 0 && !p.statsTids.includes(g.get("userTid"))) {
				const p2 = deletePlayerStats(p);
				if (p2) {
					await cursor.update(p2);
				}
			}
		}
	}

	if (options.events) {
		tx.objectStore("events").clear();
	}

	await tx.done;

	// Without this, cached values will still exist
	await idb.cache.fill();
};

const deleteFromGameAttributesScheduledEvent = async (
	keys: (keyof ScheduledEventGameAttributes["info"])[],
	event: ScheduledEventGameAttributes & { id: number },
) => {
	let updated = false;
	for (const key of keys) {
		if (event.info[key] !== undefined) {
			delete event.info[key];
			updated = true;
		}
	}

	if (Object.keys(event.info).length === 0) {
		await idb.cache.scheduledEvents.delete(event.id);
	} else if (updated) {
		await idb.cache.scheduledEvents.put(event);
	}
};

const deleteFromTeamInfoScheduledEvent = async (
	keys: (keyof ScheduledEventTeamInfo["info"])[],
	event: ScheduledEventTeamInfo & { id: number },
	invert: boolean,
) => {
	let updated = false;
	if (invert) {
		for (const key of helpers.keys(event.info)) {
			if (key !== "tid" && key !== "srID" && !keys.includes(key)) {
				delete event.info[key];
				updated = true;
			}
		}
	} else {
		for (const key of keys) {
			if (event.info[key] !== undefined) {
				delete event.info[key];
				updated = true;
			}
		}
	}

	const keys2 = helpers.keys(event.info);
	if (
		keys2.length <= 1 ||
		(keys2.length === 2 && keys2.includes("tid") && keys2.includes("srID"))
	) {
		await idb.cache.scheduledEvents.delete(event.id);
	} else if (updated) {
		await idb.cache.scheduledEvents.put(event);
	}
};

const deleteScheduledEvents = async (type: string) => {
	const scheduledEvents = await idb.merged.scheduledEvents.getAll();

	// Copy because some events are edited in place below
	const before = helpers.deepCopy(scheduledEvents);

	const deletedExpansionTIDs: number[] = [];

	for (const event of scheduledEvents) {
		if (type === "all") {
			await idb.cache.scheduledEvents.delete(event.id);
		} else if (type === "expansionDraft") {
			if (event.type === "expansionDraft") {
				deletedExpansionTIDs.push(...event.info.teams.map((t) => t.tid));
				await idb.cache.scheduledEvents.delete(event.id);
			}

			if (
				(event.type === "contraction" || event.type === "teamInfo") &&
				deletedExpansionTIDs.includes(event.info.tid)
			) {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		} else if (type === "contraction") {
			if (event.type === "contraction") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		} else if (type === "retirePlayer") {
			if (event.type === "retirePlayer") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		} else if (type === "unretirePlayer") {
			if (event.type === "unretirePlayer") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		} else if (type === "teamInfo") {
			if (event.type === "teamInfo") {
				await deleteFromTeamInfoScheduledEvent(["cid", "did"], event, true);
			}
		} else if (type === "confs") {
			if (event.type === "teamInfo") {
				// cid is legacy
				await deleteFromTeamInfoScheduledEvent(["cid", "did"], event, false);
			}

			if (event.type === "gameAttributes") {
				await deleteFromGameAttributesScheduledEvent(["confs", "divs"], event);
			}

			if (event.type === "confsDivs") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		} else if (type === "finance") {
			if (event.type === "gameAttributes") {
				await deleteFromGameAttributesScheduledEvent(
					[
						"luxuryPayroll",
						"maxContract",
						"minContract",
						"minPayroll",
						"salaryCap",
						"salaryCapType",
						"luxuryTax",
					],
					event,
				);
			}
		} else if (type === "rules") {
			if (event.type === "gameAttributes") {
				await deleteFromGameAttributesScheduledEvent(
					[
						"numGamesPlayoffSeries",
						"numPlayoffByes",
						"numGames",
						"draftType",
						"threePointers",
						"foulsUntilBonus",
						"playIn",
						"numGamesConf",
						"numGamesDiv",
						"allStarType",
						"elamASG",
						"allStarDunk",
						"allStarThree",
					],
					event,
				);
			}
		} else if (type === "styleOfPlay") {
			if (event.type === "gameAttributes") {
				await deleteFromGameAttributesScheduledEvent(
					[
						"pace",
						"threePointTendencyFactor",
						"threePointAccuracyFactor",
						"twoPointAccuracyFactor",
						"ftAccuracyFactor",
						"blockFactor",
						"stealFactor",
						"turnoverFactor",
						"orbFactor",
					],
					event,
				);
			}
		} else if (type === "awards") {
			if (event.type === "gameAttributes") {
				await deleteFromGameAttributesScheduledEvent(["awards"], event);
			}

			if (event.type === "awards") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		}
	}

	// Deleting some events can make others invalid. This also updates the UI.
	await normalizeScheduledEventsAfterChange();

	return addScheduledEventsUndo(before);
};

const discardUnsavedProgress = async () => {
	const lid = g.get("lid");
	await league.close();
	await beforeLeague(lid);
};

const draftLottery = async () => {
	// The lottery is a once-per-season event with side effects that compound if
	// repeated (COLA winners get their future chances penalized on EVERY run).
	// Guard against a double trigger - a double-click, or two devices racing -
	// by treating an existing result as authoritative.
	const { result: draftLotteryResult, isNew } = await holdLottery();
	if (!isNew) {
		return draftLotteryResult;
	}

	// In a synced league the result is revealed pick-by-pick on every device.
	// Mark the reveal as starting so the lottery push (built from this same
	// action's changeset) is held until the reveal finishes, rather than spoiling
	// it the instant the result is written. Released in publishLotteryRevealState.
	if (draftLotteryResult && getSyncEngine() !== undefined) {
		beginLotteryReveal();
		// Publish the reveal marker BEFORE this action's changeset can upload
		// (the api returns first, then the changeset publishes): followers'
		// lottery pages arm their reveal gate off this tiny doc, so the full
		// result can never flash on their screens in the gap before the slow
		// reveal starts. Awaited so the ordering is guaranteed, best-effort on
		// failure (the reveal heartbeats re-assert it).
		try {
			await publishLotteryRevealState({
				active: true,
				season: g.get("season"),
				revealed: -1,
				startedAt: Date.now(),
			});
		} catch (error) {
			console.error("Failed to pre-publish lottery reveal state", error);
		}
	}
	return draftLotteryResult;
};

const draftUser = async (pid: number, conditions: Conditions) => {
	if (lock.get("drafting")) {
		return;
	}

	const draftPicks = await draft.getOrder();
	const dp = isServed() ? pickOf(g.get("userTid"), draftPicks) : draftPicks[0];
	const held = await draftHeld();
	if (held) {
		logEvent(
			{
				type: "error",
				text: `The draft ${held === "start" ? "hasn't started" : "is paused"}.`,
				saveToDb: false,
			},
			conditions,
		);
		return;
	}

	// In a synced league, each person drafts only for the team THEIR device
	// manages - multi-team mode's "any user team" default would let one friend
	// draft for another.
	if (
		dp &&
		(getSyncRequired() || inOnlineLeague()) &&
		g.get("userTids").includes(dp.tid) &&
		dp.tid !== g.get("userTid")
	) {
		logEvent(
			{
				type: "error",
				text: "This pick belongs to a league-mate's team.",
				saveToDb: false,
			},
			conditions,
		);
		return;
	}

	if (dp && g.get("userTids").includes(dp.tid)) {
		const selected = await draft.selectPlayer(dp, pid);
		if (selected) {
			if (smartVanillaOn()) {
				await realisticFrontOfficeAfterPick();
			}
			await draft.afterPicks(draftPicks.length === 1, conditions);
		}
	}
};

// THE DRAFT'S BUTTONS for whoever runs a league with a server of its own
// (sync/draftNight.ts).
const isDrafting = () =>
	g.get("phase") === PHASE.DRAFT || g.get("phase") === PHASE.FANTASY_DRAFT;

// (A fantasy draft starts with the first "go on".)
const draftPause = async (pause: boolean) => {
	if (isDrafting()) {
		await setDraftNow(pause ? "paused" : "started");
	}
};

// Whoever takes a pick back has something to put right: it's paused till they
// say so. (`pid`: whose pick was the last on their screen.)
const draftTakeBack = async (
	pid: number | undefined,
	conditions: Conditions,
) => {
	if (!isDrafting() || lock.get("drafting")) {
		return;
	}
	const error = await revertLastPick(pid);
	if (error !== undefined) {
		logEvent({ type: "error", text: error, saveToDb: false }, conditions);
	}
	await setDraftNow("paused");
};

const draftPickFor = async (
	{ dpid, pid }: { dpid: number; pid: number },
	conditions: Conditions,
) => {
	if (!isDrafting() || lock.get("drafting")) {
		return;
	}
	const draftPicks = await draft.getOrder();
	const dp = draftPicks.find((dp) => dp.dpid === dpid);
	const p = await idb.cache.players.get(pid);
	if (
		!dp ||
		(dp !== draftPicks[0] && !dp.skipped) ||
		p?.tid !== PLAYER.UNDRAFTED
	) {
		logEvent(
			{
				type: "error",
				text: "The draft has gone on since.",
				saveToDb: false,
			},
			conditions,
		);
		return;
	}
	if (await draft.selectPlayer(dp, pid)) {
		if (smartVanillaOn()) {
			await realisticFrontOfficeAfterPick();
		}
		await draft.afterPicks(draftPicks.length === 1, conditions);
	}
};

// (Kept by the league's server, server/calls.ts.)
const draftBoardSet = async (pids: number[]): Promise<{ ok: true }> => {
	throw new Error(`No league server to keep a board of ${pids.length}`);
};

const dunkGetProjected = async ({
	dunkAttempt,
	index,
}: {
	dunkAttempt: DunkAttempt;
	index: number;
}) => {
	let score = 0;
	let prob = 0;

	const allStars = await idb.cache.allStars.get(g.get("season"));
	const dunk = allStars?.dunk;
	if (dunk?.players[index]) {
		const pid = dunk.players[index].pid;
		const p = await idb.cache.players.get(pid);
		if (p) {
			score = helpers.bound(
				allStar.dunkContest.getDunkScoreRaw(dunkAttempt),
				allStar.dunkContest.LOWEST_POSSIBLE_SCORE,
				allStar.dunkContest.HIGHEST_POSSIBLE_SCORE,
			);

			const difficulty = allStar.dunkContest.getDifficulty(dunkAttempt);
			prob = allStar.dunkContest.difficultyToProbability(
				difficulty,
				allStar.dunkContest.getDunkerRating(p.ratings.at(-1) as PlayerRatings),
			);
		}
	}

	return {
		score,
		prob,
	};
};

const dunkSetControlling = async (controlling: number[]) => {
	const allStars = await idb.cache.allStars.get(g.get("season"));
	const dunk = allStars?.dunk;
	if (dunk) {
		dunk.controlling = controlling;
		await idb.cache.allStars.put(allStars);
		await toUI("realtimeUpdate", [["allStarDunk"]]);
	}
};

const contestSetPlayers = async ({
	type,
	players,
}: {
	type: "dunk" | "three";
	players: AllStarPlayer[];
}) => {
	const allStars = await idb.cache.allStars.get(g.get("season"));
	const contest = allStars?.[type];
	if (contest) {
		contest.players = players;
		await idb.cache.allStars.put(allStars);
		await toUI("realtimeUpdate", [
			[`allStar${helpers.upperCaseFirstLetter(type)}`],
		]);
	}
};

const dunkSimNext = async (
	type: "event" | "dunk" | "round" | "all" | "your",
	conditions: Conditions,
) => {
	if (type === "your") {
		const allStars = await idb.cache.allStars.get(g.get("season"));
		const dunk = allStars?.dunk;
		if (dunk) {
			while (true) {
				const awaitingUserDunkIndex =
					allStar.dunkContest.getAwaitingUserDunkIndex(dunk);
				if (awaitingUserDunkIndex !== undefined) {
					// Found user dunk
					break;
				}

				const newType = await allStar.dunkContest.simNextDunkEvent(conditions);
				if (newType === "all") {
					// Contest over
					break;
				}
			}
		}
	} else {
		const types: (typeof type)[] = ["event", "dunk", "round", "all"];

		// Each call to simNextDunkEvent returns one of `type`. Stopping condition is satisfied if we hit the requested `type`, or any `type` that is after it in `types`.

		const targetIndex = types.indexOf(type);

		while (true) {
			const newType = await allStar.dunkContest.simNextDunkEvent(conditions);
			const newIndex = types.indexOf(newType);
			if (newIndex >= targetIndex) {
				break;
			}
		}
	}

	await toUI("realtimeUpdate", [["allStarDunk"]]);
};

// Who is who in a league with a server of its own, asked and changed by
// whoever may (server/people.ts).
const askOfPeople = ({ name, param }: { name: PeopleAsk; param?: unknown }) =>
	askServerOfPeople(name, param);

// Another team for this device's GM, from its league's server.
const askForTeam = async (tid: number, conditions: Conditions) => {
	try {
		await takeTeam(tid);
	} catch (error) {
		logEvent(
			{ type: "error", text: error.message, saveToDb: false },
			conditions,
		);
	}
};

const takeControlTeam = async (userTid: number, conditions: Conditions) => {
	if (simmedByServer()) {
		await askForTeam(userTid, conditions);
		return;
	}
	if (g.get("userTids").includes(userTid)) {
		await league.setGameAttributes({
			userTid,
		});
	} else {
		await league.setGameAttributes({
			userTid,
			userTids: [userTid],
		});
	}

	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const threeSimNext = async (
	type: "event" | "rack" | "player" | "round" | "all",
	conditions: Conditions,
) => {
	const types: (typeof type)[] = ["event", "rack", "player", "round", "all"];

	// Each call to simNextThreeEvent returns one of `type`. Stopping condition is satisfied if we hit the requested `type`, or any `type` that is after it in `types`.

	const targetIndex = types.indexOf(type);

	while (true) {
		const newType = await allStar.threeContest.simNextThreeEvent(conditions);
		const newIndex = types.indexOf(newType);
		if (newIndex >= targetIndex) {
			break;
		}
	}

	await toUI("realtimeUpdate", [["allStarThree"]]);
};

const dunkUser = async (
	{ dunkAttempt, index }: { dunkAttempt: DunkAttempt; index: number },
	conditions: Conditions,
) => {
	await allStar.dunkContest.simNextDunkEvent(conditions, {
		dunkAttempt,
		index,
	});
	await toUI("realtimeUpdate", [["allStarDunk"]]);
};

const evalOnWorker = async (code: string) => {
	const logOutput: (string | boolean | number)[] = [];

	const originalLog = console.log;
	const originalTable = console.table;

	const log = (x: unknown) => {
		if (x === undefined) {
			return;
		}

		if (
			typeof x === "string" ||
			typeof x === "boolean" ||
			typeof x === "number"
		) {
			logOutput.push(x);
		} else {
			try {
				const json = JSON.stringify(x);
				logOutput.push(json);
			} catch (error) {
				logOutput.push(
					`Can only log JSON-serializable variables: ${error.message}`,
				);
			}
		}
	};

	const table = (rows: any[], inputColumns?: string[]) => {
		const csv = csvFormat(rows, inputColumns);
		logOutput.push(csv);
	};

	console.log = log;
	console.table = table;

	try {
		// https://stackoverflow.com/a/63972569/786644
		// eslint-disable-next-line prefer-arrow-callback
		await Object.getPrototypeOf(async function () {}).constructor(code)();

		if (logOutput.length > 0) {
			return logOutput.join("\n");
		}
	} finally {
		console.log = originalLog;
		console.table = originalTable;
	}
};

// The college level's export (export_stats/college): its seasons, players
// and games, as the pros'.
type ExportStatsArg =
	| number
	| "all"
	| { season: number | "all"; level: "pro" | "college" };
const exportStatsArg = (arg: ExportStatsArg) =>
	typeof arg === "object"
		? { season: arg.season, college: arg.level === "college" }
		: { season: arg, college: false };

// exportPlayerAveragesCsv(2015) - just 2015 stats
// exportPlayerAveragesCsv("all") - all stats
// exportPlayerAveragesCsv({ season: "all", level: "college" }) - college stats
const exportPlayerAveragesCsv = async (arg: ExportStatsArg) => {
	const { season, college } = exportStatsArg(arg);
	const ratings = [...RATINGS, ...extraRatings];

	let stats: PlayerStatAttr[] = [];

	for (const table of Object.values(PLAYER_STATS_TABLES)) {
		if (table) {
			stats.push(
				...getPlayerStatsTableStats(table.stats).filter((stat) => {
					if (stat.endsWith("Max")) {
						return false;
					}

					if (__SPORT === "baseball") {
						if (
							statsBaseball.byPos &&
							statsBaseball.byPos.includes(stat as any)
						) {
							return false;
						}
					}

					return true;
				}),
			);
		}
	}

	// Ugh
	const shotLocationsGetCols = (cols: string[]) => {
		const colNames: string[] = [];
		const overrides: Record<string, string> = {
			"stat:fgAtRim": "AtRimFG",
			"stat:fgaAtRim": "AtRimFGA",
			"stat:fgpAtRim": "AtRimFGP",
			"stat:fgLowPost": "LowPostFG",
			"stat:fgaLowPost": "LowPostFGA",
			"stat:fgpLowPost": "LowPostFGP",
			"stat:fgMidRange": "MidRangeFG",
			"stat:fgaMidRange": "MidRangeFGA",
			"stat:fgpMidRange": "MidRangeFGP",
		};
		for (const col of cols) {
			if (overrides[col]) {
				colNames.push(overrides[col]);
			} else {
				const col2 = getCol(col);
				colNames.push(col2.title);
			}
		}

		return colNames;
	};

	stats = Array.from(new Set(stats));
	// (College: his class where the draft pick is, NIL where the salary is,
	// his school as the team.)
	const columns = [
		"pid",
		"Name",
		"Pos",
		college ? "Class" : "DraftPick",
		"Age",
		college ? "NIL" : "Salary",
		college ? "School" : "Team",
		"Season",
		...shotLocationsGetCols(stats.map((stat) => `stat:${stat}`)),
		"Ovr",
		"Pot",
		...getCols(RATINGS.map((rating) => `rating:${rating}`)).map(
			(col) => col.title,
		),
		...getCols(
			extraRatings.length
				? ["ovr", "pot"].flatMap((prefix) =>
						POSITIONS.map((pos) => `rating:${prefix}${pos}`),
					)
				: [],
		).map((col) => col.title),
	];
	const formatOptions = {
		attrs: ["pid", "name", "age", "draft", "salary"],
		ratings: ["pos", "ovr", "pot", ...ratings],
		stats: ["abbrev", ...stats],
		mergeStats: "totOnly",
		level: college ? "college" : "pro",
	} as const;

	// One set of abbrevs, shared by the formatters for every season
	const abbrevs = await player.loadAbbrevs(
		season === "all" ? formatOptions : { ...formatOptions, season },
	);
	const createSeasonFormatter = (season2: number) =>
		player.createFormatter({ ...formatOptions, season: season2 }, abbrevs);
	const seasonFormatters = new Map<
		number,
		ReturnType<typeof createSeasonFormatter>
	>();

	// One row for each season the player has stats in. This runs while reading players, so the full player objects are not all held in memory at once.
	const getRows = (pRaw: Player) => {
		const seasons =
			season === "all"
				? new Set(
						statsRowsAt(pRaw.stats, college ? "college" : "pro").map(
							(row) => row.season,
						),
					)
				: [season];

		const rows = [];
		for (const s of seasons) {
			const formatPlayer = seasonFormatters.getOrInsertComputed(
				s,
				createSeasonFormatter,
			);
			const p = formatPlayer(pRaw);
			if (!p) {
				continue;
			}

			rows.push({
				season: s,
				row: [
					p.pid,
					p.name,
					p.ratings.pos,
					college
						? pRaw.school
							? collegeClassLabel({ collegeYear0: pRaw.school.year0 }, s)
							: ""
						: p.draft.round > 0 && p.draft.pick > 0
							? (p.draft.round - 1) * g.get("numActiveTeams") + p.draft.pick
							: "",
					p.age,
					college
						? (pRaw.school?.paid?.find((row) => row.season === s)?.nil ?? "")
						: p.salary,
					p.stats.abbrev,
					s,
					...stats.map((stat) => p.stats[stat]),
					p.ratings.ovr,
					p.ratings.pot,
					...RATINGS.map((rating) => p.ratings[rating]),
					...(extraRatings.length
						? (["ovrs", "pots"] as const).flatMap((type) =>
								// In sports with extraRatings, POSITIONS are the keys of ovrs/pots
								(POSITIONS as (keyof typeof p.ratings.ovrs)[]).map(
									(pos) => p.ratings[type][pos],
								),
							)
						: []),
				],
			});
		}
		return rows;
	};

	const rowsByPlayer = await idb.merged.players.getAll(
		college
			? season === "all"
				? { collegePlayers: true }
				: { collegeSeason: season }
			: season === "all"
				? { activeAndRetired: true }
				: getActiveSeasonSelector(season),
		{ map: getRows },
	);

	// Group rows by season
	const rowsBySeason = new Map<number, any[][]>();
	for (const playerRows of rowsByPlayer) {
		for (const { season, row } of playerRows) {
			rowsBySeason.getOrInsert(season, []).push(row);
		}
	}
	const rows = Array.from(rowsBySeason)
		.sort(([a], [b]) => a - b)
		.flatMap(([, seasonRows]) => seasonRows);

	return csvFormatRows([columns, ...rows]);
};

// exportPlayerGamesCsv(2015) - just 2015 games
// exportPlayerGamesCsv("all") - all games
// exportPlayerGamesCsv({ season: "all", level: "college" }) - college games
const exportPlayerGamesCsv = async (arg: ExportStatsArg) => {
	const { season, college } = exportStatsArg(arg);
	const columns = [
		"gid",
		"pid",
		"Name",
		"Pos",
		college ? "School" : "Team",
		"Opp",
		"Score",
		"WL",
		"Season",
		college ? "Postseason" : "Playoffs",
		"Min",
		"FGM",
		"FGA",
		"FG%",
		"3PM",
		"3PA",
		"3P%",
		"FTM",
		"FTA",
		"FT%",
		"ORB",
		"DRB",
		"TRB",
		"AST",
		"TO",
		"STL",
		"BLK",
		"BA",
		"PF",
		"PTS",
		"+/-",
	];

	await idb.cache.flush();

	let storeOrIndex:
		| IDBPObjectStore<LeagueDB, ["games"], "games", "readonly">
		| IDBPIndex<LeagueDB, ["games"], "games", "season", "readonly"> =
		idb.league.transaction("games").store;
	let keyRange = undefined;

	if (season !== "all") {
		storeOrIndex = storeOrIndex.index("season");
		keyRange = IDBKeyRange.only(season);
	}

	const rows: any[] = [];

	for await (const cursor of storeOrIndex.iterate(keyRange)) {
		const { gid, playoffs, season, teams } = cursor.value;

		// One level's games: the pros', or the college level's (school tids).
		if (isCollegeGid(gid) !== college) {
			continue;
		}

		for (const i of [0, 1] as const) {
			const j = i === 0 ? 1 : 0;
			const t = teams[i];
			const t2 = teams[j];

			for (const p of t.players) {
				// (The winner's index is in [t, t2]: 0 is this team.)
				const winner = getWinner([t, t2]);
				const result = winner === 0 ? "W" : winner === 1 ? "L" : "T";

				rows.push([
					gid,
					p.pid,
					p.name,
					p.pos,
					college
						? helpers.getAbbrev(t.tid)
						: g.get("teamInfoCache")[t.tid]?.abbrev,
					college
						? helpers.getAbbrev(t2.tid)
						: g.get("teamInfoCache")[t2.tid]?.abbrev,
					formatScoreWithShootout(t, t2),
					result,
					season,
					playoffs,
					p.min,
					p.fg,
					p.fga,
					p.fgp,
					p.tp,
					p.tpa,
					p.tpp,
					p.ft,
					p.fta,
					p.ftp,
					p.orb,
					p.drb,
					p.drb + p.orb,
					p.ast,
					p.tov,
					p.stl,
					p.blk,
					p.ba,
					p.pf,
					p.pts,
					p.pm,
				]);
			}
		}
	}

	return csvFormatRows([columns, ...rows]);
};

const getExportFilename = async (type: "league" | "players") => {
	const leagueName = (await league.getName()).replace(/[^\da-z]/gi, "_");

	if (type === "league") {
		const phase = g.get("phase");
		const season = g.get("season");
		const userTid = g.get("userTid");

		let filename = `${GAME_ACRONYM}_${leagueName}_${g.get(
			"season",
		)}_${PHASE_TEXT[phase].replace(/[^\da-z]/gi, "_")}`;

		if (
			phase === PHASE.REGULAR_SEASON ||
			phase === PHASE.AFTER_TRADE_DEADLINE
		) {
			const teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsByTidSeason",
				[userTid, season],
			);
			if (teamSeason) {
				filename += `_${teamSeason.won}-${teamSeason.lost}`;
			}
		}

		if (phase === PHASE.PLAYOFFS) {
			const playoffSeries = await idb.cache.playoffSeries.get(season);
			if (playoffSeries) {
				const rnd = playoffSeries.currentRound;
				if (rnd < 0) {
					filename += "_Play-In";
				} else if (playoffSeries.series.length > 0) {
					filename += `_Round_${playoffSeries.currentRound + 1}`;

					// Find the latest playoff series with the user's team in it
					const roundSeries = playoffSeries.series[rnd];
					if (roundSeries) {
						for (const series of roundSeries) {
							if (series.home.tid === userTid) {
								if (series.away) {
									filename += `_${series.home.won}-${series.away.won}`;
								} else {
									filename += "_bye";
								}
							} else if (series.away?.tid === userTid) {
								filename += `_${series.away.won}-${series.home.won}`;
							}
						}
					}
				}
			}
		}

		return `${filename}.json`;
	} else if (type === "players") {
		return `${GAME_ACRONYM}_players_${leagueName}_${g.get("season")}.json`;
	}

	throw new Error("Not implemented");
};

const exportDraftClass = async ({
	season,
	retiredPlayers,
}: {
	season: number;
	retiredPlayers?: boolean;
}) => {
	const onlyUndrafted =
		!retiredPlayers &&
		(season > g.get("season") ||
			(season === g.get("season") &&
				g.get("phase") >= 0 &&
				g.get("phase") <= PHASE.DRAFT_LOTTERY));

	let players = await idb.merged.players.getAll(
		retiredPlayers
			? {
					retiredYear: season,
				}
			: {
					draftYear: season,
				},
	);

	// For exporting future draft classes (most common use case), the user might have manually changed the tid of some players, in which case we need this check to ensure that the exported draft class matches the draft class shown in the UI
	if (onlyUndrafted) {
		players = players.filter((p) => p.tid === PLAYER.UNDRAFTED);
	}

	const data: any = {
		version: idb.league.version,
		startingSeason: season,
		players: players.map((p) => ({
			born: p.born,
			college: collegeLine(p),
			draft: {
				...p.draft,
				round: 0,
				pick: 0,
				tid: -1,
				originalTid: -1,
				year: season,
			},
			face: p.face,
			firstName: p.firstName,
			hgt: p.hgt,
			imgURL: p.imgURL,
			injury: p.injury,
			injuries: p.injuries,
			lastName: p.lastName,
			pid: p.pid,
			pos: p.pos,
			ratings: [p.ratings[retiredPlayers ? p.ratings.length - 1 : 0]],
			stats: p.stats,
			real: p.real,
			relatives: p.relatives,
			srID: p.srID,
			tid: PLAYER.UNDRAFTED,
			weight: p.weight,
		})),
	};

	// When exporting a past draft class, don't include current injuries
	if (
		season < g.get("season") ||
		(season === g.get("season") && g.get("phase") > PHASE.DRAFT)
	) {
		for (const p of data.players) {
			delete p.injury;
			delete p.injuries;
		}
	}

	const leagueName = (await league.getName()).replace(/[^\da-z]/gi, "_");
	const filename = `${GAME_ACRONYM}_${
		retiredPlayers ? "retired" : "draft"
	}_class_${leagueName}_${season}.json`;

	return {
		filename,
		json: JSON.stringify(data, null, 2),
	};
};

// For a player in the current league. The race comes from the league's player bio info, for the player's country.
const generateFace2 = async (country: string | undefined) => {
	const { race } = await player.name(
		country ? helpers.getCountry(country) : undefined,
	);
	return generateFace({ race });
};

// Just to show off a team's jersey, so it doesn't need a realistic race, and it doesn't depend on any league's player bio info. That matters because it's also used before a league exists, on the new league page.
const generateJerseyFace = () => {
	return generateFace();
};

const getAutoPos = (ratings: any) => {
	const boundedRatings = {
		...ratings,
	};
	for (const key of RATINGS) {
		boundedRatings[key] = player.limitRating(boundedRatings[key]);
	}
	return player.pos(boundedRatings);
};

const getBornLoc = async (pid: number) => {
	const [p] = await playersShown([pid]);
	if (p) {
		return p.born.loc;
	}
};

// Batch-fetch the face (or image URL) of a set of players PLUS the colors and
// jersey of the team they wore in the applicable season, so the UI can show a
// small, correctly-uniformed face next to a name in any table without every view
// baking face data into its rows. Each item is (pid, season): season is used to
// pick the team the player was actually on THAT year (teams change colors /
// relocate over time, and a player changes teams), falling back to their current
// team, then the one a retired player is known for. Keyed by "pid:season" so the
// same player can be cached differently per season; the UI caches per league.
// Every trading card a player has, one per season he played (see
// util/tradingCards.ts).
const getPlayerTradingCards = async (pid: number) => getPlayerCards(pid);

// Card designs imported in Global Settings (this device only).
const getCardTemplates = async (): Promise<CardTemplate[]> => {
	const attributesStore = (await idb.meta.transaction("attributes")).store;
	const stored: unknown = await attributesStore.get("cardTemplates");
	if (stored === undefined) {
		return [];
	}
	const result = parseCardTemplates(stored);
	return typeof result === "string" ? [] : result;
};

const getPlayerFaces = async (
	items: { pid: number; season?: number }[],
): Promise<
	Record<
		string,
		{
			face?: FaceConfig;
			imgURL?: string;
			colors?: [string, string, string];
			jersey?: string; // uniform STYLE id (for facesjs), not the number
			// The team whose look colors and jersey are, and the season (its
			// jersey picture then on the face, see MyFace).
			tid?: number;
			season?: number;
			jerseyNumber?: string; // the player's actual number, e.g. "3", "44"
			// Real height (inches) and weight (lbs), so a viewer can size a player
			// by his actual build - e.g. the live-game court scales each body.
			hgt?: number;
			weight?: number;
			// The gear someone picked for him (see common/playerGear.ts).
			gear?: PlayerGear;
			// The real shoes he wore that season, from Real Team Info (see
			// common/realShoes.ts): a picture's link.
			realShoe?: string;
			// What he has been hurt lately (see common/hurtGear.ts).
			hurt?: Hurt[];
			// What the real man wore that season (see common/realGear.ts).
			realGear?: PlayerGear;
			// Not a real player: his face is made up.
			madeUp?: true;
			// How old he is that season.
			age?: number;
		}
	>
> => {
	const result: Record<
		string,
		{
			face?: FaceConfig;
			imgURL?: string;
			colors?: [string, string, string];
			jersey?: string;
			tid?: number;
			season?: number;
			jerseyNumber?: string;
			hgt?: number;
			weight?: number;
			gear?: PlayerGear;
			realShoe?: string;
			hurt?: Hurt[];
			realGear?: PlayerGear;
			madeUp?: true;
			age?: number;
		}
	> = {};
	if (items.length === 0) {
		return result;
	}

	const pids = Array.from(new Set(items.map((item) => item.pid)));
	const players = await playersShown(pids);
	const byPid = new Map(players.map((p) => [p.pid, p]));
	const currentSeason = g.get("season");

	// Memoize team-season lookups: a roster is all the same team+season, so this
	// collapses ~30 lookups to 1.
	const tsCache = new Map<
		string,
		{ colors: [string, string, string]; jersey?: string } | undefined
	>();
	// Inlined team-season colors/jersey lookup (rather than importing
	// getTeamInfoBySeason). api/index.ts is loaded by the worker test harness, and
	// pulling that module into its import graph perturbs a latent init-order cycle
	// (player -> util helpers) that breaks the whole worker test suite. This uses
	// only idb + constants, already imported here, so it adds no module edge.
	const getTS = async (tid: number, season: number) => {
		const k = `${tid}:${season}`;
		if (tsCache.has(k)) {
			return tsCache.get(k);
		}

		let value:
			| { colors: [string, string, string]; jersey?: string }
			| undefined;
		if (tid >= 0) {
			const index = idb.league
				.transaction("teamSeasons")
				.store.index("tid, season");
			let ts = await index.get([tid, season]);
			if (!ts) {
				// No entry for that exact season - use the nearest one at or before it
				// (else the oldest that exists).
				for await (const cursor of index.iterate(
					IDBKeyRange.bound([tid, -Infinity], [tid, Infinity]),
				)) {
					if (cursor.value.season > season && ts) {
						break;
					}
					ts = cursor.value;
				}
			}
			const t = ts ?? (await idb.cache.teams.get(tid));
			if (t) {
				// (Before the league began: its look then.)
				const { colors, jersey } = lookBefore(ts, season) ?? t;
				value = { colors: colors ?? DEFAULT_TEAM_COLORS, jersey };
			}
		}

		tsCache.set(k, value);
		return value;
	};

	for (const { pid, season: seasonAsked } of items) {
		const key = `${pid}:${seasonAsked ?? ""}`;
		if (result[key]) {
			continue;
		}
		const p = byPid.get(pid);
		if (!p) {
			continue;
		}
		// (An exhibition game's player: always as in the one season he is from,
		// which the game's isn't when its teams are from two.)
		const exhibition = isExhibitionPid(pid);
		const season = exhibition ? p.ratings.at(-1)?.season : seasonAsked;

		// Which team's uniform to draw: the team the player was on that season, else
		// their current team, else (retired) the one they are known for. The jersey
		// NUMBER is season-accurate off the stats row where possible (a player can
		// change numbers), falling back to his current number.
		let jerseyTid: number | undefined;
		let jerseySeason: number | undefined;
		let jerseyNumber: string | undefined;
		if (season !== undefined) {
			const row = p.stats
				.filter((ps) => ps.season === season && ps.tid >= 0)
				.at(-1);
			if (row) {
				jerseyTid = row.tid;
				jerseySeason = season;
				jerseyNumber = row.jerseyNumber;
			}
		}
		if (jerseyTid === undefined) {
			if (p.tid >= 0) {
				jerseyTid = p.tid;
				jerseySeason = currentSeason;
			} else {
				// (Retired: the team he is known for. Between teams: his last.)
				const known = p.tid === PLAYER.RETIRED ? knownFor(p) : undefined;
				const row = p.stats.findLast((ps) =>
					known
						? ps.tid === known.tid && ps.season === known.season
						: ps.tid >= 0,
				);
				if (row) {
					jerseyTid = row.tid;
					jerseySeason = row.season;
					jerseyNumber = row.jerseyNumber;
				}
			}
		}
		if (jerseyNumber === undefined) {
			jerseyNumber = p.jerseyNumber;
		}

		let colors: [string, string, string] | undefined;
		let jersey: string | undefined;
		let lookTid: number | undefined;
		if (exhibition) {
			({ colors, jersey } = exhibitionUniform(pid) ?? {});
		} else if (jerseyTid !== undefined && jerseySeason !== undefined) {
			try {
				const ts = await getTS(jerseyTid, jerseySeason);
				if (ts) {
					colors = ts.colors;
					jersey = ts.jersey;
					lookTid = jerseyTid;
				}
			} catch {
				// Fall back to default colors/jersey (drawn by MyFace).
			}
		}
		// A draft prospect wears his college's colors, or his country's.
		if (colors === undefined) {
			const uniform = prospectUniform(p);
			if (uniform) {
				colors = uniform.colors;
				jersey = uniform.jersey;
			}
		}

		result[key] = {
			face: p.face,
			imgURL: p.imgURL === "" ? undefined : p.imgURL,
			colors,
			jersey,
			...(lookTid !== undefined ? { tid: lookTid, season: jerseySeason } : {}),
			jerseyNumber,
			hgt: p.hgt,
			weight: p.weight,
		};
		const gear = cleanPlayerGear(p.gear);
		if (gear) {
			result[key].gear = gear;
		}
		const realShoe = leagueShoeFor(p, season ?? currentSeason, jerseyTid);
		if (realShoe !== undefined) {
			result[key].realShoe = realShoe;
		}
		const realGear = leagueGearFor(p, season ?? currentSeason, jerseyTid);
		if (realGear) {
			result[key].realGear = realGear;
		}
		if (p.real !== true && p.srID === undefined) {
			result[key].madeUp = true;
		}
		if (__SPORT === "basketball") {
			result[key].age = (season ?? currentSeason) - p.born.year;
		}
		// (As he is today: nothing for a season gone by.)
		const hurt =
			__SPORT === "basketball" && (season ?? currentSeason) === currentSeason
				? hurtsOf(p, currentSeason)
				: undefined;
		if (hurt) {
			result[key].hurt = hurt;
		}
	}
	return result;
};

const getDefaultInjuries = () => {
	return defaultInjuries;
};

const getDefaultJerseyNumbers = () => {
	return defaultJerseyNumbers;
};

const getDefaultNewLeagueSettings = async () => {
	const overrides = await getMetaAttribute("defaultSettingsOverrides");

	return overrides ?? {};
};

const getDefaultTragicDeaths = () => {
	return defaultTragicDeaths;
};

const getDiamondInfo = async (pid: number) => {
	let p;
	if (isExhibitionPid(pid)) {
		p = exhibitionPlayer(pid);
	} else {
		p = await idb.cache.players.get(pid);
	}

	if (p) {
		return {
			name: `${p.firstName} ${p.lastName}`,
			spd: last(p.ratings).spd,
		};
	}
};

const getJerseyNumberConflict = async ({
	pid,
	tid,
	jerseyNumber,
}: {
	pid: number | undefined;
	tid: number;
	jerseyNumber: string;
}) => {
	const conflicts = (
		await idb.cache.players.indexGetAll("playersByTid", tid)
	).filter((p) => {
		// Can't conflict with self
		if (p.pid === pid) {
			return false;
		}

		return helpers.getJerseyNumber(p) === jerseyNumber;
	});

	if (conflicts.length === 0) {
		const hold = jerseyNumberHold(
			await idb.cache.teams.get(tid),
			jerseyNumber,
			pid,
		);
		if (hold?.type === "preRetiredJerseyNumber") {
			const p = await idb.merged.players.get(hold.pid);
			return {
				type: hold.type,
				name: p ? `${p.firstName} ${p.lastName}` : "",
				pid: hold.pid,
			};
		}

		// No player or retired jersey conflicts
		return hold;
	}

	if (conflicts.length === 1) {
		const p = conflicts[0]!;

		return {
			type: "player" as const,
			name: `${p.firstName} ${p.lastName}`,
			pid: p.pid,
		};
	}

	return {
		type: "multiple" as const,
	};
};

const getLeagueInfo = (
	options: Parameters<typeof realRosters.getLeagueInfo>[0],
) => {
	return realRosters.getLeagueInfo(options);
};

// Where one player's GOAT score came from: the formula's own additive terms,
// each evaluated on its own, plus the raw value of every variable it reads.
// A GOAT score read as a plain list: one row per thing that contributed, named
// the way the league names it, with how much of the total it was worth.
const getGoatBreakdown = async ({
	pid,
	season,
}: {
	pid: number;
	season?: number;
}) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		return;
	}

	const info: GoatInfo =
		season === undefined ? { type: "career" } : { type: "season", season };

	const variables = goatFormula.getVariables(atLevel(p, "pro"), info);
	if (variables === undefined) {
		return;
	}

	const formula = defaultFormulaFor(info);

	const evaluate = (text: string) => {
		try {
			return goatFormula.evaluateVariables(variables, text);
		} catch {
			return undefined;
		}
	};

	// Award abbrevs to the names this league gives them, including the per-team
	// ones ("NBA1" for whatever First Team All-League is called here)
	const awardNames: Record<string, string> = {};
	for (const award of g.get("awards")) {
		awardNames[award.shortName] = award.name;

		if (award.numTeams !== undefined) {
			for (let rank = 1; rank <= award.numTeams; rank++) {
				awardNames[`${award.shortName}${rank}`] = formatPlayerAwardName({
					...award,
					rank,
				});
			}
		}
	}

	const statNames: Record<string, string> = {};
	const statShort: Record<string, string> = {};
	for (const stat of goatFormula.STAT_VARIABLES) {
		try {
			const col = getCols([`stat:${stat}`])[0]!;

			// Several descriptions carry a parenthetical gloss - "Offensive Rating
			// (points produced/scored per 100 possessions)" - which is help text, not
			// a name, and swamps the row it sits on
			statNames[stat] = (col.desc ?? col.title).replace(/\s*\(.*\)$/, "");
			statShort[stat] = col.title;
		} catch {
			// A stat with no column just keeps its raw name
		}
	}
	const labeller = { awards: awardNames, stats: statNames, short: statShort };

	const awardCounts = variables.awards as unknown as Record<string, number>;
	const valueOf = (name: string) =>
		name.startsWith("awards.")
			? (awardCounts?.[name.slice("awards.".length)] ?? 0)
			: variables[name];

	const items = goatLeaves(formula).flatMap((leaf) => {
		const raw = evaluate(leaf.text);
		if (raw === undefined) {
			return [];
		}

		const names = variablesUsed(leaf.text);
		const amounts = names.map(valueOf);

		// Only worth showing an amount when there is one variable to attach it to
		const amount =
			names.length === 1 && typeof amounts[0] === "number"
				? amounts[0]
				: undefined;

		return [
			{
				label: labelForTerm(leaf.text, names, labeller),
				formula: leaf.text,
				amount,
				count: names.length === 1 && isCountVariable(names[0]!),
				value: leaf.sign * raw,
			},
		];
	});

	items.sort((a, b) => b.value - a.value);

	return {
		formula,
		total: evaluate(formula) ?? 0,
		items,
	};
};

// Start downloading real player stats before the user clicks "Create League", since it's a big file. Not awaited by the UI, and errors are ignored here because they will be handled when the stats are actually needed
const prefetchRealPlayerStats = () => {
	if (__SPORT === "basketball") {
		loadStatsBasketball().catch(() => {});
	}
};

const getLeagueName = () => {
	return league.getName();
};

const getLeagues = () => {
	return idb.meta.getAll("leagues");
};

const getNegotiationProps = async (pid: number) => {
	const userTid = g.get("userTid");

	const negotiation = await contractNegotiation.get(pid);
	if (typeof negotiation === "string") {
		return negotiation;
	}

	const p2 = await idb.cache.players.get(negotiation.pid);
	let pFiltered;
	if (p2) {
		pFiltered = await player.format(p2, {
			attrs: [
				"pid",
				"tid",
				"name",
				"age",
				"contract",
				"face",
				"imgURL",
				"watch",
				"coarseFacts",
			],
			ratings: ["ovr", "pot"],
			season: g.get("season"),
			showNoStats: true,
			showRookies: true,
			fuzz: true,
			// The contract options below are computed from this overall, and the
			// formula reads its ones digit - a display-rounded 5 would negotiate a
			// 58-overall player as though he were a 5. Rounded for display just
			// before it's returned.
			coarsenRatings: false,
		});
	}

	// This can happen if a negotiation is somehow started with a retired player, or a player was deleted
	if (!pFiltered || !p2) {
		if (!simmedByServer()) {
			await contractNegotiation.cancel(negotiation.pid);
		}
		return "Invalid negotiation. Please try again.";
	}

	let p = {
		...pFiltered,
		mood: await player.moodInfos(p2),
	};

	const contractOptions = await generateContractOptions(
		negotiation,
		{
			amount: p.mood.user.contractAmount / 1000,
			exp: p.contract.exp,
		},
		p.ratings.ovr,
	);

	// Now that the arithmetic is done, show what this league shows.
	if (g.get("hideRatingsOnesDigit")) {
		p = coarsenPlayerForDisplay(
			p,
			["ovr", "pot"],
			coarseRules(),
			g.get("season"),
		);
	}

	if (contractOptions.length === 0 && g.get("phase") === PHASE.RESIGN_PLAYERS) {
		const t = await idb.cache.teams.get(userTid);
		if (
			t &&
			t.firstSeasonAfterExpansion !== undefined &&
			t.firstSeasonAfterExpansion - 1 === g.get("season")
		) {
			contractOptions.push({
				exp: g.get("season") + 1,
				years: 1,
				amount: p.mood.user.contractAmount / 1000,
				smallestAmount: true,
			});
		}
	}

	const payroll = await team.getPayroll(userTid);

	const t = await team.getFormatted({
		tid: g.get("userTid"),
		attrs: ["tid", "colors", "jersey"],
	});
	assertDefined(t);

	return {
		capSpace: (g.get("salaryCap") - payroll) / 1000,
		challengeNoRatings: g.get("challengeNoRatings"),
		contractOptions,
		salaryCapType: g.get("salaryCapType"),
		payroll: payroll / 1000,
		p,
		resigning: negotiation.resigning,
		salaryCap: g.get("salaryCap") / 1000,
		t,
		offer: undefined,
	};
};

const getNumPlayoffTeams = ({
	confs,
	numRounds,
	numPlayoffByes,
	playIn,
	playoffsByConf,
}: {
	confs: NonEmptyArray<Conf>;
	numRounds: number;
	numPlayoffByes: number;
	playIn: boolean;
	playoffsByConf: boolean;
}) => {
	const byConf = getPlayoffsByConfFromSettings({
		playoffsByConf,
		confs,
	});

	const actualNumPlayoffByes = season.getNumPlayoffByes({
		numPlayoffByes,
		byConf,
	});

	const numTeams = getNumPlayoffTeamsRaw({
		byConf,
		numRounds,
		numPlayoffByes: actualNumPlayoffByes,
		playIn,
	});
	const numPlayoffTeams = numTeams.numPlayoffTeams + numTeams.numPlayInTeams;
	return numPlayoffTeams;
};

const getPlayerGraphStat = ({
	prev,
}: {
	prev?: { statType?: string; stat?: string };
}) => {
	const statType = prev?.statType ?? choice(statTypes);
	const stats = getStats(statType);
	const stat =
		prev?.stat !== undefined && stats.includes(prev.stat)
			? prev.stat
			: choice(stats);
	return {
		statType,
		stat,
	};
};

const getTeamGraphStat = ({
	college,
	prev,
	seasons,
}: {
	// An axis plotting schools (read as teams).
	college?: boolean;
	prev?: { statType?: string; stat?: string };
	seasons: [number, number];
}) => {
	const statType = prev?.statType ?? choice(teamStatTypes);
	const stats = teamGetStats(statType, seasons, college);

	const prevStat = prev?.stat;

	// opp logic is so switching between normal and opponent stats keeps the same stat selected (like pts and oppPts)
	let stat;
	if (prevStat !== undefined) {
		if (stats.includes(prevStat)) {
			stat = prevStat;
		} else if (prevStat.startsWith("opp")) {
			// Try removing opp
			const withoutOpp = prevStat.replace("opp", "");
			const withoutOppLower = `${withoutOpp.charAt(0).toLowerCase()}${withoutOpp.slice(1)}`;
			if (stats.includes(withoutOppLower)) {
				stat = withoutOppLower;
			}
		} else {
			// Try adding opp
			const withOpp = `opp${helpers.upperCaseFirstLetter(prevStat)}`;
			if (stats.includes(withOpp)) {
				stat = withOpp;
			}
		}
	}
	if (stat === undefined) {
		stat = choice(stats);
	}

	return {
		statType,
		stat,
	};
};

// Coaching no school, the school this device follows on the college side
// (followSid, per device, like a spectator's userTid): its games in the
// scores bar, its news, the college dashboard. A coach who follows stops
// coaching, and the computer runs his school (Alex 12-08: switched back and
// forth any time, as BBGM's spectator mode).
const collegeFollowSchool = async (
	sid: number,
): Promise<{ error?: string }> => {
	if (!g.get("collegeLevel") || !g.get("schoolInfoCache")[sid]) {
		return {};
	}
	if (g.get("userSid") !== undefined) {
		const result = await collegeBoardAction({ type: "coach", sid: undefined });
		if (result.error) {
			return result;
		}
		await updateStatus();
		await updatePlayMenu();
	}
	await league.setGameAttributes({ followSid: sid });
	await refreshSideBarGames();
	await updateTickerItems({ fresh: true });
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return {};
};

// (On the college side of the Pro/College switch, the players in school;
// on the pro side, the pros.)
const getPlayersCommandPalette = async ({
	college = false,
}: { college?: boolean } = {}) => {
	const playersAll = (
		await idb.cache.players.indexGetAll("playersByTid", [
			PLAYER.FREE_AGENT,
			Infinity,
		])
	).filter((p) => isCollegeTid(p.tid) === college);

	return player.formatAll(playersAll, {
		attrs: ["pid", "firstName", "lastName", "abbrev", "age"],
		ratings: ["pos", "ovr", "pot"],
		season: g.get("season"),
		fuzz: true,
	});
};

const getLocal = (name: keyof Local) => {
	return local[name];
};

const getPlayerBioInfoDefaults = initDefaults;

// Aggregated career totals for an arbitrary set of a player's seasons, for the
// "selected rows" subtotal on the stat tables. Correct rate stats (re-derived
// from raw totals in player.formatAll), for any non-contiguous selection.
const getPlayerSelectedStats = async ({
	level,
	pid,
	seasons,
}: {
	// (His college career's tables: his college lines.)
	level?: StatsLevel;
	pid: number;
	seasons: number[];
}) => {
	if (!seasons || seasons.length === 0) {
		return;
	}
	const pRaw = await idb.merged.players.get(pid);
	if (!pRaw) {
		return;
	}

	const p = await getPlayer(pRaw, undefined, undefined, seasons, level);

	if (p) {
		return {
			careerStatsCombined: p.careerStatsCombined,
			careerStatsPlayoffs: p.careerStatsPlayoffs,
			careerStats: p.careerStats,
		};
	}
};

// Per-team career totals for a player (like the team rows basketball-reference
// shows below a career line). Aggregates each team's seasons correctly in the
// worker - rate stats are re-derived from raw totals, not averaged - so the
// stat table can show a subtotal row per team. Returns nothing for a
// single-team career (the caller then shows no per-team rows).
const sportsbookPlaceBet = async (info: {
	tid: number;
	market: SportsbookMarket;
	stake: number;
	americanOdds: number;
	label: string;
}) => {
	return sportsbookPlaceBetCore(info);
};

// Place an entire bet slip (1+ picks) as one atomic operation - either every
// pick is placed, or (on any invalid pick) none are and no money moves. See
// core/sportsbook/bets.ts placeBetSlip for why this replaced placing each
// pick in its own separate call.
const sportsbookPlaceBetSlip = async (info: {
	tid: number;
	picks: {
		market: SportsbookMarket;
		stake: number;
		americanOdds: number;
		label: string;
	}[];
	// When true, the picks combine into one parlay staked `stake` (all legs must
	// win). Otherwise each pick is its own straight bet.
	parlay?: boolean;
	// What sportsbookParlayLinks gave for them.
	links?: ParlayLinks;
	stake?: number;
}) => {
	return sportsbookPlaceBetSlipCore(info);
};

// How a parlay's picks from one game go together, for its price.
const sportsbookParlayLinks = async (markets: SportsbookMarket[]) =>
	quoteParlayLinks(markets);

// Trivia games: fresh puzzle/round on demand. Pure reads - no league writes.
const triviaNewGrid = async () => {
	return generateTriviaGrid();
};

// 82-0: the players one rolled round can offer. Fetched a round at a time
// because every franchise-era combination at once is most of the league's
// history in one payload.
const trivia82Options = async ({
	tid,
	eraStart,
	position,
	excludePids,
}: {
	tid: number;
	eraStart: number;
	position: EightyTwoZeroPosition;
	excludePids: number[];
}) => {
	const { pool, eras } = await getPoolAndTeams();
	const era = eras.find((row) => row.start === eraStart);
	if (!era) {
		return [];
	}
	return getOptions(pool, tid, era, position, new Set(excludePids));
};

const trivia82Simulate = async (picks: { pid: number; season: number }[]) => {
	return simulateEightyTwoZeroSeason(picks);
};

const triviaGridCatalog = async () => {
	return getGridCatalog();
};

const triviaCustomGrid = async (input: {
	rows: GridCriterionRef[];
	cols: GridCriterionRef[];
}) => {
	return buildCustomGrid(input);
};

const triviaPlayerCard = async ({
	pid,
	tid,
}: {
	pid: number;
	tid?: number;
}) => {
	return getTriviaPlayerCard(pid, tid);
};

const triviaNewTeamRound = async (options: TeamTriviaOptions | undefined) => {
	return generateTeamTriviaRound(options ?? {});
};

// The quizzable team-seasons, for the season and team dropdowns. Fetched once
// per visit and cached in the UI - it only moves when a season finishes.
const triviaTeamCatalog = async () => {
	return getTeamTriviaCatalog();
};

// College recruiting: the user's moves on the recruiting board.
const collegeRecruitActionApi = async (action: RecruitAction) => {
	const result = await collegeRecruitAction(action);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return result;
};

// The college level's recruiting: the coach's moves (and picking the school
// he coaches).
const collegeSchoolRecruitAction = async (action: SchoolRecruitAction) => {
	const result = await collegeBoardAction(action);
	if (action.type === "coach") {
		// (A fired coach's new job, or offers taken or turned down: the play
		// menu and status, as switchTeam's.)
		await updateStatus();
		await updatePlayMenu();
	}
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return result;
};

// The coaching carousel: apply for an opening, or take it back.
const collegeApplyForJob = async (sid: number) => {
	const result = await applyForJob(sid);
	await updatePlayMenu();
	await updateStatus();
	await toUI("realtimeUpdate", [["gameAttributes"]]);
	return result;
};

// Stay or leave: pay a returning player, let him go, or pay everyone.
const collegeStayActionApi = async (action: CollegeStayAction) => {
	const result = await collegeStayAction(action);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return result;
};

// Walk-ons: sign straight onto the roster, if there's room.
const collegeSignWalkOn = async (pid: number) => {
	const p = await idb.cache.players.get(pid);
	if (!p || p.tid !== PLAYER.FREE_AGENT || p.recruiting) {
		return "He isn't available.";
	}
	const userTid = g.get("userTid");
	const roster = await idb.cache.players.indexGetAll("playersByTid", userTid);
	if (roster.length >= g.get("maxRosterSize")) {
		return "Your roster is full.";
	}
	await player.sign(
		p,
		userTid,
		{ amount: g.get("minContract"), exp: g.get("season") },
		g.get("phase"),
	);
	await idb.cache.players.put(p);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

// The pro hand-off: export a draft class, or link a pro league.
const collegeExportDraftClassApi = async (season: number) =>
	collegeExportDraftClass(season);

const collegeSetLinkedLeague = async (lid: number | undefined) => {
	await league.setGameAttributes({ collegeLinkedLid: lid });
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const collegeSendToLinkedLeagueApi = async (season: number) => {
	const error = await collegeSendToLinkedLeague(season);
	return error;
};

// The retention period: NIL raises and playing time promises.
const collegeRetentionActionApi = async (action: RetentionAction) => {
	const result = await collegeRetentionAction(action);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return result;
};

const collegeSetAutoRecruitApi = async ({ auto }: { auto: boolean }) => {
	await collegeSetAutoRecruit(auto);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

// Spin Streak: one question per spin, so the reels always land on something
// the league actually has an answer for.
const triviaSpinQuestion = async (input: {
	difficulty: SpinDifficulty;
	streak: number;
	recentPids: number[];
	lastCategory?: string;
}) => {
	return generateSpinQuestion(input);
};

const triviaFaces = async ({ pids }: { pids: number[] }) => {
	return getTriviaFaces(pids);
};

// The player card the trivia games open in place, so looking someone up never
// costs you the board you're in the middle of.
const triviaPlayerProfile = async ({ pid }: { pid: number }) => {
	return getTriviaPlayerProfile(pid);
};

// Share this device's trivia results with the room, and read back everyone
// else's. Both no-op outside a shared league rather than throwing - the games
// work perfectly well solo, and a failed publish must never cost you the game
// you just finished.
const triviaPublishScores = async ({ entries }: { entries: any[] }) => {
	try {
		return await publishTriviaScores(entries);
	} catch (error) {
		console.error("Publishing trivia scores failed", error);
		return false;
	}
};

const triviaRemoteScores = async ({ game }: { game: string }) => {
	return getRemoteTriviaScores(game);
};

// Catch-up settlement, called when the Sportsbook page loads. A REAL captured
// `main` call (unlike the old in-view settle it replaced), so a payout
// actually gets published to the room instead of silently applying only to
// this device's local cache. No-op (and no error) on a device that isn't
// allowed to write shared state right now (a synced follower) - the sim
// authority's device settles instead.
const sportsbookSettle = async () => {
	return sportsbookSettleCore();
};

// The lines on the games being played live, as they stand on this device's
// screen (`seen`: as far as it has shown them): every one's main lines, or
// all there is to bet on in one.
const sportsbookLive = ({
	college,
	seen,
}: {
	college: boolean;
	seen?: LiveSeen;
}) => {
	noteLiveSeen(seen);
	return liveLines(college);
};
const sportsbookLiveGame = ({
	gid,
	seen,
}: {
	gid: number;
	seen?: LiveSeen;
}) => {
	noteLiveSeen(seen);
	return liveBoard(gid);
};

const getPlayerTeamStats = async ({
	level,
	pid,
}: {
	// (His college career's tables: a row per school.)
	level?: StatsLevel;
	pid: number;
}) => {
	const pRaw = await idb.merged.players.get(pid);
	if (!pRaw) {
		return;
	}

	const tids = Array.from(
		new Set(
			statsRowsAt(pRaw.stats ?? [], level)
				.filter((row: any) => (row.gp ?? 0) > 0)
				.map((row: any) => row.tid)
				.filter((tid: any) => typeof tid === "number" && tid >= 0),
		),
	) as number[];

	if (tids.length <= 1) {
		return [];
	}

	const result: {
		tid: number;
		careerStats: any;
		careerStatsPlayoffs: any;
		careerStatsCombined: any;
	}[] = [];
	for (const tid of tids) {
		const p = await getPlayer(pRaw, undefined, tid, undefined, level);
		if (p) {
			result.push({
				tid,
				careerStats: p.careerStats,
				careerStatsPlayoffs: p.careerStatsPlayoffs,
				careerStatsCombined: p.careerStatsCombined,
			});
		}
	}
	return result;
};

const getPlayerWatch = async (pid: number) => {
	if (Number.isNaN(pid)) {
		return 0;
	}

	let p;
	const exhibition = isExhibitionPid(pid);
	if (exhibition) {
		p = exhibitionPlayer(pid);
		if (!p) {
			return 0;
		}
	} else {
		p = getEightyTwoZeroDraftPlayer(pid);
		if (!p) {
			p = await idb.cache.players.get(pid);
		}
	}

	if (p) {
		return p.watch ?? 0;
	}
	const p2 = await idb.merged.players.get(pid);
	if (p2) {
		return p2.watch ?? 0;
	}

	return 0;
};

const getProjectedAttendance = async ({
	ticketPrice,
	tid,
}: {
	ticketPrice: number;
	tid: number;
}) => {
	if (Number.isNaN(ticketPrice)) {
		return 0;
	}

	if (isSchoolTid(tid)) {
		return schoolProjectedAttendance(sidOfTid(tid), ticketPrice);
	}

	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsByTidSeason",
		[
			[tid, g.get("season") - 2],
			[tid, g.get("season")],
		],
	);
	const teamSeason = teamSeasons.at(-1);
	if (!teamSeason) {
		return 0;
	}

	const baseAttendance = getBaseAttendance({
		hype: teamSeason.hype,
		pop: teamSeason.pop,
		playoffs: false,
	});
	const adjustedTicketPrice = getAdjustedTicketPrice(ticketPrice, false);
	const attendance = await getActualAttendance({
		baseAttendance,
		randomize: false,
		stadiumCapacity: teamSeason.stadiumCapacity,
		teamSeasons,
		tid: teamSeason.tid,
		adjustedTicketPrice,
	});

	return attendance;
};

const getRandomCollege = async () => {
	// Don't use real country, since most have no colleges by default
	const { college } = await player.name("None");
	return college;
};

const getRandomCountry = async () => {
	const playerBioInfo = local.playerBioInfo ?? (await loadNames());

	// Equal odds of every country, otherwise it's too commonly USA - no fun!
	return withState(choice(playerBioInfo.frequencies)[0]);
};

const getRandomInjury = () => {
	return player.injury(DEFAULT_LEVEL);
};

const getRandomJerseyNumber = async ({
	pid,
	pos,
	tid,
}: {
	pid: number | undefined;
	pos: string;
	tid: number;
}) => {
	const jerseyNumber = await player.genJerseyNumber({
		pid,
		tid,
		ratings: [
			{
				pos,
			},
		],
		stats: [],
	});

	return jerseyNumber;
};

const getRandomName = async (country: string) => {
	const { firstName, lastName } = await player.name(
		helpers.getCountry(country),
	);
	return { firstName, lastName };
};

const getRandomRatings = async ({
	age,
	pos,
}: {
	age: number;
	pos: string | undefined;
}) => {
	// 100 tries to find a matching position
	let p;
	for (let i = 0; i < 100; i++) {
		p = player.generate(
			PLAYER.UNDRAFTED,
			19,
			g.get("season"),
			false,
			g.get("numActiveTeams") / 2,
		);
		if (p.ratings[0].pos === pos || pos === undefined) {
			break;
		}
	}
	assertDefined(p);

	await player.develop(p, age - 19);

	const ratings: Record<string, unknown> = {};
	for (const key of RATINGS) {
		ratings[key] = (p.ratings[0] as any)[key];
	}
	if (pos === undefined) {
		ratings.pos = p.ratings[0].pos;
	}
	return {
		hgt: p.hgt,
		ratings,
	};
};

const getOffers = async (
	userPids: number[],
	userDpids: number[],
	lookingFor: LookingFor,
	tids: number[],
	valueChangeCalculator: TradeValuer,
	step: (i: number) => void,
) => {
	const offers = [];

	// The smart CPU on vanilla's rules: CPU teams only - not a league-mate's
	// team, priced as if CPU.
	const skip = smartVanillaOn() ? g.get("userTids") : [g.get("userTid")];

	for (const [i, tid] of tids.entries()) {
		step(i);
		const teams: TradeTeams = [
			{
				tid: g.get("userTid"),
				pids: userPids,
				pidsExcluded: [],
				dpids: userDpids,
				dpidsExcluded: [],
			},
			{
				tid,
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
		];

		if (!skip.includes(tid)) {
			const teams2 = await trade.makeItWork(teams, {
				holdUserConstant: true,
				maxAssetsToAdd: 4 + userPids.length + userDpids.length,
				lookingFor,
				valueChangeCalculator,
			});

			// The smart CPU on vanilla's rules: not an offer it would then turn
			// down (smartCpu/humanTrades.ts).
			if (
				teams2 &&
				smartVanillaOn() &&
				!(
					await smartGuardOffer(
						tid,
						g.get("userTid"),
						{ pids: teams2[1].pids, dpids: teams2[1].dpids },
						{ pids: teams2[0].pids, dpids: teams2[0].dpids },
					)
				).ok
			) {
				continue;
			}
			if (teams2) {
				offers.push(teams2);
			}
		}
	}

	return offers;
};

// A number typed in, if one was.
const typedNumber = (text: string | undefined): number | undefined => {
	const x = Number.parseFloat(text ?? "");
	return Number.isFinite(x) ? x : undefined;
};

// The player asked for, as typed: a PER, a season, a salary in millions.
const playerWantedOf = (
	lookingForState: LookingForState,
): PlayerWanted | undefined => {
	const typed = lookingForState.player;
	const per = typedNumber(typed?.per);
	const through = typedNumber(typed?.through);
	const most = typedNumber(typed?.salaryMost);
	if (per === undefined && through === undefined && most === undefined) {
		return undefined;
	}
	return {
		...(per !== undefined ? { per } : {}),
		...(through !== undefined ? { through: Math.round(through) } : {}),
		...(most !== undefined ? { salaryMost: most * 1000 } : {}),
	};
};

const toConciseLookingFor = (lookingForState: LookingForState) => {
	const player = playerWantedOf(lookingForState);
	const output = {
		positions: new Set<string>(),
		skills: new Set<string>(),
		draftPicks: lookingForState.assets.draftPicks!,
		prospects: lookingForState.assets.prospects!,
		bestCurrentPlayers: lookingForState.assets.bestCurrentPlayers!,
		...(player ? { player } : {}),
	};

	for (const category of ["positions", "skills"] as const) {
		for (const [key, value] of Object.entries(lookingForState[category])) {
			if (value) {
				output[category].add(key);
			}
		}
	}

	return output;
};

// The trades part of a team's mood, now and after trading away pids (the
// trade screens' "Traded away" line and its breakdown).
const getTradeMood = async ({
	breakdown,
	pids,
	tid,
	toTids,
}: {
	breakdown?: boolean;
	pids: number[];
	tid: number;
	// Who each of them would go to
	toTids?: number[];
}) => {
	return await getTradeMoodCore({ breakdown, pidsAway: pids, tid, toTids });
};

// The trading block as it is on the page, every time it changes: what going
// away from it and back finds.
const saveTradingBlock = async ({
	offers,
	...block
}: Omit<SavedTradingBlock, "multiTeamOffers" | "offers" | "rid" | "tid"> & {
	offers: { teams: TradeTeams }[];
}) => {
	const all = offers.map(({ teams }) => teams);
	const multiTeamOffers = all
		.filter((teams) => isMultiTeam(teams))
		.map((teams) => hashSavedTrade(teams));
	await idb.cache.savedTradingBlock.put({
		...block,
		offers: all
			.filter((teams) => !isMultiTeam(teams))
			.map(([user, other]) => ({
				dpids: other.dpids,
				dpidsUser: user.dpids,
				pids: other.pids,
				pidsUser: user.pids,
				tid: other.tid,
			})),
		...(multiTeamOffers.length > 0 ? { multiTeamOffers } : undefined),
		rid: 0,
		tid: g.get("userTid"),
	});
};

// Of the offers teams make, those with what was asked for in them.
const withAskedFor = async (
	offers: TradeTeams[],
	lookingFor: LookingForState,
) => {
	let positionAndNotDraftPicks = false;
	let draftPicksAndNothingElse = lookingFor.assets.draftPicks;
	for (const [type, obj] of helpers.entries(lookingFor)) {
		for (const [key, value] of Object.entries(obj)) {
			if (value) {
				if (!lookingFor.assets.draftPicks && type === "positions") {
					positionAndNotDraftPicks = true;
				}

				if (
					draftPicksAndNothingElse &&
					(type !== "assets" || key !== "draftPicks")
				) {
					draftPicksAndNothingElse = false;
				}
			}
		}
	}

	// If we're looking for a position and not draft picks, only keep offers that include that position
	if (positionAndNotDraftPicks) {
		offers = offers.filter((offer) => {
			return offer[1].pids.length > 0;
		});
	}

	// If we're looking for draft picks and nothing else, only keep offers that include picks
	if (draftPicksAndNothingElse) {
		offers = offers.filter((offer) => {
			return offer[1].dpids.length > 0;
		});
	}

	// Looking for a player of some sort: only offers with one in them (at a
	// position asked for, if any was) - and nobody paid more than asked.
	const want = playerWantedOf(lookingFor);
	if (want) {
		const positions = Object.entries(lookingFor.positions)
			.filter(([, on]) => on)
			.map(([pos]) => pos);
		const kept = [];
		for (const offer of offers) {
			const theirs = (
				await Promise.all(
					offer[1].pids.map((pid) => idb.cache.players.get(pid)),
				)
			).filter((p) => p !== undefined);
			if (theirs.some((p) => paidTooMuch(p, want))) {
				continue;
			}
			if (
				wantsPlayer(want) &&
				!theirs.some(
					(p) =>
						isWanted(p, want) &&
						(positions.length === 0 ||
							positions.some((pos) => p.ratings.at(-1)!.pos.includes(pos))),
				)
			) {
				continue;
			}
			kept.push(offer);
		}
		offers = kept;
	}

	return offers;
};

// About how long the search for a third team takes, as so many teams answering.
const THIRD_TEAM_STEPS = 4;

const getTradingBlockOffers = async (
	{
		pids,
		dpids,
		lookingFor,
	}: {
		pids: number[];
		dpids: number[];
		lookingFor: LookingForState;
	},
	conditions: Conditions,
) => {
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const tids = orderBy(teams, ["region", "name", "tid"]).map((t) => t.tid);

	// The button fills as each team answers (util/searchProgress.ts).
	const progress = searchProgress(conditions);
	progress.step(0, 1);
	let offers: TradeTeams[];
	try {
		// The smart CPU on vanilla's rules: only what the team would take by its
		// own read too (smartCpu/humanTrades.ts).
		const valuer = smartVanillaOn()
			? await ownReadValuer(new ValueChangeCalculator(), progress.setup)
			: new ValueChangeCalculator();
		const concise = toConciseLookingFor(lookingFor);
		const step = (i: number) => {
			progress.step(i, tids.length + THIRD_TEAM_STEPS);
		};

		offers = await withAskedFor(
			await getOffers(pids, dpids, concise, tids, valuer, step),
			lookingFor,
		);
		step(tids.length);

		const cpuTids = tids.filter((tid) => !g.get("userTids").includes(tid));
		const withThirdTeam = await thirdTeamSearch({
			lookingFor: concise,
			tids: cpuTids,
			valuer,
		});
		offers.push(
			...(await withThirdTeam({
				buyers: cpuTids,
				offered: { pids, dpids },
				offers,
			})),
		);
	} finally {
		progress.end();
	}

	// (Changed while the offers were being made: it stays as changed.)
	const saved = await idb.cache.savedTradingBlock.get(0);
	const block =
		saved?.tid === g.get("userTid") ? saved : { dpids, lookingFor, pids };
	await saveTradingBlock({
		dpids: block.dpids,
		lookingFor: block.lookingFor,
		offers: offers.map((teams) => ({ teams })),
		pids: block.pids,
	});

	// (As the page gets them when it loads them.)
	return (await addMissingAssets(await augmentOffers(offers))).map((offer) => ({
		...offer,
		willing: true,
	}));
};

const ping = () => {
	return;
};

const handleUploadedDraftClass = async ({
	uploadedFile,
	draftYear,
}: {
	uploadedFile: any;
	draftYear: number;
}) => {
	// Find season from uploaded file, for age adjusting
	let uploadedSeason: number | undefined;

	if (uploadedFile.gameAttributes) {
		if (Array.isArray(uploadedFile.gameAttributes)) {
			uploadedFile.gameAttributes = gameAttributesArrayToObject(
				uploadedFile.gameAttributes,
			);
		}

		if (uploadedFile.gameAttributes.season !== undefined) {
			uploadedSeason = uploadedFile.gameAttributes.season;
		}
	}

	if (Object.hasOwn(uploadedFile, "startingSeason")) {
		uploadedSeason = uploadedFile.startingSeason;
	}

	// Get all players from uploaded files
	let players: any[] = uploadedFile.players;

	// Filter out any that are not draft prospects
	players = players.filter((p) => p.tid === PLAYER.UNDRAFTED);

	// Handle draft format change in version 33, where PLAYER.UNDRAFTED has multiple draft classes
	if (uploadedFile.version !== undefined && uploadedFile.version >= 33) {
		let filtered = players.filter(
			(p) =>
				p.draft === undefined ||
				p.draft.year === undefined ||
				p.draft.year === "" ||
				p.draft.year === uploadedSeason,
		);

		if (filtered.length === 0) {
			// Try the next season, in case draft already happened
			filtered = players.filter(
				(p) =>
					uploadedSeason !== undefined && p.draft.year === uploadedSeason + 1,
			);
		}

		players = filtered;
	}

	// Get scouting rank, which is used in a couple places below
	const scoutingLevel = await finances.getLevelLastThree("scouting", {
		tid: g.get("userTid"),
	});

	// Delete old players from draft class
	const oldPlayers = await idb.cache.players.indexGetAll(
		"playersByDraftYearRetiredYear",
		[[draftYear], [draftYear, Infinity]],
	);

	const toRemove = [];
	for (const p of oldPlayers) {
		if (p.tid === PLAYER.UNDRAFTED) {
			toRemove.push(p.pid);
		}
	}
	await player.remove(toRemove);

	// Add new players to database
	const addedPlayers = [];
	const newPidsByOldPid = new Map<number, number>();
	for (const p of players) {
		const oldPid = p.pid;

		// Adjust age and seasons
		p.ratings[0].season = draftYear;

		const noDraftProperty = !p.draft;
		if (noDraftProperty) {
			// For college basketball imports
			p.draft = {
				round: 0,
				pick: 0,
				tid: -1,
				originalTid: -1,
				year: draftYear,
				pot: 0,
				ovr: 0,
				skills: [],
			};
		}

		if (uploadedSeason !== undefined) {
			p.born.year = draftYear - (uploadedSeason - p.born.year);
		} else if (noDraftProperty) {
			// Hopefully never happens
			p.born.year = draftYear - 19;
		}

		delete p.numPlayersTradedAwayNormalized;
		p.numDaysFreeAgent = 0;
		p.gamesUntilTradable = 0;
		p.ptModifier = 1;

		// Would be nice to allow keeping it, but it's kind of messy to duplicate the logic here and in importPlayers and to add a UI
		delete p.stats;

		// Make sure player object is fully defined
		const p2 = await player.augmentPartialPlayer(
			p,
			scoutingLevel,
			uploadedFile.version,
		);
		p2.draft.year = draftYear;
		last(p2.ratings).season = draftYear;
		p2.tid = PLAYER.UNDRAFTED;

		if (Object.hasOwn(p2, "pid")) {
			// @ts-expect-error
			delete p2.pid;
		}

		await player.updateValues(p2);

		await idb.cache.players.add(p2);

		addedPlayers.push(p2);
		if (typeof oldPid === "number") {
			newPidsByOldPid.set(oldPid, p2.pid);
		}
	}

	// pids are different after importing, so relatives can only be kept if they were imported too
	for (const p of addedPlayers) {
		if (p.relatives.length === 0) {
			continue;
		}

		const relatives = [];
		for (const relative of p.relatives) {
			const pid = newPidsByOldPid.get(relative.pid);
			if (pid !== undefined) {
				relatives.push({
					...relative,
					pid,
				});
			}
		}

		if (relatives.length > 0) {
			p.relatives = relatives;
			await idb.cache.players.put(p);
		}
	}

	// "Top off" the draft class if not enough players imported
	await draft.genPlayers(draftYear, scoutingLevel);

	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const getLeagueDatabaseName = (lid: number) => databaseName(lid);

const noteCourtUp = (ms: number) => {
	local.courtUpUntil = Date.now() + ms;
};

const idbCacheFlush = async () => {
	await idb.cache.flush();
};

// Contracts from the league a player was exported from, shifted by seasonOffset, and only for seasons before the current season. Teams in the other league aren't the same as teams here, so they're unknown.
const getImportedContractHistory = (
	p: any,
	seasonOffset: number,
	currentSeason: number,
): Contract[] => {
	let contracts: Contract[];
	if (p.contracts) {
		contracts = p.contracts.map((contract: ContractInput) =>
			fillContractDefaults(helpers.deepCopy(contract)),
		);
		for (const contract of contracts) {
			contract.start += seasonOffset;
			if (contract.endedEarly) {
				contract.endedEarly.season += seasonOffset;
			}
			for (const payment of contract.payments) {
				payment.season += seasonOffset;
			}
		}
	} else if (p.salaries) {
		// Legacy format, from before p.contracts
		contracts = convertLegacyContracts({
			p: {
				draft: p.draft,
				retiredYear: Infinity,
				salaries: p.salaries.map((row: any) => ({
					...row,
					season: row.season + seasonOffset,
				})),
				tid: PLAYER.FREE_AGENT,
			},
			leagueState: {
				fractionCurrentSeasonPaid: 0,
				phase: PHASE.PRESEASON,
				season: currentSeason,
			},
			releasedPlayers: [],
			releaseEvents: [],
			signingEvents: [],
		}).contracts;
	} else {
		contracts = [];
	}

	const output: Contract[] = [];
	for (const contract of contracts) {
		const numPastSeasons = currentSeason - contract.start;
		if (numPastSeasons <= 0) {
			continue;
		}
		contract.amounts = contract.amounts.slice(0, numPastSeasons);
		contract.payments = contract.payments
			.filter((payment) => payment.season < currentSeason)
			.map((payment) => ({
				...payment,
				tid: PLAYER.DOES_NOT_EXIST,
			}));
		// Event is in a different league
		delete contract.eid;
		// Not owed by any team in this league
		delete contract.endedEarly?.tid;
		output.push(contract);
	}

	return output;
};

const importPlayers = async ({
	includeStats,
	leagueFileVersion,
	players,
	watch,
}: {
	// (Those of a file have been read from it by now, see worker/index.ts.)
	from?: PlayersFile;

	includeStats: boolean;
	leagueFileVersion: number | undefined;
	players: PickedPlayer[];

	// 0 means don't add to watch list
	watch: number;
}) => {
	const currentSeason = g.get("season");
	const currentPhase = g.get("phase");

	if (watch < 0 || watch > g.get("numWatchColors")) {
		throw new Error("Invalid watch list");
	}

	// Before any of them is added: with one of them wrong, none are
	for (const { draftYear, tid } of players) {
		const year = Number.parseInt(draftYear);
		if (
			tid === PLAYER.UNDRAFTED &&
			(Number.isNaN(year) ||
				year < currentSeason ||
				(currentPhase > PHASE.DRAFT && year === currentSeason))
		) {
			throw new Error("Invalid draft year");
		}
	}

	for (const picked of players) {
		if (!("p" in picked)) {
			throw new Error("Should never happen");
		}
		const {
			p,
			contractAmount,
			contractExp,
			draftYear,
			season,
			seasonOffset,
			tid,
		} = picked;

		const stats = (p.stats && includeStats ? p.stats : []) as any[];
		for (const row of stats) {
			// Not worth trying to match up tids - even with srID it's not the same league so those aren't actually the same teams
			row.tid = PLAYER.DOES_NOT_EXIST;
		}

		const newContract: FlatContractInfo = {
			amount: helpers.roundContract(
				helpers.localeParseFloat(contractAmount) * 1000,
			),
			exp: Number.parseInt(contractExp),
		};

		const p2 = {
			born: p.born,
			college: collegeLine(p),
			contractDemand: newContract,
			contracts: [] as Contract[],
			draft: {
				...p.draft,
				round: 0,
				pick: 0,
				tid: -1,
				originalTid: -1,
			},
			face: p.face,
			firstName: p.firstName,
			hgt: p.hgt,
			imgURL: p.imgURL,
			injuries: p.injuries ?? [],
			lastName: p.lastName,
			ratings: p.ratings,
			srID: p.srID,
			hand: p.hand ?? realHandOf(p.srID),
			stats,
			tid,
			transactions: [
				{
					season: currentSeason,
					phase: currentPhase,
					tid,
					type: "import",
				},
			],
			weight: p.weight,

			// Particularly important because stats are ignored, so jersey number is lost without this
			jerseyNumber: p.stats?.at(-1)?.jerseyNumber ?? p.jerseyNumber,
		};

		if (p.customMoodItems) {
			(p2 as any).customMoodItems = p.customMoodItems;
		}
		if (p.noteBool) {
			(p2 as any).note = p.note;
			(p2 as any).noteBool = p.noteBool;
		}
		if (p.real) {
			(p2 as any).real = p.real;
		}
		// (His gear in the 3D game, see common/playerGear.ts.)
		const gear = cleanPlayerGear(p.gear);
		if (gear) {
			(p2 as any).gear = gear;
		}
		if (watch > 0) {
			(p2 as any).watch = watch;
		}

		// Only add injury if the season wasn't changed by the user
		if (season === getImportSeason(p) + seasonOffset) {
			(p2 as any).injury = p.injury;
		}

		const adjustAndFilter = (
			key: "injuries" | "ratings" | "stats",
			seasonOffset: number,
			draftProspect: boolean,
		) => {
			for (const row of p2[key]) {
				row.season += seasonOffset;
			}

			let offset = 0;
			if (!draftProspect) {
				if (key === "injuries" && currentPhase < PHASE.REGULAR_SEASON) {
					// No injuries from current season, if current season has not started yet
					offset = -1;
				} else if (key === "stats" && currentPhase <= PHASE.PLAYOFFS) {
					// Don't include current season stats if the season has not started yet. Might be good to separate playoff stats and non-playoff stats and use different phase cutoffs, but whatever.
					offset = -1;
				}
			}

			p2[key] = p2[key].filter(
				(row: any) => row.season <= currentSeason + offset,
			);
		};

		if (tid === PLAYER.UNDRAFTED) {
			const draftYearInt = Number.parseInt(draftYear);

			const ratingsSeason = season - seasonOffset;
			const ageAtDraft = ratingsSeason - p2.born.year;

			p2.draft.year = draftYearInt;
			p2.born.year = draftYearInt - ageAtDraft;

			const ratings = p2.ratings.find(
				(row: any) => row.season === ratingsSeason,
			);
			if (!ratings) {
				throw new Error(
					`Ratings not found for player ${p.pid} in season ${ratingsSeason}`,
				);
			}

			p2.injuries = [];
			p2.ratings = [ratings];
			adjustAndFilter("stats", currentSeason - ratingsSeason, true);
			ratings.season = p2.draft.year;
		} else {
			// How many seasons to adjust player to bring him aligned with current season, as an active player at the selected age
			const seasonOffset2 = currentSeason - (season - seasonOffset);

			p2.born.year += seasonOffset2;
			p2.draft.year += seasonOffset2;

			adjustAndFilter("injuries", seasonOffset2, false);
			adjustAndFilter("ratings", seasonOffset2, false);
			adjustAndFilter("stats", seasonOffset2, false);

			p2.contracts = getImportedContractHistory(
				p,
				seasonOffset2,
				currentSeason,
			);
		}

		// Players on a team sign the contract entered when importing
		if (tid >= 0) {
			addContract(
				p2,
				createContract({
					contract: newContract,
					type: "unknown",
				}),
			);
		}

		const p3 = await player.augmentPartialPlayer(
			p2,
			DEFAULT_LEVEL,
			leagueFileVersion,
		);
		if (p3.jerseyNumber !== undefined && g.get("phase") <= PHASE.PLAYOFFS) {
			// Make sure there is no conflict with the team we're importing to
			player.setJerseyNumber(p3, await player.genJerseyNumber(p3));
		}
		await player.updateValues(p3);

		await idb.cache.players.put(p3);
	}

	await toUI("realtimeUpdate", [
		watch > 0 ? ["playerMovement", "watchList"] : ["playerMovement"],
	]);
};

const importPlayersGetReal = async (param: unknown, conditions: Conditions) => {
	const basketball = await loadData();
	const groupedRatings = Map.groupBy(basketball.ratings, (row) => row.slug);

	const formatPlayer = await formatPlayerFactory(
		basketball,
		{
			type: "real",
			season: REAL_PLAYERS_INFO!.MAX_SEASON,
			phase: g.get("phase"),
			randomDebuts: false,
			randomDebutsKeepCurrent: false,
			realDraftRatings: g.get("realDraftRatings") ?? DEFAULT_REAL_DRAFT_RATINGS,
			realStats: "all", // Maybe should default to "none" on mobile, but then I'd need a UI to change it, and most people probably want "all"  if they are using this feature
			includePlayers: true,
		},
		REAL_PLAYERS_INFO!.MAX_SEASON,
		[],
		-1,
	);

	// Default contract when importing, can be changed in the UI
	const contract = {
		exp: g.get("season") + 2,
		amount: helpers.roundContract(
			Math.sqrt(g.get("minContract") * g.get("maxContract")),
		),
	};

	const { realPlayerPhotos } = await getRealTeamPlayerData(
		{ fileHasPlayers: true, fileHasTeams: false },
		conditions,
	);

	const players = [];
	for (const ratings of groupedRatings.values()) {
		const p = formatPlayer(ratings);
		applyRealPlayerPhotos(realPlayerPhotos, p);
		// Real players have contract history, which is kept. The contract demand is the default contract in the UI.
		const contractDemand = { ...contract };
		p.contractDemand = contractDemand;

		const p2 = await player.augmentPartialPlayer(
			p,
			DEFAULT_LEVEL,
			LEAGUE_DATABASE_VERSION,
		);

		// contractDemand is already on p2, but TypeScript doesn't know unless we are explicit
		players.push({ ...p2, contractDemand });
	}

	return players;
};

// What the Team Finances salary table is counting for one team. Cosmetic only -
// it moves the totals on that page and touches nothing the sim reads - but it's
// a game attribute rather than device state so the plan follows the manager
// between devices, which is the whole point of writing it down.
const setTeamFinancesPlan = async ({
	tid,
	droppedPids,
	keptPids,
	keptDpids,
}: {
	tid: number;
	droppedPids: number[];
	keptPids: number[];
	keptDpids: number[];
}) => {
	const previous = g.get("teamFinancesPlan");
	const empty =
		droppedPids.length === 0 && keptPids.length === 0 && keptDpids.length === 0;

	const teamFinancesPlan = { ...previous };
	if (empty) {
		// Back to the default view of the table, so stop storing anything for this
		// team rather than keeping three empty arrays around forever.
		delete teamFinancesPlan[tid];
	} else {
		teamFinancesPlan[tid] = { droppedPids, keptPids, keptDpids };
	}

	await league.setGameAttributes({ teamFinancesPlan });

	// The cache only auto-flushes every few seconds, and this is a preference
	// someone ticks and then immediately navigates away from - exactly the write
	// that would be lost. It's one small record, so pay for it now.
	await idb.cache.flush();
};

const incrementTradeProposalsSeed = async () => {
	await league.setGameAttributes({
		tradeProposalsSeed: g.get("tradeProposalsSeed") + 1,
	});

	await toUI("realtimeUpdate", [["g.tradeProposalsSeed"]]);
};

let initRan = false;
const init = async (inputEnv: Env, conditions: Conditions) => {
	Object.assign(env, inputEnv);

	// Kind of hacky, only run this for the first host tab
	const firstTab = !initRan;
	if (firstTab) {
		initRan = true;
		checkNaNs();

		// Account and changes checks can be async. If the tab closes before they finish, there's nobody left to show anything to.
		(async () => {
			// Account check needs to complete before initAds, though
			await checkAccount(conditions);
			await toUI("initAds", ["accountChecked"], conditions);

			// What's changed in this game (no request: ahead of BBGM's, which
			// might fail).
			await checkCloudChanges(conditions);

			// This might make another HTTP request, and is less urgent than ads
			await checkChanges(conditions);
		})().catch(ignoreHostClosedError);
	} else {
		// No need to run checkAccount and make another HTTP request
		await toUI("updateLocal", [
			{
				gold: local.goldUntil < Infinity && isGoldActive(local.goldUntil),
				email: local.email,
				username: local.username,
			},
		]);

		toUIWithoutWaiting("initAds", ["accountChecked"], conditions);
	}

	// Send options and current state to all new tabs
	const options = (await getMetaAttribute("options")) ?? {};
	const keyboardShortcuts = await getMetaAttribute("keyboardShortcuts");
	await toUI(
		"updateLocal",
		[
			{
				fullNames: options.fullNames,
				gameSimInProgress: sim.isActive(),
				keyboardShortcuts,
				units: options.units,
				workerBusy: lock.isWorkerBusy(),
				tradingCards: options.tradingCards !== false,
			},
		],
		conditions,
	);

	// The real high school list college recruits' high schools came from (gone
	// 2026-12-08), off the devices that kept it. (After the reads above: the page
	// waits on them, and they would wait on this.)
	if (firstTab) {
		idb.meta
			.delete("attributes", "highSchoolList" as never)
			.catch((error: unknown) => console.error(error));
		removeUnfinishedLeagues().catch((error: unknown) => console.error(error));
	}
};

const initGold = async () => {
	await toUI("initGold", []);
};

const loadRetiredPlayers = async () => {
	const playerNames = await idb.merged.players.getAll(undefined, {
		map: formatPlayerRelativesList,
	});

	return finalizePlayersRelativesList(playerNames);
};

const ovr = ({
	ratings,
	pos,
}: {
	ratings: MinimalPlayerRatings;
	pos: string;
}) => {
	return player.ovr(ratings, pos);
};

// Why does this exist, just to send it back to the UI? So an action in one tab will trigger and update in all tabs! Never pass a URL here because it would apply to all tabs.
const realtimeUpdate = async (updateEvents: UpdateEvents) => {
	await toUI("realtimeUpdate", [updateEvents]);
};

// The UI confirms before calling this
const regenerateDraftClass = async (season: number) => {
	// Delete old players from draft class
	const oldPlayers = await idb.cache.players.indexGetAll(
		"playersByDraftYearRetiredYear",
		[[season], [season, Infinity]],
	);

	const toRemove = [];
	for (const p of oldPlayers) {
		if (p.tid === PLAYER.UNDRAFTED) {
			toRemove.push(p.pid);
		}
	}
	await player.remove(toRemove);

	// Generate new players
	await draft.genPlayers(season);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const regenerateSchedule = async (param: unknown, conditions: Conditions) => {
	const teams = await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: ["cid", "did", "abbrev"],
		season: g.get("season"),
		active: true,
	});

	const tids = season.newSchedule(teams, conditions);

	const schedule = season.addDaysToSchedule(
		tids.map(([homeTid, awayTid]) => ({
			homeTid,
			awayTid,
		})),
	);

	return formatScheduleForEditor(schedule, teams, []);
};

const releasePlayer = async ({ pids }: { pids: number[] }) => {
	if (pids.length === 0) {
		return;
	}

	const players = await idb.merged.players.getAll({ pids });
	if (players.length !== pids.length) {
		return "Player not found";
	}

	// Could happen if the UI hasn't updated yet after a player was released or traded
	const notOnTeam = players.filter((p) => p.tid !== g.get("userTid"));
	if (notOnTeam.length === 1) {
		const p = notOnTeam[0]!;
		return `${p.firstName} ${p.lastName} is no longer on your team.`;
	} else if (notOnTeam.length > 1) {
		return `${notOnTeam.length} players are no longer on your team.`;
	}

	const numPlayersOnRoster = (
		await idb.cache.players.indexGetAll("playersByTid", g.get("userTid"))
	).length;
	if (
		!canReleasePlayers({
			gameOver: g.get("gameOver"),
			minRosterSize: g.get("minRosterSize"),
			numPlayersOnRoster,
			numPlayersToRelease: players.length,
			otherTeamsWantToHire: g.get("otherTeamsWantToHire"),
			phase: g.get("phase"),
		})
	) {
		return "You're not allowed to release players now.";
	}

	const undoFunctions: (() => Promise<boolean>)[] = [];
	for (const p of players) {
		const justDrafted = helpers.justDrafted(
			{ draft: p.draft, contract: getContractSummaryOrThrow(p) },
			g.get("phase"),
			g.get("season"),
		);

		const undo = await player.release(p, justDrafted);
		if (undo) {
			undoFunctions.push(undo);
		}
	}

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();

	// Purposely after realtimeUpdate, so the UI update happens without waiting for this to complete
	await freeAgents.normalizeContractDemands({
		type: "dummyExpiringContracts",
		pids,
	});

	if (undoFunctions.length === 0) {
		return;
	}

	return local.undoLog.add(async () => {
		// One at a time: each revert re-sorts the roster he goes back to
		let success = true;
		for (const undo of undoFunctions) {
			if (!(await undo())) {
				success = false;
			}
		}

		await toUI("realtimeUpdate", [["playerMovement"]]);
		await recomputeLocalUITeamOvrs();

		return success;
	}, ["advanceDay", "leagueChange", "newPhase", "transaction"]);
};

const expandVote = (
	params: { override: boolean; userVote: boolean },
	conditions: Conditions,
) => {
	return team.expandVote(params, conditions);
};

const relocateVote = (params: {
	override: boolean;
	realign: boolean;
	rebrandTeam: boolean;
	userVote: boolean;
}) => {
	return team.relocateVote(params);
};

const removeLastTeam = async () => {
	const tid = g.get("numTeams") - 1;
	const players = await idb.cache.players.indexGetAll("playersByTid", tid);

	const numPlayersTradedAwayNormalized =
		await getNumPlayersTradedAwayNormalizedAll();
	for (const p of players) {
		player.addToFreeAgents(p, numPlayersTradedAwayNormalized, undefined);
	}
	await idb.cache.players.putAll(players);

	// Delete draft picks, and return traded ones to original owner
	await draft.genPicks();

	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsByTidSeason",
		[[tid], [tid, "Z"]],
	);

	for (const teamSeason of teamSeasons) {
		await idb.cache.teamSeasons.delete(teamSeason.rid);
	}

	const teamStats = [
		...(await idb.cache.teamStats.indexGetAll("teamStatsByPlayoffsTid", [
			[false, tid],
			[false, tid],
		])),
		...(await idb.cache.teamStats.indexGetAll("teamStatsByPlayoffsTid", [
			[true, tid],
			[true, tid],
		])),
	];

	for (const teamStat of teamStats) {
		await idb.cache.teamStats.delete(teamStat.rid);
	}

	await idb.cache.teams.delete(tid);
	const updatedGameAttributes: any = {
		numActiveTeams: g.get("numActiveTeams") - 1,
		numTeams: g.get("numTeams") - 1,
		teamInfoCache: g.get("teamInfoCache").slice(0, -1),
		userTids: g.get("userTids").filter((userTid) => userTid !== tid),
	};

	if (g.get("userTid") === tid && tid > 0) {
		updatedGameAttributes.userTid = tid - 1;

		if (!updatedGameAttributes.userTids.includes(tid - 1)) {
			updatedGameAttributes.userTids.push(tid - 1);
		}
	}

	await league.setGameAttributes(updatedGameAttributes);

	// Manually removing a new team can mess with scheduled events, because they are indexed on tid. Let's try to adjust them.
	// Delete future scheduledEvents for the deleted team, and decrement future tids for new teams
	const scheduledEvents = await idb.merged.scheduledEvents.getAll();
	for (const scheduledEvent of scheduledEvents) {
		if (scheduledEvent.season < g.get("season")) {
			await idb.cache.scheduledEvents.delete(scheduledEvent.id);
		} else if (scheduledEvent.type === "expansionDraft") {
			let updated;
			let hasTid;
			for (const t2 of scheduledEvent.info.teams) {
				if (typeof t2.tid === "number" && tid < t2.tid) {
					t2.tid -= 1;
					updated = true;
				} else if (typeof t2.tid === "number" && tid === t2.tid) {
					hasTid = true;
				}
			}

			if (hasTid) {
				scheduledEvent.info.teams = scheduledEvent.info.teams.filter(
					(t2) => t2.tid !== tid,
				);
				updated = true;
			}

			if (updated) {
				await idb.cache.scheduledEvents.put(scheduledEvent);
			}
		} else if (
			scheduledEvent.type === "contraction" ||
			scheduledEvent.type === "teamInfo"
		) {
			if (tid === scheduledEvent.info.tid) {
				await idb.cache.scheduledEvents.delete(scheduledEvent.id);
			} else if (tid < scheduledEvent.info.tid) {
				scheduledEvent.info.tid -= 1;
				await idb.cache.scheduledEvents.put(scheduledEvent);
			}
		} else if (scheduledEvent.type === "confsDivs") {
			let updated;
			let hasTid;
			for (const t2 of scheduledEvent.info.teams) {
				if (tid < t2.tid) {
					t2.tid -= 1;
					updated = true;
				} else if (tid === t2.tid) {
					hasTid = true;
				}
			}

			if (hasTid) {
				scheduledEvent.info.teams = scheduledEvent.info.teams.filter(
					(t2) => t2.tid !== tid,
				);
				updated = true;
			}

			if (updated) {
				await idb.cache.scheduledEvents.put(scheduledEvent);
			}
		}
	}

	await idb.cache.flush();
};

const cloneLeague = async ({
	lid,
	boxScores,
}: {
	lid: number;
	boxScores: boolean;
}) => {
	const name = await league.clone(lid, { boxScores });
	await toUI("realtimeUpdate", [["leagues"]]);
	return name;
};

const removeLeague = async (lid: number) => {
	await league.remove(lid);
	await toUI("realtimeUpdate", [["leagues"]]);
};

const removePlayers = async (pids: number[]) => {
	await player.remove(pids);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const reorderDepthDrag = async ({
	pos,
	sortedPids,
}: {
	pos: string;
	sortedPids: number[];
}) => {
	const t = await idb.cache.teams.get(g.get("userTid"));
	if (!t) {
		throw new Error("Invalid tid");
	}
	const depth = t.depth;

	if (depth === undefined) {
		throw new Error("Missing depth");
	}

	if (Object.hasOwn(depth, pos)) {
		t.keepRosterSorted = false;

		// https://github.com/microsoft/TypeScript/issues/21732
		// @ts-expect-error
		depth[pos] = sortedPids;
		await idb.cache.teams.put(t);
		await toUI("realtimeUpdate", [["playerMovement"]]);
	}
};

const reorderDraftDrag = async (sortedDpids: number[]) => {
	const draftPicks = await draft.getOrder();
	for (const dp of draftPicks) {
		const sortedIndex = sortedDpids.indexOf(dp.dpid);
		const dpToTakeOrderFrom = draftPicks[sortedIndex];
		if (!dpToTakeOrderFrom) {
			throw new Error("Invalid dpid");
		}

		// Only need to update database if something changed
		if (dpToTakeOrderFrom.dpid !== dp.dpid) {
			await idb.cache.draftPicks.put({
				...dp,
				round: dpToTakeOrderFrom.round,
				pick: dpToTakeOrderFrom.pick,
				skipped: dpToTakeOrderFrom.skipped,
			});
		}
	}

	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const reorderRosterDrag = async (sortedPids: number[]) => {
	// (The team whose roster it is: the user's, or the school he coaches.)
	const tid =
		(await idb.cache.players.get(sortedPids[0]!))?.tid ?? g.get("userTid");
	for (const [rosterOrder, pid] of sortedPids.entries()) {
		const p = await idb.cache.players.get(pid);
		if (!p) {
			throw new Error("Invalid pid");
		}

		if (p.rosterOrder !== rosterOrder) {
			p.rosterOrder = rosterOrder;
			await idb.cache.players.put(p);
		}
	}

	const t = await idb.cache.teams.get(tid);
	if (t) {
		t.keepRosterSorted = false;
		await idb.cache.teams.put(t);
	}
	lineupChanged(tid);

	await toUI("realtimeUpdate", [["gameAttributes", "playerMovement"]]);
	await recomputeLocalUITeamOvrs();
};

const revertTrade = async (eid: number) => {
	return trade.revertTrade(eid);
};

// God Mode: take back a signing, release or draft pick from the transaction log.
const revertTransactionApi = async (eid: number) => {
	return revertTransaction(eid);
};

const resetPlayingTime = async (tids: number[] | undefined) => {
	const tids2 = tids ?? [g.get("userTid")];

	// (Team by team: a school's players aren't in the pro range.)
	const players = [];
	for (const tid of tids2) {
		players.push(
			...(await idb.cache.players.indexGetAll("playersByTid", tid)).filter(
				(p) => p.ptModifier !== 1,
			),
		);
	}

	for (const p of players) {
		p.ptModifier = 1;
	}
	await idb.cache.players.putAll(players);
	for (const tid of tids2) {
		lineupChanged(tid);
	}

	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const retiredJerseyNumberDelete = async ({
	tid,
	i,
}: {
	tid: number;
	i: number;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	if (t.retiredJerseyNumbers) {
		t.retiredJerseyNumbers = t.retiredJerseyNumbers.filter((row, j) => i !== j);
		await idb.cache.teams.put(t);
		await toUI("realtimeUpdate", [["retiredJerseys", "playerMovement"]]);
	}
};

const retiredJerseyNumberUpsert = async ({
	tid,
	i,
	info,
}: {
	tid: number;
	i?: number;
	info: {
		number: string;
		seasonRetired: number;
		seasonTeamInfo: number;
		pid: number | undefined;
		text: string;
	};
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	if (Number.isNaN(info.seasonRetired)) {
		throw new Error("Invalid value for seasonRetired");
	}
	if (Number.isNaN(info.seasonTeamInfo)) {
		throw new Error("Invalid value for seasonTeamInfo");
	}
	if (Number.isNaN(info.pid)) {
		throw new Error("Invalid value for player ID number");
	}

	let playerText = "";
	let score: number | undefined;
	if (info.pid !== undefined) {
		const p = await idb.merged.players.get(info.pid);
		if (p) {
			playerText = `<a href="${helpers.leagueUrl(["player", p.pid])}">${
				p.firstName
			} ${p.lastName}</a>'s `;

			score = getScore(p, tid);

			// (One already retired for him can still be edited.)
			const already =
				i !== undefined && t.retiredJerseyNumbers?.[i]?.pid === info.pid;
			if (!already && mustPreRetireJerseyNumber(p, tid)) {
				throw new Error(
					`${p.firstName} ${p.lastName} is still active, so this number can only be pre-retired`,
				);
			}
		}
	}

	// Insert or update?
	let saveEvent = false;
	if (i === undefined) {
		saveEvent = true;

		if (!t.retiredJerseyNumbers) {
			t.retiredJerseyNumbers = [];
		}

		t.retiredJerseyNumbers.push({
			...info,
			score,
		});
	} else {
		if (!t.retiredJerseyNumbers) {
			throw new Error("Cannot edit when retiredJerseyNumbers is undefined");
		}

		if (i >= t.retiredJerseyNumbers.length) {
			throw new Error("Invalid index");
		}

		const prevNumber = t.retiredJerseyNumbers[i]?.number;
		if (prevNumber !== info.number) {
			saveEvent = true;
		}

		t.retiredJerseyNumbers[i] = {
			...info,
			score,
		};
	}

	// Retired now: no longer only promised.
	if (info.pid !== undefined) {
		setPreRetiredJerseyNumber(t, info.pid, undefined);
	}

	if (saveEvent) {
		logEvent({
			type: "retiredJersey",
			text: `The ${t.region} ${t.name} retired ${playerText}#${info.number}.`,
			showNotification: false,
			pids: info.pid ? [info.pid] : [],
			tids: [t.tid],
			score: 20,
		});
	}

	await idb.cache.teams.put(t);

	// Handle players who have the retired jersey number
	if (actualPhase() <= PHASE.PLAYOFFS) {
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		for (const p of players) {
			if (p.stats.length === 0) {
				continue;
			}

			const jerseyNumber = helpers.getJerseyNumber(p);
			if (jerseyNumber === info.number) {
				player.setJerseyNumber(p, await player.genJerseyNumber(p));
				await idb.cache.players.put(p);
			}
		}
	}

	await toUI("realtimeUpdate", [["retiredJerseys", "playerMovement"]]);
};

// Team History's Pre-retire toggle (core/player/preRetiredJerseyNumbers.ts).
const preRetireJerseyNumber = async (args: {
	tid: number;
	pid: number;
	number: string | undefined;
}) => {
	await preRetireJerseyNumberCore(args);
	await toUI("realtimeUpdate", [["retiredJerseys", "playerMovement"]]);
};

type RunBeforeArgs = {
	viewId: string;
	params: unknown;
	ctxBBGM: unknown;
	updateEvents: ReadonlySet<UpdateEvent>;
	prevOutput: unknown;
	prevInputs: unknown;
};

type RunBeforeResult = {
	data: {
		[key: string]: any;
	};

	// Sent back as prevInputs next time, if this page is still loaded
	inputs?: unknown;

	// Next time, prevOutput only needs to contain these properties
	keepPrevOutputKeys?: string[];
};

// Shared by runBeforeLeague and runBeforeGlobal. runLoad wraps the view's load function.
const runBeforeView = async (
	{
		viewId,
		params,
		ctxBBGM,
		updateEvents,
		prevOutput,
		prevInputs,
	}: RunBeforeArgs,
	conditions: Conditions,
	runLoad: <T>(load: () => Promise<T>) => Promise<T>,
): Promise<RunBeforeResult> => {
	// https://github.com/microsoft/TypeScript/issues/21732
	// @ts-expect-error
	const view = views[viewId];

	// Return empty object rather than undefined
	const inputs = view?.processInputs?.(params, ctxBBGM) ?? {};

	if (typeof inputs.redirectUrl === "string") {
		// Short circuit from processInputs alone
		return {
			data: {
				redirectUrl: inputs.redirectUrl,
			},
		};
	}

	if (view) {
		// A game starting or stopping being held back as still live changes
		// everything a page builds from results (liveGameShown.ts), so every
		// page that redoes itself after a sim redoes itself then too.
		const viewUpdateEvents =
			updateEvents.has("liveGames") && !updateEvents.has("gameSim")
				? new Set<UpdateEvent>([...updateEvents, "gameSim"])
				: updateEvents;
		const data = await runLoad(() =>
			view.load({
				inputs,
				updateEvents: viewUpdateEvents,
				prevInputs,
				prevOutput,
				conditions,
			}),
		);
		return {
			data: data ?? {},
			inputs,
			keepPrevOutputKeys: view.keepPrevOutputKeys,
		};
	}

	return { data: {}, inputs };
};

// For views in a league (URLs starting with /l/)
const runBeforeLeague = async (
	args: RunBeforeArgs,
	conditions: Conditions,
): Promise<RunBeforeResult | undefined> => {
	// No league is fully loaded, like while another tab is switching leagues, creating a league, or deleting the current league. The UI will load the view again when the new league is ready (newLid).
	if (!local.leagueLoaded) {
		return;
	}

	await clockGamesWritten();

	// A phase change leaves league data inconsistent until it's done, so wait for it
	return await runBeforeView(args, conditions, lock.runView);
};

// For views outside of a league. These never read league data, so they don't need to wait for the league to load or for a phase change.
const runBeforeGlobal = async (
	args: RunBeforeArgs,
	conditions: Conditions,
): Promise<RunBeforeResult> => {
	return await runBeforeView(args, conditions, (load) => load());
};

const setForceWin = async ({
	gid,
	tidOrTie,
}: {
	gid: number;
	tidOrTie?: number | "tie";
}) => {
	const game = await idb.cache.schedule.get(gid);
	if (!game) {
		throw new Error("Game not found");
	}

	game.forceWin = tidOrTie;
	await idb.cache.schedule.put(game);
};

const setForceWinAll = async ({
	tid,
	type,
}: {
	tid: number;
	type: "none" | "win" | "lose" | "tie";
}) => {
	const games = (await idb.cache.schedule.getAll()).filter(
		(game) => game.homeTid === tid || game.awayTid === tid,
	);
	for (const game of games) {
		if (type === "win") {
			game.forceWin = tid;
		} else if (type === "lose") {
			game.forceWin = game.homeTid === tid ? game.awayTid : game.homeTid;
		} else if (type === "tie") {
			game.forceWin = "tie";
		} else {
			delete game.forceWin;
		}
	}
	await idb.cache.schedule.putAll(games);

	await toUI("realtimeUpdate", [["gameSim"]]);
};

const setGOATFormula = async ({
	formula,
	type,
}: {
	formula: string;
	type: "season" | "career";
}) => {
	// Arbitrary player for testing
	const players = await idb.cache.players.getAll();
	const p = players[0];
	if (!p) {
		throw new Error("No players found");
	}

	// Confirm it actually works
	goatFormula.evaluate(
		p,
		formula,
		type === "season"
			? {
					type,
					season: g.get("season"),
				}
			: {
					type,
				},
	);

	if (type === "career") {
		await league.setGameAttributes({
			goatFormula: formula,
		});
		await toUI("realtimeUpdate", [["g.goatFormula"]]);
	} else {
		await league.setGameAttributes({
			goatSeasonFormula: formula,
		});
		await toUI("realtimeUpdate", [["g.goatSeasonFormula"]]);
	}
};

const setNote = async (info: NoteInfo & { editedNote: string }) => {
	// A whole-league-day recap has no per-day record, so it's stored on the day's
	// ANCHOR game - the lowest-gid game of that (season, day) - which the Daily
	// Schedule view reads back deterministically. Stored in its own dayNote field
	// so it never collides with that game's own note.
	if (info.type === "day") {
		const seasonGames = await idb.merged.games.getAll({ season: info.season });
		const dayGames = seasonGames.filter((game) => (game.day ?? 0) === info.day);
		if (dayGames.length === 0) {
			throw new Error("No games on this league day to attach a recap to");
		}
		const anchor = dayGames.reduce((a, b) => (a.gid <= b.gid ? a : b));
		if (info.editedNote === "") {
			delete anchor.dayNote;
			delete anchor.dayNoteBool;
		} else {
			anchor.dayNote = info.editedNote;
			anchor.dayNoteBool = 1;
		}
		await idb.cache.games.put(anchor);
		await toUI("realtimeUpdate", [noteUpdateEvents.day]);
		return;
	}

	// (A school's season and a college game are a pro team season and a pro
	// game, found the same way.)
	let cacheStore;
	let object;
	if (info.type === "draftPick") {
		cacheStore = idb.cache.draftPicks;
		object = await idb.cache.draftPicks.get(info.dpid);
	} else if (info.type === "game") {
		cacheStore = idb.cache.games;
		object = await idb.merged.games.get(info.gid);
	} else if (info.type === "player") {
		cacheStore = idb.cache.players;
		object = await idb.merged.players.get(info.pid);
	} else {
		cacheStore = idb.cache.teamSeasons;
		object = await idb.merged.teamSeasons.getByTidSeason(info.tid, info.season);
	}

	if (object) {
		if (info.editedNote === "") {
			delete object.note;
			delete object.noteBool;
		} else {
			object.note = info.editedNote;
			object.noteBool = 1;
		}
		await cacheStore.put(object as any);
	} else {
		throw new Error("Invalid object");
	}

	await toUI("realtimeUpdate", [noteUpdateEvents[info.type]]);
};

// File a whole season's team recaps in ONE call, for the same reason
// filePlayerSeasonRecaps exists: the UI used to loop setNote per team, and in a
// shared league every one of those worker calls waits on its own upload to the
// cloud. Thirty teams meant thirty versions in the change log and about twenty
// seconds of staring at a spinner. One call is one changeset and one version.
const fileTeamSeasonRecaps = async ({
	season,
	recaps,
}: {
	season: number;
	recaps: { tid: number; note: string }[];
}) => {
	let filed = 0;
	const missing: number[] = [];

	for (const { tid, note } of recaps) {
		const teamSeason = await idb.merged.teamSeasons.getByTidSeason(tid, season);
		if (!teamSeason) {
			missing.push(tid);
			continue;
		}

		if (note === "") {
			delete teamSeason.note;
			delete teamSeason.noteBool;
		} else {
			teamSeason.note = note;
			teamSeason.noteBool = 1;
		}
		await idb.cache.teamSeasons.put(teamSeason);
		filed += 1;
	}

	await toUI("realtimeUpdate", [noteUpdateEvents.teamSeason]);

	return { filed, missing };
};

// File a batch of AI-written player season recaps. Merging happens HERE rather
// than in the UI because the merge needs each player's existing note, and doing
// it per-player from the UI would be one worker round trip per player (dozens
// per batch, hundreds per season).
//
// Each recap goes under a [season] heading in that player's single note,
// newest season on top, replacing any recap already written for that season.
// The player's own hand-written text is preserved below the year sections.
const filePlayerSeasonRecaps = async ({
	season,
	recaps,
}: {
	season: number;
	recaps: {
		pid: number;
		kind: "season" | "retirement";
		// Only retirement writeups carry one; a season recap is headed by its year.
		headline?: string;
		text: string;
	}[];
}) => {
	let filed = 0;
	const missing: number[] = [];
	const wrongKind: number[] = [];

	for (const { pid, kind, headline, text } of recaps) {
		const p = await idb.merged.players.get(pid);
		if (!p) {
			missing.push(pid);
			continue;
		}

		// A retirement writeup belongs only to the year a player actually retired.
		// Anything else is a misfiled paste, and it would sit in the note forever,
		// since re-running a season only ever replaces the SEASON section.
		if (kind === "retirement" && p.retiredYear !== season) {
			wrongKind.push(pid);
			continue;
		}

		// (Old draft prospect reports go on the way, see seasonNote.ts.)
		dropProspectReports(p);
		let merged = upsertSeasonNote(p.note, {
			season,
			kind,
			headline: kind === "retirement" ? headline : "",
			body: text,
		});
		if (kind === "season" && p.retiredYear !== season) {
			merged = removeSeasonNote(merged, season, "retirement");
		}
		if (merged === "") {
			delete p.note;
			delete p.noteBool;
		} else {
			p.note = merged;
			p.noteBool = 1;
		}
		await idb.cache.players.put(p);
		filed += 1;
	}

	await toUI("realtimeUpdate", [noteUpdateEvents.player]);

	return { filed, missing, wrongKind };
};

// Undo for one recap pass: strip the writeups it filed, from exactly the
// players it covers, and leave everything else in their notes alone.
//
// A pass is easy to run at the wrong moment - a draft class written up before
// the draft has been run gets a writeup about being picked by nobody - and
// re-running only ever REPLACES a section, so without this the only way back
// was editing a note by hand on every player in the class.
const clearPlayerSeasonRecaps = async ({
	season,
	filter = "players",
}: {
	season: number;
	filter?: RecapFilter;
}) => {
	const pool = await getRecapPool({ season, filter });

	let cleared = 0;
	for (const p of pool) {
		// Both kinds, because both come from the same pass: a player's season
		// recap and, in the year he retires, his retirement piece.
		let note = removeSeasonNote(p.note, season, "season");
		note = removeSeasonNote(note, season, "retirement");
		if (note === (p.note ?? "")) {
			continue;
		}

		if (note === "") {
			delete p.note;
			delete p.noteBool;
		} else {
			p.note = note;
			p.noteBool = 1;
		}
		await idb.cache.players.put(p);
		cleared += 1;
	}

	await toUI("realtimeUpdate", [noteUpdateEvents.player]);

	return { cleared };
};

const reSignAll = async (players: any[]) => {
	const userTid = g.get("userTid");
	let negotiations = await idb.cache.negotiations.getAll();

	// For Multi Team Mode, might have other team's negotiations going on
	negotiations = negotiations.filter(
		(negotiation) => negotiation.tid === userTid,
	);

	const undoFunctions: (() => Promise<boolean>)[] = [];

	if (negotiations.length > 0) {
		for (const negotiation of negotiations) {
			const p = players.find((p) => p.pid === negotiation.pid);

			if (p && p.mood.user.willing) {
				const response = await contractNegotiation.accept({
					negotiation,
					amount: p.mood.user.contractAmount,
					exp: p.contract.exp,
					dryRun: false,
				});

				if (typeof response === "string") {
					// Undo any signings that already happened, so a partial failure doesn't leave some players signed with no way to undo it
					for (const undo of undoFunctions.toReversed()) {
						await undo();
					}
					return response;
				} else {
					undoFunctions.push(response);
				}
			}
		}

		await contractNegotiation.afterAccept(userTid);
	}

	return local.undoLog.add(async () => {
		const values = await Promise.all(undoFunctions.map((undo) => undo()));
		return values.every((value) => value === true);
	}, ["advanceDay", "leagueChange", "newPhase"]);
};

const updateExpansionDraftSetup = async (changes: {
	numProtectedPlayers?: string;
	numPerTeam?: string;
	teams?: ExpansionDraftSetupTeam[];
}) => {
	const expansionDraft = g.get("expansionDraft");
	if (expansionDraft.phase !== "setup") {
		throw new Error("Invalid expansion draft phase");
	}

	if (changes.teams) {
		for (const t of changes.teams) {
			for (const key of ["imgURL", "imgURLSmall"] as const) {
				if (typeof t[key] === "string") {
					t[key] = helpers.stripBbcode(t[key]);
				}
			}
		}
	}

	await league.setGameAttributes({
		expansionDraft: {
			...expansionDraft,
			...changes,
		},
	});
};

const advanceToPlayerProtection = async (
	param: unknown,
	conditions: Conditions,
) => {
	const errors = await expansionDraft.advanceToPlayerProtection(
		false,
		conditions,
	);

	if (errors) {
		return errors;
	}

	await phase.newPhase(PHASE.EXPANSION_DRAFT, conditions);
};

const autoProtect = async (tid: number) => {
	const pids = await expansionDraft.autoProtect(tid);
	await expansionDraft.updateProtectedPids(tid, pids);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const cancelExpansionDraft = async () => {
	const expansionDraft = g.get("expansionDraft");
	if (expansionDraft.phase !== "protection") {
		throw new Error("Invalid expansion draft phase");
	}
	for (let i = 0; i < expansionDraft.expansionTids.length; i++) {
		await removeLastTeam();
	}
	await league.setGameAttributes({
		expansionDraft: { phase: "setup" },
		phase: g.get("nextPhase"),
		nextPhase: undefined,
	});
	await updatePhase();
	await updatePlayMenu();
};

const updateProtectedPlayers = async ({
	tid,
	protectedPids,
}: {
	tid: number;
	protectedPids: number[];
}) => {
	await expansionDraft.updateProtectedPids(tid, protectedPids);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const startExpansionDraft = async () => {
	await expansionDraft.start();
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const startFantasyDraft = async (tids: number[], conditions: Conditions) => {
	await phase.newPhase(PHASE.FANTASY_DRAFT, conditions, tids);
};

const switchTeam = async (tid: number, conditions: Conditions) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	const userTid = g.get("userTid");
	if (simmedByServer()) {
		if (userTid !== tid) {
			await askForTeam(tid, conditions);
		}
		return;
	}
	if (userTid !== tid) {
		await team.switchTo(tid);
		await updateStatus();
		await updatePlayMenu();
	}

	if (g.get("otherTeamsWantToHire")) {
		await league.setGameAttributes({
			otherTeamsWantToHire: false,
		});
		await updateStatus();
		await updatePlayMenu();
	}

	const expansionDraft = g.get("expansionDraft");
	if (
		g.get("phase") === PHASE.EXPANSION_DRAFT &&
		expansionDraft.phase === "protection" &&
		expansionDraft.allowSwitchTeam
	) {
		await league.setGameAttributes({
			expansionDraft: {
				...expansionDraft,
				allowSwitchTeam: false,
			},
		});

		if (userTid !== tid) {
			logEvent(
				{
					saveToDb: false,
					text: `You are now the GM of a new expansion team, the ${t.region} ${t.name}!`,
					type: "info",
				},
				conditions,
			);
		}
	}
};

// A page playing on by itself the rest of a game whose broadcast ended (see
// noteLiveWatchAlive).
const liveWatchAlive = async (gid?: number) => {
	noteLiveWatchAlive(gid);
};

// Before a phone begins on a 3D game: see util/clearUp.ts.
const clearUp = async () => {
	void clearUpNow();
};

// A game being watched live, as its live game page would start it: what the
// 3D court stages it from the same to the bit (see courtInput.ts).
const liveFeedOf = async ({
	playByPlay,
	boxScore,
}: {
	playByPlay: any[];
	boxScore: any;
}) => {
	const row = helpers.deepCopy(boxScore);
	const out = await liveSimOf(playByPlay, row);
	if (out && __SPORT === "basketball") {
		try {
			await putHands(out.initialBoxScore as any, undefined, row.season);
		} catch (error) {
			console.error("Failed to load hands", error);
		}
	}
	return out;
};

// The game this device is being asked to watch, as its live game page would
// start it - so the 3D court can be staged while the question is up (see
// LiveOfferModal). Undefined until its payload is in.
const liveFollowPreview = async () => {
	const payload = getOfferedBroadcastPayload();
	if (!payload) {
		return undefined;
	}
	const out = await liveFeedOf(payload);
	if (!out) {
		return undefined;
	}
	return {
		startedAt: payload.startedAt,
		events: out.events,
		initialBoxScore: out.initialBoxScore,
	};
};

// A live game page's report that its game is over: which game, and whether
// it reached its last play there (`final`) or the page just went away. (Just
// a gid, from a page on an older build: as if final.)
export type LiveOverReport = number | { gid?: number; final?: boolean };
export const readOverReport = (
	report: LiveOverReport | undefined,
): { gid: number | undefined; final: boolean } =>
	report !== null && typeof report === "object"
		? { gid: report.gid, final: report.final !== false }
		: { gid: report, final: true };

const onLiveSimOver = async (report?: LiveOverReport) => {
	const { gid, final } = readOverReport(report);
	// (Its shots, held while it played - see saveReplayShots. Whichever page
	// reports, the game it played is over there.)
	void writeHeldShots(gid);
	// Only the page playing THE CURRENT live sim gets to declare it over. Every
	// LiveGame page fires this - on unmount and on reaching its final play -
	// including finished games parked in other tabs and REPLAYS of old games,
	// none of which know a fresh sim is mid-playback. An unconditional clear
	// here is how a season-ending live sim had the draft lottery ready-up pop
	// over Game 4 of the finals at Q1: something else's "over" landed right
	// after play.ts set the flag.
	//
	// A report with no gid is allowed through: it can only come from a page that
	// never received its game data (user bailed on a pending live sim), and
	// swallowing that would leave the flag stuck on forever.
	if (
		gid !== undefined &&
		local.liveSimGid !== undefined &&
		gid !== local.liveSimGid
	) {
		syncDebugLog("live:over-report-ignored", {
			gid,
			liveSimGid: local.liveSimGid,
		});
		return;
	}
	syncDebugLog("live:over-report", { gid, liveSimGid: local.liveSimGid });
	// (This device's own game went into the bar as not played - see
	// liveSpoilers.ts - so its final is put in now, changed set or not.)
	const ownLiveSimOver = local.liveSimGid !== undefined;
	local.liveSimGid = undefined;
	// (Whatever else still holds the header, nothing of this device's own is
	// playing now - see ownLiveSim.)
	await toUI("updateLocal", [{ ownLiveSim: false }]);

	local.liveSimRatingsStatsPopoverPlayers = undefined;

	// On a follower, this same signal means the FOLLOWED broadcast's game just
	// went final on this screen - release its spoiler gate now, not when the
	// broadcaster eventually leaves their live game page. Only a final, though:
	// the page going away part way through is no end of the game being watched.
	// Walking out is reported on its own (leaveLiveBroadcast); and joining one
	// loads the page before this device is marked its follower, so the page
	// mounts once more as the follower - the first one's report, taken for the
	// end, left the watch held only by the plain lease, and twelve seconds of
	// silence (a hidden tab, the warm-ups) dropped it: the page then played the
	// rest of the game on its own, controls and all, while the league-mate's
	// device was still playing it.
	if (final) {
		markFollowedBroadcastOver(gid);
	}

	// Still watching - or asked whether to watch - a league-mate's game: this
	// report was some other page's (a replay ending, the page left behind for
	// "Watch"), and the score bar stays held for theirs.
	const heldForFollow = followerHoldsLiveFlag();

	// The show is over: paint everything remote applies held back during the
	// playback (final scores in the ticker, a phase flip, the status line).
	if (!heldForFollow) {
		flushDeferredRefreshAfterLive();
	}

	// Backstop: guarantee the single-game-sim force-silent window is closed once
	// the live game is done (normal close is in play.ts). Only while no sim is
	// running, so it can't close the window of a game being simmed right now.
	if (!sim.isActive()) {
		resetSingleGameSims();
	}

	// (What tells of it goes out on the recheck below: lateNotices.ts.)
	endLiveSimNotificationHold();

	if (!heldForFollow) {
		await toUI("updateLocal", [{ liveGameInProgress: false }]);
	}
	// (Its final can go in the bars now.)
	recheckLiveSpoilers(ownLiveSimOver);
};

// ---------------------------------------------------------------- LEAGUE FEED
//
// Editing accounts. The store is SPARSE by design (see socialAccounts.ts):
// every player and team already has an account derived from the league, so a
// row is written only when someone changes something. That shapes every
// operation here - saving writes an override, resetting DELETES the row rather
// than writing defaults back, and removing writes a tombstone because an
// absent row would simply be re-derived on the next read.

const socialAccountSave = async (row: SocialAccount) => {
	const existing = await idb.cache.socialAccounts.get(row.id);
	await idb.cache.socialAccounts.put({
		...row,
		createdAt: existing?.createdAt ?? row.createdAt ?? Date.now(),
		editedAt: Date.now(),
	});
	clearSocialFeedCache();
	await toUI("realtimeUpdate", [["gameSim"]]);
};

// Back to the league's own answer. Deleting is the whole operation: with no
// row, the resolver derives the account again from the player or team.
const socialAccountReset = async (id: string) => {
	await idb.cache.socialAccounts.delete(id);
	clearSocialFeedCache();
	await toUI("realtimeUpdate", [["gameSim"]]);
};

// A tombstone rather than a deletion, because an implicit account with no row
// is exactly what "derive it" looks like.
const socialAccountRemove = async ({
	id,
	kind,
}: {
	id: string;
	kind: SocialAccount["kind"];
}) => {
	await idb.cache.socialAccounts.put({ id, kind, removed: true });
	clearSocialFeedCache();
	await toUI("realtimeUpdate", [["gameSim"]]);
};

const socialAccountCreate = async (input: {
	name: string;
	handle?: string;
	bio?: string;
	archetypeId: string;
	tid?: number;
}) => {
	// Client-generated, so two devices adding an account independently never
	// collide - the same reason images and trading cards are keyed this way.
	const id = `m:${
		typeof crypto !== "undefined" && crypto.randomUUID
			? crypto.randomUUID()
			: `${Date.now()}-${Math.random().toString(36).slice(2)}`
	}`;
	await idb.cache.socialAccounts.put({
		id,
		kind: "media",
		name: input.name,
		handle: input.handle,
		bio: input.bio,
		archetypeId: input.archetypeId,
		tid: input.tid,
		createdAt: Date.now(),
		editedAt: Date.now(),
	});
	clearSocialFeedCache();
	await toUI("realtimeUpdate", [["gameSim"]]);
	return id;
};

// THE BATCH EDIT. Applies one change to many accounts at once, which is the
// only practical way to shape five hundred of them: set every player on a team
// to an archetype, quieten every fan account, and so on. Each target gets its
// own row, merged over whatever it already had, so a batch never discards an
// edit somebody made to one account by hand.
const socialAccountsBatch = async ({
	ids,
	patch,
}: {
	ids: string[];
	patch: Partial<
		Pick<SocialAccount, "archetypeId" | "bio" | "personality" | "removed">
	>;
}) => {
	for (const id of ids) {
		const existing = await idb.cache.socialAccounts.get(id);
		const kind: SocialAccount["kind"] = existing?.kind
			? existing.kind
			: id.startsWith("p:")
				? "player"
				: id.startsWith("t:")
					? "team"
					: "media";
		// Only touch personality when the batch actually carries one, so a
		// batch that just sets an archetype does not stamp an empty override
		// object onto every account it touched.
		const personality =
			patch.personality || existing?.personality
				? {
						...existing?.personality,
						...patch.personality,
						topics: {
							...existing?.personality?.topics,
							...patch.personality?.topics,
						},
					}
				: undefined;

		await idb.cache.socialAccounts.put({
			...existing,
			id,
			kind,
			...patch,
			personality,
			createdAt: existing?.createdAt ?? Date.now(),
			editedAt: Date.now(),
		});
	}
	clearSocialFeedCache();
	await toUI("realtimeUpdate", [["gameSim"]]);
};

const updateBudget = async ({
	budgetLevels,
	adjustForInflation,
	autoTicketPrice,
	school,
}: {
	budgetLevels: {
		coaching: number;
		facilities: number;
		health: number;
		scouting: number;
		ticketPrice: number;
	};
	adjustForInflation: boolean;
	autoTicketPrice: boolean;
	// The school this device's user coaches, instead of his pro team
	// (collegeLevel/budget.ts).
	school?: true;
}) => {
	if (school) {
		await updateSchoolBudget({ budgetLevels, autoTicketPrice });
		return;
	}

	const userTid = g.get("userTid");

	const t = await idb.cache.teams.get(userTid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	for (const key of helpers.keys(budgetLevels)) {
		// Check for NaN before updating
		if (!Number.isNaN(budgetLevels[key])) {
			t.budget[key] = budgetLevels[key];
		}
	}

	if (autoTicketPrice && t.autoTicketPrice === false) {
		t.budget.ticketPrice = await getAutoTicketPriceByTid(userTid);
	}

	t.adjustForInflation = adjustForInflation;
	t.autoTicketPrice = autoTicketPrice;

	await idb.cache.teams.put(t);
	await toUI("realtimeUpdate", [["teamFinances"]]);
};

const updateDefaultSettingsOverrides = async (
	defaultSettingsOverrides: Partial<Settings>,
) => {
	if (Object.keys(defaultSettingsOverrides).length === 0) {
		await idb.meta.delete("attributes", "defaultSettingsOverrides");
	} else {
		await putMetaAttribute(
			"defaultSettingsOverrides",
			defaultSettingsOverrides,
		);
	}
};

const updateGameAttributes = async (
	gameAttributes: Partial<GameAttributesLeague>,
) => {
	await league.setGameAttributes(gameAttributes);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

// Switch which of this device's multi-team-mode teams it controls. userTid is
// per-device and never synced, so this is deliberately SEPARATE from the general
// (sim-authority-locked) updateGameAttributes: every league-mate can pick their
// own team even while a league-mate is in charge of simming. See the
// SKIP_CHANGESET_CAPTURE entry that keeps it out of the sync guard + changeset.
const setUserTidLocal = async (userTid: number) => {
	await league.setGameAttributes({ userTid });
	await toUI("realtimeUpdate", [["firstRun"]]);
};

// Under "Your team exempt": put this device's own team back on the tens digit
// (to share a screenshot) or exact again. Device-local like userTid - never
// synced, so it's kept out of the sync guard the same way (worker/index.ts).
const setUserTeamCoarse = async (coarse: boolean) => {
	await league.setGameAttributes({ hideRatingsOnesDigitUserTeamToo: coarse });
	await toUI("realtimeUpdate", [["playerMovement"]]);
};
const updateGameAttributesGodMode = async (
	settings: Settings,
	conditions: Conditions,
) => {
	const gameAttributes: Partial<GameAttributesLeague> = omit(settings, [
		"repeatSeason",
	]);

	const currentRepeatSeasonType = g.get("repeatSeason")?.type ?? "disabled";
	// (Only the settings changed are sent; not sent is as it is.)
	const repeatSeason = settings.repeatSeason ?? currentRepeatSeasonType;

	if (repeatSeason !== "disabled" && repeatSeason !== currentRepeatSeasonType) {
		if (g.get("phase") < 0 || g.get("phase") > PHASE.DRAFT_LOTTERY) {
			throw new Error("Groundhog Day can only be enabled before the draft");
		}
	}

	if (
		gameAttributes.forceHistoricalRosters &&
		!g.get("forceHistoricalRosters")
	) {
		if (g.get("phase") < 0 || g.get("phase") > PHASE.DRAFT_LOTTERY) {
			throw new Error(
				"Force Historical Rosters can only be enabled before the draft",
			);
		}

		if (REAL_PLAYERS_INFO && g.get("season") >= REAL_PLAYERS_INFO.MAX_SEASON) {
			throw new Error(
				"Force Historical Rosters can only be enabled before the current season",
			);
		}
	}

	// Will be handled in setRepeatSeason, don't pass through a string
	delete gameAttributes.repeatSeason;

	// Check schedule, unless it'd be too slow
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	if (teams.length < TOO_MANY_TEAMS_TOO_SLOW) {
		season.newSchedule(
			teams.map((t) => ({
				tid: t.tid,
				seasonAttrs: {
					cid: t.cid,
					did: t.did,
				},
			})),
			conditions,
		);
	}

	const currentRpdPot = g.get("rpdPot");
	const currentRealPlayerDeterminism = g.get("realPlayerDeterminism");

	await league.setGameAttributes(gameAttributes);

	// The NBA calendar turned on or off in the offseason: injuries and trade
	// waits read in days of next season, or in games again.
	if (
		gameAttributes.nbaCalendar !== undefined &&
		(g.get("phase") <= PHASE.PRESEASON || g.get("phase") > PHASE.PLAYOFFS)
	) {
		await refreshCalendarDaysForNewSeason(nbaCalendarLeague());
	}

	if (repeatSeason !== currentRepeatSeasonType) {
		await league.setRepeatSeason(repeatSeason);
	}

	// Need to recompute pot for real players?
	if (
		(gameAttributes.rpdPot !== undefined &&
			currentRpdPot !== gameAttributes.rpdPot) ||
		(gameAttributes.realPlayerDeterminism !== undefined &&
			currentRealPlayerDeterminism !== gameAttributes.realPlayerDeterminism)
	) {
		// The cache can have retired players, like ones who are still owed money by a team that released them
		const players = (await idb.cache.players.getAll()).filter(
			(p) => p.real && p.tid !== PLAYER.RETIRED,
		);
		for (const p of players) {
			await player.develop(p, 0);
			await player.updateValues(p);
		}
		await idb.cache.players.putAll(players);
	}

	await idb.cache.flush();

	await toUI("realtimeUpdate", [["gameAttributes"]]);

	// Confirmation that the settings actually landed.
	//
	// In a shared league every cloud-tracked call passes the multiplayer guard
	// first, and each of its nine refusal paths (not connected, still catching
	// up, sync intended but offline, cloud not ready...) returns undefined
	// WITHOUT running the action. This function used to return undefined on
	// success too, so the Settings page could not tell "saved" from "refused"
	// and reported success either way: the toast said the league settings were
	// updated, nothing had been written, and going back to the page showed the
	// old value. Returning a value is what makes a refusal visible.
	return true;
};

// A team's rotation plan, replaced whole. Reduced to what the sim can follow
// before it is kept, so the row never carries a player who has left or a
// period the league does not play. See common/rotation.ts.
const updateRotation = async ({
	tid,
	rotation,
}: {
	tid: number;
	rotation: TeamRotation;
}) => {
	// (Or the school he coaches, a team row too, whose games have the
	// college rules' two halves.)
	if (!(await isUserTeam(tid))) {
		throw new Error("Not your team");
	}

	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	const players = await idb.cache.players.indexGetAll("playersByTid", tid);
	t.rotation = sanitizeRotation(
		rotation,
		new Set(players.map((p) => p.pid)),
		isSchoolTid(tid)
			? withCollegeRules(() => g.get("numPeriods"))
			: g.get("numPeriods"),
	);
	await idb.cache.teams.put(t);
	lineupChanged(tid);
	await toUI("realtimeUpdate", [["team"]]);
};

const updateKeepRosterSorted = async ({
	tid,
	keepRosterSorted,
}: {
	tid: number;
	keepRosterSorted: boolean;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	t.keepRosterSorted = keepRosterSorted;
	await idb.cache.teams.put(t);
	lineupChanged(tid);
	await toUI("realtimeUpdate", [["team"]]);
	// (A sorted roster plays its game in sorted order - see rosterAtTipoff.)
	await recomputeLocalUITeamOvrs();
};

const updateRestInGarbageTime = async ({
	tid,
	restInGarbageTime,
}: {
	tid: number;
	restInGarbageTime: boolean;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}

	t.restInGarbageTime = restInGarbageTime;
	await idb.cache.teams.put(t);
	// (A school's next game, if played ahead, is played again his way.)
	lineupChanged(tid);
	await toUI("realtimeUpdate", [["team"]]);
};

const updateKeyboardShortcuts = async (
	keyboardShortcuts: NonNullable<KeyboardShortcutsLocal>,
) => {
	await putMetaAttribute("keyboardShortcuts", keyboardShortcuts);
	await toUI("updateLocal", [{ keyboardShortcuts }]);
};

const updateLeague = async ({
	lid,
	obj,
}: {
	lid: number;
	obj: Partial<League>;
}) => {
	await league.updateMeta(obj, lid, true);
	await toUI("realtimeUpdate", [["leagues"]]);
};

const updateMultiTeamMode = async (gameAttributes: {
	userTids: number[];
	userTid?: number;
}) => {
	await league.setGameAttributes(gameAttributes);

	await league.updateMeta();

	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

// Manage Teams and Manage Confs for schools (collegeLevel/manage.ts).
const updateSchoolInfo = async ({ schools }: { schools: SchoolEdit[] }) => {
	await updateSchools(schools);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};
const updateCollegeConfsApi = async (
	args: Parameters<typeof updateCollegeConfs>[0],
) => {
	await updateCollegeConfs(args);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

// League Settings' Apply Real Gear (realGearNow.ts), as its link has it now.
const applyRealGearNowApi = async () => {
	await refreshRealTeamInfo({ now: true });
	return applyRealGearNow();
};

// League Settings' Apply Team Info (realTeamInfoNow.ts), with Global
// Settings' copy as its link has it now (realTeamInfoFile.ts), and in a
// league with the college level its college part, School Info, as well
// (collegeLevel/schoolInfo.ts) - one button for both (Alex 12-07).
const applyRealTeamInfoNowApi = async () => {
	await refreshRealTeamInfo({ now: true });
	const pro = await applyRealTeamInfoNow();
	if (!g.get("collegeLevel") || !(await getMetaAttribute("realSchoolInfo"))) {
		return { ...pro, college: undefined };
	}
	const college = await applySchoolInfo();
	await toUI("realtimeUpdate", [["gameAttributes", "playerMovement"]]);
	return { ...pro, college };
};

// Global Settings' Team Info brought up to date with the link it was loaded
// from (realTeamInfoFile.ts). `fallbackURL`: the link in its box here.
const refreshRealTeamInfoApi = async ({
	fallbackURL,
	now,
}: {
	fallbackURL?: string;
	now?: boolean;
}) => {
	const changed = await refreshRealTeamInfo({ fallbackURL, now });
	if (changed) {
		await toUI("realtimeUpdate", [["options"]]);
	}
	return changed;
};

const updateOptions = async (
	options: Options & {
		cardTemplates: string;
		realPlayerPhotos: string;
		realTeamInfo: string;
		// The link it was loaded from (null: edited by hand since; undefined:
		// as before).
		realTeamInfoURL?: string | null;
	},
) => {
	let cardTemplates;
	if (options.cardTemplates.trim() !== "") {
		let parsedJson;
		try {
			parsedJson = JSON.parse(options.cardTemplates);
		} catch {
			throw new Error("Invalid JSON in card designs");
		}
		const result = parseCardTemplates(parsedJson);
		if (typeof result === "string") {
			// (Shown as HTML, and it can quote a design's own name.)
			const escaped = result
				.replaceAll("&", "&amp;")
				.replaceAll("<", "&lt;")
				.replaceAll(">", "&gt;");
			throw new Error(`In card designs: ${escaped}`);
		}
		cardTemplates = result;
	}

	let realPlayerPhotos;
	let realTeamInfo;
	let realNational;
	let realTrophy;
	let realTrophyShapes;
	let realAllStar;
	let realLeagueLogos;
	let realLeagueNames;
	let realShoes;
	let realGear;
	let realBall;
	let realSchoolInfo: RealSchoolInfo | undefined;
	if (options.realPlayerPhotos !== "") {
		let parsedJson;
		try {
			parsedJson = JSON.parse(options.realPlayerPhotos);
		} catch (error) {
			console.log(error);
			throw new Error("Invalid JSON in real player photos");
		}

		const result = realPlayerPhotosSchema.safeParse(parsedJson);
		if (result.success) {
			realPlayerPhotos = result.data;
		} else {
			throw new Error(
				`In real player photos:<br><span style="white-space: pre-wrap">${z.prettifyError(result.error)}</span>`,
			);
		}
	}
	if (options.realTeamInfo !== "") {
		let parsedJson;
		try {
			parsedJson = JSON.parse(options.realTeamInfo);
		} catch (error) {
			console.log(error);
			throw new Error("Invalid JSON in real team info");
		}
		({
			realTeamInfo,
			realSchoolInfo,
			realNational,
			realTrophy,
			realTrophyShapes,
			realAllStar,
			realLeagueLogos,
			realLeagueNames,
			realShoes,
			realGear,
			realBall,
		} = parseRealTeamInfo(parsedJson));
	}

	// The recap cap must stay a positive integer, or a recap run would bake in
	// an empty/garbage history. Anything invalid falls back to the default.
	const coerceRecapCap = (value: unknown, fallback: number) => {
		const num = Math.floor(Number(value));
		return Number.isFinite(num) && num >= 1 ? num : fallback;
	};

	const attributesStore = (
		await idb.meta.transaction("attributes", "readwrite")
	).store;
	await attributesStore.put(
		{
			units: options.units,
			fullNames: options.fullNames,
			phaseChangeRedirects: options.phaseChangeRedirects,
			recapMaxPlayers: coerceRecapCap(
				options.recapMaxPlayers,
				DEFAULT_RECAP_MAX_PLAYERS,
			),
			// Unlike the recap caps, 0 is a legitimate value here: it means "no
			// cutoff window", leaving the sim-day fence as the only guard.
			ownGameSimCutoffSeconds: (() => {
				const num = Math.floor(Number(options.ownGameSimCutoffSeconds));
				return Number.isFinite(num) && num >= 0
					? num
					: DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS;
			})(),
			tradingCards: options.tradingCards,
		},
		"options",
	);
	await attributesStore.put(cardTemplates, "cardTemplates");
	await attributesStore.put(realPlayerPhotos, "realPlayerPhotos");
	await attributesStore.put(realTeamInfo, "realTeamInfo");
	await attributesStore.put(realSchoolInfo, "realSchoolInfo");
	// The link it was loaded from, kept up to date with (realTeamInfoFile.ts):
	// none once it's edited by hand or emptied.
	if (options.realTeamInfo === "") {
		await attributesStore.put(null, "realTeamInfoLink");
	} else if (options.realTeamInfoURL !== undefined) {
		await attributesStore.put(
			options.realTeamInfoURL === null
				? null
				: { url: options.realTeamInfoURL },
			"realTeamInfoLink",
		);
	}
	await attributesStore.put(realNational, "realNational");
	await attributesStore.put(realTrophy, "realTrophy");
	await attributesStore.put(realTrophyShapes, "realTrophyShapes");
	await attributesStore.put(realAllStar, "realAllStar");
	await attributesStore.put(realLeagueLogos, "realLeagueLogos");
	await attributesStore.put(realLeagueNames, "realLeagueNames");
	await attributesStore.put(realShoes, "realShoes");
	await attributesStore.put(realGear, "realGear");
	await attributesStore.put(realBall, "realBall");
	await toUI("updateLocal", [
		{
			units: options.units,
			fullNames: options.fullNames,
			tradingCards: options.tradingCards !== false,
		},
	]);
	await toUI("realtimeUpdate", [["options"]]);
};

// `days`: on the NBA calendar, the setting in days (see
// playThroughCalendar), and the classic one as near as it goes, for a league
// off the calendar again and for the projections that count in classic days.
// Auto Play's "Sim my games at tip" (Team.simAtTip).
const updateSimAtTip = async (value: boolean) => {
	const t = await idb.cache.teams.get(g.get("userTid"));
	if (t && (t.simAtTip ?? false) !== value) {
		t.simAtTip = value;
		await idb.cache.teams.put(t);
		await toUI("realtimeUpdate", [["team"]]);
	}
};

const updatePlayThroughInjuries = async ({
	tid,
	value,
	playoffs,
	days,
}: {
	tid: number;
	value: number;
	playoffs?: boolean;
	days?: boolean;
}) => {
	const index = playoffs ? 1 : 0;

	const t = await idb.cache.teams.get(tid);
	if (t) {
		const calendar = days
			? await playThroughCalendar(t, isSchoolTid(tid))
			: undefined;
		if (calendar) {
			const byDays: [number, number] = t.playThroughInjuryDays
				? [...t.playThroughInjuryDays]
				: [calendar[0].days, calendar[1].days];
			byDays[index] = value;
			t.playThroughInjuryDays = byDays;
			t.playThroughInjuries[index] = Math.min(
				10,
				Math.round(value * calendar[index].rate),
			);
		} else {
			t.playThroughInjuries[index] = value;
		}
		await idb.cache.teams.put(t);
		// (A school's next game, if played ahead, is played again his way.)
		if (isSchoolTid(tid)) {
			forgetSchoolAhead(sidOfTid(tid));
		}

		// So roster re-renders, which is needed to maintain state on mobile when the panel is closed
		await toUI("realtimeUpdate", [["playerMovement"]]);

		const phase = actualPhase();
		if (
			(!playoffs &&
				(phase === PHASE.REGULAR_SEASON ||
					phase === PHASE.AFTER_TRADE_DEADLINE)) ||
			(playoffs && phase === PHASE.PLAYOFFS)
		) {
			await recomputeLocalUITeamOvrs();
		}
	}
};

const updatePlayerWatch = async ({
	pid,
	watch,
}: {
	pid: number;
	watch: number;
}) => {
	let p;
	let eightyTwoZeroDraftPlayer = false;
	const exhibition = isExhibitionPid(pid);
	if (exhibition) {
		p = exhibitionPlayer(pid);
		if (!p) {
			return;
		}
	} else {
		p = getEightyTwoZeroDraftPlayer(pid);
		eightyTwoZeroDraftPlayer = p !== undefined;
		if (!p) {
			p = await idb.merged.players.get(pid);
		}
	}

	if (p) {
		if (
			watch < 1 ||
			(!exhibition &&
				!eightyTwoZeroDraftPlayer &&
				watch > g.get("numWatchColors"))
		) {
			delete p.watch;
		} else {
			p.watch = watch;
		}
		if (!exhibition && !eightyTwoZeroDraftPlayer) {
			await idb.cache.players.put(p);
			await Promise.all([
				toUI("crossTabEmit", [["updateWatch", getUpdateWatch([p])]]),
				toUI("realtimeUpdate", [["playerMovement", "watchList"]]),
			]);
			await refreshWatchScoped();
		}
	}
};

// Mark/unmark a player "untouchable" (protected from trade offers) for his
// CURRENT team. Stamping the tid makes it team-dependent: a trade to a new team
// leaves untouchableTid pointing at the old tid, so he's no longer untouchable
// there (see PlayerWithoutKey.untouchableTid).
const updatePlayerUntouchable = async ({
	pid,
	untouchable,
}: {
	pid: number;
	untouchable: boolean;
}) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		return;
	}
	if (untouchable) {
		p.untouchableTid = p.tid;
	} else {
		delete p.untouchableTid;
	}
	await idb.cache.players.put(p);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

// Set a player's cartoon face from a faces.js config. Clears any image URL,
// because imgURL wins over face everywhere it's drawn - keeping it would save
// the face and change nothing on screen.
// Saves a face for a player, every slot filled (see common/faceSlots.ts), and
// hands back the face saved.
const setPlayerFace = async (pid: number, face: FaceConfig) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		throw new Error("Player not found.");
	}

	p.face = completeFace(face);
	// Keep the photo the face replaces, so the face converter can still show
	// it beside the face when the player is reviewed again.
	if (p.imgURL) {
		p.faceSourceURL = p.imgURL;
	}
	// "" is how a player with no picture is stored (see player.generate).
	p.imgURL = "";
	await idb.cache.players.put(p);
	return p.face;
};

// The face saved, as saved: the page shows that one, never the one it sent
// (a call turned away - a shared league still catching up - answers
// undefined, and nothing was saved).
const updatePlayerFace = async ({
	pid,
	face,
}: {
	pid: number;
	face: FaceConfig;
}) => {
	const saved = await setPlayerFace(pid, face);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return saved;
};

// Many faces in one call, so a multiplayer room gets them as one version.
// One call per face put thousands of tiny versions on the room for every
// other device to fetch one at a time.
const updatePlayerFaces = async ({
	faces,
}: {
	faces: { pid: number; face: FaceConfig }[];
}) => {
	const saved: { pid: number; face: FaceConfig }[] = [];
	for (const { pid, face } of faces) {
		saved.push({ pid, face: await setPlayerFace(pid, face) });
	}
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return saved;
};

// FACE CONVERTER (Tools > Face Converter): photos to faces.js, a draft class
// at a time.

// Every draft class in the league with its player count, read from the index
// keys alone - loading every player in NBA history to count them would be
// megabytes of stats nobody asked for.
const faceConverterClasses = async () => {
	const yearByPid = new Map<number, number>();
	const index = idb.league
		.transaction("players")
		.store.index("draft.year, retiredYear");
	let cursor = await index.openKeyCursor();
	while (cursor) {
		yearByPid.set(cursor.primaryKey, cursor.key[0]);
		cursor = await cursor.continue();
	}
	// Players only in the cache (created since the last flush) are missing from
	// the database index.
	for (const p of await idb.cache.players.getAll()) {
		yearByPid.set(p.pid, p.draft.year);
	}

	const counts = new Map<number, number>();
	for (const year of yearByPid.values()) {
		counts.set(year, (counts.get(year) ?? 0) + 1);
	}
	return [...counts]
		.map(([year, count]) => ({ year, count }))
		.sort((a, b) => a.year - b.year);
};

// Undo converted faces: each player shows his photo again and counts as not
// converted, so the class can be redone. The converted face stays in p.face,
// hidden behind the photo as any face is.
const faceConverterReset = async ({ pids }: { pids: number[] }) => {
	for (const pid of pids) {
		const p = await idb.merged.players.get(pid);
		if (!p || p.imgURL || !p.faceSourceURL) {
			continue;
		}
		p.imgURL = p.faceSourceURL;
		delete p.faceSourceURL;
		await idb.cache.players.put(p);
	}
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return true;
};

// A new photo for one player, typed in by hand - for the ones whose photo is a
// blank silhouette. A converted player keeps his face and the new photo
// becomes the one it was made from; anyone else shows the new photo.
const faceConverterSetPhoto = async ({
	pid,
	url,
}: {
	pid: number;
	url: string;
}) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		throw new Error("Player not found.");
	}
	if (!p.imgURL && p.faceSourceURL) {
		p.faceSourceURL = url;
	} else {
		p.imgURL = url;
	}
	await idb.cache.players.put(p);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return true;
};

export type FaceConverterPlayer = {
	pid: number;
	name: string;
	// The photo to convert from: the current image, or the one a converted
	// face replaced.
	photo: string | undefined;
	// True once a face has replaced the photo.
	converted: boolean;
	face: FaceConfig;
	colors?: [string, string, string];
	jersey?: string;
	// Whose look that is, and from when (see getPlayerFaces).
	tid?: number;
	season?: number;
	draftRound: number;
	draftPick: number;
};

const faceConverterClass = async ({
	year,
}: {
	year: number;
}): Promise<FaceConverterPlayer[]> => {
	const players = (await idb.merged.players.getAll({ draftYear: year })).filter(
		(p) => p.draft.year === year,
	);

	const looks = await getPlayerFaces(players.map((p) => ({ pid: p.pid })));

	return players
		.map((p) => {
			const look = looks[`${p.pid}:`];
			return {
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`.trim(),
				photo: p.imgURL || p.faceSourceURL || undefined,
				converted: !p.imgURL && !!p.faceSourceURL,
				face: p.face,
				colors: look?.colors,
				jersey: look?.jersey,
				tid: look?.tid,
				season: look?.season,
				draftRound: p.draft.round,
				draftPick: p.draft.pick,
			};
		})
		.sort((a, b) => {
			// Drafted players in pick order, then undrafted by name.
			const ra = a.draftRound > 0 ? a.draftRound : 99;
			const rb = b.draftRound > 0 ? b.draftRound : 99;
			return (
				ra - rb || a.draftPick - b.draftPick || a.name.localeCompare(b.name)
			);
		});
};

// PUT ONE SEASON'S FACE BACK, from the appearance gallery.
//
// Faces age on their own, most years change nothing, and the year one does is
// occasionally a year you would rather it had not. Everything needed to undo
// it is already in the history - see revertAppearance, which owns the rule -
// so this is the load, apply, save around it.
//
// Written through the cache like every other player edit, so the room sees it.
const revertPlayerFace = async ({
	pid,
	season,
}: {
	pid: number;
	season: number;
}) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		throw new Error("Player not found.");
	}

	// The season his live face belongs to - see common/playerAppearance.ts.
	const latestSeason = latestAppearanceSeason(p.ratings) ?? g.get("season");

	const reverted = revertAppearance({
		appearances: p.appearances,
		season,
		current: { face: p.face, imgURL: p.imgURL },
		latestSeason,
	});
	if (!reverted) {
		// Nothing changed that season - the button should not have been there.
		return;
	}

	p.appearances = reverted.appearances;
	if (reverted.current.face) {
		p.face = reverted.current.face;
	}
	// "" is how a player with no picture is stored (see player.generate), and
	// a look with no imgURL is exactly that rather than "leave the old one".
	p.imgURL = reverted.current.imgURL ?? "";
	await idb.cache.players.put(p);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const getPlayersNextWatch = (players: Player[]) => {
	const watchCounts = new Map<number, number>();
	for (const p of players) {
		const watch = p.watch ?? 0;
		const count = watchCounts.get(watch) ?? 0;
		watchCounts.set(watch, count + 1);
	}
	const mostCommonCurrentWatch = maxBy(
		Array.from(watchCounts.entries()),
		1,
	)![0];

	const nextWatch =
		(mostCommonCurrentWatch + 1) % (g.get("numWatchColors") + 1);

	if (nextWatch === 0) {
		return undefined;
	}

	return nextWatch;
};

const updatePlayersWatch = async ({
	pids,
	watch,
}: {
	pids: number[];
	watch?: number;
}) => {
	// Need to get all players to see what the new watch value should be!
	const players = await idb.merged.players.getAll({
		pids: Array.from(new Set(pids)),
	});

	if (players.length === 0) {
		return;
	}

	let nextWatch = watch ?? getPlayersNextWatch(players);
	if (nextWatch === 0) {
		// If we're clearing the watch list, watch value is 0, but we want to make it undefined in player object
		nextWatch = undefined;
	}

	for (const p of players) {
		// Only update players who changed
		if (p.watch !== nextWatch) {
			if (nextWatch === undefined) {
				delete p.watch;
			} else {
				p.watch = nextWatch;
			}
			await idb.cache.players.put(p);
		}
	}

	await Promise.all([
		toUI("crossTabEmit", [["updateWatch", getUpdateWatch(players)]]),
		toUI("realtimeUpdate", [["playerMovement", "watchList"]]),
	]);
};

const updatePlayingTime = async ({
	pid,
	ptModifier,
}: {
	pid: number;
	ptModifier: number;
}) => {
	const p = await idb.cache.players.get(pid);
	if (!p) {
		throw new Error("Invalid pid");
	}
	p.ptModifier = ptModifier;
	await idb.cache.players.put(p);
	lineupChanged(p.tid);

	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const updatePlayoffTeams = async (
	teams: {
		tid: number;
		cid: number;
		seed: number | undefined;
	}[],
) => {
	const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
	if (playoffSeries) {
		const { playIns, series } = playoffSeries;
		const byConf = await season.getPlayoffsByConf(g.get("season"));

		const findTeam = (seed: number, cid: number) => {
			// If byConf, we need to find the seed in the same conference, cause multiple teams will have this seed. Otherwise, can just check seed.
			const t = teams.find(
				(t) => seed === t.seed && (!byConf || cid === t.cid),
			);

			if (!t) {
				throw new Error("Team not found");
			}

			return t;
		};

		const tidsPlayoffs = new Set();

		const checkMatchups = (matchups: (typeof series)[0]) => {
			for (const matchup of matchups) {
				const home = findTeam(matchup.home.seed, matchup.home.cid);
				matchup.home.tid = home.tid;
				matchup.home.cid = home.cid;
				tidsPlayoffs.add(home.tid);
				if (matchup.away) {
					const away = findTeam(matchup.away.seed, matchup.away.cid);
					matchup.away.tid = away.tid;
					matchup.away.cid = away.cid;
					tidsPlayoffs.add(away.tid);
				}
			}
		};

		checkMatchups(series[0]!);

		if (playIns) {
			checkMatchups(playIns.flatMap((playIn) => playIn.slice(0, 2)));
		}

		await idb.cache.playoffSeries.put(playoffSeries);

		// Update schedule, since games might have changed
		await season.newSchedulePlayoffsDay();

		// Update teamSeasons, since playoffRoundsWon might need to be updated
		const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
			"teamSeasonsBySeasonTid",
			[[g.get("season")], [g.get("season"), "Z"]],
		);
		for (const teamSeason of teamSeasons) {
			const playoffRoundsWon = tidsPlayoffs.has(teamSeason.tid) ? 0 : -1;
			if (playoffRoundsWon !== teamSeason.playoffRoundsWon) {
				teamSeason.playoffRoundsWon = playoffRoundsWon;
				await idb.cache.teamSeasons.put(teamSeason);
			}
		}

		await toUI("realtimeUpdate", [["playoffs"]]);
	}
};

const updateTeamInfo = async ({
	teams: newTeams,
	from,
}: {
	teams: {
		tid: number;
		cid?: number;
		did: number;
		region: string;
		name: string;
		abbrev: string;
		imgURL?: string;
		imgURLSmall?: string;
		pop: number | string;
		stadiumCapacity: number | string;
		colors: [string, string, string];
		jersey: string;
		disabled?: boolean;
		// A city on the map, or "" for the region's own.
		homeCity?: string;
	}[];
	from: "manageTeams" | "manageConfs";
}) => {
	const teams = await idb.cache.teams.getAll();

	const newTeamsByTid = groupByUnique(newTeams, "tid");

	const changesDisabled = teams.some((t) => {
		const newTeam = newTeamsByTid[t.tid];
		return newTeam !== undefined && !!newTeam.disabled !== !!t.disabled;
	});
	if (
		changesDisabled &&
		!PHASES_WHERE_TEAMS_CAN_BE_DISABLED.has(g.get("phase"))
	) {
		throw new Error("Teams can't be enabled or disabled in this phase.");
	}

	for (const t of teams) {
		const newTeam = newTeamsByTid[t.tid];
		if (!newTeam) {
			// manageConfs doesn't include disabled teams, on purpose
			if (from === "manageConfs" && t.disabled) {
				continue;
			} else {
				throw new Error(`New team not found for tid ${t.tid}`);
			}
		}

		if (newTeam.did !== undefined) {
			const divs = g.get("divs");
			const newDiv = divs.find((div) => div.did === newTeam.did) ?? divs[0];
			t.did = newDiv.did;
			t.cid = newDiv.cid;
		}

		t.region = newTeam.region;
		t.name = newTeam.name;
		t.abbrev = newTeam.abbrev;

		for (const key of ["imgURL", "imgURLSmall"] as const) {
			if (Object.hasOwn(newTeam, key)) {
				t[key] = newTeam[key];
				if (typeof t[key] === "string") {
					t[key] = helpers.stripBbcode(t[key]);
				}
			}
		}

		t.colors = newTeam.colors;
		t.jersey = newTeam.jersey;

		if (newTeam.homeCity !== undefined) {
			const text = newTeam.homeCity.trim();
			const city = text === "" ? undefined : findCity(text);
			if (text !== "" && city === undefined) {
				throw new Error(`Unknown city: ${text}`);
			}
			// Kept only when the region alone doesn't put the team there.
			if (city === undefined || city === findCity(t.region)) {
				delete t.homeCity;
			} else {
				t.homeCity = { region: t.region, city };
			}
		}

		t.pop =
			typeof newTeam.pop === "number"
				? newTeam.pop
				: helpers.localeParseFloat(newTeam.pop);
		t.stadiumCapacity =
			typeof newTeam.stadiumCapacity === "number"
				? Math.round(newTeam.stadiumCapacity)
				: Number.parseInt(newTeam.stadiumCapacity);

		const disableTeam = newTeam.disabled && !t.disabled;
		const enableTeam = !newTeam.disabled && t.disabled;

		t.disabled = !!newTeam.disabled;

		if (Number.isNaN(t.pop)) {
			throw new Error("Invalid pop");
		}

		if (Number.isNaN(t.stadiumCapacity)) {
			throw new Error("Invalid stadiumCapacity");
		}

		await idb.cache.teams.put(t);

		if (enableTeam) {
			await draft.genPicks();
			await draft.deleteLotteryResultIfNoDraftYet();

			if (t.tid === g.get("userTid")) {
				await league.setGameAttributes({
					gameOver: false,
				});
				await updateStatus();
				await updatePlayMenu();
			}
		} else if (disableTeam) {
			await team.disable(t.tid);
		}

		// Also apply team info changes to this season
		if (actualPhase() < PHASE.PLAYOFFS) {
			let teamSeason: TeamSeasonWithoutKey | undefined =
				await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
					t.tid,
					g.get("season"),
				]);

			if (enableTeam) {
				const prevSeason = await idb.cache.teamSeasons.indexGet(
					"teamSeasonsByTidSeason",
					[t.tid, g.get("season") - 1],
				);

				teamSeason = team.genSeasonRow(t, prevSeason);
			}

			if (teamSeason && !t.disabled) {
				teamSeason.cid = t.cid;
				teamSeason.did = t.did;
				teamSeason.region = t.region;
				teamSeason.name = t.name;
				teamSeason.abbrev = t.abbrev;
				teamSeason.imgURL = t.imgURL;
				teamSeason.imgURLSmall = t.imgURLSmall;
				teamSeason.colors = t.colors;
				teamSeason.jersey = t.jersey;
				teamSeason.pop = t.pop;
				teamSeason.stadiumCapacity = t.stadiumCapacity;

				if (teamSeason.imgURLSmall === "") {
					delete teamSeason.imgURLSmall;
				}

				await idb.cache.teamSeasons.put(teamSeason);
			}
		}

		if (t.imgURLSmall === "") {
			delete t.imgURLSmall;
		}
	}

	await league.setGameAttributes({
		teamInfoCache: getTeamInfoCache(teams),

		// numActiveTeams is only needed when enabling a disabled team, and numTeams should never be needed. But might as well do these every time just to be sure, because it's easy.
		numActiveTeams: teams.filter((t) => !t.disabled).length,
		numTeams: teams.length,
	});

	await league.updateMeta();
};

// Save (or clear) a team's custom basketball court style. Writes the whole-team
// record through the cache, so the change is captured and synced to the room -
// every device draws the same custom court.
// Pictures uploaded in the editor this time round that the court saved
// does not use (`uploaded`) are let go, as are any it no longer does.
const updateTeamCourt = async ({
	tid,
	court,
	uploaded,
}: {
	tid: number;
	court: CourtStyle | undefined;
	uploaded?: string[];
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error(`Team not found for tid ${tid}`);
	}
	const before = courtPictureIds(t.court);
	if (court === undefined || Object.keys(court).length === 0) {
		delete t.court;
	} else {
		t.court = court;
	}
	await idb.cache.teams.put(t);
	await prunePictures([...before, ...(uploaded ?? [])]);
	return { ok: true };
};

// Save (or clear) a football team's stadium and helmet for the 3D game (see
// StadiumLook, HelmetLook), through the cache, so every device in a
// multiplayer league draws them the same. (One not passed at all is left as
// it was.) Pictures uploaded on the page this time round that the stadium
// saved does not use (`uploaded`) are let go, as are any it no longer does.
const updateTeamStadium = async (args: {
	tid: number;
	stadium?: unknown;
	helmet?: unknown;
	uploaded?: string[];
}) => {
	const t = await idb.cache.teams.get(args.tid);
	if (!t) {
		throw new Error(`Team not found for tid ${args.tid}`);
	}
	const before = stadiumPictureIds(t.stadium);
	if ("stadium" in args) {
		const s = cleanStadium(args.stadium);
		if (s) {
			t.stadium = s;
		} else {
			delete t.stadium;
		}
	}
	if ("helmet" in args) {
		const h = cleanHelmet(args.helmet);
		if (h) {
			t.helmet = h;
		} else {
			delete t.helmet;
		}
	}
	await idb.cache.teams.put(t);
	await prunePictures([...before, ...(args.uploaded ?? [])]);
	return { ok: true };
};

// A picture for one of a court's slots, kept in the league (see
// courtPictures.ts): its id, for the court to name it by.
const storeCourtPicture = (url: string) => storePicture(url);

// The league's own score bug for the 3D game (see ScoreBugStyle) - or, with
// `tid`, that team's - or null for the default (a team's: the league's).
// Pictures and fonts it no longer uses, and any uploaded for it this time
// that it doesn't, are let go. A team's is written through the cache, so
// every device in a multiplayer league has it.
const updateScoreBug = async ({
	tid,
	bug,
	uploaded,
}: {
	tid?: number;
	bug: unknown;
	uploaded?: string[];
}) => {
	let parsed: ScoreBugStyle | null = null;
	if (bug !== null) {
		const p = parseScoreBug(bug);
		if (typeof p === "string") {
			throw new Error(p);
		}
		parsed = p;
	}
	if (tid !== undefined) {
		const t = await idb.cache.teams.get(tid);
		if (!t) {
			throw new Error(`Team not found for tid ${tid}`);
		}
		const before = scoreBugPictureIds(t.scoreBug);
		if (parsed) {
			t.scoreBug = parsed;
		} else {
			delete t.scoreBug;
		}
		await idb.cache.teams.put(t);
		await prunePictures([...before, ...(uploaded ?? [])]);
		return { ok: true };
	}
	const before = scoreBugPictureIds(g.get("scoreBug"));
	await league.setGameAttributes({ scoreBug: parsed });
	await prunePictures([...before, ...(uploaded ?? [])]);
	return { ok: true };
};

// The national networks' score bugs, saved whole (see NationalBroadcast).
// Pictures they no longer use, and any uploaded for them this time that
// they don't, are let go.
const updateNationalBroadcasts = async ({
	broadcasts,
	uploaded,
}: {
	broadcasts: unknown;
	uploaded?: string[];
}) => {
	const parsed = parseNationalBroadcasts(broadcasts);
	if (typeof parsed === "string") {
		throw new Error(parsed);
	}
	const before = (g.get("nationalBroadcasts") ?? []).flatMap(
		nationalPictureIds,
	);
	await league.setGameAttributes({ nationalBroadcasts: parsed });
	await prunePictures([...before, ...(uploaded ?? [])]);
	return { ok: true };
};

// A font for a score bug, kept in the league as its pictures are: its id.
const storeScoreBugFont = (url: string) => storePicture(url, FONT_TYPES);

// The league's court decals, saved whole (see CourtDecal). Pictures they no
// longer use, and any uploaded for them this time that they don't, are let
// go.
const updateCourtDecals = async ({
	decals,
	uploaded,
}: {
	decals: unknown;
	uploaded?: string[];
}) => {
	const parsed = parseCourtDecals(decals);
	if (typeof parsed === "string") {
		throw new Error(parsed);
	}
	const before = decalPictureIds(g.get("courtDecals") ?? []);
	await league.setGameAttributes({ courtDecals: parsed });
	await prunePictures([...before, ...(uploaded ?? [])]);
	return { ok: true };
};

// A team's home or away uniform for the 3D game, as a picture (a PNG data
// URL, at most this long), or none. The picture is stored once, by a hash of
// it, in the synced jerseySkins store - so it travels in the league file -
// and the team record keeps only its id. A picture no team wears any more is
// removed (a replay that wore it shows the team's current one instead). Or a
// link to a picture hosted elsewhere, the way team logos are: the team record
// keeps the link itself, and nothing goes in the store.
const JERSEY_SKIN_MAX = 700_000;
const JERSEY_LINK = /^https?:\/\/\S{1,2000}$/;
const setJerseySkin = async ({
	tid,
	side,
	url,
}: {
	tid: number;
	side: keyof JerseySkinIds;
	url: string | undefined;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error(`Team not found for tid ${tid}`);
	}
	let id: string | undefined;
	if (url !== undefined && JERSEY_LINK.test(url)) {
		id = url;
	} else if (url !== undefined) {
		if (url.length > JERSEY_SKIN_MAX) {
			throw new Error("Invalid picture");
		}
		id = await storePicture(url, /^data:image\/png;base64,[\w+/]+=*$/);
	}
	const old = t.jerseySkins?.[side];
	const skins: JerseySkinIds = { ...t.jerseySkins };
	if (id === undefined) {
		delete skins[side];
	} else {
		skins[side] = id;
	}
	if (skins.home === undefined && skins.away === undefined) {
		delete t.jerseySkins;
	} else {
		t.jerseySkins = skins;
	}
	await idb.cache.teams.put(t);
	if (old !== undefined && old !== id) {
		await prunePictures([old]);
	}
	return id;
};

// The pictures with these ids, by id - those there are.
const getJerseySkins = async (ids: string[]) => {
	const out: Record<string, string> = {};
	for (const id of ids) {
		// (A link is its own picture - and one written in, as an exhibition
		// game's are: see exhibitionLooks.ts.)
		if (JERSEY_LINK.test(id) || id.startsWith("data:")) {
			out[id] = id;
			continue;
		}
		const row = await pictureById(id);
		if (row) {
			out[id] = row.url;
		}
	}
	return out;
};

// The league's championship trophy (see leagueTrophy), drawable: for the
// banners it is on.
const getLeagueTrophy = async () => leagueTrophy();

// A team's banners in its own style (from Team Info: see
// common/realBanners.ts), for the pages that show its banners and retired
// numbers - everything it has hung, this season's title too. Undefined when
// it has no style of its own.
const getTeamBanners = async (tid: number) => {
	const t = await idb.cache.teams.get(tid);
	if (!t?.banners) {
		return undefined;
	}
	const looks = await takeArenaLooks(tid, g.get("season") + 1);
	if (!looks?.bannerStyle) {
		return undefined;
	}
	const imgURL = t.imgURL || t.imgURLSmall;
	return {
		looks,
		team: {
			abbrev: t.abbrev,
			region: t.region,
			name: t.name,
			colors: t.colors,
			...(imgURL ? { imgURL } : {}),
		},
	};
};

// Which jersey pictures players' portraits wear, by the look they're drawn
// in (see util/portraitJerseys.ts).
const getPortraitJerseys = async () => portraitJerseys();

// Save a team's uniform. The spec travels inside the same jersey string the
// Manage Teams dropdown writes, so it flows through season snapshots, sync and
// export like any preset - this just validates it and updates the current
// season's snapshot so the change shows immediately.
const updateTeamUniform = async ({
	tid,
	jersey,
}: {
	tid: number;
	jersey: string;
}) => {
	if (!isValidJersey(jersey)) {
		throw new Error("Invalid jersey");
	}
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error(`Team not found for tid ${tid}`);
	}
	t.jersey = jersey;
	await idb.cache.teams.put(t);

	if (actualPhase() < PHASE.PLAYOFFS && !t.disabled) {
		const teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[tid, g.get("season")],
		);
		if (teamSeason) {
			teamSeason.jersey = jersey;
			await idb.cache.teamSeasons.put(teamSeason);
		}
	}
	return { ok: true };
};

// Team Gear: what everybody on a team wears with its home uniform and its
// road one (see common/playerGear.ts) - kept to what it can be, and nothing
// kept where nothing is picked.
const updateTeamGear = async ({
	tid,
	gear,
}: {
	tid: number;
	gear: unknown;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error(`Team not found for tid ${tid}`);
	}
	const clean = cleanTeamGear(gear);
	if (clean) {
		t.gear = clean;
	} else {
		delete t.gear;
	}
	await idb.cache.teams.put(t);
	return { ok: true };
};

// Team Gear: the players' own picks (see common/playerGear.ts) taken off
// everybody on a team, so they all wear the team's. The players it was.
const resetTeamPlayersGear = async ({ tid }: { tid: number }) => {
	const pids = [];
	for (const p of await idb.cache.players.indexGetAll("playersByTid", tid)) {
		const gear = cleanPlayerGear(p.gear);
		if (
			p.gear !== undefined &&
			(gear === undefined || piecesOf(gear) !== undefined)
		) {
			// (His hand stays his own.)
			if (gear?.hand) {
				p.gear = { hand: gear.hand };
			} else {
				delete p.gear;
			}
			await idb.cache.players.put(p);
			pids.push(p.pid);
		}
	}
	return pids;
};

const updateConfsDivs = async ({
	confs,
	divs,
	teams,
}: {
	confs: Conf[];
	divs: Div[];
	teams: (Omit<Parameters<typeof updateTeamInfo>[0]["teams"][number], "cid"> & {
		cid: number;
	})[];
}) => {
	// The same consistency rules the editor checks before saving, so cid stays
	// the single source of truth however the data got here. See common/confs.ts.
	const problem = confsDivsTeamsProblem(confs, divs, teams);
	if (problem) {
		throw new Error(problem);
	}

	const currentTeams = await idb.cache.teams.getAll();
	for (const t of currentTeams) {
		if (t.disabled) {
			continue;
		}

		const info = teams.find((row) => row.tid === t.tid);
		if (!info) {
			throw new Error("Inconsistent teams");
		}
	}

	await league.setGameAttributes({ confs: confs as any, divs: divs as any });

	await updateTeamInfo({ teams, from: "manageConfs" });
};

const updateAwards = async (
	{
		college = false,
		...newAwards
	}: Pick<Awards, "awards" | "season"> & {
		// The college level's season (collegeLevel/awards.ts).
		college?: boolean;
	},
	conditions: Conditions,
): Promise<any> => {
	if (college) {
		await updateCollegeAwards(newAwards.season, newAwards.awards, conditions);
	} else {
		await updateAwardsCore(newAwards, conditions);
	}
};

// (An older version's name for the college level's.)
const updateCollegeAwardsApi = (
	newAwards: Pick<Awards, "awards" | "season">,
	conditions: Conditions,
) => updateAwards({ ...newAwards, college: true }, conditions);

const upgrade65Estimate = async () => {
	// cursor is null if there are no saved box scores. Using IDBObjectStore.count() is slower if there are a lot of games
	const cursor = await idb.league.transaction("games").store.openKeyCursor();
	if (!cursor) {
		return {
			numFeats: 0,
			numPlayoffSeries: 0,
		};
	}

	const [numFeats, numPlayoffSeries] = await Promise.all([
		idb.league.count("playerFeats"),
		idb.league.count("playoffSeries"),
	]);

	return {
		numFeats,
		numPlayoffSeries,
	};
};

const upgrade65 = async () => {
	console.time("upgrade65");
	const transaction = idb.league.transaction(
		["games", "playerFeats", "playoffSeries"],
		"readwrite",
	);
	await upgradeGamesVersion65({
		transaction,
		stopIfTooMany: false,
		lid: g.get("lid"),
	});
	console.timeEnd("upgrade65");
};

// Apply the contract from the Customize Player form, which is the player's current contract or contract demand. p.contracts must be the player's actual contracts, not the ones sent from the UI. contractSeasons is for a contract with different amounts in different seasons, starting at the first season that can still be edited.
const applyCustomizedContract = (
	p: PlayerWithoutKey,
	originalTid: number | undefined,
	contractInput: FlatContractInfo,
	contractSeasons: CustomizedContractSeasons | undefined,
) => {
	if (contractSeasons && contractSeasons.amounts.length === 0) {
		throw new Error("Contract must have at least one season");
	}

	const prevCurrentContract =
		originalTid !== undefined
			? getCurrentContract({
					contractDemand: p.contractDemand,
					contracts: p.contracts,
					tid: originalTid,
				})
			: undefined;

	// Retiring or moving off his team ends his contract, unless it was already fully paid. Nobody pays the rest of it.
	const endPrevCurrentContract = () => {
		if (prevCurrentContract) {
			endContract(prevCurrentContract, {
				season: g.get("season"),
				phase: g.get("phase"),
			});
		}
	};

	if (p.tid === PLAYER.RETIRED) {
		endPrevCurrentContract();
		return;
	}

	const setContractDemand = () => {
		if (contractSeasons) {
			throw new Error(
				"A contract demand can't have different amounts in different seasons",
			);
		}
		p.contractDemand = {
			...p.contractDemand,
			amount: contractInput.amount,
			exp: contractInput.exp,
		};
	};

	if (prevCurrentContract) {
		// Moving him off his team ends his contract. Otherwise, like if he's traded to another team or stays in a fantasy draft (see getCurrentContract), he keeps it.
		if (p.tid < 0 && p.tid !== originalTid) {
			setContractDemand();
			endPrevCurrentContract();
			return;
		}

		// Keep seasons that were already paid, and change the rest
		const firstEditableSeason = Math.max(
			prevCurrentContract.start,
			getContractStartSeason(),
		);
		const amounts = prevCurrentContract.amounts.slice(
			0,
			firstEditableSeason - prevCurrentContract.start,
		);

		if (contractSeasons) {
			checkContractSeasonsStart(contractSeasons, firstEditableSeason);
			amounts.push(...contractSeasons.amounts);
		} else {
			for (let s = firstEditableSeason; s <= contractInput.exp; s++) {
				amounts.push(contractInput.amount);
			}
		}

		if (amounts.length > 0) {
			prevCurrentContract.amounts = amounts;
		}
		return;
	}

	// Moving onto a team, so he needs a contract. A player who was already on a team without one is an unsigned draft pick, who keeps his contract demand.
	const fromTeam = originalTid !== undefined && originalTid >= 0;
	if (p.tid >= 0 && !fromTeam) {
		const contract = createContract({
			contract: contractSeasons
				? {
						amount: contractSeasons.amounts[0]!,
						exp: contractSeasons.start + contractSeasons.amounts.length - 1,
					}
				: contractInput,
			type: "unknown",
		});
		if (contractSeasons) {
			checkContractSeasonsStart(contractSeasons, contract.start);
			contract.amounts = contractSeasons.amounts;
		}
		addContract(p, contract);
		return;
	}

	// Free agent, draft prospect, or unsigned draft pick
	setContractDemand();
};

type CustomizedContractSeasons = {
	start: number;
	amounts: number[];
};

// The UI shows seasons starting from when the form was loaded, which could be out of date, like if the phase changed since then
const checkContractSeasonsStart = (
	contractSeasons: CustomizedContractSeasons,
	start: number,
) => {
	if (contractSeasons.start !== start) {
		throw new Error(
			`Contract seasons start in ${contractSeasons.start}, but the first season that can be edited is ${start}. Reload the page and try again.`,
		);
	}
};

const upsertCustomizedPlayer = async (
	{
		p: pInput,
		contractSeasons,
		originalTid,
		season,
		recomputePosOvrPot,
		nil,
	}: {
		p: PlayerWithoutKey & {
			// The contract fields in the form
			contract: FlatContractInfo;
		};

		// If the form has different amounts in different seasons
		contractSeasons: CustomizedContractSeasons | undefined;

		originalTid: number | undefined;
		season: number;
		recomputePosOvrPot: boolean;
		// A college player's: his NIL a year (thousands), at the school the
		// form names (p.school).
		nil?: number;
	},
	conditions: Conditions,
): Promise<number> => {
	const { contract: contractInput, ...p } = pInput;
	const inCollege = originalTid === PLAYER.COLLEGE && p.tid === PLAYER.COLLEGE;

	if (p.tid >= 0) {
		const t = await idb.cache.teams.get(p.tid);
		if (!t) {
			throw new Error("Invalid tid");
		}

		const jerseyNumber = helpers.getJerseyNumber(p);
		const hold = jerseyNumber
			? jerseyNumberHold(t, jerseyNumber, p.pid)
			: undefined;
		if (hold) {
			throw new Error(
				`Jersey number "${jerseyNumber}" is ${hold.type === "retiredJerseyNumber" ? "retired" : "pre-retired"} by the ${t.region} ${t.name}. Either un-retire it at Team > History or pick a new number.`,
			);
		}

		delete p.numPlayersTradedAwayNormalized;

		// When switching teams, reset some stuff, especially ptModifier
		if (p.tid !== originalTid) {
			p.numDaysFreeAgent = 0;
			p.gamesUntilTradable = 0;
			p.ptModifier = 1;
		}
	}

	// On the NBA calendar, the days the injury and trade wait come to.
	applyCalendarDays(p, await currentDayCount());

	// Contracts can't be edited directly in the UI, so use the current ones, which might have changed since the UI got them (like payments from games played)
	const prevPlayer =
		p.pid !== undefined ? await idb.merged.players.get(p.pid) : undefined;

	// Flag edited ratings, as an audit log for multiplayer leagues. Only the latest ratings row can be edited on the Customize Player page, and only in God Mode.
	if (prevPlayer) {
		const ratings = last(p.ratings);
		const prevRatings = last(prevPlayer.ratings);
		if (
			RATINGS.some((key) => (ratings as any)[key] !== (prevRatings as any)[key])
		) {
			ratings.godMode = true;
		}
	}
	p.contracts = prevPlayer ? helpers.deepCopy(prevPlayer.contracts) : [];
	if (inCollege) {
		// No contract in college: his NIL, and his school (God Mode).
		if (p.school) {
			if (!(await idb.cache.schools.get(p.school.sid))) {
				throw new Error("Invalid school");
			}
			const prevSid = prevPlayer?.school?.sid;
			if (prevSid !== undefined && prevSid !== p.school.sid) {
				p.school.joined = g.get("season");
				forgetSchoolAhead(prevSid);
			}
			if (nil !== undefined && Number.isFinite(nil)) {
				p.school.nil = Math.max(0, Math.round(nil));
			}
			if (!prevPlayer) {
				// Made in Create A Player: his class from his age.
				p.school.year0 = createdPlayerYear0(
					p.born.year,
					g.get("season"),
					g.get("phase") > PHASE.PLAYOFFS,
				);
				delete p.school.joined;
				p.draft.year = p.school.year0 + COLLEGE_SEASONS - 1;
				p.college = "";
			}
			// (Games played ahead with his old ratings are played again.)
			forgetSchoolAhead(p.school.sid);
		}
	} else {
		applyCustomizedContract(p, originalTid, contractInput, contractSeasons);
		updateOwedByTids(p);
	}

	// Handle making player a FA
	if (p.tid === PLAYER.FREE_AGENT && originalTid !== PLAYER.FREE_AGENT) {
		// applyCustomizedContract already ended his contract
		player.addToFreeAgents(
			p,
			await getNumPlayersTradedAwayNormalizedAll(),
			"noContractToEnd",
		);
	}

	p.imgURL = helpers.stripBbcode(p.imgURL);

	// His gear, kept to what it can be - nothing picked, nothing kept.
	const gear = cleanPlayerGear(p.gear);
	if (gear) {
		p.gear = gear;
	} else {
		delete p.gear;
	}

	// Fix draft and ratings season
	if (p.tid === PLAYER.UNDRAFTED) {
		if (p.draft.year < season) {
			p.draft.year = season;
		}

		// Once a new draft class is generated, if the next season hasn't started, need to bump up year numbers
		if (p.draft.year === season && actualPhase() >= PHASE.RESIGN_PLAYERS) {
			p.draft.year += 1;
		}

		last(p.ratings).season = p.draft.year;
	} else if (p.tid !== PLAYER.RETIRED) {
		p.retiredYear = Infinity;

		// If a player was a draft prospect (or some other weird shit happened), ratings season might be wrong
		last(p.ratings).season = g.get("season");
	}

	// If player was retired, add ratings (but don't develop, because that would change ratings)
	if (originalTid === PLAYER.RETIRED && p.tid !== PLAYER.RETIRED) {
		if (g.get("season") - last(p.ratings).season > 0) {
			player.addRatingsRow(p);
		}
	}

	// If player is now retired, check HoF eligibility
	if (
		typeof p.pid === "number" &&
		p.tid === PLAYER.RETIRED &&
		originalTid !== PLAYER.RETIRED
	) {
		await player.retire(p as Player, conditions, {
			forceHofNotification: true,
		});
	}

	// Recalculate player pos, ovr, pot, and values if necessary
	const originalPot = last(p.ratings).pot;
	await player.develop(p, 0);
	if (!recomputePosOvrPot) {
		// Make sure not to randomly change pot if it was not necessary (no ratings/age change, and in non-basketball sports no pos change).
		// Why do this here, rather than just calling develop only if this stuff changed? Because develop handles PlayerRatings.pos being set to the right value too, and that can change in BBGM even if no ratings change.
		last(p.ratings).pot = originalPot;
		followRatingsTillDrafted(p);
	}
	await player.updateValues(p);

	if (p.tid >= 0 && p.tid !== originalTid) {
		if (!p.transactions) {
			p.transactions = [];
		}
		p.transactions.push({
			season: g.get("season"),
			phase: g.get("phase"),
			tid: p.tid,
			type: "godMode",
		});
	}

	// Fill in player names for relatives
	const relatives: Relative[] = [];

	const getInverseType = (type: Player["relatives"][number]["type"]) => {
		let type2: typeof type;
		if (type === "father") {
			type2 = "son";
		} else if (type === "son") {
			type2 = "father";
		} else {
			type2 = "brother";
		}

		return type2;
	};

	const ensureRelationExists = async (
		p: Player,
		p2: Player,
		type: Player["relatives"][number]["type"],
	) => {
		const type2 = getInverseType(type);

		let name = p.firstName;
		if (p.lastName) {
			name += ` ${p.lastName}`;
		}

		const existingRelation = p2.relatives.find(
			(rel) => rel.type === type2 && rel.pid === p.pid,
		);
		if (existingRelation) {
			// We found relation! Make sure name is correct
			if (name !== existingRelation.name) {
				existingRelation.name = name;
				await idb.cache.players.put(p2);
			}
		} else {
			// Need to add this relation
			p2.relatives.push({
				type: type2,
				pid: p.pid,
				name,
			});
			await idb.cache.players.put(p2);
		}
	};

	for (const rel of p.relatives) {
		const p2 = await idb.merged.players.get(rel.pid);

		if (p2) {
			rel.name = p2.firstName;
			if (p2.lastName) {
				rel.name += ` ${p2.lastName}`;
			}
		}

		if (rel.name !== "") {
			// This will keep names of deleted players too, just not blank entries
			relatives.push(rel);
		}
	}

	p.relatives = relatives;

	if (prevPlayer) {
		// Any relation in here that is no longer in p should be deleted in the corresponding player too
		for (const prevRel of prevPlayer.relatives) {
			const currentRel = p.relatives.find(
				(rel) => rel.type === prevRel.type && rel.pid === prevRel.pid,
			);
			if (!currentRel) {
				// prevRel has been deleted!
				const p2 = await idb.merged.players.get(prevRel.pid);
				if (p2) {
					p2.relatives = p2.relatives.filter(
						(rel) =>
							!(
								rel.type === getInverseType(prevRel.type) &&
								rel.pid === prevPlayer.pid
							),
					);
					await idb.cache.players.put(p2);
				}
			}
		}

		// If the injury was added in this edit, do some stuff depending on what the previous injury was
		const editedInjuryType = p.injury.type !== prevPlayer.injury.type;
		const editedInjuryGames =
			p.injury.gamesRemaining !== prevPlayer.injury.gamesRemaining;
		if (editedInjuryType || editedInjuryGames) {
			void recordInjuryForensics({
				source: "edit",
				detail: `p${p.pid} ${p.firstName} ${p.lastName} ${prevPlayer.injury.gamesRemaining}(${prevPlayer.injury.type}) > ${p.injury.gamesRemaining}(${p.injury.type})`,
			});

			let lastInjuriesEntry = p.injuries.at(-1);
			if (lastInjuriesEntry?.type !== prevPlayer.injury.type) {
				// If somehow injuries does not contain the previous injury, ignore it
				lastInjuriesEntry = undefined;
			}

			// Was the injury type changed, or just the duration of injury?
			if (editedInjuryType) {
				// Adjust prevInjuriesEntry, since that old injury no longer applies and it healed prematurely
				if (lastInjuriesEntry) {
					lastInjuriesEntry.games -= prevPlayer.injury.gamesRemaining;
					if (lastInjuriesEntry.days !== undefined) {
						lastInjuriesEntry.days = Math.max(
							0,
							lastInjuriesEntry.days - (prevPlayer.injury.daysRemaining ?? 0),
						);
					}
					adjustGamesOut(
						lastInjuriesEntry,
						undefined,
						prevPlayer.injury.gamesOut,
					);
					if (lastInjuriesEntry.games <= 0) {
						// Injury was edited before any days were simmed
						p.injuries.pop();
					}
				}

				if (p.injury.type !== "Healthy") {
					p.injuries.push({
						season: g.get("season"),
						games: p.injury.gamesRemaining,
						...(p.injury.daysRemaining !== undefined
							? { days: p.injury.daysRemaining }
							: {}),
						...(p.injury.gamesOut !== undefined
							? { gamesOut: { ...p.injury.gamesOut } }
							: {}),
						type: p.injury.type,
					});
				}
			} else {
				// Only the duration of injury was changed, so adjust lastInjuriesEntry to reflect that
				if (lastInjuriesEntry) {
					const extraGames =
						p.injury.gamesRemaining - prevPlayer.injury.gamesRemaining;
					lastInjuriesEntry.games += extraGames;
					if (lastInjuriesEntry.days !== undefined) {
						lastInjuriesEntry.days = Math.max(
							0,
							lastInjuriesEntry.days +
								(p.injury.daysRemaining ?? 0) -
								(prevPlayer.injury.daysRemaining ?? 0),
						);
					}
					adjustGamesOut(
						lastInjuriesEntry,
						p.injury.gamesOut,
						prevPlayer.injury.gamesOut,
					);
					if (lastInjuriesEntry.games <= 0) {
						// Injury was edited before any days were simmed
						p.injuries.pop();
					}
				}
			}
		}
	}

	if (p.tid >= 0) {
		let jerseyNumber = p.jerseyNumber;
		if (jerseyNumber === undefined && actualPhase() <= PHASE.PLAYOFFS) {
			// If no specified jersey number and it's during the season
			jerseyNumber = await player.genJerseyNumber(p);
		}
		if (jerseyNumber !== undefined) {
			// Update stats row if necessary
			player.setJerseyNumber(p, jerseyNumber);

			// Extra write so genJerseyNumber sees it
			await idb.cache.players.put(p);

			// If jersey number is the same as a teammate, edit the teammate's
			const conflicts = (
				await idb.cache.players.indexGetAll("playersByTid", p.tid)
			).filter((p2) => p2.pid !== p.pid && p2.jerseyNumber === jerseyNumber);
			for (const conflict of conflicts) {
				const newJerseyNumber = await player.genJerseyNumber(conflict);
				player.setJerseyNumber(conflict, newJerseyNumber);
				await idb.cache.players.put(conflict);
			}
		}
	}

	// A college player is saved under his school's tid when he's on its
	// roster (the form names the college level PLAYER.COLLEGE).
	if (inCollege) {
		placeCollegePlayer(p as Player);
	}

	// Save to database, adding pid if it doesn't already exist
	await idb.cache.players.put(p);

	// Only after pid is known - update current relatives
	for (const rel of p.relatives) {
		const p2 = await idb.merged.players.get(rel.pid);

		if (p2) {
			await ensureRelationExists(p as Player, p2, rel.type);
		}
	}

	// In case a player was injured or moved to another team
	await recomputeLocalUITeamOvrs();

	// @ts-expect-error
	return p.pid;
};

const clearTrade = async (
	type: "all" | "other" | "user" | "keepUntradeable",
) => {
	await trade.clear(type);
	await toUI("realtimeUpdate", []);
};

// Other teams in the trade being put together
const changeTradeTeams = async ({
	teams,
	turnedDown,
}: {
	teams: TradeTeams;
	turnedDown: number[];
}) => {
	await trade.changeTeams(teams, turnedDown);
	await toUI("realtimeUpdate", []);
};

const proposeTrade = async (forceTrade: boolean, conditions: Conditions) => {
	const { accepted, message, undo, offered } = {
		offered: undefined,
		...(await trade.propose(forceTrade)),
	};
	await toUI("realtimeUpdate", []);

	let undoKey;
	if (undo) {
		undoKey = local.undoLog.add(undo, [
			"advanceDay",
			"leagueChange",
			"newPhase",
		]);
	}

	return {
		accepted,
		message,
		offered,
		undoKey,
	};
};

const dropTradeOffer = async (hash: string) => {
	await trade.dropOffer(hash);
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const toggleColaOptOut = async () => {
	const t = await idb.cache.teams.get(g.get("userTid"));
	assertDefined(t);

	if (t.draftLottery?.type === "cola") {
		if (t.draftLottery.optOut) {
			delete t.draftLottery.optOut;
		} else {
			t.draftLottery.optOut = true;
		}
	} else {
		// Should never happen
		t.draftLottery = {
			type: "cola",
			chances: 0,
			optOut: true,
		};
	}
	await idb.cache.teams.put(t);

	await toUI("realtimeUpdate", [["draftLottery"]]);
};

// God Mode: trading open again after the deadline (or shut again). A setting
// like any other, not a change of phase, so any device can make it and it
// syncs as an ordinary edit. Cleared by the next phase change.
const setTradesAfterDeadline = async (tradesAfterDeadline: boolean) => {
	await league.setGameAttributes({ tradesAfterDeadline });
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

// God Mode (Danger Zone): what the smart CPU does as re-signing or the
// preseason opens, run now - for a league that switched Smart CPU on after
// that: as the preseason opens, a last day of signings (every team looks),
// then the trade market. In season, up to the deadline, the trade market
// alone - one more on deadline day, say (owner, 2026-11-27). The signings
// and trades made.
const smartMarketNow = async () => {
	if (!smartVanillaOn() || !smartOnDemandPhase()) {
		return undefined;
	}
	let signed = 0;
	if (g.get("phase") === PHASE.PRESEASON) {
		const pool = async () =>
			(await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT))
				.length;
		const before = await pool();
		await freeAgents.autoSign({ everyTeam: true });
		signed = Math.max(0, before - (await pool()));
	}
	const made = await smartTradeOnDemand();
	await toUI("realtimeUpdate", [["playerMovement"]]);
	return { signed, trades: made.length };
};

const randomizeContracts = async () => {
	await randomizeContractsCore();
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

const toggleTradeDeadline = async () => {
	const currentPhase = g.get("phase");
	if (currentPhase === PHASE.AFTER_TRADE_DEADLINE) {
		await league.setGameAttributes({
			phase: PHASE.REGULAR_SEASON,
			tradesAfterDeadline: false,
		});

		await updatePlayMenu();
		await toUI("realtimeUpdate", [["newPhase"]]);
	} else if (currentPhase === PHASE.REGULAR_SEASON) {
		await league.setGameAttributes({
			phase: PHASE.AFTER_TRADE_DEADLINE,
			tradesAfterDeadline: false,
		});

		// Delete scheduled trade deadline
		const schedule = await season.getSchedule();
		const tradeDeadline = schedule.find((game) =>
			isTradeDeadline(game.homeTid, game.awayTid),
		);
		if (tradeDeadline) {
			await season.deleteScheduledTradeDeadline(tradeDeadline.gid);
		}

		await updatePlayMenu();
		await toUI("realtimeUpdate", [["newPhase"]]);
	}
};

const tradeCounterOffer = async () => {
	const response = await trade.makeItWorkTrade();
	await toUI("realtimeUpdate", []);
	return response;
};

const fitTradeCap = async (put: {
	tids: number[];
	pids: number[];
	dpids: number[];
}) => {
	const response = await trade.fitCapTrade(put);
	await toUI("realtimeUpdate", []);
	return response;
};

const updateTrade = async (teams: TradeTeams) => {
	await trade.updatePlayers(teams);
	await toUI("realtimeUpdate", []);
};

const validatePointsFormula = (pointsFormula: string) => {
	if (pointsFormula !== "") {
		new PointsFormulaEvaluator(pointsFormula);
	}
};

const validatePlayoffSettings = ({
	numRounds,
	numPlayoffByes,
	numActiveTeams,
	playIn,
	playoffsByConf,
	confs,
}: {
	numRounds: number;
	numPlayoffByes: number;
	numActiveTeams: number | undefined;
	playIn: boolean;
	playoffsByConf: boolean;
	confs: GameAttributesLeague["confs"];
}) => {
	const byConf = getPlayoffsByConfFromSettings({
		playoffsByConf,
		confs,
	});

	season.validatePlayoffSettings({
		numRounds,
		numPlayoffByes: season.getNumPlayoffByes({ numPlayoffByes, byConf }),
		numActiveTeams,
		playIn,
		byConf,
	});
};

// For the user's team, available everywhere from the navbar. On the college side, tid is the user's school.
const getRosterComposition = (tid: number | undefined) => {
	return team.getRosterComposition(tid ?? g.get("userTid"));
};

const getSavedTrade = async (hash: string) => {
	const value = await idb.cache.savedTrades.get(hash);

	// Use 1 and 0 rather than boolean for consistency with watch list, and in case we want to add more trade lists in the future
	return value ? 1 : 0;
};

const setSavedTrade = async ({
	saved,
	hash,
	tid,
}: {
	saved: number;
	hash: string;
	tid: number;
}) => {
	if (saved !== 0) {
		await idb.cache.savedTrades.put({ hash, tid });
	} else {
		await idb.cache.savedTrades.delete(hash);
	}

	await toUI("realtimeUpdate", [["savedTrades"]]);
};

const clearSavedTrades = async (hashes: string[]) => {
	for (const hash of hashes) {
		await idb.cache.savedTrades.delete(hash);
	}

	await toUI("realtimeUpdate", [["savedTrades"]]);
};

// Normally use season.setSchedule, but this skips various checks and saves exactly what the user has edited
const setScheduleFromEditor = async ({
	regenerated,
	schedule,
}: {
	regenerated: boolean;
	schedule: View<"scheduleEditor">["schedule"];
}) => {
	if (regenerated) {
		// It's the regular season with 0 games played and we're allowed to regenerate the schedule (see canRegenerateSchedule). In that case, season.newSchedule uses the latest settings for numGames/numGamesConf/numGamesDiv/divs, both because that's what the user would want (tweaking schedule settings) and because numGamesConf/numGamesDiv are currently not wrapped. So if we know numGames or divs has changed for next season, we need to update the setting for those (and also confs for consistency) to apply to this season.
		// Originally I added this so updateClinchedPlayoffs would work correctly, but now updateClinchedPlayoffs uses the actual upcoming schedule rather than (numGames - GP) so this shouldn't affect that now. TBH I'm not sure if this matters for other things, but probably it does for something at least!
		const season = g.get("season");
		const toAdjust = ["numGames", "divs", "confs"] as const;
		for (const key of toAdjust) {
			const value = g.getRaw(key);
			if (value.length > 1) {
				const updated = helpers.deepCopy(value);

				const lastValue = updated.at(-1)!;
				if (lastValue.start === season + 1) {
					// We need to update! Either change last entry to current season, or delete 2nd-last entry and overwrite 2nd-last one with current value (if 2nd-last entry was only for this season).

					const secondLastValue = updated.at(-2)!;
					if (secondLastValue.start === season) {
						updated.pop();
						secondLastValue.value = lastValue.value;
					} else {
						lastValue.start = season;
					}

					await idb.cache.gameAttributes.put({
						key,
						value: updated,
					});
					g.setWithoutSavingToDB(key, updated);
				}
			}
		}
	}

	await idb.cache.schedule.clear();
	await idb.cache.schedule.addAll(
		schedule
			.filter(
				(game) => game.type !== "placeholder" && game.type !== "completed",
			)
			// (Tips set again, by the nights as edited.)
			.map((game) => omit(game, ["gid", "type", "tip"])),
	);
	await setTips();

	// This is needed in case the upcoming game was edited/deleted
	await initUILocalGames();
};

// For the Multiplayer page's team picker: the teams under multi-team-mode control
// (from userTids), which one this device is currently acting as, and whether
// multi-team mode is even set up yet.
// (Connected, this device also keeps up what the room holds besides the
// league's changes, roomKeeper.ts.)
const connectOnlineLeague = async (
	options: Parameters<typeof connectSharedLeague>[0],
) => {
	const session = await connectSharedLeague(options);
	if (session.connected) {
		const { firebaseConfig, keys, server } = options;
		const code = options.code.trim();
		void (async () => {
			await keepRoom(code, firebaseConfig);
			if (server && keys?.device) {
				await startOnServer(server, code, keys.device);
			}
		})();
	}
	return session;
};
const disconnectOnlineLeague = () => {
	stopKeepingRoom();
	return disconnectSharedLeague();
};

const getSyncTeams = async () => {
	const userTids = g.get("userTids");
	const allTeams = await idb.cache.teams.getAll();
	// (In a league with a server, whoever may look at another may at any.)
	const teams = (
		simmedByServer()
			? orderBy(
					allTeams.filter((t) => !t.disabled && !isSchoolTid(t.tid)),
					["region", "name"],
				)
			: userTids
					.map((tid) => allTeams.find((t) => t.tid === tid))
					.filter((t) => t !== undefined)
	).map((t) => ({ tid: t.tid, region: t.region, name: t.name }));
	return {
		teams,
		userTid: g.get("userTid"),
		multiTeamMode: teams.length > 1,
	};
};

// Set this device's ready state: ready through step `untilStep` of the stage
// up, or null to clear, and whether the next trade a person's team makes takes
// it back. Cloud-only write; the shared ready doc drives the advance. (A bare
// step is what a page from before the trade box sends.)
const draftSetReady = async (
	arg: number | null | { untilStep: number | null; unreadyOnTrade?: boolean },
) => {
	if (arg !== null && typeof arg === "object") {
		await setDraftReady(arg.untilStep, arg.unreadyOnTrade);
	} else {
		await setDraftReady(arg);
	}
	return { ok: true };
};

// Publish this team's free-agency board (ranked FA pids). Cloud-only write;
// boards resolve when the FA day advances (see faBoard.ts).
const faBoardSet = async (wants: FaWants) => {
	await setFaBoard(wants);
	return { ok: true };
};

// User-attached images (see common/types.ts Image). Stored in the synced
// `images` cache store; writes are captured and shared to every device in a
// room automatically (the store has no sync-specific handling). A player's
// gallery is every image tagging that pid; a team's is every image with its tid.
const getImages = async (filter: {
	pid?: number;
	tid?: number;
}): Promise<Image[]> => {
	const all = await idb.cache.images.getAll();
	const filtered = all.filter((image) => {
		if (filter.pid !== undefined) {
			return image.playerIds.includes(filter.pid);
		}
		if (filter.tid !== undefined) {
			return image.tid === filter.tid;
		}
		return true;
	});
	// Newest first.
	return filtered.sort((a, b) => b.at - a.at);
};

const upsertImage = async (image: Image) => {
	await idb.cache.images.put(image);
};

const deleteImage = async (id: string) => {
	await idb.cache.images.delete(id);
};

// Set a player's primary display image (imgURL) - e.g. "use this gallery image
// as the profile picture". idb.merged + cache.put works for retired players too
// (they aren't held in the cache), mirroring updatePlayerWatch.
const setPlayerImage = async ({
	pid,
	imgURL,
}: {
	pid: number;
	imgURL: string;
}) => {
	const p = await idb.merged.players.get(pid);
	if (!p) {
		throw new Error("Invalid pid");
	}
	p.imgURL = helpers.stripBbcode(imgURL);
	await idb.cache.players.put(p);
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

// Set a team's primary logo (imgURL or the small variant), mirroring how
// updateTeamInfo propagates a logo change: onto the team, the current-season
// row the roster page reads, and the teamInfoCache game attribute.
const setTeamImage = async ({
	tid,
	imgURL,
	small,
}: {
	tid: number;
	imgURL: string;
	small?: boolean;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		throw new Error("Invalid tid");
	}
	const cleaned = helpers.stripBbcode(imgURL);
	if (small) {
		t.imgURLSmall = cleaned;
	} else {
		t.imgURL = cleaned;
	}
	await idb.cache.teams.put(t);

	if (actualPhase() < PHASE.PLAYOFFS) {
		const teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[tid, g.get("season")],
		);
		if (teamSeason && !t.disabled) {
			if (small) {
				teamSeason.imgURLSmall = t.imgURLSmall;
			} else {
				teamSeason.imgURL = t.imgURL;
			}
			if (teamSeason.imgURLSmall === "") {
				delete teamSeason.imgURLSmall;
			}
			await idb.cache.teamSeasons.put(teamSeason);
		}
	}

	const teams = await idb.cache.teams.getAll();
	await league.setGameAttributes({
		teamInfoCache: orderBy(teams, "tid").map((t2) => ({
			abbrev: t2.abbrev,
			disabled: t2.disabled,
			imgURL: t2.imgURL,
			imgURLSmall: t2.imgURLSmall === "" ? undefined : t2.imgURLSmall,
			name: t2.name,
			region: t2.region,
		})),
	});
	await toUI("realtimeUpdate", [["team"]]);
};

// The current league's sync checkpoint, embedded in full league exports: the
// room fingerprint this file belongs to plus the change-log position its data
// already includes. A re-import that keeps everything can then join its room
// and catch up from here, instead of replaying the entire room history.
const getSyncCheckpoint = async (): Promise<
	{ leagueId: string; watermark: number } | undefined
> => {
	const lid = g.get("lid");
	if (typeof lid !== "number") {
		syncDebugLog("export:checkpoint", { outcome: "no-lid" });
		return undefined;
	}
	const metaLeague = await idb.meta.get("leagues", lid);
	if (!metaLeague?.syncLeagueId) {
		// The exporting league was never bound to a room, so there's no checkpoint
		// to embed - a re-import will replay from zero. This is the usual reason an
		// "already up to date" export still catches up from the beginning.
		syncDebugLog("export:checkpoint", {
			outcome: "no-syncLeagueId",
			hasMeta: !!metaLeague,
			syncWatermark: metaLeague?.syncWatermark ?? 0,
		});
		return undefined;
	}
	// The live engine's position is fresher than the (debounced) meta row.
	const engine = getSyncEngine();
	const connectedSeq =
		getConnectedLid() === lid ? (engine?.getPersistedSeq() ?? 0) : 0;
	const watermark = Math.max(metaLeague.syncWatermark ?? 0, connectedSeq);
	if (watermark <= 0) {
		syncDebugLog("export:checkpoint", {
			outcome: "zero-watermark",
			syncLeagueId: metaLeague.syncLeagueId,
			metaWatermark: metaLeague.syncWatermark ?? 0,
			connectedSeq,
		});
		return undefined;
	}
	syncDebugLog("export:checkpoint", {
		outcome: "ok",
		leagueId: metaLeague.syncLeagueId,
		watermark,
		metaWatermark: metaLeague.syncWatermark ?? 0,
		connectedSeq,
	});
	return { leagueId: metaLeague.syncLeagueId, watermark };
};

// The saved play-by-play of a live-simmed game (for rewatching), or undefined
// if none exists. Reads the cache first (a game live-simmed this session), then
// disk (older games, or a replay synced in from another device).
const getLiveGamePlayByPlay = async (gid: number) => {
	if (typeof gid !== "number" || Number.isNaN(gid)) {
		return undefined;
	}
	let row = await idb.cache.liveGamePlayByPlay.get(gid);
	if (!row) {
		try {
			row = await (idb.league as any).get("liveGamePlayByPlay", gid);
		} catch {
			// Store missing / read failed - no replay.
		}
	}
	return row?.playByPlay;
};

// A saved replay's plays, for its box score laid out as a game recap (see
// LiveGame/gamecast/GameRecap): the events and the box score they start
// from - the same pair the live game plays from, so the page lists the
// plays exactly as the replay shows them, and works out who did what in
// each quarter.
// A team's colors, for its banner on a page (see TeamBanner).
const getTeamColorsUI = async (tid: number) => getTeamColors(tid);
// Every team's colors, by tid (see useAllTeamColors).
const getAllTeamColorsUI = async () => {
	const out: Record<number, string[]> = {};
	for (const t of await idb.cache.teams.getAll()) {
		out[t.tid] = t.colors;
	}
	return out;
};

const getReplayFeed = async (gid: number) => {
	const playByPlay = await getLiveGamePlayByPlay(gid);
	if (!Array.isArray(playByPlay) || playByPlay.length === 0) {
		return undefined;
	}
	const out = await playbackOf(gid, playByPlay);
	if (!out) {
		return undefined;
	}
	let shots: number[] | undefined;
	try {
		const row =
			(await idb.cache.liveGamePlayByPlay.get(gid)) ??
			(await (idb.league as any).get("liveGamePlayByPlay", gid));
		// (As this device last watched it again, if it has - see
		// saveReplayShots.)
		shots = replayShotsHere.get(gid) ?? row?.shots;
	} catch {
		// No chart.
	}
	return { ...out, shots };
};

// A game to stage ahead in 3D (see court3d/ahead.ts), as its page will have
// it: one on now on the league's clock as it's watched live, any other as its
// replay. `later`: on now, and its plays aren't here yet - the device that
// simmed it is still putting them up.
const getCourtFeed = async (gid: number) =>
	liveClockGame(gid) === undefined
		? getReplayFeed(gid)
		: ofClockGame(gid, liveFeedOf);

// A game on now on the league's clock, followed or not, as its own page would
// have it: a smaller picture of it on today's page (ui LiveGame/SideGames.tsx)
// has all that the big one does. Undefined: it isn't on.
const getLiveGame = async (gid: number) =>
	liveClockGame(gid) === undefined
		? undefined
		: ofClockGame(gid, ({ playByPlay, boxScore }) =>
				loadLiveGame({
					gid,
					playByPlay,
					// (loadLiveGame empties it to play into.)
					boxScore: helpers.deepCopy(boxScore),
				}),
			);

const ofClockGame = async <T>(
	gid: number,
	make: (
		payload: NonNullable<Awaited<ReturnType<typeof clockGamePayload>>>,
	) => Promise<T>,
) => {
	await clockGamesWritten();
	try {
		const payload = await clockGamePayload(gid);
		return payload ? await make(payload) : ("later" as const);
	} catch (error) {
		// (The connection, as like as not.)
		console.error("3D: a live game's plays", error);
		return "later" as const;
	}
};

// A finished game's best plays, for its page.
const getTopPlays = (gid: number) => topPlaysOf(gid);

// A draft prospect's scouting report.
const getProspectReport = (pid: number) => prospectReport(pid);

// The News Feed's days before the ones on the page.
const getEarlierNews = ({
	before,
	...inputs
}: Parameters<typeof newsPage>[0] & { before: number }) =>
	newsPage(inputs, before);

// A game's recap plays (see core/game/saveRecapReels.ts), to play back in 3D
// the way a replay is. (`whole`: and the whole game, if the row kept it -
// for each play shown as it happened in it; a recap that stages each play
// from its own possession has no use for it.)
// (`year`: only what the plays of the year kept of it - common/yearPlays.ts.)
// (`scout`: its plays for its draft prospects' reports instead - see
// collegeLevel/scouting.ts.)
const getRecapFeed = async (
	ask:
		| number
		| { gid: number; whole?: boolean; year?: boolean; scout?: boolean },
) => {
	const {
		gid,
		whole = true,
		year = false,
		scout = false,
	} = typeof ask === "number" ? { gid: ask } : ask;
	const row =
		year || scout ? await idb.cache.recapReels.get(gid) : await recapRowOf(gid);
	if (!row) {
		return undefined;
	}
	if (scout) {
		const out = row.scout && (await playbackOf(gid, row.scout.events));
		return out ? { ...out, plays: row.scout!.plays } : undefined;
	}
	const out = await playbackOf(gid, row.reel.events);
	if (!out) {
		return undefined;
	}
	// The whole game, if the row kept it (see common/recapGame.ts): each play
	// shown as it happened in it.
	let game: unknown[] | undefined;
	if (whole && row.game !== undefined) {
		try {
			const read = JSON.parse(await decompressSerialized(row.game));
			game = Array.isArray(read) ? read : undefined;
		} catch (error) {
			console.error("Recap game unreadable; its plays staged alone", error);
		}
	}
	return { ...out, plays: row.reel.plays, ...(game ? { game } : {}) };
};

// The night's games with recap plays, the biggest first, as their graphics
// need them.
const getNightlyRecap = async ({
	season,
	day,
	college,
	gid,
}: {
	season: number;
	day: number;
	// The college level's night (the college Daily Schedule's day).
	college?: boolean;
	// This game's with them, if its story stands alone.
	gid?: number;
}) => nightlyRecap({ season, day, college, gid });

// A game's play-by-play (all of it, or some) with the box score it plays
// into in 3D: as everyone looked that night, in the building as it was, under
// its broadcast's score bug.
const playbackOf = async (gid: number, playByPlay: any[]) => {
	const game = await idb.merged.games.get(gid);
	if (!game) {
		return undefined;
	}
	const boxScore = helpers.deepCopy(game);
	let allStars;
	if (boxScore.teams[0].tid === -1 || boxScore.teams[1].tid === -1) {
		allStars = await idb.merged.allStars.get(boxScore.season);
		if (!allStars) {
			return undefined;
		}
	}
	const out = await boxScoreToLiveSim({
		allStars,
		boxScore,
		confetti: false,
		playByPlay,
	});
	// (Played again on its box score in 3D: as everyone looked that night,
	// in the building as it was - see liveGame.)
	const then = await looksThatNight(gid, boxScore);
	if (then) {
		(out.initialBoxScore as any).replayLooks = then.looks;
	}
	// (Each man's hand, as on the live game page - see putHands.)
	if (__SPORT === "basketball") {
		try {
			await putHands(out.initialBoxScore as any, then?.looks, boxScore.season);
		} catch (error) {
			console.error("Failed to load hands", error);
		}
	}
	(out.initialBoxScore as any).arena =
		then?.looks.arena ??
		(await takeArenaLooks(
			boxScore.teams[0].tid,
			boxScore.season,
			boxScore.site,
			__SPORT === "basketball"
				? await replayBuilding(boxScore.teams[0].tid, boxScore.season)
				: {},
			boxScore.teams[1].tid,
		));
	// A college game's: one of the college networks', what kind of game it
	// is over it, and a tournament game's seeds (as on the live game page -
	// views/liveGame.ts).
	const college = isSchoolTid(boxScore.teams[0].tid);
	(out.initialBoxScore as any).scoreBug = await resolveScoreBug(
		(college
			? await collegeBroadcastOf(boxScore as any)
			: await nationalBroadcastOf(boxScore)
		)?.scoreBug ??
			(await scoreBugOfGame(
				boxScore.teams,
				__SPORT === "basketball"
					? await replayTeamBugs(boxScore, then?.looks)
					: undefined,
			)),
	);
	if (college) {
		try {
			(out.initialBoxScore as any).bugLine = await collegeBugLine(
				boxScore as any,
			);
		} catch (error) {
			console.error(error);
		}
		await addTourney(out.initialBoxScore as any);
	}
	return {
		events: out.events,
		initialBoxScore: out.initialBoxScore,
	};
};

// The shots of a game watched in 3D, where the court had them (see
// LiveGame/gamecast/shots.ts), kept with its saved replay for the shot chart
// on its box score. The court stages a game the same every time, but a newer
// version of it can stage it differently - so a game watched AGAIN keeps
// where this watching had them too, for the chart to match what was just
// seen. But only here, and only till the page is closed (`replay`): the
// replay's row is shared, and writing it sent the whole of it - the game's
// play-by-play - up to the league again, for every game anyone watched
// again after any change to the court. Watching a replay uploads nothing.
const replayShotsHere = new Map<number, number[]>();
const REPLAY_SHOTS_KEPT = 50;
const saveReplayShots = async ({
	gid,
	shots,
	replay,
}: {
	gid: number;
	shots: number[];
	replay?: boolean;
}) => {
	if (
		typeof gid !== "number" ||
		!Array.isArray(shots) ||
		shots.length === 0 ||
		shots.length > 20000 ||
		!shots.every((x) => Number.isInteger(x))
	) {
		return;
	}
	if (replay) {
		replayShotsHere.delete(gid);
		replayShotsHere.set(gid, shots);
		for (const old of replayShotsHere.keys()) {
			if (replayShotsHere.size <= REPLAY_SHOTS_KEPT) {
				break;
			}
			replayShotsHere.delete(old);
		}
		return;
	}
	// (This device's own live sim, still playing: held till it is over.)
	if (gid === local.liveSimGid) {
		liveShotsHeld.set(gid, shots);
		return;
	}
	await writeReplayShots(gid, shots);
};
// The court stages a game a part at a time (see court3d/parts.ts), and its
// shots come with each part - so a live sim's are held here and written into
// its replay once, when the game is over on this screen (see onLiveSimOver).
// Written as each part came, the whole row went up again at every quarter.
const liveShotsHeld = new Map<number, number[]>();
const writeHeldShots = async (gid: number | undefined) => {
	const shots = gid === undefined ? undefined : liveShotsHeld.get(gid);
	if (gid === undefined || shots === undefined) {
		return;
	}
	liveShotsHeld.delete(gid);
	try {
		await writeReplayShots(gid, shots);
	} catch (error) {
		console.error("Saving the game's shots failed", error);
	}
};
const writeReplayShots = async (gid: number, shots: number[]) => {
	let row = await idb.cache.liveGamePlayByPlay.get(gid);
	if (!row) {
		try {
			row = await (idb.league as any).get("liveGamePlayByPlay", gid);
		} catch {
			return;
		}
	}
	if (
		!row ||
		(Array.isArray(row.shots) &&
			row.shots.length === shots.length &&
			row.shots.every((x: number, i: number) => x === shots[i]))
	) {
		return;
	}
	await idb.cache.liveGamePlayByPlay.put({ ...row, shots });
};

// The chat that happened while a game was live-simmed, saved alongside its
// replay so re-watching shows the conversation at the moments it happened.
const getLiveGameChat = async (gid: number) => {
	if (typeof gid !== "number" || Number.isNaN(gid)) {
		return [];
	}
	let row = await idb.cache.liveGamePlayByPlay.get(gid);
	if (!row) {
		try {
			row = await (idb.league as any).get("liveGamePlayByPlay", gid);
		} catch {
			// Store missing / read failed - no chat.
		}
	}
	return row?.chat ?? [];
};

// Cheap existence check for a saved replay (used to decide whether to show the
// "Watch replay" button) - avoids loading the whole play-by-play payload.
// The night a game's story is told in (nightlyRecap.ts), if it has one: a
// recent night's, or one Auto-Save Stories kept.
const gameStoryNight = async (
	gid: number,
): Promise<{ season: number; day: number; college: boolean } | undefined> => {
	if (__SPORT !== "basketball") {
		return undefined;
	}
	const reel = await idb.cache.recapReels.get(gid);
	const row = reel && !reel.year ? reel : await idb.merged.gameStories.get(gid);
	if (!row || (await getLiveGate())?.hidden.has(gid)) {
		return undefined;
	}
	const college = isCollegeGid(gid);
	return {
		season: row.season,
		day: college ? shownCollegeDay(row.season, row.day) : row.day,
		college,
	};
};

const hasLiveGameReplay = async (gid: number) => {
	if (typeof gid !== "number" || Number.isNaN(gid)) {
		return false;
	}
	if (await idb.cache.liveGamePlayByPlay.get(gid)) {
		return true;
	}
	try {
		const key = await (idb.league as any).getKey("liveGamePlayByPlay", gid);
		return key !== undefined;
	} catch {
		return false;
	}
};

// THE GAMES THIS DEVICE IS LIKELY TO WATCH NEXT, for its 3D court to stage
// while nothing else is on (see court3d/ahead.ts), the likeliest first (see
// util/courtGamesAhead.ts), of the league's last night of games - each that
// has its replay saved, which its page is played from. Its own team is the
// one this device has (userTid); in a league shared with league-mates the
// other users' teams (userTids) are theirs.
// (`live`: the games on now on the league's clock, as its page shows them.)
const courtGamesAhead = async (
	live: readonly number[] = [],
): Promise<number[]> => {
	if (__SPORT !== "basketball" || g.get("lid") === undefined) {
		return [];
	}
	const season = g.get("season");
	const games = (await idb.cache.games.getAll()).filter(
		(game) => game.season === season,
	);
	let lastDay = -Infinity;
	for (const game of games) {
		lastDay = Math.max(lastDay, game.day ?? -Infinity);
	}
	const gids = gamesLikeliestWatched(
		games.filter((game) => game.day === lastDay),
		g.get("userTid"),
		getSyncEngine() !== undefined ? [] : g.get("userTids"),
		getOfferedBroadcastPayload()?.gid,
		live,
	);
	const out: number[] = [];
	for (const gid of gids) {
		// (On now: its plays are with the room - see clockLive.ts.)
		if (liveClockGame(gid) !== undefined || (await hasLiveGameReplay(gid))) {
			out.push(gid);
		}
	}
	return out;
};

// The day's games still to be played, this team's first: who is in each, for
// their 3D heads to be made before it is watched (see court3d/headsAhead.ts).
const courtGamesNext = async () => {
	if (__SPORT !== "basketball" || g.get("lid") === undefined) {
		return [];
	}
	const mine = new Set([g.get("userTid"), ...g.get("userTids")]);
	const games = (await season.getSchedule(true)).filter(
		(game) => game.homeTid >= 0 && game.awayTid >= 0,
	);
	const rank = (game: { homeTid: number; awayTid: number }) =>
		mine.has(game.homeTid) || mine.has(game.awayTid) ? 0 : 1;
	const teamOf = async (tid: number) => {
		const t = await idb.cache.teams.get(tid);
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		return {
			tid,
			region: t?.region,
			name: t?.name,
			abbrev: t?.abbrev,
			colors: t?.colors,
			players: players.map(({ pid }) => ({ pid })),
		};
	};
	return Promise.all(
		games
			.sort((a, b) => rank(a) - rank(b))
			.map(async ({ gid, homeTid, awayTid }) => ({
				gid,
				season: g.get("season"),
				teams: [await teamOf(homeTid), await teamOf(awayTid)],
			})),
	);
};

// Toggle worker-side sync debug logging (see debugLog.ts). Driven by the UI at
// startup from the localStorage key "syncDebugLog".
const setSyncDebugLoggingApi = async (enabled: boolean) => {
	setSyncDebugLogging(!!enabled);
	return { ok: true };
};

// This device's 3D switches, kept with each game it sims (see
// util/courtRatings.ts).
const setCourtSwitchesApi = async (switches: CourtSwitches) => {
	setCourtSwitches(switches);
};

// Heartbeat this device's live lottery-reveal position to the room (it just
// ran the lottery / revealed another pick). Cloud-only write.
const lotteryRevealUpdate = async (update: {
	active: boolean;
	season?: number;
	revealed?: number;
	startedAt?: number;
}) => {
	await publishLotteryRevealState(update);
	return { ok: true };
};

// Auto play on the league's own server, as its commissioner sets it. Whether it
// is set.
const setServerAutoPlay = async (
	autoPlay: CommissionerAutoPlay,
	conditions: Conditions,
) => {
	const why = await askServerForAutoPlay(autoPlay);
	if (why !== undefined) {
		logEvent(
			{ type: "error", text: why, saveToDb: false, persistent: true },
			conditions,
		);
	}
	return why === undefined;
};

const giveMoreTime = async (key: string | undefined) => {
	await askServerForMoreTime(key);
};

// Register this device for phone push notifications. The FCM token is obtained
// on the UI thread (Cloud Messaging can't run in a worker) and handed here so we
// can store it - alongside this device's team and display name - in the room's
// members list, which the Cloud Function reads to deliver pushes.
const registerPushToken = async ({
	token,
	name,
}: {
	token: string;
	name: string;
}) => {
	const engine = getSyncEngine();
	if (!engine) {
		throw new Error(
			"Connect to a shared league before enabling notifications.",
		);
	}
	await engine.registerMember({
		fcmToken: token,
		// The caller doesn't ask for a name, so don't let a blank one overwrite
		// the one this device already resolved.
		name: name.trim() === "" ? engine.localName : name,
		tid: g.get("userTid"),
	});
	return { ok: true };
};

// This device's display name in shared rooms. Blank means "use the team I
// manage", which is what an unconfigured device does.
const getSyncDeviceName = async () => {
	// Resolved rather than read off the engine, so the sync page can show what
	// the fallback WOULD be before this device has ever connected - which is
	// exactly when someone is looking at this field.
	return {
		stored: (await loadSyncDeviceName()) ?? "",
		effective: await resolveSyncLocalName(),
	};
};

const setSyncDeviceName = async (name: string) => {
	const trimmed = name.trim();
	if (trimmed === "") {
		await idb.meta.delete("attributes", "syncDeviceName");
	} else {
		await idb.meta.put("attributes", trimmed, "syncDeviceName");
	}
	// Applies immediately to a live room, and is picked up at connect otherwise.
	await refreshSyncLocalName();
	sayNameInRoom();
	return { ok: true };
};

// The Speed Log page (Tools): the college speed log, and wiping it.
const speedLogState = getSpeedLog;
const speedLogClear = clearSpeedLog;
// The college level turned on in this league (League Settings' Turn On
// College): the schools and their rosters at once in a preseason, as a new
// college league gets them. Any other time collegeLevel itself waits for the
// next preseason (collegeLevelPending, collegePreseason), so nothing college
// runs in a season the schools aren't in. It can't be turned off.
// Sim-authority locked (actionLabels.ts): it writes every school and
// thousands of players.
const turnOnCollegeLevel = async () => {
	if (__SPORT !== "basketball" || g.get("college")) {
		throw new Error("College can't be turned on in this league");
	}
	if (!g.get("collegeLevel") && !g.get("collegeLevelPending")) {
		// A real players league's draft classes run free from here: real
		// prospects go to college, progress and declare like anyone else
		// (Alex, 2026-12-08). The setting can still be switched back.
		const free = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
		).some((p) => p.real)
			? { collegeReplaceRealClasses: true }
			: {};
		if (g.get("phase") === PHASE.PRESEASON) {
			const t0 = performance.now();
			await league.setGameAttributes({ collegeLevel: true, ...free });
			await enableCollegeLevelNow();
			speedLogLine(
				`College level turned on: ${((performance.now() - t0) / 1000).toFixed(1)} s`,
			);
		} else if (
			g.get("phase") === PHASE.REGULAR_SEASON ||
			g.get("phase") === PHASE.AFTER_TRADE_DEADLINE
		) {
			// The pro season under way: the college one starts now and plays
			// up to today (catchUpCollegeSeason), the play menu held till it's
			// done, as in a phase change.
			const t0 = performance.now();
			await lock.set("newPhase", true);
			await updatePlayMenu();
			await updateStatus("Catching up college...");
			try {
				await league.setGameAttributes({ collegeLevel: true, ...free });
				const nights = await catchUpCollegeSeason(async (done, of) => {
					await updateStatus(
						`Catching up college ${Math.round((100 * done) / of)}%`,
					);
				});
				speedLogLine(
					`College level turned on, caught up ${nights} college nights: ${((performance.now() - t0) / 1000).toFixed(1)} s`,
				);
			} finally {
				await lock.set("newPhase", false);
				await updatePlayMenu();
				await updateStatus();
			}
		} else {
			await league.setGameAttributes({ collegeLevelPending: true, ...free });
			speedLogLine("College level turned on, starts next preseason");
		}
		// (A reload before the cache's own flush would lose it all.)
		await idb.cache.flush();
		await toUI("realtimeUpdate", [["gameAttributes"]]);
	}
	return {
		pending: !!g.get("collegeLevelPending"),
		schools: (await idb.cache.schools.getAll()).length,
	};
};
// Whether League Settings shows "starts next preseason" in place of the
// button.
const collegeLevelPendingNow = async () => !!g.get("collegeLevelPending");
// League Settings' College History (collegeLevel/history.ts): the seasons it
// can go back to and how far it's got, if the league has any.
const collegeHistoryState = async () => {
	const info = collegeHistoryInfo();
	if (!info) {
		return;
	}
	const plan = info.plan;
	return {
		first: info.first,
		to: info.to,
		...(plan ? { from: plan.from, next: plan.next } : {}),
	};
};
// Plays College History's next season (starting it from `from` if it hasn't
// started), the play menu held while it does, as in a phase change.
// Sim-authority locked (actionLabels.ts): it writes thousands of players.
const playCollegeHistorySeason = async ({ from }: { from?: number }) => {
	if (lock.get("newPhase") || local.autoPlayUntil || sim.isActive()) {
		throw new Error("Wait for the game to finish what it's doing first.");
	}
	const t0 = performance.now();
	await lock.set("newPhase", true);
	await updatePlayMenu();
	let plan;
	try {
		const season = g.get("collegeHistory")?.next ?? from;
		await updateStatus(`College ${season ?? ""}...`);
		plan = await playCollegeHistoryNow(from, async (done, of) => {
			await updateStatus(
				`College ${season ?? ""} ${Math.round((100 * done) / of)}%`,
			);
		});
		speedLogLine(
			`College History ${plan.next - 1}: ${((performance.now() - t0) / 1000).toFixed(1)} s`,
		);
	} finally {
		await lock.set("newPhase", false);
		await updatePlayMenu();
		await updateStatus();
	}
	await toUI("realtimeUpdate", [["playerMovement", "gameAttributes"]]);
	return { from: plan.from, to: plan.to, next: plan.next };
};
// League Settings' Fix Recruit Stars, in a league whose schools arrived
// before the stars they started with were given as one class
// (collegeLevel/starsRepair.ts): shown while it needs it. Sim-authority
// locked (actionLabels.ts): it rewrites thousands of players.
const fixCollegeStars = async () => {
	const fixed = await fixCollegeStarsNow();
	await toUI("realtimeUpdate", [["playerMovement", "gameAttributes"]]);
	return fixed;
};
// League Settings' Fix College Classes, in a real players league whose
// college classes were made before made-up prospects stopped stacking on the
// real draft classes (collegeLevel/classesFit.ts): shown while it needs it.
// Sim-authority locked (actionLabels.ts): it rewrites players.
const fitCollegeClasses = async () => {
	const fitted = await fitCollegeClassesNow();
	await toUI("realtimeUpdate", [["playerMovement", "gameAttributes"]]);
	return fitted;
};

// Marks the worker as busy (which spins the logo in the UI) while function runs. For slow things.
const whileWorkerBusy =
	<Args extends unknown[], Return>(cb: (...args: Args) => Promise<Return>) =>
	(...args: Args) =>
		lock.whileWorkerBusy(() => cb(...args));

const api = {
	actions,
	awardSettings,
	eightyTwoZeroDraft,
	exhibitionGame,
	leagueFileUpload,
	playMenu,
	toolsMenu,
	undoLog,
	main: {
		acceptContractNegotiation,
		speedLogState,
		speedLogClear,
		turnOnCollegeLevel: whileWorkerBusy(turnOnCollegeLevel),
		collegeLevelPendingNow,
		collegeHistoryState,
		playCollegeHistorySeason: whileWorkerBusy(playCollegeHistorySeason),
		collegeStarsNeedFix,
		fixCollegeStars: whileWorkerBusy(fixCollegeStars),
		collegeClassesNeedFit,
		fitCollegeClasses: whileWorkerBusy(fitCollegeClasses),
		standingsThrough,
		addTeam,
		advancedPlayerSearch,
		allStarDraftAll,
		allStarDraftOne,
		allStarDraftUser,
		allStarDraftReset,
		allStarDraftSetPlayers,
		allStarGameNow,
		allowCrossingNextSimStop,
		autoSortRoster,
		beforeView,
		cancelContractNegotiation,
		changeProgs,
		changeProgsBulk,
		checkAccount: checkAccount2,
		checkSyncReady,
		checkParticipationAchievement,
		clearInjuries,
		clearSavedTrades,
		claimSyncAuthority,
		clearNotes,
		clearPlayerSeasonRecaps,
		clearTrade,
		clearWatchList,
		connectSharedLeague: connectOnlineLeague,
		createLeague: whileWorkerBusy(createLeague),
		changeTradeTeams,
		deleteOldData: whileWorkerBusy(deleteOldData),
		deleteScheduledEvent,
		deleteScheduledEvents,
		disconnectSharedLeague: disconnectOnlineLeague,
		discardUnsavedProgress,
		draftLottery,
		draftSetReady,
		draftBoardSet,
		draftPause,
		draftPickFor,
		draftTakeBack,
		faBoardSet,
		getImages,
		upsertImage,
		deleteImage,
		setPlayerImage,
		setTeamImage,
		draftUser,
		dunkGetProjected,
		dunkSetControlling,
		contestSetPlayers,
		dunkSimNext,
		dunkUser,
		evalOnWorker,
		exportDraftClass,
		getExportFilename,
		exportPlayerAveragesCsv,
		exportPlayerGamesCsv,
		generateFace: generateFace2,
		getAutoPlayPreview,
		getClockDay,
		notifyNightWaits,
		generateJerseyFace,
		getAutoPos,
		getAutoSimSafety: getSimSafety,
		getBornLoc,
		getPlayerFaces,
		getPlayerTradingCards,
		getCardTemplates,
		getDefaultInjuries,
		getDefaultJerseyNumbers,
		getDefaultNewLeagueSettings,
		getDefaultTragicDeaths,
		getDiamondInfo,
		getJerseyNumberConflict,
		getLeagueInfo,
		getLeagueName,
		getLeagues,
		getLiveGameChat,
		getLiveGamePlayByPlay,
		getReplayFeed,
		getCourtFeed,
		getLiveGame,
		courtGamesAhead,
		courtGamesNext,
		getRecapFeed,
		getEarlierNews,
		getLatestHeadlines: latestHeadlines,
		getTopPlays,
		getProspectReport,
		getNightlyRecap,
		getPlayerAllTime,
		getPlayerPantheon,
		getTradeTrees,
		getSeasonReview,
		getTeamColorsUI,
		getAllTeamColorsUI,
		gameStoryNight,
		hasLiveGameReplay,
		getDraftClock,
		getHeadlineScene,
		getPressConference,
		getTeamDay,
		getTeamDayScene,
		saveReplayShots,
		saveTradingBlock,
		liveSimBlocksDaySim,
		getGoatBreakdown,
		getNegotiationProps,
		getNumPlayoffTeams,
		getPlayerGraphStat,
		getPlayersCommandPalette,
		getLocal,
		getPlayerBioInfoDefaults,
		getPlayerSelectedStats,
		getPlayerTeamStats,
		sportsbookLive,
		sportsbookLiveGame,
		sportsbookPlaceBet,
		sportsbookPlaceBetSlip,
		sportsbookParlayLinks,
		sportsbookSettle,
		trivia82Options,
		trivia82Simulate,
		triviaNewGrid,
		triviaGridCatalog,
		triviaCustomGrid,
		triviaPlayerCard,
		triviaPlayerProfile,
		triviaPublishScores,
		triviaRemoteScores,
		triviaFaces,
		triviaNewTeamRound,
		triviaTeamCatalog,
		triviaSpinQuestion,
		collegeRecruitAction: collegeRecruitActionApi,
		collegeApplyForJob,
		collegeSchoolRecruitAction,
		collegeFollowSchool,
		setCollegeWatchOnly,
		collegeStayAction: collegeStayActionApi,
		collegeRetentionAction: collegeRetentionActionApi,
		collegeSignWalkOn,
		collegeExportDraftClass: collegeExportDraftClassApi,
		collegeSetLinkedLeague,
		collegeSendToLinkedLeague: collegeSendToLinkedLeagueApi,
		collegeSetAutoRecruit: collegeSetAutoRecruitApi,
		getPlayerWatch,
		getProjectedAttendance,
		getRandomCollege,
		getRandomCountry,
		getRandomInjury,
		getRandomJerseyNumber,
		getRandomName,
		getRandomRatings,
		getRandomTeams,
		getPlayersForScheduledEvents,
		getRosterComposition,
		getSavedTrade,
		getTradeHistoryDump,
		getDayGamesForRecap,
		getSeasonRecapData,
		getPlayerRecapData,
		filePlayerSeasonRecaps,
		fileTeamSeasonRecaps,
		getSyncActivity,
		getSyncCheckpoint,
		getSyncDebugSnapshot,
		getSyncStatus,
		getSyncTeams,
		lookInLeague,
		joinLeague: whileWorkerBusy(joinLeague),
		joinServerLeague: whileWorkerBusy(joinServerLeague),
		getLeagueAgain: whileWorkerBusy(getLeagueAgain),
		getDeviceSaves: (lid: number) => deviceSaves.of(lid),
		openDeviceSave: whileWorkerBusy(openDeviceSave),
		rewindLeague: whileWorkerBusy(askServerToRewind),
		readyForLink,
		letGoOfTeam,
		takeTeam,
		askOfPeople,
		connectDiscord,
		disconnectDiscord,
		setGmAlerts,
		whoIsHere,
		getSyncDeviceName,
		setSyncDeviceName,
		deleteSyncRoom,
		endLeagueOnServer,
		lotteryRevealUpdate,
		publishAutoPlayState,
		setServerAutoPlay,
		giveMoreTime,
		resyncSharedLeague,
		reportUnsyncedDays,
		pushUnsyncedDays,
		applySyncRepair,
		getTeamGraphStat,
		getTradeMood,
		getTradingBlockOffers,
		getUntilFreeAgencyWarning,
		ping,
		prefetchRealPlayerStats,
		handleUploadedDraftClass,
		getLeagueDatabaseName,
		noteCourtUp,
		idbCacheFlush,
		importPlayers,
		importPlayersGetReal,
		incrementTradeProposalsSeed,
		init,
		initGold,
		loadRetiredPlayers,
		markSyncRequired,
		ovr,
		proposeTrade,
		dropTradeOffer,
		linkPreview,
		liveBoxAt,
		ratingsStatsPopoverInfo,
		sendLiveChatMessage,
		reSignAll,
		realtimeUpdate,
		refreshSyncUIState,
		setSyncPageAway,
		gamesOnScreen,
		syncNudge,
		regenerateDraftClass,
		regenerateSchedule,
		registerPushToken,
		releasePlayer,
		expandVote,
		relocateVote,
		cloneLeague: whileWorkerBusy(cloneLeague),
		removeLeague,
		removePlayers,
		reorderDepthDrag,
		reorderDraftDrag,
		reorderRosterDrag,
		resetPlayingTime,
		revertTrade,
		revertTransaction: revertTransactionApi,
		simIntrasquadGame,
		retiredJerseyNumberDelete,
		randomizeContracts,
		retiredJerseyNumberUpsert,
		preRetireJerseyNumber,
		runBeforeGlobal,
		runBeforeLeague,
		setForceWin,
		setForceWinAll,
		setGOATFormula,
		setAutoSave,
		setNote,
		setSavedTrade,
		setScheduleFromEditor,
		setSyncDebugLogging: setSyncDebugLoggingApi,
		setCourtSwitches: setCourtSwitchesApi,
		setTeamFinancesPlan,
		setUserTidLocal,
		setUserTeamCoarse,
		updateExpansionDraftSetup,
		advanceToPlayerProtection,
		autoProtect,
		cancelExpansionDraft,
		updateProtectedPlayers,
		startExpansionDraft,
		startFantasyDraft,
		switchTeam,
		takeControlTeam,
		threeSimNext,
		toggleColaOptOut,
		toggleTradeDeadline,
		setTradesAfterDeadline,
		smartMarketNow,
		tradeCounterOffer,
		fitTradeCap,
		onLiveSimOver,
		liveWatchAlive,
		clearUp,
		liveFollowPreview,
		updateLiveBroadcast,
		endLiveBroadcast,
		setAllLiveOpen,
		liveWatchFree: async (_: undefined, conditions: Conditions) =>
			liveWatchFree(conditions),
		followedLiveGame,
		// (Going to a game by itself.)
		hopLiveGame: (gid: number) => watchLiveBroadcast(gid, true),
		watchLiveBroadcast,
		answerLiveOffer,
		leaveLiveBroadcast,
		updateAwards,
		updateCollegeAwards: updateCollegeAwardsApi,
		updateBudget,
		updateConfsDivs,
		updateDefaultSettingsOverrides,
		socialAccountCreate,
		socialAccountRemove,
		socialAccountReset,
		socialAccountSave,
		socialAccountsBatch,
		updateGameAttributes,
		updateGameAttributesGodMode,
		updateKeepRosterSorted,
		updateRestInGarbageTime,
		updateRotation,
		updateKeyboardShortcuts,
		updateLeague,
		updateMultiTeamMode,
		updateOptions,
		updatePlayThroughInjuries,
		updateSimAtTip,
		revertPlayerFace,
		updatePlayerFace,
		updatePlayerFaces,
		faceConverterClasses,
		faceConverterClass,
		faceConverterReset,
		faceConverterSetPhoto,
		updatePlayerUntouchable,
		updatePlayerWatch,
		updatePlayersWatch,
		updatePlayingTime,
		updatePlayoffTeams,
		updateTeamCourt,
		updateTeamStadium,
		storeCourtPicture,
		updateCourtDecals,
		updateScoreBug,
		updateNationalBroadcasts,
		storeScoreBugFont,
		updateTeamGear,
		resetTeamPlayersGear,
		updateTeamUniform,
		setJerseySkin,
		getJerseySkins,
		getLeagueTrophy,
		getTeamBanners,
		getPortraitJerseys,
		updateTeamInfo,
		applyRealTeamInfoNow: applyRealTeamInfoNowApi,
		refreshRealTeamInfo: refreshRealTeamInfoApi,
		realTeamInfoListed,
		applyRealPlayerPhotosNow,
		realPlayerPhotosListed,
		applyRealGearNow: applyRealGearNowApi,
		realGearListed,
		applyRealHandsNow,
		realHandsListed,
		schoolInfoListed,
		updateSchoolInfo,
		updateCollegeConfs: updateCollegeConfsApi,
		updateTrade,
		upgrade65,
		upgrade65Estimate,
		upsertCustomizedPlayer,
		upsertScheduledEvent,
		validatePointsFormula,
		validatePlayoffSettings,
	},
};

export default api;

export type WorkerAPICategory = keyof typeof api;

registerGlobal({ api });
