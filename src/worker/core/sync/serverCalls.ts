// WHO MAY ASK FOR WHAT in a league with a server of its own: every call a page
// can make of the worker (worker/index.ts), for the device, which sends the
// server the ones that change the league (leagueServer.ts), and for the server,
// which does them (server/calls.ts). Pure data, like actionLabels.ts.
//
// - A GM's: a move for the team (or the school) that is theirs. The server
//   checks each one against whose device it came from (server/moves.ts has the
//   checks, one a call).
// - A mod's: what keeps the league moving, and nothing else of what the device
//   in charge of simming could do.
// - A commissioner's: the rest of that, and whatever rewrites the league for
//   everybody.
// - Here: nothing in it is the league's. It runs on the device, and what it
//   writes stays there. (With those in skipCapture.ts.)
//
// One that is nowhere in here is a commissioner's: the server never does
// something for a GM that nobody has thought about.

import type { OwnAttributes } from "../../../common/leagueServer.ts";
import { areModSettings } from "../../../common/modSettings.ts";
import {
	ACTIONS_SIM_AUTHORITY_LOCKED,
	ALLSTAR_SIM_AUTHORITY_LOCKED,
	isSimAuthorityLockedCall,
	PLAY_MENU_SIM_AUTHORITY_EXEMPT,
} from "./actionLabels.ts";
import { isChangesetSuppressedCall } from "./skipCapture.ts";

const GMS = new Set([
	"actions.simGame",
	"actions.liveGame",
	"main.acceptContractNegotiation",
	"main.autoProtect",
	"main.autoSortRoster",
	"main.cancelContractNegotiation",
	"main.collegeApplyForJob",
	"main.collegeFollowSchool",
	"main.collegeRecruitAction",
	"main.collegeRetentionAction",
	"main.collegeSchoolRecruitAction",
	"main.collegeSetAutoRecruit",
	"main.collegeSignWalkOn",
	"main.collegeStayAction",
	"main.draftBoardSet",
	"main.draftSetReady",
	"main.draftUser",
	"main.dropTradeOffer",
	"main.faBoardSet",
	"main.preRetireJerseyNumber",
	"main.proposeTrade",
	"main.reSignAll",
	"main.releasePlayer",
	"main.reorderDepthDrag",
	"main.reorderRosterDrag",
	"main.resetPlayingTime",
	"main.resetTeamPlayersGear",
	"main.retiredJerseyNumberDelete",
	"main.retiredJerseyNumberUpsert",
	"main.setJerseySkin",
	"main.setNote",
	"main.setTeamImage",
	"main.sportsbookPlaceBet",
	"main.sportsbookPlaceBetSlip",
	"main.storeCourtPicture",
	"main.storeScoreBugFont",
	"main.toggleColaOptOut",
	"main.updateBudget",
	"main.updateKeepRosterSorted",
	"main.updatePlayThroughInjuries",
	"main.updatePlayingTime",
	"main.updateProtectedPlayers",
	"main.updateRestInGarbageTime",
	"main.updateRotation",
	"main.updateScoreBug",
	"main.updateSimAtTip",
	"main.updateTeamCourt",
	"main.updateTeamGear",
	"main.updateTeamStadium",
	"main.updateTeamUniform",
	"undoLog.undo",
]);

// (Who is in an All-Star event is the commissioner's to change.)
const SETS_UP_ALL_STARS = new Set([
	"allStarDraftSetPlayers",
	"contestSetPlayers",
	"dunkSetControlling",
]);
const RUNS_THE_DRAFT = new Set([
	"draftLottery",
	"draftPause",
	"draftPickFor",
	"draftTakeBack",
	"reorderDraftDrag",
]);
const isMods = (type: string, name: string) =>
	(type === "playMenu" && !PLAY_MENU_SIM_AUTHORITY_EXEMPT.has(name)) ||
	(type === "actions" && ACTIONS_SIM_AUTHORITY_LOCKED.has(name)) ||
	(type === "main" &&
		((ALLSTAR_SIM_AUTHORITY_LOCKED.has(name) && !SETS_UP_ALL_STARS.has(name)) ||
			name === "allStarGameNow" ||
			RUNS_THE_DRAFT.has(name)));

const COMMISSIONERS = new Set([
	"awardSettings.save",
	"main.applyRealGearNow",
	"main.applyRealHandsNow",
	"main.applyRealTeamInfoNow",
	"main.changeProgs",
	"main.changeProgsBulk",
	"main.clearNotes",
	"main.clearPlayerSeasonRecaps",
	"main.collegeSetLinkedLeague",
	"main.deleteImage",
	"main.deleteScheduledEvent",
	"main.deleteScheduledEvents",
	"main.expandVote",
	"main.faceConverterReset",
	"main.faceConverterSetPhoto",
	"main.filePlayerSeasonRecaps",
	"main.fileTeamSeasonRecaps",
	"main.handleUploadedDraftClass",
	"main.randomizeContracts",
	"main.relocateVote",
	"main.revertPlayerFace",
	"main.revertTrade",
	"main.revertTransaction",
	"main.setGOATFormula",
	"main.setPlayerImage",
	"main.setTradesAfterDeadline",
	"main.socialAccountCreate",
	"main.socialAccountRemove",
	"main.socialAccountReset",
	"main.socialAccountSave",
	"main.socialAccountsBatch",
	"main.updateCourtDecals",
	"main.updateGameAttributes",
	"main.updateGameAttributesGodMode",
	"main.updateNationalBroadcasts",
	"main.updatePlayerFace",
	"main.updatePlayerFaces",
	"main.updateSchoolInfo",
	"main.updateTeamInfo",
	"main.upsertCustomizedPlayer",
	"main.upsertImage",
	"main.upsertScheduledEvent",
	"toolsMenu.applyFaceAging",
	"toolsMenu.backfillAwardVotingRanks",
	"toolsMenu.clearFiledRecaps",
]);

const HERE = new Set([
	// The trade being put together, and the offers asked for: this device's.
	"actions.addToTradingBlock",
	"actions.tradeFor",
	"main.clearSavedTrades",
	"main.clearTrade",
	"main.changeTradeTeams",
	"main.fitTradeCap",
	"main.incrementTradeProposalsSeed",
	"main.saveTradingBlock",
	"main.setSavedTrade",
	"main.setTeamFinancesPlan",
	"main.tradeCounterOffer",
	"main.updateTrade",
	"main.setCollegeWatchOnly",
	// Reads.
	"awardSettings.getAwardCandidates",
	"awardSettings.getVariables",
	"main.advancedPlayerSearch",
	"main.checkAccount",
	"main.checkParticipationAchievement",
	"main.collegeClassesNeedFit",
	"main.collegeExportDraftClass",
	"main.collegeHistoryState",
	"main.collegeLevelPendingNow",
	"main.collegeStarsNeedFix",
	"main.dunkGetProjected",
	"main.exportDraftClass",
	"main.exportPlayerAveragesCsv",
	"main.exportPlayerGamesCsv",
	"main.generateFace",
	"main.generateJerseyFace",
	"main.getAutoSimSafety",
	"main.getNegotiationProps",
	"main.getPlayerBioInfoDefaults",
	"main.getRandomCollege",
	"main.getRandomCountry",
	"main.getRandomInjury",
	"main.getRandomJerseyNumber",
	"main.getRandomName",
	"main.getRandomRatings",
	"main.getRandomTeams",
	"main.getUntilFreeAgencyWarning",
	"main.importPlayersGetReal",
	"main.liveSimBlocksDaySim",
	"main.loadRetiredPlayers",
	"main.ovr",
	"main.prefetchRealPlayerStats",
	"main.regenerateSchedule",
	"main.simIntrasquadGame",
	"main.sportsbookParlayLinks",
	"main.standingsThrough",
	"main.trivia82Simulate",
	"main.upgrade65Estimate",
	// (These ask the server themselves: roomKeeper.ts.)
	"main.letGoOfTeam",
	"main.switchTeam",
	"main.takeControlTeam",
	// This device's own: its settings, its list of leagues, its screen.
	"main.allowCrossingNextSimStop",
	"main.cloneLeague",
	"main.discardUnsavedProgress",
	"main.faceConverterClass",
	"main.faceConverterClasses",
	"main.initGold",
	"main.realtimeUpdate",
	"main.refreshRealTeamInfo",
	"main.registerPushToken",
	"main.setAutoSave",
	"main.setSyncDeviceName",
	"main.speedLogClear",
	"main.speedLogState",
	"main.triviaPublishScores",
	"main.updateDefaultSettingsOverrides",
	"main.updateKeyboardShortcuts",
	"main.updateLeague",
	"main.updateOptions",
	"toolsMenu.getAutoPlayDialogInfo",
	"toolsMenu.resetDb",
	"undoLog.remove",
	// (Another league of this device's gets the class.)
	"main.collegeSendToLinkedLeague",
	// Another game altogether.
	"eightyTwoZeroDraft.*",
	"exhibitionGame.*",
	"leagueFileUpload.*",
	// (Made by the page by themselves, and with nothing to do here.)
	"main.reportUnsyncedDays",
	"main.saveReplayShots",
	"main.sportsbookSettle",
]);

// Not in such a league at all: whatever it did to the copy here would be no
// part of the league, and the server runs nobody's code.
const NEVER = new Set([
	"main.applySyncRepair",
	"main.deleteOldData",
	"main.evalOnWorker",
	"main.pushUnsyncedDays",
	"main.updateMultiTeamMode",
	"main.upgrade65",
]);

export type WhoAsks = "gm" | "mod" | "commissioner" | "here" | "never";

const named = (type: string, name: string): WhoAsks | undefined => {
	const call = `${type}.${name}`;
	if (GMS.has(call)) {
		return "gm";
	}
	if (isMods(type, name)) {
		return "mod";
	}
	if (isSimAuthorityLockedCall(type, name) || COMMISSIONERS.has(call)) {
		return "commissioner";
	}
	if (
		HERE.has(call) ||
		HERE.has(`${type}.*`) ||
		type === "playMenu" ||
		isChangesetSuppressedCall(type, name)
	) {
		return "here";
	}
	if (NEVER.has(call)) {
		return "never";
	}
};

export const whoAsksFor = (
	type: string,
	name: string,
	param?: unknown,
): WhoAsks =>
	type === "main" &&
	name === "updateGameAttributesGodMode" &&
	areModSettings(param)
		? "mod"
		: (named(type, name) ?? "commissioner");

export const isListed = (type: string, name: string) =>
	named(type, name) !== undefined;

export const gmCalls = (): ReadonlySet<string> => GMS;

// GLOBAL SETTINGS A CALL GOES BY: the asking device's, so they are sent with it
// (by their names in db/metaAttributes.ts).
const TEAM_INFO = [
	"realTeamInfo",
	"realSchoolInfo",
	"realNational",
	"realTrophy",
	"realTrophyShapes",
	"realAllStar",
	"realLeagueLogos",
	"realLeagueNames",
	"realShoes",
	"realGear",
	"realBall",
] as const;
const SETTINGS_OF = {
	"main.applyRealTeamInfoNow": TEAM_INFO,
	"main.applyRealGearNow": ["realShoes", "realGear"],
	"main.applyRealPlayerPhotosNow": ["realPlayerPhotos"],
	"main.turnOnCollegeLevel": [
		"realSchoolInfo",
		"realLeagueLogos",
		"realLeagueNames",
	],
} as const;
export type SettingSent =
	(typeof SETTINGS_OF)[keyof typeof SETTINGS_OF][number];
export const settingsOf = (
	type: string,
	name: string,
): readonly SettingSent[] =>
	(SETTINGS_OF as Record<string, readonly SettingSent[]>)[`${type}.${name}`] ??
	[];

// WHAT OF A GM'S OWN DEVICE A MOVE GOES BY, and may change: the school they
// coach or follow, and the ones they have coached. (Their team comes with
// their key.)
export const OWN_ATTRIBUTES = [
	"userSid",
	"followSid",
	"userSidHistory",
] as const satisfies (keyof OwnAttributes)[];
