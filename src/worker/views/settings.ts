import { g } from "../util/index.ts";
import type {
	GameAttributesLeague,
	GetLeagueOptionsReal,
	InjuriesSetting,
	SaveOldBoxScores,
	TragicDeaths,
} from "../../common/types.ts";
import { collegeSaveOldBoxScoresOf } from "../../common/keepOldGames.ts";
import goatFormula from "../util/goatFormula.ts";
import { defaultTragicDeaths } from "../util/defaultTragicDeaths.ts";
import { defaultInjuries } from "../util/defaultInjuries.ts";
import { defineView } from "../util/defineView.ts";
import { DEFAULT_REAL_DRAFT_RATINGS } from "../../common/constants.ts";

// Settings that are game attributes with the same value in the settings form
const gameAttributeKeys = [
	"collegePortalRate",
	"collegeRetentionEase",
	"collegeRecruitingDifficulty",
	"collegeNilScale",
	"collegeNilWeight",
	"collegeDepartureRate",
	"collegePrestigeRate",
	"collegeCoachFiring",
	"collegeJobOffers",
	"collegeReplaceRealClasses",
	"collegeRealPlayerDeterminism",
	"collegeTourneyTeams",
	"collegeTourneyName",
	"collegeLeagueLogo",
	"collegeLeagueName",
	"collegeSecondTourneyField",
	"collegeSecondTourneyName",
	"collegeBoxScoreSeasons",
	"collegeGameDetail",
	"collegeDifficulty",
	"collegeRealignment",
	"godMode",
	"godModeInPast",
	"numGames",
	"numGamesDiv",
	"numGamesConf",
	"quarterLength",
	"maxRosterSize",
	"minRosterSize",
	"salaryCap",
	"hardCapAmount",
	"hardCapTids",
	"hardCapUseLuxuryTax",
	"minPayroll",
	"luxuryPayroll",
	"luxuryTax",
	"minContract",
	"maxContract",
	"minContractLength",
	"maxContractLength",
	"resignAskedLengthOnly",
	"aiTradesFactor",
	"injuryRate",
	"homeCourtAdvantage",
	"rookieContractLengths",
	"rookiesCanRefuse",
	"tragicDeathRate",
	"specializedDraftProspects",
	"realisticDraftProspects",
	"realisticFaces",
	"faceAging",
	"faceAgingPlayers",
	"brotherRate",
	"sonRate",
	"forceRetireAge",
	"forceRetireSeasons",
	"salaryCapType",
	"numGamesPlayoffSeries",
	"numPlayoffByes",
	"draftType",
	"draftAges",
	"playersRefuseToNegotiate",
	"allStarGame",
	"allStarNum",
	"allStarType",
	"budget",
	"numSeasonsFutureDraftPicks",
	"foulRateFactor",
	"foulsNeededToFoulOut",
	"foulsUntilBonus",
	"threePointers",
	"pace",
	"threePointTendencyFactor",
	"threePointAccuracyFactor",
	"twoPointAccuracyFactor",
	"ftAccuracyFactor",
	"blockFactor",
	"stealFactor",
	"turnoverFactor",
	"orbFactor",
	"challengeNoDraftPicks",
	"challengeNoFreeAgents",
	"challengeNoTrades",
	"challengeLoseBestPlayer",
	"challengeNoRatings",
	"hideRatingsOnesDigit",
	"hideRatingsOnesDigitExceptProspects",
	"hideRatingsOnesDigitLevel",
	"hideRatingsOnesDigitExceptUserTeam",
	"hideRatingsOnesDigitUserTeamCloudOnly",
	"hideRatingsOnesDigitAllUserTeams",
	"hideTeamRatings",
	"teamRatingsDelaySeasons",
	"challengeFiredLuxuryTax",
	"challengeFiredMissPlayoffs",
	"challengeSisyphusMode",
	"challengeThanosMode",
	"realPlayerDeterminism",
	"maxOvertimes",
	"maxOvertimesPlayoffs",
	"shootoutRounds",
	"shootoutRoundsPlayoffs",
	"otl",
	"spectator",
	"elam",
	"rotationPlans",
	"gameSimEngine",
	"elamASG",
	"elamMinutes",
	"elamOvertime",
	"elamPoints",
	"playerMoodTraits",
	"numPlayersOnCourt",
	"numDraftRounds",
	"tradeDeadline",
	"simStopDays",
	"difficulty",
	"difficultyTrade",
	"difficultySigning",
	"difficultyRevenue",
	"stopOnInjury",
	"stopOnInjuryGames",
	"aiJerseyRetirement",
	"numPeriods",
	"tiebreakers",
	"pointsFormula",
	"equalizeRegions",
	"hideDisabledTeams",
	"leagueLogo",
	"leagueName",
	"hofFactor",
	"inflationAvg",
	"inflationMax",
	"inflationMin",
	"inflationStd",
	"playoffsByConf",
	"playoffsNumTeamsDiv",
	"playoffsReseed",
	"playerBioInfo",
	"jerseyNumbers",
	"playIn",
	"numPlayersDunk",
	"numPlayersThree",
	"fantasyPoints",
	"draftPickAutoContract",
	"draftPickAutoContractPercent",
	"draftPickAutoContractRounds",
	"dh",
	"draftLotteryCustomNumPicks",
	"draftLotteryCustomChances",
	"passFactor",
	"rushYdsFactor",
	"passYdsFactor",
	"completionFactor",
	"scrambleFactor",
	"sackFactor",
	"fumbleFactor",
	"intFactor",
	"fgAccuracyFactor",
	"fourthDownFactor",
	"onsideFactor",
	"onsideRecoveryFactor",
	"hitFactor",
	"giveawayFactor",
	"takeawayFactor",
	"deflectionFactor",
	"saveFactor",
	"assistFactor",
	"foulFactor",
	"groundFactor",
	"lineFactor",
	"flyFactor",
	"powerFactor",
	"throwOutFactor",
	"strikeFactor",
	"balkFactor",
	"wildPitchFactor",
	"passedBallFactor",
	"hitByPitchFactor",
	"swingFactor",
	"contactFactor",
	"errorFactor",
	"softCapTradeSalaryMatch",
	"gender",
	"heightFactor",
	"weightFactor",
	"allStarDunk",
	"allStarThree",
	"minRetireAge",
	"numWatchColors",
	"groupScheduleSeries",
	"nbaCalendar",
	"autoExpandProb",
	"autoExpandNumTeams",
	"autoExpandMaxNumTeams",
	"autoExpandGeo",
	"autoRelocateProb",
	"autoRelocateGeo",
	"autoRelocateRealign",
	"autoRelocateRebrand",
	"alwaysShowCountry",
	"neutralSite",
	"rpdPot",
	"dailyProgs",
	"saveOldBoxScores",
	"collegeSaveOldBoxScores",
	"saveReplaysTids",
	"collegeSaveReplaysTids",
	"saveReplaysSeasons",
	"collegeSaveReplaysSeasons",
	"collegeSaveReplaysProspects",
	"saveStoriesTids",
	"collegeSaveStoriesTids",
	"saveStoriesSeasons",
	"collegeSaveStoriesSeasons",
	"collegeSaveStoriesProspects",
	"currencyFormat",
	"overtimeLength",
	"overtimeLengthPlayoffs",
	"forceRetireRealPlayers",
	"forceHistoricalRosters",
	"scrimmageTouchbackKickoff",
	"twoPointConversions",
	"footballOvertime",
	"footballOvertimePlayoffs",
	"ghostRunner",
	"ghostRunnerPlayoffs",
	"easterEggPlayers",
	"smartCpu",
	"smartCpuDraftTrades",
	"cpuNoMoves",
	"draftStart",
	"draftStartTime",
	"draftPickTime",
	"draftClock",
	"draftTimeOut",
	"draftCpuSeconds",
	"draftTrades",
	"fakeAgeProb",
] as const satisfies readonly (keyof GameAttributesLeague)[];

type GameAttributeKey = (typeof gameAttributeKeys)[number];

export type NewLeagueSettings = Omit<
	Pick<GameAttributesLeague, GameAttributeKey>,
	| "collegeSaveOldBoxScores"
	| "saveReplaysSeasons"
	| "collegeSaveReplaysSeasons"
	| "collegeSaveReplaysProspects"
	| "saveStoriesSeasons"
	| "collegeSaveStoriesSeasons"
	| "collegeSaveStoriesProspects"
> & {
	// (Filled in where a league has none: keepOldGames.ts.)
	collegeSaveOldBoxScores: SaveOldBoxScores;
	saveReplaysSeasons: Record<string, number>;
	collegeSaveReplaysSeasons: Record<string, number>;
	collegeSaveReplaysProspects: number;
	saveStoriesSeasons: Record<string, number>;
	collegeSaveStoriesSeasons: Record<string, number>;
	collegeSaveStoriesProspects: number;
	repeatSeason:
		| NonNullable<GameAttributesLeague["repeatSeason"]>["type"]
		| "disabled";
	realDraftRatings: Exclude<
		GameAttributesLeague["realDraftRatings"],
		undefined
	>;
	injuries: InjuriesSetting;
	tragicDeaths: TragicDeaths;
	goatFormula: string;
	goatSeasonFormula: string;

	// Not game attributes, these only affect how a new league is created
	noStartingInjuries: boolean;
	randomization:
		| "none"
		| "shuffle"
		| "debuts"
		| "debutsKeepCurrent"
		| "debutsForever"
		| "debutsForeverKeepCurrent";
	realStats: GetLeagueOptionsReal["realStats"];
	giveMeWorstRoster: boolean;
};

export type Settings = NewLeagueSettings & {
	confs: GameAttributesLeague["confs"];

	// undefined in DefaultNewLeagueSettings - then it is not possible to validate some settings that depend on it
	numActiveTeams: number | undefined;
};

// getGameAttribute returns the current value of a game attribute, either in an existing league or the default for a new league
export const getSettingsFromGameAttributes = (
	getGameAttribute: <T extends keyof GameAttributesLeague>(
		key: T,
	) => GameAttributesLeague[T],
): NewLeagueSettings => {
	const settings = {} as Pick<GameAttributesLeague, GameAttributeKey>;
	for (const key of gameAttributeKeys) {
		(settings as Record<GameAttributeKey, unknown>)[key] =
			getGameAttribute(key);
	}

	return {
		...settings,
		collegeSaveOldBoxScores: collegeSaveOldBoxScoresOf(
			getGameAttribute("collegeSaveOldBoxScores"),
			getGameAttribute("collegeBoxScoreSeasons"),
		),
		saveReplaysSeasons: getGameAttribute("saveReplaysSeasons") ?? {},
		collegeSaveReplaysSeasons:
			getGameAttribute("collegeSaveReplaysSeasons") ?? {},
		collegeSaveReplaysProspects:
			getGameAttribute("collegeSaveReplaysProspects") ?? 10,
		saveStoriesSeasons: getGameAttribute("saveStoriesSeasons") ?? {},
		collegeSaveStoriesSeasons:
			getGameAttribute("collegeSaveStoriesSeasons") ?? {},
		collegeSaveStoriesProspects:
			getGameAttribute("collegeSaveStoriesProspects") ?? 10,
		repeatSeason: getGameAttribute("repeatSeason")?.type ?? "disabled",
		realDraftRatings:
			getGameAttribute("realDraftRatings") ?? DEFAULT_REAL_DRAFT_RATINGS,
		injuries: getGameAttribute("injuries") ?? defaultInjuries,
		tragicDeaths: getGameAttribute("tragicDeaths") ?? defaultTragicDeaths,
		goatFormula: getGameAttribute("goatFormula") ?? goatFormula.DEFAULT_FORMULA,
		goatSeasonFormula:
			getGameAttribute("goatSeasonFormula") ??
			goatFormula.DEFAULT_FORMULA_SEASON,
		noStartingInjuries: false,
		randomization: "none",
		realStats: "none",
		giveMeWorstRoster: false,
	};
};

export const getInitialSettings = (): Settings => {
	return {
		...getSettingsFromGameAttributes((key) => g.get(key)),
		// (The league's own, also where this device only watches.)
		spectator: g.getRaw("spectator"),
		confs: g.get("confs"),
		numActiveTeams: g.get("numActiveTeams"),
	};
};

export default defineView({
	id: "settings",
	load: ({ updateEvents }) => {
		if (updateEvents.has("firstRun") || updateEvents.has("gameAttributes")) {
			return {
				initialSettings: getInitialSettings(),
			};
		}
	},
});
