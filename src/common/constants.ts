import type { SuperCol } from "./types.ts";
import { bySport } from "./sportFunctions.ts";
import * as constantsBaseball from "./constants.baseball.ts";
import * as constantsBasketball from "./constants.basketball.ts";
import * as constantsFootball from "./constants.football.ts";
import * as constantsHockey from "./constants.hockey.ts";
import type {
	CompositeWeights,
	Phase,
	DraftType,
	MoodTrait,
	Award,
	PlayerRatingKey,
	PlayerStatAttr,
	PlayerStatsTables,
	PlayerSummary,
	RealDraftRatings,
} from "./types.ts";

export const ACCOUNT_API_URL =
	__NODE_ENV === "development"
		? "http://account.basketball-gm.test"
		: bySport({
				basketball: "https://account.basketball-gm.com",
				football: "https://account.football-gm.com",
				default: "https://account.zengm.com",
			});

export const DIFFICULTY = {
	Easy: -0.25,
	Normal: 0,
	Hard: 0.25,
	Insane: 1,
};

export const DRAFT_BY_TEAM_OVR = bySport({
	baseball: true,
	basketball: false,
	football: true,
	hockey: true,
});

export const LEAGUE_DATABASE_VERSION = 112;

// imgbb image-hosting API key, used by the in-app image uploader (see
// src/ui/util/uploadToImgbb.ts). imgbb keys are client-side upload keys (like
// the Imgur client-ID in takeScreenshotChunk.ts); paste yours here.
export const IMGBB_API_KEY: string = "1369fa0365731b13c5330a26fedf569c";

export const NO_LOTTERY_DRAFT_TYPES = new Set<DraftType>([
	"freeAgents",
	"noLottery",
	"noLotteryReverse",
	"random",
]);

export const PHASE = {
	EXPANSION_DRAFT: -2,
	FANTASY_DRAFT: -1,
	PRESEASON: 0,
	REGULAR_SEASON: 1,
	AFTER_TRADE_DEADLINE: 2,
	PLAYOFFS: 3,
	DRAFT_LOTTERY: 4,
	DRAFT: 5,
	AFTER_DRAFT: 6,
	RESIGN_PLAYERS: 7,
	FREE_AGENCY: 8,
} satisfies Record<string, Phase>;

export const REMAINING_PLAYOFF_TEAMS_PHASES = new Set<Phase>([
	PHASE.REGULAR_SEASON,
	PHASE.AFTER_TRADE_DEADLINE,
	PHASE.PLAYOFFS,
]);

export const PHASES_WHERE_TEAMS_CAN_BE_DISABLED = new Set<Phase>([
	PHASE.PRESEASON,
	PHASE.DRAFT_LOTTERY,
	PHASE.AFTER_DRAFT,
	PHASE.RESIGN_PLAYERS,
	PHASE.FREE_AGENCY,
]);

export const PLAYER = {
	FREE_AGENT: -1,
	UNDRAFTED: -2,
	RETIRED: -3,

	// Store current draft class here during fantasy draft
	UNDRAFTED_FANTASY_TEMP: -6,

	// Used for realStats when a team has been contracted
	DOES_NOT_EXIST: -7,

	// Used for summed up season stats for multiple teams
	TOT: -8,

	// A pro league's college level, between schools: a high school recruit,
	// a signee not enrolled yet, a transfer in the portal (p.recruit,
	// p.school). One on a school's roster has its tid instead (100000+sid,
	// common/college.ts collegeTidOf). Below every pro status, so tid ranges
	// from FREE_AGENT or UNDRAFTED up never include him.
	COLLEGE: -9,

	// A college player of College History (collegeLevel/history.ts) between
	// the past seasons it plays: put away so the league's own seasons never
	// see him (nothing loads this tid), and back where he was when its next
	// season is played.
	COLLEGE_HISTORY: -10,

	// THESE ARE OBSOLETE!
	UNDRAFTED_2: -4, // Next year's draft class
	UNDRAFTED_3: -5, // Next next year's draft class
} as const;

export const PHASE_TEXT = {
	"-2": "expansion draft",
	"-1": "fantasy draft",
	"0": "preseason",
	"1": "regular season",
	"2": "regular season",
	"3": "playoffs",
	"4": bySport({
		// Would be better to read from g.get("draftType")
		football: "before draft",
		default: "draft lottery",
	}),
	"5": "draft",
	"6": "after draft",
	"7": "re-sign players",
	"8": "free agency",
};

export const STRIPE_PUBLISHABLE_KEY =
	__NODE_ENV === "development"
		? "pk_test_Qbz0froGmHLp0dPCwHoYFY08"
		: "pk_live_Dmo7Vs6uSaoYHrFngr4lM0sa";

export const COMPOSITE_WEIGHTS = bySport<CompositeWeights>({
	baseball: constantsBaseball.COMPOSITE_WEIGHTS,
	basketball: constantsBasketball.COMPOSITE_WEIGHTS,
	football: constantsFootball.COMPOSITE_WEIGHTS,
	hockey: constantsHockey.COMPOSITE_WEIGHTS,
});

export const PLAYER_GAME_STATS = bySport<{
	[key: string]: {
		name: string;
		stats: string[];
		sortBy: string[];
	};
}>({
	baseball: constantsBaseball.PLAYER_GAME_STATS,
	basketball: constantsBasketball.PLAYER_GAME_STATS,
	football: constantsFootball.PLAYER_GAME_STATS,
	hockey: constantsHockey.PLAYER_GAME_STATS,
});

export const PLAYER_SUMMARY = bySport<PlayerSummary>({
	baseball: constantsBaseball.PLAYER_SUMMARY,
	basketball: constantsBasketball.PLAYER_SUMMARY,
	football: constantsFootball.PLAYER_SUMMARY,
	hockey: constantsHockey.PLAYER_SUMMARY,
});

export const PLAYER_STATS_TABLES = bySport<PlayerStatsTables>({
	baseball: constantsBaseball.PLAYER_STATS_TABLES,
	basketball: constantsBasketball.PLAYER_STATS_TABLES,
	football: constantsFootball.PLAYER_STATS_TABLES,
	hockey: constantsHockey.PLAYER_STATS_TABLES,
});

// Stats from PLAYER_STATS_TABLES, without "pos" which is only a column in the table and not an actual stat
export const getPlayerStatsTableStats = (
	stats: PlayerStatsTables[string]["stats"],
) => {
	return stats.filter((stat): stat is PlayerStatAttr => stat !== "pos");
};

export const RATINGS = bySport<PlayerRatingKey[]>({
	baseball: constantsBaseball.RATINGS,
	basketball: constantsBasketball.RATINGS,
	football: constantsFootball.RATINGS,
	hockey: constantsHockey.RATINGS,
});

export const POSITION_COUNTS: Record<string, number> = bySport({
	baseball: constantsBaseball.POSITION_COUNTS,
	basketball: constantsBasketball.POSITION_COUNTS,
	football: constantsFootball.POSITION_COUNTS,
	hockey: constantsHockey.POSITION_COUNTS,
});

export const POSITIONS = bySport<any[]>({
	baseball: constantsBaseball.POSITIONS,
	basketball: constantsBasketball.POSITIONS,
	football: constantsFootball.POSITIONS,
	hockey: constantsHockey.POSITIONS,
});

export const TEAM_STATS_TABLES = bySport<
	Record<
		string,
		{
			name: string;
			stats: string[];
			superCols?: SuperCol[];
		}
	>
>({
	baseball: constantsBaseball.TEAM_STATS_TABLES,
	basketball: constantsBasketball.TEAM_STATS_TABLES,
	football: constantsFootball.TEAM_STATS_TABLES,
	hockey: constantsHockey.TEAM_STATS_TABLES,
});

export const TIME_BETWEEN_GAMES: string = bySport({
	football: "week",
	default: "day",
});

export const MOOD_TRAITS: Record<MoodTrait, string> = {
	F: "Fame",
	L: "Loyalty",
	$: "Money",
	W: "Winning",
};

export const DEFAULT_CONFS = bySport({
	baseball: constantsBaseball.DEFAULT_CONFS,
	basketball: constantsBasketball.DEFAULT_CONFS,
	football: constantsFootball.DEFAULT_CONFS,
	hockey: constantsHockey.DEFAULT_CONFS,
});

export const DEFAULT_DIVS = bySport({
	baseball: constantsBaseball.DEFAULT_DIVS,
	basketball: constantsBasketball.DEFAULT_DIVS,
	football: constantsFootball.DEFAULT_DIVS,
	hockey: constantsHockey.DEFAULT_DIVS,
});

// Formulas that scale with the salary cap were tuned for these values, which were defaultGameAttributes.salaryCap at the time. They're frozen, because otherwise those formulas would need to be retuned whenever the default changes.
export const SALARY_CAP_SCALE = bySport({
	baseball: 175000,
	basketball: 90000,
	football: 200000,
	hockey: 80000,
});

// Some older formulas use the basketball value for every sport
export const SALARY_CAP_SCALE_LEGACY = 90000;

export const DEFAULT_STADIUM_CAPACITY = bySport({
	baseball: 50000,
	basketball: 25000,
	football: 70000,
	hockey: 17500,
});

export const COURT = bySport({
	baseball: "field",
	basketball: "court",
	football: "field",
	hockey: "ice",
});

export const EMAIL_ADDRESS = "jeremy@zengm.com";

export const GAME_ACRONYM = bySport({
	baseball: "ZGMB",
	basketball: "BBGM",
	football: "FBGM",
	hockey: "ZGMH",
});

export const GAME_NAME = bySport({
	baseball: "ZenGM Baseball",
	basketball: "Basketball GM",
	football: "Football GM",
	hockey: "ZenGM Hockey",
});

export const SUBREDDIT_NAME = bySport({
	baseball: "ZenGMBaseball",
	basketball: "BasketballGM",
	football: "Football_GM",
	hockey: "ZenGMHockey",
});

export const TWITTER_HANDLE = bySport({
	basketball: "basketball_gm",
	football: "FootballGM_Game",
	default: "ZenGMGames",
});

export const FACEBOOK_USERNAME = bySport({
	basketball: "basketball.general.manager",
	football: "football.general.manager",
	default: "ZenGMGames",
});

export const REAL_PLAYERS_INFO = bySport({
	baseball: undefined,
	basketball: {
		legends: true,
		FIRST_SEASON_WITH_ALEXNOOB_ROSTERS: 2020,
		MIN_SEASON: 1947,
		MAX_SEASON: 2027,
		MAX_PHASE: PHASE.PRESEASON as Phase,
	},
	football: undefined,
	hockey: undefined,
});

export const WEBSITE_PLAY = bySport({
	baseball: "baseball.zengm.com",
	basketball: "play.basketball-gm.com",
	football: "play.football-gm.com",
	hockey: "hockey.zengm.com",
});

export const WEBSITE_ROOT = bySport({
	baseball: "zengm.com/baseball",
	basketball: "basketball-gm.com",
	football: "football-gm.com",
	hockey: "zengm.com/hockey",
});

export const REAL_DRAFT_RATINGS = [
	"rookie",
	"draft",
	"peak",
	"career",
	"random",
] as const;

// Default for new leagues, and also used when the setting is undefined in an existing league
export const DEFAULT_REAL_DRAFT_RATINGS: RealDraftRatings = "rookie";

export const TIEBREAKERS = {
	commonOpponentsRecord: "Common opponents record",
	confRecordIfSame: "Conference record (same conf)",
	divRecordIfSame: "Division record (same div)",
	divWinner: "Division winner",
	headToHeadRecord: "Head-to-head record",
	marginOfVictory: "Margin of victory",
	strengthOfVictory: "Strength of victory",
	strengthOfSchedule: "Strength of schedule",
	coinFlip: "Coin flip",
};

// The college level's conference standings (orderTeams with `college`):
// conference record first, then ties broken as the real conferences break
// them - the games between the tied schools, their records against the
// schools above them from the top down (ties below taken together), overall
// record, efficiency margin (the NET's part) and a coin flip. Not a setting.
export const COLLEGE_TIEBREAKERS = {
	headToHeadRecord: TIEBREAKERS.headToHeadRecord,
	recordVsAbove: "Record vs. teams above",
	overallRecord: "Overall record",
	efficiencyMargin: "Efficiency margin",
	coinFlip: TIEBREAKERS.coinFlip,
};

// Every tiebreaker's name, the pros' and the college level's.
export const TIEBREAKER_NAMES = { ...TIEBREAKERS, ...COLLEGE_TIEBREAKERS };

// This is only applied by default in hockey, but it's still used in all sports if "pts" are explicitly requested and there is no formula set
export const DEFAULT_POINTS_FORMULA = "2*W+OTL+T";

export const AD_DIVS = bySport({
	basketball: {
		mobile: "basketball-gm_mobile_leaderboard",
		leaderboard: "basketball-gm_leaderboard_atf",
		rectangle1: "basketball-gm_mrec_btf_1",
		rectangle2: "basketball-gm_mrec_btf_2",
		rail: "basketball-gm_right_rail",
	},
	football: {
		mobile: "football-gm_mobile_leaderboard",
		leaderboard: "football-gm_leaderboard_atf",
		rectangle1: "football-gm_mrec_btf_1",
		rectangle2: "football-gm_mrec_btf_2",
		rail: "football-gm_right_rail",
	},
	default: {
		mobile: "zen-gm_mobile_leaderboard",
		leaderboard: "zen-gm_leaderboard_atf",
		rectangle1: "zen-gm_mrec_btf_1",
		rectangle2: "zen-gm_mrec_btf_2",
		rail: "zen-gm_right_rail",
	},
});

export const DEFAULT_JERSEY = bySport({
	baseball: "baseball2:hat2",
	basketball: "jersey3",
	football: "football",
	hockey: "hockey",
});

export const JERSEYS = bySport({
	baseball: {
		"baseball:hat": "Solid jersey, solid hat",
		"baseball:hat2": "Solid jersey, brim hat",
		"baseball:hat3": "Solid jersey, multi hat",
		"baseball2:hat": "Accent jersey, solid hat",
		"baseball2:hat2": "Accent jersey, brim hat",
		"baseball2:hat3": "Accent jersey, multi hat",
		"baseball3:hat": "Pinstripe jersey, solid hat",
		"baseball3:hat2": "Pinstripe jersey, brim hat",
		"baseball3:hat3": "Pinstripe jersey, multi hat",
		"baseball4:hat": "Secondary jersey, solid hat",
		"baseball4:hat2": "Secondary jersey, brim hat",
		"baseball4:hat3": "Secondary jersey, multi hat",
	},
	basketball: {
		jersey: "Plain",
		jersey2: "Bordered",
		jersey4: "Bordered 2",
		jersey3: "Solid horizontal",
		jersey5: "Pinstripes",
	},
	football: {
		football: "Default",
		football2: "Shoulder flair",
		football5: "Shoulder flair 2",
		football3: "Shoulder stripes",
		football4: "Low flair",
	},
	hockey: {
		hockey: "Stripe",
		hockey3: "Stripe 2",
		hockey4: "Stripe 3",
		hockey2: "Plain",
	},
});

// Target: 90% in playThroughInjuriesFactor
export const DEFAULT_PLAY_THROUGH_INJURIES = bySport<[number, number]>({
	baseball: [0, 4],
	basketball: [0, 4],
	football: [0, 2],
	hockey: [0, 4],
});

export const DAILY_SCHEDULE = `${
	TIME_BETWEEN_GAMES === "week" ? "Weekly" : "Daily"
} Schedule`;

// Basketball has other events, but other sports are just a game
export const ALL_STAR_GAME_ONLY = bySport({
	baseball: true,
	basketball: false,
	football: true,
	hockey: true,
});

export const DEFAULT_PHASE_CHANGE_REDIRECTS = [1, 3, 4, 5, 7, 8] as Phase[];

// How much history a single AI game-recap run bakes into its prompt: how many
// games get a recap, and how many whole days get backfilled. The same on every
// device (no longer Global Settings; old saved values are ignored).
export const RECAP_MAX_GAMES = 60;
export const RECAP_MAX_DAYS = 5;
// Players per AI prompt for the league-wide player season recaps. Every player
// brings their whole career - stats, ratings by season, transactions, feats -
// so this trades round trips against prompt size AND against how much reply
// room the AI has left for the last players in a batch.
export const DEFAULT_RECAP_MAX_PLAYERS = 25;

export const EXHIBITION_GAME_SETTINGS = [
	"maxOvertimes",
	"shootoutRounds",
	"maxOvertimesPlayoffs",
	"shootoutRoundsPlayoffs",
	"dh",
	"numPlayersOnCourt",
	"foulsNeededToFoulOut",
	"numPlayersOnCourt",
	"quarterLength",
	"overtimeLength",
	"overtimeLengthPlayoffs",
	"numPeriods",
	"pace",
	"homeCourtAdvantage",
	"elam",
	"elamMinutes",
	"elamOvertime",
	"elamPoints",
	"gameSimEngine",
	"foulsUntilBonus",
	"turnoverFactor",
	"stealFactor",
	"threePointTendencyFactor",
	"threePointAccuracyFactor",
	"twoPointAccuracyFactor",
	"ftAccuracyFactor",
	"foulRateFactor",
	"threePointers",
	"blockFactor",
	"threePointers",
	"orbFactor",
	"injuryRate",
	"assistFactor",
	"foulFactor",
	"groundFactor",
	"lineFactor",
	"flyFactor",
	"powerFactor",
	"stealFactor",
	"throwOutFactor",
	"strikeFactor",
	"balkFactor",
	"wildPitchFactor",
	"passedBallFactor",
	"hitByPitchFactor",
	"swingFactor",
	"contactFactor",
	"hitFactor",
	"errorFactor",
	"fantasyPoints",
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
	"giveawayFactor",
	"takeawayFactor",
	"blockFactor",
	"deflectionFactor",
	"saveFactor",
	"gender",
	"neutralSite",
	"scrimmageTouchbackKickoff",
	"twoPointConversions",
	"footballOvertime",
	"footballOvertimePlayoffs",
	"ghostRunner",
	"ghostRunnerPlayoffs",
] as const;

export const MOBILE_AD_BOTTOM_MARGIN = 52;

// Height of the league ticker pinned to the bottom of the window. Anything else
// anchored down there (notifications, sticky form buttons) lifts by this much.
// Kept in step with $league-ticker-height in the stylesheets.
export const LEAGUE_TICKER_HEIGHT = 36;

// SENTINELS IN saveReplaysTids, which otherwise holds real team IDs (>= 0).
//
// All three are named, and the validator below is written against the list
// rather than against a hardcoded floor - which is how the newest one came to
// be rejected by the settings form while the sim itself honored it perfectly.
// Adding a fourth means adding it here and nowhere else.
export const SAVE_REPLAYS_ALL_STAR = -1; // the All-Star Game, via its roster tid
export const SAVE_REPLAYS_ALL_PLAYOFFS = -2; // every playoff game, any team
// Any game that turns out to contain a statistical feat or a game winner/tyer.
// The most expensive option: every game has to generate play-by-play to find
// out whether it qualifies.
export const SAVE_REPLAYS_DRAMATIC = -3;

export const SAVE_REPLAYS_SENTINELS = [
	SAVE_REPLAYS_ALL_STAR,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_DRAMATIC,
] as const;

// Is one entry of saveReplaysTids something the sim can act on? A real team ID
// or one of the sentinels above.
export const isValidSaveReplaysTid = (value: unknown): boolean =>
	Number.isInteger(value) &&
	((value as number) >= 0 ||
		SAVE_REPLAYS_SENTINELS.includes(
			value as (typeof SAVE_REPLAYS_SENTINELS)[number],
		));

// THE COLLEGE BOX of the same setting (collegeSaveReplaysTids), beside the
// pro one: school tids (100000+sid) and these, one per kind of college
// game that can be picked whole, and the college feats & game winners.
export const COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS = -1;
export const COLLEGE_SAVE_REPLAYS_NATIONAL = -2;
export const COLLEGE_SAVE_REPLAYS_SECOND = -3;
export const COLLEGE_SAVE_REPLAYS_EVENTS = -4;
export const COLLEGE_SAVE_REPLAYS_DRAMATIC = -5;
// The games of the top collegeSaveReplaysProspects prospects' schools (the
// scouts' board, collegeLevel/prospects.ts).
export const COLLEGE_SAVE_REPLAYS_PROSPECTS = -6;

export const COLLEGE_SAVE_REPLAYS_SENTINELS = [
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_SECOND,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
] as const;

// A school's tid (common/college.ts SCHOOL_TID_OFFSET, not imported here to
// keep this file's imports as they are) or one of the sentinels above.
export const isValidCollegeSaveReplaysTid = (value: unknown): boolean =>
	Number.isInteger(value) &&
	((value as number) >= 100000 ||
		COLLEGE_SAVE_REPLAYS_SENTINELS.includes(
			value as (typeof COLLEGE_SAVE_REPLAYS_SENTINELS)[number],
		));

// AUTO-SAVE STORIES (saveStoriesTids, collegeSaveStoriesTids): the same teams
// and kinds as Auto-Save Replays', and these.
export const SAVE_STORIES_ALL = -101; // every game
// College: the games on a night's recap (collegeLevel/recapReels.ts), which
// have a story whatever is picked here.
export const COLLEGE_SAVE_STORIES_RECAP = -102;

export const isValidSaveStoriesTid = (value: unknown): boolean =>
	value === SAVE_STORIES_ALL || isValidSaveReplaysTid(value);
export const isValidCollegeSaveStoriesTid = (value: unknown): boolean =>
	value === SAVE_STORIES_ALL ||
	value === COLLEGE_SAVE_STORIES_RECAP ||
	isValidCollegeSaveReplaysTid(value);

// In Save Old Box Scores' tids (pro or college), beside real team/school
// IDs: every game of the user's team (school) in its season.
export const KEEP_BOX_SCORES_YOUR_TEAM = -1;

export const DEPTH_CHART_NAME = bySport({
	baseball: "Batting Order",
	basketball: undefined,
	football: "Depth Chart",
	hockey: "Lines",
});

// Depth chart page shown when the URL has no pos
export const DEPTH_CHART_DEFAULT_POS = bySport({
	baseball: "L",
	basketball: "G",
	football: "QB",
	hockey: "F",
});

export const DEFAULT_TEAM_COLORS: [string, string, string] = [
	"#000000",
	"#cccccc",
	"#ffffff",
];

export const STARTING_NUM_TIMEOUTS = bySport({
	baseball: undefined,
	football: 3,
	hockey: undefined,

	// Should actually be 7, but since timeouts are only used at the end of the game currently, it's silly to have those extra 5 timeouts lying around all game
	// (The original sim. The realistic one calls them all game: GameSim.basketball/breaks.ts)
	basketball: 2,
});

export const VIDEO_ADS = false;
export const VIDEO_AD_PADDING = 225 + 10 + 10;

export const SKILLS = bySport<Record<string, string>>({
	baseball: {
		Pp: "Power pitcher",
		Pf: "Finesse pitcher",
		Pw: "Workhorse pitcher",
		Ri: "Infield range",
		Ro: "Outfield range",
		Dc: "Catcher defense",
		D1: "First base defense",
		Dg: "Ground ball fielding",
		Df: "Fly ball fielding",
		A: "Strong arm",
		Hp: "Power hitter",
		Hc: "Contact hitter",
		E: "Good eye",
		S: "Speed",
	},
	basketball: {
		"3": "Three point shooter",
		A: "Athlete",
		B: "Ball handler",
		Di: "Interior defender",
		Dp: "Perimeter defender",
		Po: "Post scorer",
		Ps: "Passer",
		R: "Rebounder",
		V: "Volume scorer",
	},
	football: {
		Pa: "Accurate passer",
		Pd: "Deep passer",
		Ps: "Smart passer",
		A: "Athletic",
		X: "Explosive runner",
		H: "Hands",
		Bp: "Pass blocker",
		Br: "Run blocker",
		PR: "Pass rusher",
		RS: "Run stopper",
		L: "Lockdown coverage",
	},
	hockey: {
		Pm: "Playmaker",
		Pw: "Power",
		G: "Grinder",
		E: "Enforcer",
		S: "Sniper",
	},
});

// These positions can never be a player's main position
export const NOT_REAL_POSITIONS = new Set(
	bySport({
		baseball: ["DH"],
		basketball: [],
		football: ["KR", "PR"],
		hockey: [],
	}),
);

// ...but getPosByGpF can return DH, so that can show up as a player's position some places, including awards
export const NOT_REAL_POSITIONS_AWARDS = new Set(
	bySport({
		baseball: [],
		basketball: [],
		football: ["KR", "PR"],
		hockey: [],
	}),
);

// Teams are ranked by the parts of their team ovr from each of these, like on the Power Rankings page. In basketball positions don't matter much, so those parts come from individual ratings instead. Otherwise it's the positions with weights in team ovr, which includes DH in baseball even though it's never a player's main position, because DH is filled from the depth chart.
export const TEAM_OVR_RANK_KEYS: string[] = bySport({
	baseball: POSITIONS,
	basketball: RATINGS,
	football: POSITIONS.filter((pos) => pos !== "KR" && pos !== "PR"),
	hockey: POSITIONS,
});

export const COLA_ALPHA = 1000;
export const COLA_OPT_OUT_PENALTY = 2000;

// How many picks the COLA lottery actually draws. Shared with the trade AI,
// which has to know how far up a stockpile can carry a team - and how far down
// missing the lottery drops one. See getLotteryInfo in draft/genOrder.ts.
export const COLA_NUM_LOTTERY_PICKS = 4;

// We need to identify errors with a consistent message rather than instanceof or a custom property if they cross between ui and worker
export const ERROR_MESSAGE_ONE_TAB =
	"Your browser only supports opening a league in one tab at a time. If this league is not open in another tab, please wait a few seconds and reload.";
export const ERROR_MESSAGE_UNDEFINED_SEASON =
	"Undefined season - an error may have occurred while creating this league";
export const ERROR_MESSAGE_LEAGUE_NOT_FOUND = "League not found.";
export const ERROR_MESSAGE_SYNC_ROOM_MISMATCH =
	"This room is linked to a different league file, so it wasn't joined.";

export const TEAM_AWARD_INFO:
	| {
			byPos: false;
			numPlayersPerTeam: number;
	  }
	| {
			byPos: true;
			positions: Partial<Record<Award["showStats"], string[]>> &
				Record<"default", string[]>;
	  } = bySport({
	baseball: {
		byPos: true,
		positions: {
			offense: ["C", "1B", "2B", "3B", "SS", "LF", "CF", "RF", "DH_OR_P"],
			defense: ["C", "1B", "2B", "3B", "SS", "LF", "CF", "RF", "P"],
			default: [
				"C",
				"1B",
				"2B",
				"3B",
				"SS",
				"LF",
				"CF",
				"RF",
				"DH_IF_EXISTS",
				"P",
			],
		},
	},
	basketball: {
		byPos: false,
		numPlayersPerTeam: 5,
	},
	football: {
		byPos: true,
		positions: {
			default: [
				"QB",
				"RB",
				"RB",
				"WR",
				"WR",
				"TE",
				"OL",
				"OL",
				"OL",
				"OL",
				"OL",
				"DL",
				"DL",
				"DL",
				"DL",
				"LB",
				"LB",
				"LB",
				"S",
				"S",
				"CB",
				"CB",
				"K",
				"P",
			],
		},
	},
	hockey: {
		byPos: true,
		positions: { default: ["C", "W", "W", "D", "D", "G"] },
	},
});
