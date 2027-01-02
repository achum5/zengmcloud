import type { MpRoom } from "./onlineLeague.ts";
import type { PartHere } from "./leaguePeople.ts";
import type {
	CollegeConf,
	CollegePostseason,
	CollegeRivalry,
	CollegeStay,
	PlayerSchool,
	PlayerRecruitment,
	Recruit,
	PollVoter,
	SchoolPollBallots,
	CollegeBracketology,
	SchoolPolls,
	CollegeHistoryCareer,
	CollegeHistoryPlan,
} from "./collegeTypes.ts";
import type { Said } from "./leagueServer.ts";
import type { TeamRotation } from "./rotation.ts";
import type { TradedAwayEntry } from "./tradeMood.ts";
import type {
	CollegeCoach,
	CollegeConfTourney,
	CollegeNit,
	CollegePolls,
	CollegeProfile,
	CollegePromise,
	CollegeRecruiting,
	CollegeRetention,
} from "./college.ts";
import type { GameFlow } from "./gameFlow.ts";
import type { HomeCity } from "./teamLocation.ts";
import type { CourtLineName } from "./courtInks.ts";
import type { CourtArt, CourtLettering } from "./courtArt.ts";
import * as z from "zod";
import {
	realCourtSchema,
	realJerseySkinsSchema,
	realScoreBugSchema,
} from "./realTeamLooks.ts";
import { arenaAdsProblem } from "./arenaAdPictures.ts";
import type { IsExact } from "conditional-type-checks";
import type { FaceConfig } from "facesjs";
import type { PlayerAppearance } from "./playerAppearance.ts";
import type { Hurt } from "./hurtGear.ts";
import type { Hand, PlayerGear, TeamGear } from "./playerGear.ts";
import type { GearBrands } from "./realGear.ts";
import type { RealShoe, ShoesCommon } from "./realShoes.ts";
import type { RealBalls } from "./realBall.ts";
import type { RealTrophyShapes } from "./realTrophyShapes.ts";
import type { ReactNode } from "react";
import type { LiveGameChatMessage } from "./liveGameChat.ts";
import type { RecapReel } from "./recapReel.ts";
import type { ScoutTape } from "./scoutTape.ts";
import type { TickerItem } from "./ticker.ts";
import type { CollegeNetwork } from "./collegeNetworks.ts";
import type { CollegeTourneyNames } from "./collegeTourneyNames.ts";
import type { CollegeBrandKey, CollegeBrands } from "./collegeBrands.ts";
import type * as views from "../worker/views/index.ts";

import {
	awardSettingsSchema,
	type AwardPlayer,
	type AwardInfoCommon,
	type AwardInfoIndividual,
	type AwardInfoTeam,
	type AwardSettingIndividual,
	type AwardSettingTeam,
	type AwardSettings,
	type PlayerAwardBuiltIn,
	type PlayerAwardSimple,
	type PlayerAward,
	type Award,
	type Awards,
} from "../../common/types.ts";

export {
	awardSettingsSchema,
	type AwardPlayer,
	type AwardInfoCommon,
	type AwardInfoIndividual,
	type AwardInfoTeam,
	type AwardSettingIndividual,
	type AwardSettingTeam,
	type AwardSettings,
	type PlayerAwardBuiltIn,
	type PlayerAwardSimple,
	type PlayerAward,
	type Award,
	type Awards,
};

// Would be nice to make .at(-1) return T but idk how, so use the `last` function instead!
export type NonEmptyArray<T> = [T, ...T[]];

// Which players face aging applies to. Real players are the ones imported from
// a real-players league (they carry the flag or a Sports Reference id);
// everyone else was invented by the game.
export type FaceAgingScope = "all" | "fictional" | "real";

export type Env = {
	bbgmVersion: string;
	enableLogging: boolean;
	heartbeatID: string;
	mobile: boolean;
	// The game is run by a league's own server (server/): there is no screen, so
	// nothing is worked out for one.
	onServer?: boolean;
	useSharedWorker: boolean;
};

declare global {
	var bbgm: any; // Just for debugging, in worker and UI
	interface Window {
		bbgmVersion: string;
		enableLogging: boolean;
		freestar: any;
		getTheme: () => "dark" | "light";
		getThemeFilename: (theme: "dark" | "light") => string;
		mobile: boolean;
		releaseStage: "unknown" | "development" | "beta" | "production";
		themeCSSLink: HTMLLinkElement;
		useSharedWorker: boolean;
		withGoodUI: () => void;
		withGoodWorker: () => void;
		// The loading screen's (public/index.html).
		bootFailed: (step: "ui" | "backend", why: string) => void;
		bootLog: (text: string) => void;
	}

	const __NODE_ENV: "development" | "production" | "test";
	const __SPORT: "basketball" | "football" | "baseball" | "hockey";
	const __JSON_URLS: {
		names: string;
		namesFemale: string;
		realPlayerData: string;
		realPlayerStats: string;
	};
}

export type ViewsKeys = keyof typeof views;

export type View<Name extends ViewsKeys> = Exclude<
	Awaited<
		Name extends ViewsKeys
			? ReturnType<(typeof views)[Name]["load"]>
			: Record<string, unknown>
	>,
	void | { redirectUrl: string } | { errorMessage: string }
>;

export type AchievementWhen =
	| "afterAwards"
	| "afterFired"
	| "afterPlayoffs"
	| "afterRegularSeason";

export type Achievement = {
	slug: string;
	name: string;
	category: string;
	desc: string;
	check?: () => boolean | Promise<boolean>;
	when?: AchievementWhen;
};

export type AllStarPlayer = {
	injured?: true;
	pid: number;
	tid: number;
	name: string;
};

export type DunkAttempt = {
	toss: string;
	distance: string;
	move1: string;
	move2: string;
};

type DunkResult = {
	// Index of dunk.players
	index: number;

	// Last attempt is the first successful one
	attempts: DunkAttempt[];

	// undefined until a successful dunk or LOWEST_POSSIBLE_SCORE
	score?: number;
	made: boolean;
};

// Done rack when there are 5 entries here
type ThreeRack = boolean[];

export type ThreeResult = {
	index: number;
	racks: ThreeRack[];
};

export type AllStars = {
	season: number;
	teamNames: [string, string];
	teams: [AllStarPlayer[], AllStarPlayer[]];
	remaining: AllStarPlayer[];
	finalized: boolean; // Refers to if draft is complete or not
	type: GameAttributesLeague["allStarType"];

	// After game is complete
	gid?: number;
	score?: [number, number];
	sPts?: [number, number]; // Only if there was a shootout
	overtimes?: number;
	mvp?: {
		pid: number;
		tid: number;
		name: string;
	};

	dunk?: {
		players: AllStarPlayer[];

		// 2 rounds, plus tiebreaker rounds
		rounds: {
			tiebreaker?: true;
			dunkers: number[]; // Index of dunk.players

			// Default is 2 dunks per player per round, but tiebreaker rounds are 1 dunk per round
			dunks: DunkResult[];
		}[];

		controlling: number[]; // Indexes of dunk.players

		// Index of players array above. Undefined if still in progress
		winner?: number;

		// 2 players each because you can't jump over yourself, but the tallest/shortest player might be a contestant
		pidsTall: [number, number];
		pidsShort: [number, number];
	};

	three?: {
		players: AllStarPlayer[];

		rounds: {
			tiebreaker?: true;
			indexes: number[]; // Index of three.players

			results: ThreeResult[];
		}[];

		// Index of players array above. Undefined if still in progress
		winner?: number;
	};
};

export type CompositeWeights<RatingKey = string> = {
	[key: string]: {
		ratings: (RatingKey | number)[];
		weights?: number[];
		skill?: {
			label: string;
			cutoff?: number;
		};
	};
};

export type Conditions = {
	hostID?: number;
	// Run for a link's quick look (worker/api/linkPreview.ts), not opened: the
	// page isn't seen, so nothing is marked as seen.
	peek?: boolean;
	// Asked of a league's own server, which has no screen (common/leagueServer.ts):
	// what would have come up on it, for the device that asked.
	asked?: { said: Said[]; goTo?: string };
};

export type DraftLotteryResultArray<Completed = boolean> = {
	tid: number;
	originalTid: number;
	chances: number;
	pick: Completed extends true ? number : number | undefined;
	dpid: number;
}[];

export type DraftLotteryResult<Completed = true> = {
	season: number;
	draftType?:
		| Exclude<
				DraftType,
				"random" | "noLottery" | "freeAgents" | "noLotteryReverse"
		  >
		| "dummy";
	rigged?: GameAttributesLeague["riggedLottery"];
	result: DraftLotteryResultArray<Completed>;
} & (
	| {
			draftType: "nba2027";
			// This is so draftTeamHistory can show accurate historical progs for the nba2027 draftType. Values are indexes of the result array, not tids!
			nba2027: {
				restricted1: number[];
				restricted5: number[];
			};
	  }
	| {
			draftType?:
				| Exclude<
						DraftType,
						| "random"
						| "noLottery"
						| "freeAgents"
						| "noLotteryReverse"
						| "nba2027"
				  >
				| "dummy";
			nba2027?: undefined;
	  }
);

export type DraftPickSeason = number | "fantasy" | "expansion";

export type DraftPickWithoutKey = {
	dpid?: number;
	tid: number;
	originalTid: number;
	round: number;
	pick: number; // 0 if not set
	season: DraftPickSeason;
	note?: string;
	noteBool?: 1; // Keep in sync with note - for indexing
	// Its time ran out: it's made after the rest, or whenever its team wants
	// (common/draftTimes.ts).
	skipped?: true;
};

export type DraftPick = {
	dpid: number;
} & DraftPickWithoutKey;

export type DraftType =
	| "nba1994"
	| "nba2019"
	| "noLottery"
	| "noLotteryReverse"
	| "random"
	| "coinFlip"
	| "randomLottery"
	| "randomLotteryFirst3"
	| "nba1990"
	| "freeAgents"
	| "nhl2017"
	| "nhl2021"
	| "mlb2022"
	| "custom"
	| "cola"
	| "nba2027"
	| "tiered";

// Key is team ID receiving this asset
// Why store name and extra draft pick info? For performance a bit, but mostly in case old players are deleted in a league, the trade event will still show something reasonable
export type TradeEventAsset = (
	| {
			pid: number;
			name: string;
			contract: FlatContractInfo;
			ratingsIndex: number;
			statsIndex: number;
	  }
	| {
			dpid: number;
			season: DraftPickSeason;
			round: number;
			originalTid: number;
	  }
) & {
	// The team that gave it up, in a trade of three teams or more. Left out with
	// two: it can only be the other one (common/tradeSides.ts giverOf).
	fromTid?: number;
};

type TradeEventTeam = {
	assets: TradeEventAsset[];
};

// What each team got, in event.tids order.
export type TradeEventTeams = [
	TradeEventTeam,
	TradeEventTeam,
	...TradeEventTeam[],
];

export type DiscriminateUnion<T, K extends keyof T, V extends T[K]> =
	T extends Record<K, V> ? T : never;

// What a signing, release or draft pick changed, saved on its event so God Mode
// can take the move back exactly (core/player/revertTransaction.ts). Events
// logged before this existed have none and can't be reverted.
export type TransactionRevert = {
	// The phase the move was made in.
	phase: Phase;

	// The player just before the move.
	before: {
		tid: number;

		// What he was asking for (a free agent or draft prospect), or a summary of
		// the contract he was under (a player on a team). rookieResign is only in
		// events from before p.contracts (league DB version 81).
		contract: FlatContractInfo & { rookieResign?: true };

		numDaysFreeAgent: number;
		gamesUntilTradable: number;
		// On the NBA calendar: the calendar days gamesUntilTradable comes to.
		daysUntilTradable?: number;
		tradableOn?: string;
		ptModifier: number;
		yearsFreeAgent: number;
		jerseyNumber?: string;

		// Draft picks: his draft info as a prospect.
		draft?: PlayerWithoutKey["draft"];

		// Only in events from before p.contracts: releases that dropped salary rows,
		// the rows as they were. Not used anymore.
		salaries?: PlayerSalary[];
	};

	// Length of his transactions log before the move.
	numTransactions: number;

	// Only in events from before p.contracts: signings and draft picks, the
	// season the salary rows the move added start from. Not used anymore, since
	// the contract itself says when it starts.
	salaryStart?: number;

	// Draft picks: the contract the pick gave him, or the rookie contract demand
	// he'll sign later (hard cap, or no automatic rookie contracts).
	contract?: FlatContractInfo;

	// Signings: the team whose re-signing talks the move closed.
	negotiationTid?: number;

	// Releases: the move left the team owing the rest of his contract (dead
	// money).
	deadMoney?: true;

	// Releases of a player just drafted: the contract the release dropped,
	// since nobody pays it.
	droppedContract?: Contract;

	// Draft picks: the pick it spent.
	dp?: DraftPick;
};

// The college level's news as an older build kept it (no text): his
// position; a school's conference move, from and to cid; a draft move; an
// award; a statistical feat.
export type LegacyCollegeEventInfo = {
	pos: string;
	stars?: number;
	nil?: number;
	confs?: [number, number];
	// A draft move that isn't his leaving for the draft:
	// he declared (going pro, or testing the waters), heard his
	// projected pick at the combine, or withdrew at the deadline.
	draft?: "declared" | "testing" | "combine" | "withdrew";
	pick?: number;
	// An award: its name on his award list, and
	// whether it's a team he made rather than an award he won.
	award?: string;
	team?: true;
	// A statistical feat (collegeLevel/feats.ts): the
	// game, the other school, the score (his school's first), and
	// what he did ({points: 46, rebounds: 12}).
	feat?: {
		gid: number;
		oppTid: number;
		// The other school's Top 25 rank going in.
		oppRank?: number;
		score: string;
		won: boolean;
		parts: Record<string, number>;
	};
};

export type EventBBGMWithoutKey = (
	| {
			type: Exclude<
				LogEventType,
				"sisyphus" | "trade" | "freeAgent" | "reSigned"
			>;
			text: string;
			pids?: number[];
			dpids?: number[];
			tids?: number[];
			season: number;

			// < 10: not very important
			// < 20: somewhat important
			// >= 20: very important
			score?: number;

			// Releases and draft picks only.
			revert?: TransactionRevert;

			// The college level's news as an older build kept it, without its
			// text (util/collegeEventText.ts legacyCollegeEventText writes it).
			college?: LegacyCollegeEventInfo;

			// Rumors only (smartCpu/rumors.ts): how far the talk got - someone
			// wanting him (1), an offer turned down (2), close to a deal (3);
			// kind, how it was told (smartCpu/rumors.ts); seller, the player's
			// team; team, a story about one team's calls, and from, the teams
			// of the players it names (in their order).
			rumor?: {
				tier: number;
				kind?: string;
				seller?: number;
				buyer?: number;
				team?: number;
				from?: number[];
			};
	  }
	| {
			type: "sisyphus";
			pids: [number];
			tids: number[];
			season: number;
			wonTitle: boolean;

			// For TypeScript, never actually used
			score?: undefined;
			text?: undefined;
			dpids?: undefined;
	  }
	| {
			type: "trade";
			text?: string; // Only legacy will have text
			pids: number[];
			dpids: number[];
			// Every team in it: two, or more.
			tids: [number, number, ...number[]];
			season: number;

			// These three will only be undefined in legacy events
			phase?: Phase;
			score?: number;
			teams?: TradeEventTeams;

			// For AI-AI trades: what the AI was thinking, recorded at the moment of
			// the deal so trade history can be audited against intent (tiers match
			// event.tids order).
			aiTrade?: {
				initiatorTid: number;
				tiers: string[];
				dv: number;
				motivation: string;
			};

			// Why each team made it, as a smart CPU team read the deal when it did
			// (smartCpu/tradeReasons.ts), in event.tids order. None for a team a
			// person runs, or one that didn't judge the deal so.
			reasons?: (TradeReasons | undefined)[];
	  }
	| {
			type: "freeAgent" | "reSigned";
			text?: string; // Only legacy will have text
			pids: [number];
			// A school's signing (the college level's): a transfer's school
			// before, second.
			tids: [number] | [number, number];
			season: number;

			// A school's signing or re-signing: his position, recruiting
			// stars and NIL a year (thousands), in place of a contract, and
			// the season it runs through (NIL deals are a season at a time),
			// or a walk-on's (util/collegeEventText.ts schoolSigningText).
			college?: {
				pos: string;
				stars?: number;
				nil?: number;
				exp?: number;
				walkOn?: true;
			};

			// These three will only be undefined in legacy events
			phase?: Phase;
			score?: number;
			contract?: FlatContractInfo;

			// Realistic front offices, free agency in stages: how it was signed.
			how?: SigningHow;

			revert?: TransactionRevert;

			// Never defined, just for TypeScript
			dpids?: number[];
	  }
) & {
	// The day it happened ("YYYY-MM-DD"), when the league was on the NBA
	// calendar then (util/eventDate.ts). Undefined between seasons, on
	// classic numbered days, and for anything older.
	date?: string;
	// Written with games live by the league's clock (common/clockGame.ts):
	// when the last of them is over (ms), as it may be news they made.
	liveTill?: number;
};

// A player in a trade, as the team saying why it made it saw him then.
export type TradeReasonsPlayer = {
	pid: number;
	age: number;
	// What he does for its title chances over the seasons ahead, his salary
	// counted, in titles: what it loses without him, or gains with him.
	use: number;
	// His place among its players (1 the best) and the league's.
	rank: number;
	leagueRank: number;
	// How much better it expects him to be in three seasons (overall).
	growth: number;
	// His deal ends this season: his chance of re-signing with this team.
	stay?: number;
	// The seasons he played for it before it traded him.
	seasons?: number;
	pos?: string;
	// His per-game line that season, or the last one if this one has hardly
	// begun: points, rebounds, assists.
	line?: { season: number; pts: number; reb: number; ast: number };
	// His skills (as shown beside his name), and the one the rest of its
	// rotation is short of, that its lineups play better with.
	skills?: string[];
	fills?: string;
	// All-Star selections and MVPs, in all.
	stars?: number;
	mvps?: number;
	// Seasons out of its own past with him: titles won, for a player it
	// gives; seasons played before, for one it gets back.
	rings?: number[];
	before?: number;
	// How the team giving him got him.
	came?: { how: "draft" | "trade" | "signed"; season: number; pick?: number };
	// Games he still has to miss, when that is long.
	hurt?: number;
	// In it because the salaries wouldn't work without his.
	match?: true;
};

export type TradeReasons = {
	// Its chances of a title before and after the deal, from this season on
	// (from the next, once this one is over).
	from: number;
	before: number[];
	after: number[];
	// What it got past what it gave, in what the market pays (titles).
	price: number;
	// Its season so far, or the last one if this one has hardly begun.
	record?: {
		season: number;
		won: number;
		lost: number;
	};
	gets: TradeReasonsPlayer[];
	gives: TradeReasonsPlayer[];
	// Where the picks traded are in their draft, once that is known, by dpid.
	picks?: Record<number, number>;
	// Its best player once the deal is done.
	best?: { pid: number; name: string; age: number };
	// Made to clear cap room, or a place on the roster, rather than for what
	// came back.
	why?: "room" | "place";
	// Other teams that wanted the best player it gave, at that market moment.
	wanted?: number;
	// First-round picks it holds once the deal is done, and the last season
	// of them.
	firsts?: { n: number; through: number };
	// How its last season ended: playoff rounds won (-1 missed them) of so
	// many.
	last?: { season: number; rounds: number; of: number };
	// Its last ten games, this season.
	ten?: { won: number; lost: number };
	// Its best player hurt for long, not in the deal.
	hurt?: { name: string; games: number };
	// Days to the trade deadline, when it is near.
	deadline?: number;
};

export type EventBBGM = EventBBGMWithoutKey & {
	eid: number;
};

type GameTeam = {
	tid: number;
	players: any[];

	ovr?: number; // Undefined for legacy objects
	won?: number; // Undefined for legacy objects
	lost?: number; // Undefined for legacy objects
	tied?: number; // Undefined for legacy objects or if there are no ties in this sport
	otl?: number; // Undefined for legacy objects or if there are no otls in this sport

	playerFeat?: boolean;
	playoffs?: {
		seed: number;
		won: number;
		lost: number;
	};

	// A school's (a college game's): its Top 25 rank going into the game, if
	// ranked, and its conference record after it.
	rank?: number;
	wonConf?: number;
	lostConf?: number;

	// This stat is guaranteed to be here in all sports. Others maybe not
	pts: number;

	// Defined only if it's a shootout
	sPts?: number;

	// For stats
	[key: string]: any;
};

// Which old box scores are kept (League Settings, Save Old Box Scores), pro
// or college. BBGM's own: every game of the past pastSeasons seasons
// (pastSeasonsType), and each kind of game whatever its season. Added
// (2026-12-08): teams whose every game is kept (tids, constants.ts
// KEEP_BOX_SCORES_YOUR_TEAM for the user's), and past seasons for any kind
// or team (seasons, by its key or tid as a string; none = every season).
// College kinds: confTourney, ncaa, nit, event (their CollegeGameKind).
export type SaveOldBoxScores = {
	pastSeasons: number | "all";
	pastSeasonsType?: "your" | "all";
	note?: "your" | "all";
	playoffs?: "your" | "all";
	finals?: "your" | "all";
	playerFeat?: "your" | "all";
	clutchPlays?: "your" | "all";
	allStar?: "all";
	confTourney?: "your" | "all";
	ncaa?: "your" | "all";
	nit?: "your" | "all";
	event?: "your" | "all";
	tids?: number[];
	seasons?: Record<string, number>;
	// College: the games of the schools of the top this many prospects
	// (CollegeGame.prospectRank, collegeLevel/prospects.ts).
	topProspects?: number;
};

export type Game = {
	att: number;
	clutchPlays?: string[];
	day?: number; // Only optional for legacy
	// The night it was played ("YYYY-MM-DD"), on a calendar schedule.
	date?: string;
	// When it tipped (ScheduleGame.tip).
	tip?: number;
	// Simmed by auto play's real clock as it tipped: the real time (ms) of its
	// tip on the room's clock, and how long a minute of that clock took - the
	// same on every device, whatever the schedule does later. And how fast its
	// 3D plays (absent: 1x).
	onClock?: { tipAt: number; msPerMinute: number; speed3d?: number };
	finals?: boolean;
	forceWin?: number; // If defined, it's the number of iterations that were used to force the win/tie
	gid: number;
	lost: {
		tid: number;
		pts: number;
		sPts?: number;
	};
	neutralSite?: boolean;
	// Where a game on a neutral floor was played (see GameSite): a college
	// tournament's, an event's.
	site?: GameSite;
	note?: string;
	noteBool?: 1; // Keep in sync with note - for indexing
	// A "Day in the League" AI recap for the whole league day. Stored on the
	// day's ANCHOR game (the lowest-gid completed game of that season+day) so it
	// has a home in the existing games store - there's no per-day record - and
	// syncs/exports exactly like a game note. Read/written via setNote type:"day".
	dayNote?: string;
	dayNoteBool?: 1; // Keep in sync with dayNote
	// Set on an exhibition game's box score (exhibition games live in their own
	// database, not this league's), so league-only extras like the auto recap and
	// saved replays aren't looked up for it.
	exhibition?: boolean;
	numGamesToWinSeries?: number;
	numPeriods?: number; // Optional only for legacy, otherwise it's the number of periods in the game, defined at the start
	numPlayersOnCourt?: number;

	// Lineup-level scoring, for lineups in the box score and over a season. A
	// flat run of integers, `2 * numPlayersOnCourt + 4` per ten-man matchup -
	// see worker/util/gameShifts.ts. Not the All-Star game, and only in sports
	// and versions that record it, so often absent.
	shifts?: number[];
	// When things happened, for the box score's pictures of the game - see
	// worker/util/gameTimeline.ts. Flat runs of whole seconds of game: each
	// player's stints on the floor, each score, where each period ended, and
	// the seconds each row of `shifts` played.
	stints?: number[];
	scoring?: number[];
	// Who scored each row of `scoring`, for the written recap's runs and
	// droughts: pid * 2, plus 1 for a basket (vs free throws only), -1 for
	// nobody known. Absent on games from before it was kept.
	scorers?: number[];
	// Each shot, free throw, rebound, assist, steal, block, turnover and foul,
	// for the box score of a game while it's live: `t, pid and which` - see
	// common/liveFacts.ts. Only on games simmed to be shown live (and on ones
	// from before it was all kept, no misses, twos, free throws, turnovers or
	// fouls).
	boxLog?: number[];
	periodEnds?: number[];
	shiftSecs?: number[];
	// What the box score did while each player was on the floor, his team's
	// and the other's, for on/off - see worker/util/gameShifts.ts.
	onFloor?: number[];
	// The pregame point spread from the home team's perspective (positive = home
	// favored), as it was computed WHEN THE GAME WAS PLAYED. Stored because the
	// formula can see things (lineup synergy) that a finished box score cannot
	// reconstruct - re-deriving from the stored team ovrs alone would quote a
	// different number than the one shown before tipoff. Optional: games from
	// before this existed fall back to that re-derivation.
	spread?: number;

	// The same spread BEFORE the per-team form correction was applied - i.e.
	// the closed-form model's own number (see getTeamSpreadBias.ts). `spread`
	// above is what was actually quoted, and is what ATS records grade against;
	// this one is what the correction is measured from, and keeping the two
	// apart is what stops the correction from chasing its own tail. Absent on
	// games played before the correction existed, where the two were equal.
	spreadModel?: number;
	playoffs?: boolean;
	overtimes: number;
	scoringSummary?: unknown;
	// How the game unfolded - lead changes, the last lead, the run, the late
	// score - boiled down from the sim's score log. See common/gameFlow.ts.
	// Basketball only, and absent on games from before it was recorded.
	flow?: GameFlow;
	season: number;
	teams: [GameTeam, GameTeam];
	won: {
		tid: number;
		pts: number;
		sPts?: number;
	};
};

// The saved play-by-play stream of a live-simmed game, keyed by gid, so the
// game can be re-watched later exactly as it was first simmed. Stored in its
// own league-DB store and synced to the whole room.
export type LiveGamePlayByPlay = {
	gid: number;
	season: number;
	playByPlay: any[];
	// What everyone said while watching it live, each message anchored to the
	// play index it was sent at, so a replay shows the conversation unfolding
	// at the right moments. Travels with the league, exports included.
	chat?: LiveGameChatMessage[];
	// How everyone looked that night (see ReplayLooks). Missing on replays
	// saved before it was kept.
	looks?: ReplayLooks;
	// Where each shot was let go from, as the 3D court staged it, packed
	// (see LiveGame/gamecast/shots.ts) - for the shot chart on its box
	// score. Kept the first time it is watched in 3D.
	shots?: number[];
	// When it was simmed LIVE (ms, the simming device's clock): its result is
	// meant to be watched before it is read, on every device in the room (see
	// noticeLiveResults). Missing on games that were not watched live.
	liveAt?: number;
	// Each man's ratings for the 3D game as they stood at tip-off (see
	// worker/util/courtRatings.ts): every device, and every later look at it,
	// stages the game from the same men. Missing on games saved before.
	ratings?: FrozenRatings;
};

// A game's 3D ratings, as of its tip-off: each man's, in `keys` order - and
// how the device that simmed it stages a game (see CourtSwitches).
export type FrozenRatings = {
	keys: string[];
	of: Record<number, number[]>;
	switches?: CourtSwitches;
	// (How much its league shot threes, where not as today's do: the league's
	// threePointTendencyFactor - where the men stand, see spacing.ts in
	// court3d/learned.)
	era?: number;
};

// The simming device's own 3D switches (Global Settings "3D Game Sim", the
// hidden "not stepped"): kept with the game, so every device stages it the
// way that one did. Missing: each device its own.
export type CourtSwitches = {
	possession: boolean;
	step: boolean;
};

// A GAME'S RECAP PLAYS, for the Nightly Recap (see recapReel.ts): cut as it
// is simmed, keyed by gid, kept for the last few nights (see
// saveRecapReels.ts) and synced to the whole room.
export type RecapReelRow = {
	gid: number;
	season: number;
	day: number;
	reel: RecapReel;
	// (See LiveGamePlayByPlay.ratings.)
	ratings?: FrozenRatings;
	// The whole game's play-by-play, slim and packed (see recapGame.ts), on
	// rows saved before 2026-12-27: three times the reel, and no recap plays
	// it (NightlyRecap EXACT_CLIPS).
	game?: string;
	// Kept past its night for the plays of the year (common/yearPlays.ts): its
	// reel only those, no whole game, and no night's recap.
	year?: true;
	// A playoff game's. (A row saved before this was kept: see its box score.)
	playoffs?: true;
	// A college game's plays for its draft prospects' scouting reports
	// (collegeLevel/scouting.ts), kept through the season. A game with nothing
	// but these is marked `year`, with no recap plays: no night's recap.
	scout?: ScoutTape;
};

// A GAME'S STORY, KEPT (Auto-Save Stories, see core/game/gameStories.ts): its
// recap plays packed, once its night is past the recap's last few. Read from
// disk when it's opened, never held in memory.
export type GameStoryRow = {
	gid: number;
	season: number;
	day: number;
	numPlays: number;
	// {reel, ratings} (see RecapReelRow), as JSON, packed.
	packed: string;
	// A college game that wasn't on its night's recap, only picked in the
	// setting: on its own page, not in its night's story.
	alone?: true;
};

// HOW A GAME LOOKED THE NIGHT IT WAS PLAYED.
//
// A replay re-stages the saved play-by-play exactly, but a face ages with
// the seasons and a team can change its floor, so a game rewatched years
// later would star today's older faces on today's court. The 3D court
// draws a saved replay from this instead.
export type ReplayLooks = {
	players: Record<
		number,
		{
			face?: FaceConfig;
			imgURL?: string;
			hgt?: number;
			weight?: number;
			// His picked gear that night (see common/playerGear.ts), and his
			// real shoes from Real Team Info (a picture's link - see
			// common/realShoes.ts).
			gear?: PlayerGear;
			realShoe?: string;
			// What he had been hurt lately (see common/hurtGear.ts).
			hurt?: Hurt[];
			// What the real man wore that season (see common/realGear.ts).
			realGear?: PlayerGear;
			// Not a real player: his face is made up.
			madeUp?: true;
			// How old he was that season.
			age?: number;
		}
	>;
	teams: Record<
		number,
		{
			region?: string;
			name?: string;
			abbrev?: string;
			imgURL?: string;
			colors?: [string, string, string];
			jersey?: string;
			court?: CourtStyle;
			jerseySkins?: JerseySkinIds;
			// Its own gear that night (Team Gear - see common/playerGear.ts).
			gear?: TeamGear;
			// Its own score bug that night (null: none). Missing on replays
			// saved before it was kept: today's, or its season's from Apply
			// Team Info (see replayRealLooks.ts).
			scoreBug?: ScoreBugStyle | null;
			// (Football: its helmet and uniform, and its stadium.)
			helmet?: HelmetLook;
			stadium?: StadiumLook;
		}
	>;
	// The home team's building that night. Missing on replays saved before
	// it was kept.
	arena?: ArenaLooks;
};

// THE HOME BUILDING THE NIGHT OF A GAME: how many it seats, how much the
// town is behind its team, and what hangs in its rafters - the
// championships won before that season, and the jersey numbers retired by
// then.
// A school's own building, from School Info (collegeLevel/schoolInfo.ts):
// one of the game's college buildings (court3d/bowlData.ts COLLEGE_BOWLS,
// its neutral copy) by key, and - its branded copy, kept with the file,
// not the game (Alex, 2026-12-06) - that building baked again in its
// colors (bowl .bin and lightmap .webp, https) and the colors its seats
// (and second and third seats, benches, and box-front stripes) are drawn in.
export type SchoolArena = {
	building: string;
	bin?: string;
	light?: string;
	seat?: string;
	seatDark?: string;
	seatThird?: string;
	bench?: string;
	trim?: string;
	// What else of the building is painted in the school's colors, by material
	// (court3d/bowlGl.ts BOWL_MATERIALS): Gersten Pavilion's walls, benches.
	paint?: Record<string, string>;
	// What the pads of its two baskets are colored (the left one's from the TV
	// side, the right one's), where not the school's first color.
	pads?: [string, string];
	// What the bands on its own walls say (the Robins Center's: the school's
	// whole name).
	band?: string;
};

// What a building is called, the town it is in - and a picture of its name as its own signs have
// it (light, on nothing: it goes on their black), if the file has one. And
// the board over its court, where the real one has a shape of its own: its
// files as scoreboard.py exports them (see gpu/scoreboard.ts OwnBoard).
export type VenueName = {
	name: string;
	city?: string;
	state?: string;
	sign?: string;
	// (The one over its ends, where that says something else.)
	signEnd?: string;
	board?: { bin: string; light: string };
	// What the signs in it said in those years (an old one's, painted: see
	// arenaAds.ts AdPlan.painted).
	ads?: NonNullable<CourtStyle["arenaAds"]>;
};

// A NEUTRAL FLOOR: where a game neither team is at home for is played (the
// college level's tournaments and events - collegeLevel/sites.ts). Its city;
// its building's name (a School Info file's only - the game's own name none);
// its seats; what kind of building it is; and, once played, who was there.
export type GameSite = {
	city: string;
	// Two-letter state, or a country.
	state?: string;
	arena?: string;
	seats: number;
	latitude?: number;
	longitude?: number;
	// A football dome (the national semifinals), an arena, a gym, a hotel
	// ballroom (some November events).
	kind?: "arena" | "dome" | "gym" | "ballroom";
	// One of the game's 3D buildings (court3d/bowlData.ts) to draw it as, if
	// not the one its seats give it.
	building?: string;
	// What's played there, for its boards and floor (a tournament's name,
	// an event's): kept with a game's site, not a file's.
	event?: string;
	// Its own floor there (a file's: the tournament's floor that season, a
	// picture from above as a school's court is), else the game's plain
	// neutral one (court3d/neutralSite.ts).
	court?: {
		floorImageURL: string;
		// The floor for the site's second game day, when the floor changes
		// between them (the NCAA paints its round on the ends: FIRST ROUND,
		// then SECOND ROUND; SWEET SIXTEEN, then ELITE EIGHT). A game's own
		// site carries only the floor it is played on.
		secondDayFloorImageURL?: string;
		floorLines?: "picture";
		// Where the two teams' logos go on it (see CourtTeamSlot) - and, for
		// the game being shown, those logos (put there by the game, never
		// saved with a site).
		teamSlots?: CourtTeamSlot[];
		decals?: CourtDecalPlaced[];
	};
	// The crowd that night: each side's share of it in its colors (in the
	// box score's order, home side first), and how loud the building is (0
	// to 1, as a home team's hype - see court3d/houseNight.ts).
	crowd?: { att: number; fans: [number, number]; energy: number };
};

// WHERE A TEAM'S LOGO GOES ON A NEUTRAL FLOOR: as the real one has the two
// teams', each in front of its own bench - the logo of the team on that
// bench ("left": the visitors', "right": the home side's, as the game seats
// them), fitted to the box (feet on the 94 x 50 court, x from the left
// baseline, y from the far sideline; turned `rot` degrees clockwise) and
// painted in `ink`, its light parts in `light` or let go (see
// CourtConfSlot) - or in its own colors, with neither.
export type CourtTeamSlot = {
	bench: "left" | "right";
	x: number;
	y: number;
	w: number;
	h: number;
	rot?: number;
	ink?: string;
	light?: string;
};

export type ArenaLooks = {
	// Split-campus schedule, saved with the game for replays.
	conferenceHome?: boolean;
	gardenHome?: boolean;
	phillyHome?: boolean;
	capacity?: number;
	// A neutral floor's building (see GameSite): where, and the crowd that
	// night - no home team's banners, seats or name in it.
	site?: GameSite;
	// A school's own building (School Info), if it has one.
	own?: SchoolArena;
	// What the building is called, for the signs in it: only what Team Info
	// (or School Info) names it - left out, they say the home team's town.
	named?: VenueName;
	// The home team's hype that night (0 to 1): how full the seats are and
	// how loud the crowd is in the 3D game (see court3d/houseNight.ts).
	// Missing on replays saved before it was kept: a full house, as then.
	hype?: number;
	titles: number[];
	// How the team looked the season of each title (in step with titles), for
	// its banner.
	titleLooks?: { colors: [string, string, string]; imgURL?: string }[];
	retired: {
		// Optional player photo, separate from the historical team logo.
		portraitURL?: string;
		number: string;
		name?: string;
		// The colors of the jersey it is shown in.
		colors?: [string, string, string];
		// For a banner in the team's own style (see bannerStyle): who for
		// (`text`, the league's words for it), the seasons he played here,
		// the season it went up, the team's logo the season it is shown in.
		first?: string;
		last?: string;
		text?: string;
		tenure?: [number, number];
		// In the Hall of Fame (by then).
		hof?: boolean;
		// The team as named the season it's shown in.
		region?: string;
		team?: string;
		season?: number;
		imgURL?: string;
	}[];
	// The home team's banners' style, from Team Info (see
	// common/realBanners.ts) - its banners in place of the game's own - and
	// what they hang for: its titles, conference titles and division titles,
	// each as the team was that season.
	bannerStyle?: BannerSet;
	honors?: BannerHonor[];
};

export type BannerHonor = {
	kind: "title" | "conf" | "div";
	season: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
	imgURL?: string;
	conf?: string;
	div?: string;
	// Who played for it that season, most minutes first (for a style that
	// lists them: see BannerRow's "names").
	roster?: string[];
};

// One team's line in a contested free-agency roll: its mood-derived odds and
// its band on the 1-100 roll, kept so the result can be shown fully.
export type FaRollTeam = {
	tid: number;
	abbrev: string;
	mood: number; // summed mood components toward this team (the UI number)
	// What it offered him a year (in a league with a server of its own).
	amount?: number;
	oddsPct: number;
	lo: number; // inclusive band of the roll
	hi: number;
};

export type FaDayResultItem =
	| {
			type: "contest";
			pid: number;
			name: string;
			round: number;
			teams: FaRollTeam[];
			roll: number; // 1-100 (1-1000 in a league with a server of its own)
			winnerTid: number;
			amount: number;
			exp: number;
	  }
	| {
			type: "unopposed";
			pid: number;
			name: string;
			round: number;
			tid: number;
			abbrev: string;
			amount: number;
			exp: number;
	  }
	| {
			// The player wouldn't negotiate with the team that ranked him.
			type: "refused";
			pid: number;
			name: string;
			tid: number;
			abbrev: string;
	  }
	| {
			// The team couldn't legally offer the asking price (cap rules).
			type: "ineligible";
			pid: number;
			name: string;
			tid: number;
			abbrev: string;
	  }
	| {
			// Realistic front offices: he chose among his offers (or would have
			// waited, with waitPct), on a 0-100 roll.
			type: "choice";
			pid: number;
			name: string;
			offers: {
				tid: number;
				abbrev: string;
				amount: number;
				exp: number;
				oddsPct: number;
			}[];
			waitPct: number;
			roll: number;
			winnerTid: number;
			amount: number;
			exp: number;
	  };

// The record of one multiplayer free-agency day: how each claim resolved
// (odds, roll, winner) - but no team's board: a board is that team's alone,
// never shown to anybody else. (`boards`: only in days recorded before that,
// and never sent to the page - see the freeAgents view.)
export type FaDayResults = {
	key: string; // `${season}-${daysLeft}`
	season: number;
	daysLeft: number; // before this day simmed
	// Out of free agency, in a league with a server of its own: the day of games
	// it was settled ahead of (0: the season's first), and its date.
	day?: number;
	date?: string;
	// Free agency in stages: the stage (STAGES index).
	stage?: number;
	items: FaDayResultItem[];
	boards?: {
		tid: number;
		abbrev: string;
		pids: { pid: number; name: string }[];
	}[];
	at: number;
};

// A TEAM'S UNIFORM FOR THE 3D LIVE GAME, AS A PICTURE (see
// ui/views/LiveGame/court3d/kitArt.ts). The picture itself rides along as a
// data URL, so it goes wherever the league file goes and syncs once, not with
// every game its team plays - the team record, rewritten after each game,
// holds only the id. Kept by what is in it: the id is a hash of the picture.
export type JerseySkin = {
	id: string;
	url: string;
	at: number;
};

export type JerseySkinIds = { home?: string; away?: string };

// The All-Star game's look (see GameAttributesLeague.allStarLook).
export type AllStarLook = { jerseySkins?: JerseySkinIds; court?: CourtStyle };

// A user-attached image (uploaded to imgbb, referenced by URL), shown in a
// player's or team's image gallery. `id` is a client-generated UUID so images
// added independently on different synced devices never collide (unlike an
// autoincrement key). `playerIds` are the tagged players - an image can tag
// several players and then appears in each of their galleries.
export type Image = {
	id: string;
	url: string;
	playerIds: number[];
	tid?: number;
	category: string; // e.g. "profile", "draft", "postgame", "other"
	caption?: string;
	season: number; // season the image relates to / was added in
	at: number; // ms timestamp added, for ordering
};

// One generated trading card. `setId`/`variantId` index into CARD_SETS and are
// the card's LOOK; `season` is what the card DEPICTS and is the year printed on
// it, so a 1985-86 Star design can show a 2026 season. `id` is a
// client-generated UUID so cards made independently on different synced devices
// never collide.
export type TradingCard = {
	id: string;
	pid: number;
	season: number;
	setId: string;
	variantId: string;
	// Denormalized so a card whose set is later renamed still reads correctly.
	title: string;
	frontURL: string;
	backURL?: string;
	at: number;
	// Who made it, for the multi-device case. Free text, may be missing on old
	// rows.
	by?: string;
};

export type GamePlayer = any;

export type GameResults = any;

type GameAttributesNonLeague = { lid: undefined };

export type ScheduledEventGameAttributes = {
	type: "gameAttributes";
	season: number;
	phase: Phase;
	info: Partial<GameAttributesLeague>;
};

export type ScheduledEventTeamInfo = {
	type: "teamInfo";
	season: number;
	phase: Phase;
	info: {
		tid: number;
		abbrev?: string;
		cid?: number;
		colors?: [string, string, string];
		did?: number;
		imgURL?: string;
		imgURLSmall?: string;
		jersey?: string;
		name?: string;
		pop?: number;
		region?: string;
		srID?: string;
		stadiumCapacity?: number;
	};
};

// Changing conferences and divisions requires also specifying which division each team is in. Also there is no way to edit confs/divs from SettingsForm
type ScheduledEventConfsDivs = {
	type: "confsDivs";
	season: number;
	phase: Phase;
	info: {
		confs: GameAttributesLeague["confs"];
		divs: GameAttributesLeague["divs"];

		// Teams not listed here keep the did they had before
		teams: {
			tid: number;
			did: number;
		}[];
	};
};

// No way to edit awards from SettingsForm
type ScheduledEventAwards = {
	type: "awards";
	season: number;
	phase: Phase;
	info: {
		awards: GameAttributesLeague["awards"];
	};
};

export type ScheduledEventWithoutKey = (
	| ScheduledEventTeamInfo
	| ScheduledEventGameAttributes
	| ScheduledEventConfsDivs
	| ScheduledEventAwards
	| {
			type: "expansionDraft";
			season: number;
			phase: Phase;
			info: {
				// Actually stadiumCapacity is optional
				teams: (ExpansionDraftSetupTeam & {
					tid: number;
					srID?: string;
				})[];
				numProtectedPlayers?: number;
			};
	  }
	| {
			type: "contraction";
			season: number;
			phase: Phase;
			info: {
				tid: number;
			};
	  }
	| {
			type: "retirePlayer";
			season: number;
			phase: Phase;
			info: {
				pid: number;
			};
	  }
	| {
			type: "unretirePlayer";
			season: number;
			phase: Phase;
			info: {
				pid: number;
			};
	  }
) & { id?: number };

export type ScheduledEvent = ScheduledEventWithoutKey & { id: number };

export type GameAttributeWithHistory<T> = NonEmptyArray<{
	start: number;
	value: T;
}>;

export type ExpansionDraftSetupTeam = {
	abbrev: string;
	region: string;
	name: string;
	imgURL: string | undefined;
	imgURLSmall?: string;
	colors: [string, string, string];
	jersey?: string;
	pop: string;
	stadiumCapacity: string;
	did: string;
	takeControl: boolean;

	// tid is for referencing a disabled current team
	tid?: number;
};

export type NamesLegacy = {
	first: {
		[key: string]: [string, number][];
	};
	last: {
		[key: string]: [string, number][];
	};
};

// A conference. Identified by cid everywhere - teams, team seasons and
// divisions all reference one by cid and never copy its name or logo - so
// this list is the single source of truth for what a conference is called
// and what it looks like. See common/confs.ts.
export type Conf = {
	cid: number;
	name: string;
	abbrev?: string;
	// Logo URL, shown beside the name wherever a team's conference is drawn.
	imgURL?: string;
	// A college conference's tier (CollegeConf), in Manage Confs.
	tier?: number;
};
export type Div = { cid: number; did: number; name: string; abbrev?: string };

export type InjuriesSetting = {
	name: string;
	frequency: number;
	games: number;
}[];

// What the Team Finances salary table is counting, per team. Cosmetic: it
// changes which rows the totals add up on that page and nothing else - no sim
// input, no contract, no roster decision. The user's plan for the books, saved
// so it survives leaving the page.
export type TeamFinancesPlan = {
	[tid: number]: {
		// Players whose SIGNED salary has been taken off the books ("what do we
		// look like without him"). Stored as the exceptions, so a player joining
		// the roster counts by default. (A school's offers to recruits count by
		// default too, so one unticked is here.)
		droppedPids: number[];
		// Players and picks whose PROJECTED salary is being counted - the ones the
		// user intends to keep at that price. Stored as inclusions, since counting
		// nobody's projection is the honest default.
		keptPids: number[];
		keptDpids: number[];
	};
};

export type TragicDeaths = {
	reason: string;
	frequency: number;
}[];

type FootballOvertime = "suddenDeath" | "exceptFg" | "bothPossess";

export type SchoolInfo = {
	abbrev: string;
	region: string;
	name: string;
	cid: number;
	// Its logo (collegeLogo.ts schoolLogo: its own, else its letter mark).
	imgURL?: string;
	imgURLSmall?: string;
};

export type GameAttributesLeague = {
	aiJerseyRetirement: boolean;
	// Pictures laid on every court on an occasion (see CourtDecal).
	courtDecals: CourtDecal[];
	// The league's own score bug for the 3D game, or null for the default.
	scoreBug: ScoreBugStyle | null;
	// The national networks' score bugs: the night's biggest game is theirs
	// (see NationalBroadcast).
	nationalBroadcasts: NationalBroadcast[];
	// Which list of them Real Team Info last put on (a fingerprint of it, ""
	// none): a new season puts the file's on only when it has changed, so
	// networks the league imported itself stay till then.
	realNationalPutOn: string;
	// The championship trophy at center court in the finals, from Real Team
	// Info ("pic:<id>" or a link; "" none - the game has none of its own). A
	// court's own trophyURL comes first.
	finalsTrophyURL: string;
	// The All-Star game's look, from Real Team Info's allStar (null: none -
	// the game has none of its own): the two sides' uniforms, the home side
	// in "home", the other in "away", and the floor, its pictures kept as a
	// team's are.
	allStarLook: AllStarLook | null;
	// The college league's logo (a link, "" none: the word), from League
	// Settings, a league file or Real Team Info's leagueLogos: on the
	// Pro/College switch and the history pages, as leagueLogo is the pro
	// league's.
	collegeLeagueLogo: string;
	// The pro and college leagues' names (e.g. "NBA", "NCAA"; "" none: the
	// word "League"), from League Settings or Real Team Info's leagueNames:
	// in the menus, page titles and news (common/leagueWord.ts).
	leagueName: string;
	collegeLeagueName: string;
	// The real shoes Real Team Info lists, by "brand/shoe" (see
	// common/realShoes.ts): to pick from in Customize Player.
	realShoeList: Record<string, RealShoe>;
	// What the rest of the league wore, season by season (common/realShoes.ts
	// "common"), and the marks on its gear (common/realGear.ts "marks").
	realShoesCommon: ShoesCommon;
	realGearMarks: Record<string, string>;
	// The makers his gear can be picked from (see realGear.ts GearBrands).
	realGearBrands: GearBrands;
	// The real game balls Real Team Info lists, by the season each came in
	// (see common/realBall.ts): the 3D game's ball for a game's season.
	realBalls: RealBalls;
	// And the championship trophy's shapes, by the season each came in (see
	// common/realTrophyShapes.ts): the 3D game's, as a title is won.
	realTrophyShapes: RealTrophyShapes;
	aiTradesFactor: number;
	allStarGame: number | null;
	allStarNum: number;
	allStarType: "draft" | "byConf" | "top";
	allStarDunk: boolean;
	allStarThree: boolean;
	alwaysShowCountry: boolean;
	autoExpand:
		| {
				phase: "vote";
				abbrevs: string[];
		  }
		| undefined;
	autoExpandProb: number;
	autoExpandNumTeams: number;
	autoExpandMaxNumTeams: number;
	autoExpandGeo: "naFirst" | "naOnly" | "any";
	autoRelocate:
		| {
				phase: "vote";
				tid: number;
				abbrev: string;
				realigned?: number[][];
		  }
		| undefined;
	autoRelocateProb: number;
	autoRelocateGeo: "naFirst" | "naOnly" | "any";
	autoRelocateRealign: boolean;
	autoRelocateRebrand: boolean;
	awards: AwardSettings;
	brotherRate: number;
	budget: boolean;
	challengeNoDraftPicks: boolean;
	challengeNoFreeAgents: boolean;
	challengeNoRatings: boolean;
	hideRatingsOnesDigit: boolean;
	hideRatingsOnesDigitExceptProspects: boolean;
	// With the college level: which level(s) the coarse ratings cover.
	hideRatingsOnesDigitLevel: "both" | "pro" | "college";
	// Your own team shown exact (each device its own team) - only while the
	// league is connected to its cloud room, with the second one on.
	hideRatingsOnesDigitExceptUserTeam: boolean;
	hideRatingsOnesDigitUserTeamCloudOnly: boolean;
	// ...and every team a person runs, on every device, while it's connected.
	hideRatingsOnesDigitAllUserTeams: boolean;
	// Device-local (never synced): this device has put its own team back on the
	// tens digit, for a screenshot.
	hideRatingsOnesDigitUserTeamToo: boolean;
	hideTeamRatings: boolean;
	teamRatingsDelaySeasons: number;
	challengeNoTrades: boolean;
	// God Mode: trading reopened after the deadline, until the next phase.
	tradesAfterDeadline: boolean;
	challengeLoseBestPlayer: boolean;
	challengeFiredLuxuryTax: boolean;
	challengeFiredMissPlayoffs: boolean;
	challengeSisyphusMode: boolean;
	challengeThanosMode: number;
	thanosCooldownEnd: number | undefined;
	confs: NonEmptyArray<Conf>;
	daysLeft: number;
	defaultStadiumCapacity: number;
	dh: "all" | "none" | number[];
	difficulty: number;
	difficultyTrade: number | null;
	difficultySigning: number | null;
	difficultyRevenue: number | null;
	divs: NonEmptyArray<Div>;
	draftAges: [number, number];
	// Reshape generated draft prospects into specialists - good ratings
	// better, bad ratings worse. See draft/specializeProspects.ts.
	specializedDraftProspects: boolean;
	// Reshape generated draft prospects' skills to be spread and paired like
	// real NBA players'. Wins over specializedDraftProspects when both are on.
	// See draft/realisticProspects.ts.
	realisticDraftProspects: boolean;
	// Age-aware, less novelty-heavy, more varied GENERATED faces. See
	// worker/util/realisticFaces.ts.
	realisticFaces: boolean;
	// Whether a face changes over a career - hairlines recede, beards arrive.
	// Separate from realisticFaces, which only decides how a face is drawn the
	// day it is made.
	faceAging: boolean;
	// Which players faceAging applies to.
	faceAgingPlayers: FaceAgingScope;
	draftPickAutoContract: boolean;
	draftPickAutoContractPercent: number;
	draftPickAutoContractRounds: number;
	draftType: DraftType;
	draftLotteryCustomChances: number[];
	draftLotteryCustomNumPicks: number;
	elam: boolean;
	// Lets a team plan its own substitution pattern instead of leaving it to
	// the coach. Off by default; nothing changes for a league that never turns
	// it on.
	rotationPlans: boolean;
	// What games are played on: BBGM's own sim, or the one over it in which teams
	// decide like the NBA's (GameSim.basketball/realistic.ts). College games are
	// always on the realistic one.
	gameSimEngine: "realistic" | "original";
	elamASG: boolean;
	elamMinutes: number;
	elamOvertime: boolean;
	elamPoints: number;
	equalizeRegions: boolean;
	fantasyPoints?: "standard" | "ppr" | "halfPpr";
	forceRetireAge: number;
	forceRetireSeasons: number;
	foulsNeededToFoulOut: number;
	foulsUntilBonus: [number, number, number];
	foulRateFactor: number;
	gameOver: boolean;
	gender: "female" | "male";
	goatFormula?: string;
	goatSeasonFormula?: string;
	// College basketball league (set at creation, never toggled). Off for every
	// pro league, so nothing college-specific ever runs there.
	college: boolean;
	collegeConfTourney?: CollegeConfTourney;
	// User schools whose recruiting runs on autopilot.
	collegeAutoRecruit?: number[];
	collegeCoach?: CollegeCoach;
	collegePolls?: CollegePolls;
	collegeNit?: CollegeNit;
	// Another league (a pro one) that departing players are sent to as draft
	// prospects.
	collegeLinkedLid?: number;
	// College settings. Multipliers are 1 for realistic.
	collegePortalRate: number;
	collegeRetentionEase: number;
	collegeRecruitingDifficulty: number;
	collegeNilScale: number;
	collegeNilWeight: number;
	collegeDepartureRate: number;
	collegePrestigeRate: number;
	collegeCoachFiring: boolean;
	collegeJobOffers: boolean;
	// A pro league's college level (collegeLevel/): every school plays its
	// season alongside the pro one, in stores of its own. A league setting;
	// switched on, the schools arrive at the next preseason.
	collegeLevel: boolean;
	// Turned on in League Settings outside a preseason (api
	// turnOnCollegeLevel): collegeLevel goes on at the next preseason, when
	// the schools arrive (collegePreseason). Until then nothing college runs.
	collegeLevelPending?: boolean;
	// The award races (MVP, Rookie, Defense) as they stood each time a sim
	// stopped in this regular season, newest last: each race's leaders in
	// order. (Of older stops only the ones that changed a favorite, without
	// `races`.) See core/awards/awardRacePulses.ts.
	awardRacePulses?: {
		season: number;
		day: number;
		races: Record<string, number[]>;
		// Each race's favorite, and since when.
		favorites?: Record<string, RaceFavorite>;
	}[];
	collegeConfs?: CollegeConf[];
	// Seasons of college box scores kept, this one included (Alex, 12-04:
	// 3 by default). Standings, stats and records are always kept.
	collegeBoxScoreSeasons: number;
	// Box scores of regular season games no human's school plays in (League
	// Settings): "full", or "slim", team totals only (collegeLevel/sim.ts).
	// Every game is played out either way and player stat lines count (Alex
	// 12-05: a legit college sim, no quick results). Postseason games always
	// keep full box scores.
	collegeGameDetail: "full" | "slim";
	// How hard it is for coached schools (Alex 12-07: its own, beside BBGM's
	// Difficulty): BBGM's scale (Easy -0.25, Normal 0, Hard 0.25, Insane 1).
	// A coach's recruiting work counts 1/(1+d) as much (collegeLevel/
	// recruiting.ts collegeWork) and his returners' chance of leaving is
	// x(1+d) (stay.ts), as BBGM's difficulty works on a user team's mood.
	collegeDifficulty: number;
	// Schools move between conferences over the years
	// (collegeLevel/realign.ts). Off: conferences stay as they started.
	collegeRealignment: boolean;
	// Schools coached by someone in this league, and the one this device's
	// user coaches (like userTids and userTid).
	collegeUserSids?: number[];
	userSid?: number;
	// Coaching no school, the one this device follows on the college side
	// (like a spectator's userTid): its games, news and pages. Per device.
	followSid?: number;
	// The Watch List only switch on the college side (per device): its pages,
	// scores bar and ticker as if the players flagged on this device were all
	// there is in college (collegeLevel/watchScope.ts).
	collegeWatchOnly?: boolean;
	// The school this device's user coached from each season on (start, and
	// sid, undefined for none), like userTid's season history: "Under your
	// control" on the school picker.
	// (left: following now, the school given up the same season, which
	// leaves no row of its own: his to go back to.)
	userSidHistory?: {
		start: number;
		sid: number | undefined;
		left?: number;
	}[];
	// The coaching carousel (collegeLevel/carousel.ts): the season the
	// athletic director last judged the coach of school sid, and what came of
	// it. Not fired: the schools offering him their job, until the pro draft
	// (BBGM's otherTeamsWantToHire). Fired: the schools that would still hire
	// him, until he picks one (BBGM's gameOver).
	collegeCarousel?: CollegeCarousel;
	// The last recruiting week played this season (recruiting.ts).
	collegeRecruitWeek?: number;
	// The stay-or-leave screen is open (from the national title game to the
	// portal opening), and the transfer portal's last round played
	// (collegeLevel/stay.ts, portal.ts). Undefined when closed.
	collegeStayOpen?: number;
	collegePortalRound?: number;
	// Pro regular season days, counted when it started, which the college
	// season is spread over.
	collegeProDays?: number;
	// Each season's college nights on the pro days they're played with
	// (collegeLevel/proDays.ts), the last few seasons.
	collegeDayMaps?: Record<number, CollegeDayMap>;
	// The first draft college players enter (collegeLevel/draftClass.ts): the
	// season the schools arrived. Undefined until they have.
	collegeDraftFrom?: number;
	// Which NIL money the college level's deals are in: 2 since the real-life
	// rebuild (2026-12-08, common/collegeNil.ts); a league still at 1 has its
	// deals and asks repriced once (collegeLevel/nilReprice.ts).
	collegeNilModel: number;
	// The stars of the players the schools started with follow the arrival
	// rule (collegeLevel/setup.ts giveArrivalStars): set when they arrive, and
	// by Fix Recruit Stars in a league whose schools arrived before 2026-12-09
	// (collegeLevel/starsRepair.ts).
	collegeArrivalStars?: boolean;
	// The first college class (by its first season) whose made-up players
	// were made next to the real draft classes, pros only where those don't
	// fill the draft (collegeLevel/setup.ts calibrateClass, 2026-12-15 on):
	// set as the schools arrive, or with an older league's next class. Fix
	// College Classes fixes the classes before it once (collegeLevel/
	// classesFit.ts).
	collegeClassesFitFrom?: number;
	// COLLEGE HISTORY (League Settings' College History, collegeLevel/
	// history.ts): the seasons before the schools arrived played by the
	// college engine one at a time, and what carries from each to the next.
	collegeHistory?: CollegeHistoryPlan;
	// Its careers already written (the pros drafted in those seasons, and
	// today's college players' seasons before), while it runs.
	collegeHistoryCareers?: CollegeHistoryCareer[];
	// The first college season the league has: the schools' arrival
	// (collegeDraftFrom), or the first one College History played.
	collegeFirstSeason?: number;
	// The College Hall of Fame's inductees, before version 106 (since, a flag
	// on each, p.collegeHof): only in an older league file or from a device
	// on an older build, and moved onto the players when it's seen
	// (collegeLevel/hallOfFame.ts moveLegacyCollegeHof).
	collegeHof?: number[];
	// Real-player leagues: college fills the draft classes right away, the
	// real prospects in them going to college like made-up ones
	// (collegeLevel/setup.ts convertMadeUpClasses). Off: college feeds the
	// draft once the real classes run out.
	collegeReplaceRealClasses: boolean;
	// How much real players' college progs follow the path to their real
	// draft-day ratings, 0 to 1 (collegeLevel/realProgs.ts), like
	// realPlayerDeterminism for pros.
	collegeRealPlayerDeterminism: number;
	// This season's Top 25 polls (collegeLevel/polls.ts).
	schoolPolls?: SchoolPolls;
	// Its ballots, and the panel voting this season (not sent to the UI).
	schoolPollBallots?: SchoolPollBallots;
	schoolPollVoters?: { season: number; voters: PollVoter[] };
	collegeBracketology?: CollegeBracketology;
	// The college TV networks a School Info file lists (see
	// common/collegeNetworks.ts), their pictures kept in the league, and
	// which list that was (a fingerprint).
	collegeNetworks?: CollegeNetwork[];
	collegeNetworksPutOn?: string;
	// This season's early-season events, conference tournaments and national
	// tournament (collegeLevel/postseason.ts).
	collegePostseason?: CollegePostseason;
	// Rivalries from a School Info file (collegeLevel/rivalries.ts); unset,
	// the built-in ones.
	collegeRivalries?: CollegeRivalry[];
	// The national tournament: its name and field (76 = the 2027 format
	// with a 12-game opening round, Alex 12-04; 68, 65, 64 the older ones).
	collegeTourneyName: string;
	collegeTourneyTeams: number;
	// The rest of what a School Info file calls the tournaments, their rounds
	// and regions, the events and challenges (common/collegeTourneyNames.ts);
	// unset, the game's own.
	collegeTourneyNames?: CollegeTourneyNames;
	// The real names and logos of the college pages, poll and national
	// awards from a School Info file (common/collegeBrands.ts); unset, the
	// game's own.
	collegeBrands?: CollegeBrands;
	// The second tournament for the best teams left out (0 teams: none).
	collegeSecondTourneyName: string;
	collegeSecondTourneyField: number;
	// Each school's names by sid, as teamInfoCache is each team's, for the
	// pages that show schools where they show teams.
	schoolInfoCache: SchoolInfo[];
	godMode: boolean;
	godModeInPast: boolean;
	gracePeriodEnd: number;
	groupScheduleSeries: boolean;
	heightFactor: number;
	// Basketball: the regular season on real dates, one night per sim day,
	// from the next regular season scheduled.
	nbaCalendar: boolean;
	hideDisabledTeams: boolean;
	// The league feed: a generated social timeline. Off by default, because a
	// fictional press corps is a strong flavour and a league should opt into it
	// rather than find it switched on one day. Nothing is stored either way -
	// the feed is derived - so turning it off simply stops rendering it.
	socialFeed: boolean;
	// The league's logo for the new interface's top bar, the Pro/College
	// switch and the history pages: an image URL, or "" for the game's own
	// logo (the switch: the word).
	leagueLogo: string;
	hofFactor: number;
	homeCourtAdvantage: number;
	inflationAvg: number;
	inflationMax: number;
	inflationMin: number;
	inflationStd: number;
	injuries?: InjuriesSetting;
	injuryRate: number;
	jerseyNumbers?: JerseyNumbers;
	lid: number;
	lowestDifficulty: number;
	luxuryPayroll: number;
	luxuryTax: number;
	maxContract: number;
	maxContractLength: number;
	maxOvertimes: number | null; // null means infinite overtimes (no ties/shootouts)
	maxOvertimesPlayoffs: number | null; // null means infinite overtimes (no shootouts)
	maxRosterSize: number;
	minContract: number;
	minContractLength: number;
	minPayroll: number;
	minRetireAge: number;
	minRosterSize: number;
	names?: NamesLegacy;
	nextPhase?: Phase;
	numActiveTeams: number;
	numDraftPicksCurrent?: number;
	// Draft night, in a league with a server of its own (common/draftTimes.ts):
	// what has the lottery and the draft start, at what time of day, the minutes
	// a pick has by round, the hours its clock runs, what becomes of one whose
	// time is up, the seconds between two of the CPU's, and whether there are
	// trades while it's on.
	draftStart: DraftStart;
	draftStartTime: string;
	draftPickTime: (number | null)[];
	draftClock: string;
	draftTimeOut: DraftTimeOut;
	draftCpuSeconds: number;
	draftTrades: boolean;
	// What somebody has done about the one that is on now.
	draftNow?: "started" | "paused";
	numDraftRounds: number;
	numGames: number;
	numGamesDiv: number | null;
	numGamesConf: number | null;
	numGamesPlayoffSeries: number[];
	numPeriods: number;
	numPlayersDunk: number;
	numPlayersOnCourt: number;
	numPlayersThree: number;
	numPlayoffByes: number;
	numProgRerolls: number;
	numSeasonsFutureDraftPicks: number;
	numTeams: number;
	numWatchColors: number;
	playIn: boolean;
	playerMoodTraits: boolean;
	pointsFormula: string;
	shootoutRounds: number;
	shootoutRoundsPlayoffs: number;
	spectator: boolean;
	otl: boolean;
	otherTeamsWantToHire: boolean;
	phase: Phase;
	playerBioInfo?: PlayerBioInfo;
	playersRefuseToNegotiate: boolean;
	playoffsByConf: boolean;
	playoffsNumTeamsDiv: number;
	playoffsReseed: boolean;
	quarterLength: number;
	randomDebutsForever?: number;
	realDraftRatings?: RealDraftRatingsSetting;
	realPlayerDeterminism: number;
	repeatSeason:
		| undefined
		| {
				type: "playersAndRosters";
				startingSeason: number;
				players: Record<
					number,
					{
						tid: number;
						contract: FlatContractInfo;
						injury: PlayerInjury;
					}
				>;
		  }
		| {
				type: "players";
				startingSeason: number;
		  };
	riggedLottery?: (number | null)[];
	// The last schedule day whose end-of-day countdowns (injuries, trade
	// cooldowns, FA demands, AI trades) ran, so a day simmed in slices on
	// several devices is never counted twice. See game/dailyCountdownGate.ts.
	// On a calendar, its date too, so the next day's countdown counts the
	// calendar's days from it (calendarTicks.ts nightTick).
	lastDailyCountdownDay?: {
		season: number;
		phase: number;
		day: number;
		date?: string;
	};
	// A day whose games are all played but whose end (game/play.ts
	// countDownDay) was held for a step of its own (game/dayClose.ts): the
	// next sim, or game.closeDay, runs it before anything else. `quiet` =
	// the user's players hurt in the day's games for a game or less (no
	// "recovered" note for them).
	dayCloseDue?: {
		season: number;
		phase: number;
		day: number;
		date?: string;
		quiet: number[];
	};
	// On an NBA calendar, how many classic days the season would have taken,
	// so its end-of-day rules tick as often as classic days' would. See
	// game/calendarTicks.ts.
	calendarClassicDays?: { season: number; days: number };
	// On an NBA calendar, a season built with a day for each date with no
	// games (Nov 24-29, 2026). No longer read: those dates are skipped again
	// (season/offDays.ts).
	calendarOffDays?: number;
	// Vanilla+ front offices' market (worker/core/vanillaPlus/market.ts): its
	// day this season, and the day each team last traded, kept with the league
	// so a reload - or the sim moving to a league mate's device - doesn't let a
	// team trade again before its cooldown is up.
	vplusMarket?: { season: number; day: number; traded: Record<number, number> };
	// The smart CPU (worker/core/smartCpu, docs/smart-cpu.md): every CPU team
	// decision by the GM's worth, with realistic front offices on.
	smartCpu: boolean;
	// With the smart CPU: trades among the CPU teams in the draft, before each
	// pick, each moving a piece of the draft (smartCpu/market.ts
	// draftNightDeals).
	// Off until the owner is confident in it (2026-11-30).
	smartCpuDraftTrades: boolean;
	// CPU teams make no trades, and sign nobody but whom they need to have
	// enough players. (Nor are they the smart CPU's then.)
	cpuNoMoves: boolean;
	// The smart CPU's last trade market moment, kept with the league so a
	// reload - or the sim moving to a league mate's device - doesn't hold the
	// same moment twice (smartCpu/market.ts).
	smartMarketMoment?: string;
	// The players each team shopped at that moment, by team (rested the
	// next moment without a taker), kept with the league for the same
	// reason.
	smartMarketRested?: [number, number[]][];
	// The free agents' quality as this season's free agency opened, kept
	// with the league so what cap room buys later in free agency is measured
	// against the same pool on any device, after any reload
	// (realisticFrontOffice/freeAgency.ts).
	faPoolAtOpen?: { season: number; quality: number };
	rookieContractLengths: number[];
	rookiesCanRefuse: boolean;
	// Re-signings only for the years the player asks for
	// (worker/core/contractNegotiation/askedLength.ts).
	resignAskedLengthOnly: boolean;
	salaryCap: number;
	salaryCapType: "hard" | "none" | "soft";
	hardCapAmount: number;
	hardCapTids: number[];
	hardCapUseLuxuryTax: boolean;
	saveOldBoxScores: SaveOldBoxScores;
	// The same for college games (Save Old Box Scores' college box). Missing
	// in leagues from before 2026-12-08: then College Box Score Seasons Kept
	// (collegeBoxScoreSeasons) says, as before - common/keepOldGames.ts.
	collegeSaveOldBoxScores?: SaveOldBoxScores;
	// Teams whose every game auto-saves a live-sim replay (rewatchable even
	// though it was never live-simmed). Empty = no team auto-saves.
	saveReplaysTids: number[];
	// The college games that do (Auto-Save Replays' college box): school
	// tids and constants.ts COLLEGE_SAVE_REPLAYS_* (collegeLevel/replays.ts).
	collegeSaveReplaysTids: number[];
	// Past seasons each pick of the two above keeps its replays (and their
	// box scores), by the pick's ID as a string. A pick without one keeps
	// its replays as long as their box scores (common/keepOldGames.ts).
	saveReplaysSeasons?: Record<string, number>;
	collegeSaveReplaysSeasons?: Record<string, number>;
	// How many of the top prospects' schools' games COLLEGE_SAVE_REPLAYS_PROSPECTS
	// saves.
	collegeSaveReplaysProspects?: number;
	// Auto-Save Stories, the same way: the games whose story is kept once its
	// night is past the recap's (game/gameStories.ts), by team and kind
	// (constants.ts SAVE_STORIES_*).
	saveStoriesTids: number[];
	collegeSaveStoriesTids: number[];
	saveStoriesSeasons?: Record<string, number>;
	collegeSaveStoriesSeasons?: Record<string, number>;
	collegeSaveStoriesProspects?: number;
	// Comma-separated days the sim pauses before playing, optionally including
	// "deadline". See common/simStopDays.ts.
	simStopDays: string;
	season: number;
	softCapTradeSalaryMatch: number;
	sonRate: number;
	startingSeason: number;
	stopOnInjury: boolean;
	stopOnInjuryGames: number;
	tiebreakers: (keyof typeof TIEBREAKERS)[];
	teamInfoCache: {
		abbrev: string;
		region: string;
		name: string;
		imgURL: string | undefined;
		imgURLSmall: string | undefined;
		disabled: boolean | undefined;
	}[];
	tradeDeadline: number;
	tradeProposalsSeed: number;
	// Changes on every trade a person's team makes - see defaultGameAttributes.
	userTradeMark: string;
	// What GMs have offered each other (core/trade/offers.ts), oldest first.
	tradeOffers: TradeOffer[];
	// Purely cosmetic, and shared like every other game attribute so it follows
	// you between devices: which rows the Team Finances salary table is counting.
	// Keyed by team, because that page is per team and each manager plans their
	// own. Nothing here reaches the sim.
	teamFinancesPlan: TeamFinancesPlan;
	tragicDeathRate: number;
	tragicDeaths?: TragicDeaths;
	userTid: number;
	userTids: number[];
	weightFactor: number;

	threePointers: boolean;
	threePointTendencyFactor: number;
	threePointAccuracyFactor: number;
	twoPointAccuracyFactor: number;
	ftAccuracyFactor: number;
	blockFactor: number;
	stealFactor: number;
	turnoverFactor: number;
	orbFactor: number;
	pace: number;
	expansionDraft:
		| {
				phase: "setup";
				numPerTeam?: string;
				numProtectedPlayers?: string;
				teams?: ExpansionDraftSetupTeam[];
		  }
		| {
				phase: "protection";
				numPerTeam: number;
				numProtectedPlayers: number;
				expansionTids: number[];
				protectedPids: { [key: number]: number[] };
				allowSwitchTeam: boolean;
		  }
		| {
				phase: "draft";
				numPerTeam: number;
				numPerTeamDrafted: Record<number, number>;
				expansionTids: number[];
				availablePids: number[];
		  };

	passFactor: number;
	rushYdsFactor: number;
	passYdsFactor: number;
	completionFactor: number;
	scrambleFactor: number;
	sackFactor: number;
	fumbleFactor: number;
	intFactor: number;
	fgAccuracyFactor: number;
	fourthDownFactor: number;
	onsideFactor: number;
	onsideRecoveryFactor: number;
	hitFactor: number;
	giveawayFactor: number;
	takeawayFactor: number;
	deflectionFactor: number;
	saveFactor: number;
	assistFactor: number;
	foulFactor: number;
	groundFactor: number;
	lineFactor: number;
	flyFactor: number;
	powerFactor: number;
	throwOutFactor: number;
	strikeFactor: number;
	balkFactor: number;
	wildPitchFactor: number;
	passedBallFactor: number;
	hitByPitchFactor: number;
	swingFactor: number;
	contactFactor: number;
	errorFactor: number;
	neutralSite: "never" | "finals" | "playoffs";
	rpdPot: boolean;
	// Progs a little every day of the season instead of all at preseason
	// (worker/core/player/dailyProgs.ts). Basketball.
	dailyProgs: boolean;
	currencyFormat: [string, "." | ",", string];
	overtimeLength: number;
	overtimeLengthPlayoffs: number | null;
	forceRetireRealPlayers: boolean;
	forceHistoricalRosters: boolean;
	scrimmageTouchbackKickoff: number;
	twoPointConversions: boolean;
	footballOvertime: FootballOvertime;
	footballOvertimePlayoffs: FootballOvertime;
	ghostRunner: number | null;
	ghostRunnerPlayoffs: number | null;
	easterEggPlayers: boolean;
	fakeAgeProb: number;
};

type AlwaysWrap = (typeof ALWAYS_WRAP)[number];

export type GameAttributesLeagueWithHistory = Omit<
	GameAttributesLeague,
	AlwaysWrap
> & {
	[T in AlwaysWrap]: GameAttributeWithHistory<GameAttributesLeague[T]>;
};

export type GameAttributes =
	| GameAttributesNonLeague
	| GameAttributesLeagueWithHistory;

export type GameAttributeKey = keyof GameAttributesLeague;

export type GameAttribute<T extends GameAttributeKey> = {
	key: T;
	value: GameAttributesLeagueWithHistory[T];
};

export type League = {
	lid: number;
	name: string;
	tid: number;
	phaseText: string;
	teamName: string;
	teamRegion: string;
	heartbeatID?: string;
	heartbeatTimestamp?: number;
	difficulty?: number;
	starred?: boolean;
	created?: Date;
	lastPlayed?: Date;
	startingSeason?: number;
	season?: number;
	imgURL?: string; // Should contain imgURLSmall if it exists
	// The school this device's user coaches, when a pro team is run too:
	// the Leagues list shows both (with no pro team, the school is in
	// teamName/teamRegion/imgURL above). See league/updateMeta.ts.
	schoolName?: string;
	schoolRegion?: string;
	schoolImgURL?: string;

	// Multiplayer sync (per-league, per-device): the server-timestamp watermark
	// of the last change we've applied from the shared log, so we only catch up
	// on what we missed; the room this league is expected to stay connected to;
	// and a stable id for this device so we skip our own changes across reconnects.
	syncWatermark?: number;
	syncCode?: string;
	syncIsHost?: boolean;
	syncClientId?: string;
	// How far out this device's clock is (ms), as the room's server last had
	// it (worker/core/sync/roomClock.ts).
	syncClockOffset?: number;
	// The league has a server of its own (or is getting one), which plays it:
	// this device never does.
	syncServer?: boolean;
	// Who this device's person is in such a league, as its server last said, and
	// what the server last heard of them from here (worker/core/sync/partHere.ts).
	syncPart?: PartHere;
	// The last sim of the league's own server that ended early and was told of
	// here (worker/core/sync/leagueServer.ts).
	syncServerStopped?: number;
	// The last time a commissioner rewound the league that was told of here.
	syncServerRewound?: number;
	// The room it was in when its server let go of it, for its saves to come
	// along if it goes online again.
	syncServerBefore?: string;
	// The last trade another GM offered that was told of here (offersNews.ts).
	syncOffersSeen?: number;
	// The room-binding fingerprint: a stable id shared by the room registry doc
	// and every league file legitimately connected to that room. An automatic
	// reconnect is only allowed when they match, so a stale stored session (e.g.
	// a recycled lid) can never silently join a new file to an old room.
	syncLeagueId?: string;
	// Set when this device silently skipped a bulk change (a chunked batch
	// abandoned with its chunks missing at the time, banking the watermark past
	// it). Survives a reload - the in-memory recovery state does not - so the next
	// connect can self-heal with a full-log resync instead of leaving the device
	// stuck behind the room (e.g. stranded on the old phase after a ready-up
	// advance). Cleared once a resync re-applies the whole log cleanly.
	syncResyncNeeded?: boolean;
	// When this device FIRST found itself missing shared data with no usable
	// checkpoint to heal from. The heal normally lands within minutes, so the
	// user-facing warning is held back until this has been set for a while -
	// otherwise every launch during an ordinary, self-resolving gap opens with an
	// error. Cleared alongside syncResyncNeeded.
	syncMissingDataSince?: number;
	// An expensive recovery this device started and may not have survived (see
	// recoveryBreadcrumb.ts). Written before the work, cleared after it returns,
	// so a record still here at launch means the last attempt killed the tab.
	syncRecoveryAttempt?: {
		op: string;
		startedAt: number;
		failures: number;
	};
};

// An award race's favorite (core/awards/awardRacePulses.ts).
export type RaceFavorite = {
	pid: number;
	// His chance of winning it, by how much of the season says so.
	sure: number;
	// The day he became it, and whose place he took.
	since: number;
	from?: number;
	// The day it was all but won.
	away?: number;
};

export type LogEventType =
	| "achievement"
	| "ageFraud"
	| "award"
	| "changes"
	| "collegePortal"
	| "collegeRealign"
	| "contract"
	| "draft"
	| "draftLottery"
	| "error"
	| "freeAgent"
	| "frontOffice"
	| "gameAttribute"
	| "gameLost"
	| "gameTied"
	| "gameWon"
	| "hallOfFame"
	| "healed"
	| "healedList"
	| "info"
	| "injured"
	| "injuredList"
	| "madePlayoffs"
	| "newLeague"
	| "newTeam"
	| "playerFeat"
	| "playoffs"
	| "reSigned"
	| "refuseToSign"
	| "release"
	| "retired"
	| "retiredList"
	| "retiredJersey"
	| "rumor"
	| "screenshot"
	| "sisyphus"
	| "sisyphusTeam"
	| "success"
	| "teamContraction"
	| "teamExpansion"
	| "teamLogo"
	| "teamRelocation"
	| "teamRename"
	| "trade"
	| "tradingCard"
	| "tragedy"
	| "upgrade"
	| "luxuryTax"
	| "luxuryTaxDist"
	| "minPayroll"
	| "undo";

// https://stackoverflow.com/a/57103940/786644
export type DistributiveOmit<T, K extends keyof T> = T extends any
	? Omit<T, K>
	: never;

export type CollegeCarousel = {
	season: number;
	sid: number;
	// The schools that would hire him today.
	offers: number[];
	fired?: boolean;
	// This offseason's open jobs and each one's interest in him (0-1): the
	// odds it hires him if he applies.
	openings?: { sid: number; interest: number }[];
	// The ones he's applied for, decided once the pro playoffs are over.
	applied?: number[];
};

export type OwnerMood = {
	money: number;
	playoffs: number;
	wins: number;
};

export type MessageWithoutKey = {
	mid?: number;
	from: string;
	read: boolean;
	text: string;
	year: number;
	tid?: number;
	subject?: string;
	ownerMoods?: OwnerMood[];
};

export type Message = {
	mid: number;
} & MessageWithoutKey;

export type MenuItemLink = {
	type: "link";
	active?: (pageID?: string, pathname?: string) => boolean;
	league?: true;
	godMode?: true;
	// Hidden unless the league has the feed switched on. A generated press
	// corps is opt-in, so its entry point should not sit in the menu of a
	// league that has never enabled it.
	socialFeed?: true;
	// Hidden unless the league runs rotation plans, for the same reason.
	rotationPlans?: true;
	// Hidden from whoever doesn't run a league with a server of its own (or,
	// "mod", keep it moving, see ui/util/whoMay.ts): nothing on its page is
	// theirs to do.
	runsLeague?: true | "mod";
	// Hidden until Stay or Leave is open (the college offseason's first
	// step, from the pros' draft lottery: Alex, 2026-12-08).
	stayOrLeave?: true;
	// Pro leagues only (contracts, trades, the draft) / college leagues only.
	pro?: true;
	college?: true;
	// Hidden unless a pro league runs its college level (collegeLevel/).
	collegeLevel?: true;
	// A Team menu page with a school version: on the college side of a pro
	// league running its college level, it opens the school's (LevelSwitch).
	schoolTeam?: true;
	// The conference tournaments' page: on the college side it opens the
	// side's school's conference's (conf_<cid>).
	schoolConf?: true;
	// Standings: on the college side it opens the side's school's
	// conference's (/standings/<season>/college/conf_<cid>).
	schoolConfStandings?: true;
	// A league page with a college version: the path it opens on the college
	// side (and its name there, if it has another).
	collegePath?: LeagueUrlParts;
	collegeText?: string;
	// A college page a School Info file can give its real name
	// (common/collegeBrands.ts): that name in place of text.
	collegeBrand?: CollegeBrandKey;
	// "League" in its text is the league's own name when it has one
	// (common/leagueWord.ts): "NBA Leaders".
	leagueWord?: true;
	// The path it opens on the pro side of a league running its college level,
	// if not path (the dashboard: a college-only league's "/" is the school's).
	proPath?: LeagueUrlParts;
	// Only on the college side (a college page with no pro twin to stand in
	// for) / only on the pro side (a pro page with no college version; pro:
	// true items with neither collegePath nor schoolTeam count too).
	collegeSide?: true;
	proSide?: true;
	nonLeague?: true;
	commandPalette?: true;
	commandPaletteOnly?: true;
	onClick?: () => undefined | void | false | Promise<undefined | void | false>; // Return false to leave sidebar open
	path?: string | LeagueUrlParts;
	prefix?: ReactNode;
	text:
		| Exclude<ReactNode, null | undefined | number | boolean>
		| {
				side: Exclude<ReactNode, null | undefined | number | boolean>;
				top: Exclude<ReactNode, null | undefined | number | boolean>;
		  };
};

export type MenuItemHeader = {
	type: "header";
	long: string;
	short: string;
	league?: true;
	// The League menu: named for the league when it has a name
	// (common/leagueWord.ts).
	leagueWord?: true;
	// Hidden unless a pro league runs its college level (collegeLevel/).
	collegeLevel?: true;
	// The Team menu: on the college side, only its schoolTeam pages, for the
	// school.
	teamMenu?: true;
	// Hidden on the college side.
	proSide?: true;
	nonLeague?: true;
	commandPalette?: true;
	commandPaletteOnly?: true;
	children: (MenuItemLink | MenuItemText)[];
};

export type MenuItemText = {
	type: "text";
	text: string;
};

export type MoodComponents = {
	marketSize: number;
	facilities: number;
	teamPerformance: number;
	hype: number;
	loyalty: number;
	trades: number;
	playingTime: number;
	rookieContract: number;
	difficulty: number;
	relatives: number;
	custom?: {
		text: string;
		amount: number;
	}[];
};

export type MoodTrait = "F" | "L" | "$" | "W";

export type Negotiation = {
	pid: number;
	tid: number;
	resigning: boolean;
};

export type Option = {
	id: string;
	label: string;
	url?: string;
	keyboardShortcut?: keyof KeyboardShortcuts["playMenu"];
};

export type Options = {
	fullNames?: boolean;
	phaseChangeRedirects: Phase[];
	// Seconds before the room's scheduled auto sim during which a device that is
	// NOT in charge of simming may not sim its own game. 0 disables the window.
	// See common/ownGameSim.ts.
	ownGameSimCutoffSeconds?: number;
	recapMaxPlayers?: number;
	// Trading cards on player pages and the Trading Cards page. Off only when
	// set to false.
	tradingCards?: boolean;
	units?: "metric" | "us";
};

type LocalStateUIGameTeam = {
	ovr?: number;
	tid: number;
	// A school on a college-only league's bar (collegeLevel/topBar.ts): its
	// name and logo, and its Top 25 rank.
	branding?: {
		region: string;
		name: string;
		abbrev: string;
		imgURL?: string;
	};
	rank?: number;
	// Its seed in a college tournament game, shown in place of its rank.
	seed?: number;
	playoffs?: {
		seed: number;
		won: number;
		lost: number;
	};
} & (
	| {
			pts: number;
			sPts?: number;
	  }
	| {
			pts?: undefined;
			sPts?: undefined;
	  }
);

type GameAttributesSyncedToUi = (typeof gameAttributesSyncedToUi)[number];
// The simmer's auto-play schedule, shared to the whole room for a live view +
// countdown on every device.
export type SyncedAutoPlay = {
	enabled: boolean;
	// Timestamp (ms) of the next scheduled sim, or undefined if paused/none.
	nextRunAt: number | undefined;
	// Human-readable schedule lines, for a read-only view on other devices.
	rules: string[];
	// The same rules in machine-readable form, so a device that ISN'T simming can
	// project the whole upcoming schedule instead of only being told the next
	// time. Its own local rules are no substitute - those are per-device and
	// are not the schedule that's actually running.
	//
	// Optional because the simmer might be on an older build that never sends
	// them; readers fall back to the summary lines above.
	scheduleRules?: ScheduleRule[];
	// The simmer's own stops (see AutoPlayStopConditions), so no device shows
	// a day sim time past the point auto play stops. Absent from an older build.
	stopAfter?: { season: number; day: number };
	stopAfterSims?: number;
	stopAt?: number;
	// On the real clock: the clock of the day on now, or of the next one, before
	// it starts (nextRunAt is when it ends). See common/leagueClock.ts.
	clock?: LeagueClock;
	// A playoff night on the real clock: the teams whose users still have their
	// own game tonight to play (or to finish). It goes on past nextRunAt till
	// they have.
	waitsFor?: number[];
	// Why there's no next sim, from a league's own server: whoever set the
	// schedule isn't looking at the one running it.
	paused?: string;
	// Of a league's own server too (server/steps.ts): its time limits, and what
	// it waits for just now, with when it goes on.
	limits?: StepLimits;
	// (`starts`: the lottery or the draft does then. `opens`: a pick's clock
	// stands still till then.)
	step?: {
		key: string;
		till: number;
		starts?: "lottery" | "draft";
		opens?: number;
	};
	// Whose clock a time of day with none of its own is on.
	timeZone?: string;
};

// How long a league's own server gives everything that waits for people. (Null:
// it waits for all of them, however long it takes.)
export type StepLimits = {
	// Everybody's ready-ups and a GM's own playoff game, in hours.
	step: number | null;
	// The days of free agency, one every so many hours. Null: by the same
	// schedule as the season's.
	faDay: number | null;
};

// A live-sim broadcast this device is part of, mirrored into UI local state so
// the LiveGame view can drive it. On the broadcaster (isBroadcaster) the view
// heartbeats the cursor; on a follower it seeks playback to `cursor` so it stays
// in lockstep with the simmer. Undefined when no broadcast - including once a
// follower has left one that is still running.
export type MpLiveBroadcast = {
	active: boolean;
	gid: number;
	// Display name of whoever is simming (for the follower banner). None for a
	// game on the league's clock, which nobody's screen is playing.
	byName?: string;
	isBroadcaster: boolean;
	// Which broadcast this is (the simmer's clock, ms). Changes for each new live
	// sim, so a follower can remount for a fresh replay even if it was still
	// sitting on the previous game's final box score.
	startedAt: number;
	// Events the simmer has played so far - a follower seeks its own playback to
	// here. Ignored on the broadcaster (it drives its own playback normally).
	cursor: number;
	paused: boolean;
	gameOver: boolean;
	// The picture the simmer is watching in ("classic" / "3d"), so followers
	// see the same one. Absent from older builds: classic.
	view?: string;
	// Where the simmer's 3D court is, and when this device heard (its clock,
	// ms) - see LiveSync3D.
	sync?: LiveSync3D;
	recvAt?: number;
};

// The score of a game being played live, as the screen playing it shows it -
// sent with every heartbeat, so a device not watching can keep up with it.
export type LiveScore = {
	// Home then away (the game's teams[0] and teams[1]).
	pts: [number, number];
	// The period as the live game names it ("Q3", "OT", "2OT"), and the time
	// left in it ("4:12").
	q: string;
	clock: string;
};

// A man leading his team in a live game, his line so far.
export type LiveGameLeader = {
	pid: number;
	name: string;
	pts: number;
	// (Only where the game keeps them - Game.boxLog.)
	trb?: number;
	ast?: number;
	stl?: number;
	blk?: number;
	tp?: number;
};

// What else there is to say of a live game, as of the score on screen (see
// common/liveFacts.ts). Pairs are home then away; a side is 0 for home.
export type LiveGameFacts = {
	// The score by period, so far.
	byPeriod: [number[], number[]];
	// Each team's top scorers, best first.
	leaders: [LiveGameLeader[], LiveGameLeader[]];
	// The live spread: how many points home is expected to win by from here.
	spread?: number;
	// How far the next three points move who wins it, 0 to 1: home's chances
	// three points better off, less three points worse (see liveDirector.ts).
	swing?: number;
	// A team's run, its points and the other's.
	run?: { side: 0 | 1; pts: [number, number] };
	biggestLead?: { side: 0 | 1; by: number };
	leadChanges: number;
};

// A live game's box score, as of the score on screen (see common/liveFacts.ts):
// home's men then away's, those who have been on the floor.
export type LiveBoxLine = {
	pid: number;
	name: string;
	pos: string;
	min: number;
} & Record<
	| "pts"
	| "fg"
	| "fga"
	| "tp"
	| "tpa"
	| "ft"
	| "fta"
	| "orb"
	| "drb"
	| "ast"
	| "stl"
	| "blk"
	| "tov"
	| "pf",
	number
>;
export type LiveBox = {
	byPeriod: [number[], number[]];
	// What the game kept the times of: all of it, some of it (no misses, free
	// throws, turnovers or fouls: a game from before those were), or only the
	// points.
	kept: "all" | "some" | "pts";
	teams: [LiveBoxLine[], LiveBoxLine[]];
};

// A side of the All-Star Game, as a team is shown (worker/util/allStarSides.ts).
export type AllStarSide = {
	region: string;
	name: string;
	abbrev: string;
	imgURL: string;
	imgURLSmall?: string;
	colors: [string, string, string];
};

// What a live game went in with, for the header's live scores: each team's
// record (or seed) and colors, its network.
export type LiveGameGoingIn = {
	// The All-Star Game's two sides, which are no teams of the league's.
	sides?: [AllStarSide, AllStarSide];
	colors?: [string[] | undefined, string[] | undefined];
	records?: [string, string];
	quality?: MpLiveGame["quality"];
	national?: NationalTag;
};

// A game being played live right now, by a league mate or by the league's
// clock (clockGame.ts): the header's live scores, and LIVE wherever the game is
// listed.
export type MpLiveGame = {
	gid: number;
	// The league mate playing it; none for one on the league's clock.
	byName?: string;
	// "PHO @ DAL".
	label: string;
	startedAt: number;
	// Home then away, when known.
	tids?: [number, number];
	score?: LiveScore;
	paused: boolean;
	// Over on the screen of whoever is playing it.
	gameOver: boolean;
	// Their screen has gone quiet (asleep, closed, offline): nothing to join
	// till it comes back, and over for everyone if it doesn't.
	stalled?: boolean;
	// This device is in it right now.
	watching: boolean;
	facts?: LiveGameFacts;
	// How good its two teams are, 0 to 1, 0.5 the middle: their records going
	// in (see worker/util/gamesGoingIn.ts).
	quality?: number;
};

// Where the 3D court of the device in charge of simming is, so a device
// watching in 3D can play the game along with it rather than be stepped
// line by line (see the 3D court's follow.ts). Absent from older builds.
export type LiveSync3D = {
	// The broadcast it belongs to (its startedAt): the doc it is merged onto
	// can still hold the last one's.
	of: number;
	// Where the court is: in the game (timeline ms), in the show (ms of
	// picture played) and in a replay (-1 none).
	t: number;
	w: number;
	rp: number;
	// When, by the simmer's clock (ms).
	at: number;
	// How fast it plays, the key plays it shows ("" the whole game, else the
	// settings as JSON) and whose they are (0/1, -1 neither).
	rate: number;
	keys: string;
	mine: number;
	// What its court staged (see the 3D court's stagedAs): a watcher whose
	// court staged something else is stepped line by line, not played along.
	fp?: string;
};

// Ready-up state for the header control, for whichever gated stage the league
// is in (draft lottery, draft, re-sign period, free agency). A "step" is a
// pick during the draft, a day during free agency, or a single phase advance;
// a device is "ready through" a step.
export type MpPhaseReady = {
	phase: number;
	// User teams covered by a ready device / total user teams.
	readyTeams: number;
	totalTeams: number;
	// Is THIS device ready for (at least) the next step?
	ready: boolean;
	// The step this device is ready through, if ready.
	myUntilStep: number | undefined;
	nextStep: { number: number; label: string };
	// Draft only: the pick on the clock belongs to a user team (that user
	// drafting is their "ready"; nothing auto-advances).
	onClockUser: boolean;
	// Quick targets ("Until my pick", "Through this round", …).
	waypoints: { step: number; label: string }[];
	// The full "ready through…" list (every remaining pick / free-agency day).
	// Empty for single-step stages.
	options: { step: number; label: string }[];
	// Per-user-team ready status, for the roster popover beside the button.
	// takenBackByTrade: its ready for the step was taken back by a trade (its
	// "Unready if a trade is made" box).
	teams: {
		tid: number;
		name: string;
		ready: boolean;
		onClock: boolean;
		takenBackByTrade?: boolean;
		// The league doesn't wait for them (worker/core/sync/absentGms.ts).
		away?: boolean;
	}[];
	// When the league goes on without whoever isn't ready (or makes the pick
	// for whoever is on the clock).
	till?: number;
};

// The college season's stretches, on the pros' phases. proRegularSeason and
// proPlayoffs: the college season's over and its offseason waits for the
// pros' (their regular season's last days, their playoffs).
export type CollegeStage =
	| "preseason"
	| "regularSeason"
	| "confTourneys"
	| "national"
	| "proRegularSeason"
	| "proPlayoffs"
	| "stayOrLeave"
	| "portal";

// WHAT A CATCH-UP JUST APPLIED, one version at a time, read from the
// version's own records (sync/v2/catchUpBeats.ts): the night its games were
// played and how many, a phase it moved into, the biggest news it carries.
// The header's catching-up indicator flashes them as it goes.
export type MpCatchUpBeat = {
	// Counts up through a catch-up, so the UI can tell which it has shown.
	seq: number;
	season?: number;
	// The night its games were played ("YYYY-MM-DD"), or the numbered day off
	// the real calendar.
	date?: string;
	day?: number;
	playoffs?: boolean;
	games?: number;
	collegeGames?: number;
	// The phase it moved into.
	phase?: number;
	// Its headline, as the News page words it, in plain text.
	news?: string;
};

export type MpCatchUp = {
	done: number;
	total: number;
	// The last few versions applied, oldest first.
	beats?: MpCatchUpBeat[];
};

export type LocalStateUI = {
	// Today on the league's calendar ("YYYY-MM-DD"), for the top bar: the
	// night of the next games, on an NBA calendar. See getCalendarDate.
	calendarDate: string | undefined;
	// The season's opening night on the calendar, where the scores bar
	// starts. See getOpeningNight.
	calendarOpeningNight: string | undefined;
	customMenu?: MenuItemHeader;
	email?: string;
	flagOverrides: Record<string, string>;
	gameSimInProgress: boolean;
	games: {
		// The bar's team in this game, when the bar isn't one team's: Watch
		// List only's, the flagged player's school (won/lost from its side).
		barTid?: number;
		// On the NBA calendar, the game's night, for the top bar's days.
		date?: string;
		finals?: boolean;
		forceWin?: number; // Number of iterations - defined means result was forced
		gid: number;
		// A playoff game on the NBA calendar's plan, not yet on the schedule
		// (gid negative, made up), and whether it may not be needed.
		planned?: boolean;
		ifNecessary?: boolean;
		// An upcoming game on a national network.
		national?: NationalTag;
		numPeriods?: number;
		overtimes?: number;
		// The displayed point spread for an upcoming game, computed in the worker
		// so every page shows the same one. See getUpcoming.
		spread?: number;
		teams: [LocalStateUIGameTeam, LocalStateUIGameTeam];
	}[];
	// A pro league running its college level whose user coaches a school too:
	// the school's games, for the scores bar on the college side (the
	// college-only league's are `games` itself). See collegeLevel/topBar.ts.
	schoolGames: LocalStateUI["games"];
	// This device's school on the college side: the one its user coaches, or
	// coaching none, the one it follows (userSid ?? followSid), highlighted
	// like a team's user on every list.
	schoolSid: number | undefined;
	fullNames: boolean;
	tradingCards: boolean;
	// Everything the bottom ticker shows, built league-wide in the worker: every
	// score from the day, the rest of today's slate with its spread, the day's
	// best performances, the award races, and the news. NOT derived from `games`
	// above - that array is the user's own team's games, which is what made the
	// first ticker a personal game log instead of a league one.
	tickerItems: TickerItem[];
	// A pro league running its college level: the college side's ticker, built
	// as tickerItems are, on the college level's games, slate and news
	// (util/updateTickerItems.ts).
	schoolTickerItems: TickerItem[];
	// Whether the ticker is actually on screen right now, reported by the ticker
	// itself. Anything else anchored to the bottom of the window reads this to
	// know whether to lift - the same arrangement stickyFooterAd uses.
	leagueTickerVisible: boolean;
	gold?: boolean;
	keyboardShortcuts: KeyboardShortcutsLocal;
	leagueCreation?: {
		id: string;
		status: string;
	};
	leagueCreationPercent?: {
		id: string;
		percent: number;
	};
	lid?: number;
	liveGameInProgress: boolean;
	// A live sim of THIS device's own game is playing here (the worker's
	// liveSimGid). liveGameInProgress is also held for a league-mate's
	// broadcast being watched or offered, which blocks nothing of yours.
	ownLiveSim: boolean;
	socialFeed: boolean;
	leagueLogo: string;
	leagueName: string;
	collegeLeagueName: string;
	// The new interface (League Hub shell) is on for this device.
	newInterface: boolean;
	// The refreshed look (team banners, the one-page box score): on this
	// device, chosen in Global Settings.
	refreshedLook: boolean;
	// True while connected to a multiplayer sync session - used to hide the
	// multi-team switcher so it feels like single-player.
	mpSyncActive: boolean;
	// Which sync engine the connected room runs. Only meaningful while
	// mpSyncActive - the room's protocol is fixed at creation.
	// Does this device currently hold sim authority (may it advance the league)?
	// Only meaningful while mpSyncActive. Drives the Play-menu / draft locks.
	mpSyncIsHost: boolean;
	// The league has a server of its own, in charge of simming for good
	// (common/leagueServer.ts), and this device is one of its commissioners
	// (mpSyncIsHost with it: what is pressed here, the server does).
	mpSyncServer: boolean;
	mpCommissioner: boolean;
	// Who its person is there, once that is known, and whether they only watch.
	mpPart: PartHere | undefined;
	mpOnlyWatches: boolean;
	// Display name of whoever currently is in charge of simming (undefined = nobody yet).
	mpSyncHostName: string | undefined;
	// True only when this device is connected and has recently proven the cloud
	// room is writable/listenable.
	mpSyncReady: boolean;
	// True when we intend to be synced but aren't connected yet (reconnecting
	// after a refresh, or offline). Simming is paused while this is true.
	mpSyncReconnecting: boolean;
	// The online league's room: who runs which team, and the copy its link
	// gives (worker/core/sync/roomKeeper.ts). Undefined when not in one.
	mpRoom: MpRoom | undefined;
	// How much of an online league being downloaded is here (0-1).
	mpDownloading: number | undefined;
	// The auto-play schedule the SIMMER is running, shared to every device in the
	// room so all users see the same schedule + countdown. Undefined if nobody is
	// auto-playing.
	mpAutoPlay: SyncedAutoPlay | undefined;
	// How far out this device's clock is (ms) - what roomNow (roomClock.ts)
	// puts right.
	mpClockOffset: number;
	// Live progress while this device is uploading a change to the cloud (chunks
	// done / total). Undefined when idle. Drives the "keep the app open" indicator.
	mpSyncUpload: { done: number; total: number } | undefined;
	// Monotonic counter bumped each time a local change is confirmed uploaded; the
	// header flashes a brief "synced ✓" when it ticks.
	mpSyncUploadOk: number;
	// How many local deltas are durably queued but not yet confirmed in the
	// cloud. Nonzero means "your change is safe locally and will upload
	// automatically" - surfaced in the header so an unuploaded change is never
	// invisible.
	mpPendingUploads: number;
	// Whether the cloud connection is confirmed live (recent verified contact),
	// vs. only nominally connected.
	mpSyncHealthy: boolean;
	// Whether conflict-prone edits (trades, signings, roster/lineup moves) are
	// currently blocked on THIS device because the sim authority is mid-sim or this
	// device is still catching up. Drives the header "simming…" indicator so a
	// blocked action reads as expected, not glitched.
	mpEditsPaused: boolean;
	// Progress while this device is draining a large backlog after being away
	// (entries applied / total to apply). Undefined when caught up or the gap is
	// trivial. Drives the header "catching up …%" progress indicator.
	mpCatchUp: MpCatchUp | undefined;
	// How far a long search this tab asked for has got, in percent (the
	// trading block's teams answered). Undefined when none is running.
	searchProgress: number | undefined;
	// The live-sim broadcast this device is part of (simming to the room, or
	// watching the simmer in lockstep). Undefined when none. See MpLiveBroadcast.
	mpLiveBroadcast: MpLiveBroadcast | undefined;
	// A live sim is running in the room and this device is not in it - it said
	// no, or left: the header pill, to (re)join. Undefined
	// when none, when already watching, or when this device is the one simming.
	mpLiveWatchable:
		| { gid: number; byName: string; label: string; startedAt: number }
		| undefined;
	// A league-mate's live sim just started: "Watch PHO @ DAL live?", its
	// result held back until answered. Undefined when not asking.
	// Every game being played live right now: league mates' own, newest first,
	// and then the ones on the league's clock (this device's own live game is
	// not among them).
	mpLiveGames: MpLiveGame[];
	// Those of them on this page in 3D by the league's clock, as their pictures
	// have them (see ui/util/liveShown.ts): what mpLiveGames has for them.
	mpLiveShown: { gid: number; score: LiveScore }[];
	// The last each such picture showed, by gid, gone or not: it has been seen
	// (the Sportsbook's live lines go by it).
	mpLiveSeen: Record<number, LiveScore>;
	// By gid.
	mpLiveGamesGoingIn: Record<number, LiveGameGoingIn>;
	mpLiveOffer:
		| {
				gid: number;
				byName: string;
				label: string;
				startedAt: number;
				// How it is being shown ("3d" or "classic"), when known.
				view?: string;
		  }
		| undefined;
	// Live game chat for the broadcast currently being watched.
	mpLiveChat: LiveGameChatMessage[];
	// By gid, the teams whose devices have that live game on screen right now,
	// this one's among them (see liveWatchers.ts).
	mpLiveWatchers: Record<number, number[]>;
	// Ready-up state (undefined outside a synced gated stage). Drives the header
	// ready control; gated steps only advance once every user team is ready.
	mpPhaseReady: MpPhaseReady | undefined;
	// A league-mate is revealing the draft lottery live; this device replays the
	// reveal in lockstep (revealed = how many picks are shown so far).
	mpLotteryReveal:
		| { season: number; revealed: number; byName: string; startedAt: number }
		| undefined;
	phaseText: string;
	playMenuOptions: Option[];
	// The Play menu on the college side (the college season's stops).
	collegePlayMenuOptions: Option[];
	// Where the college season is, for the top bar on the college side
	// (util/updatePlayMenu.ts collegeStage): its words and its page.
	collegePhase:
		| {
				stage: CollegeStage;
				name: string;
				// In the conference tournaments: the conferences whose
				// tournament is made (the others' schools are still in their
				// regular season).
				confTourneyCids?: number[];
		  }
		| undefined;
	popup: boolean;
	showLeagueTopBar: boolean;
	// The depth chart over the roster table, on THIS device (Global Settings).
	showDepthChart: boolean;
	// The live game's tabbed layout, on THIS device (Global Settings, or the
	// foot of the live game page).
	gamecastLayout: boolean;
	showNagModal: boolean;
	sidebarOpen: boolean;
	statusText: string;
	units: "metric" | "us";
	username?: string;
	workerBusy: boolean;
	title?: string;
	// A logo drawn as the title (a School Info file's brand, useCollegeBrand),
	// with the words of the title it doesn't say after it; `title` stays the
	// tab's name.
	titleLogo?: { imgURL: string; text: string };
	// Banners showing the page's own title and dropdowns (see PageBanner):
	// while there are any, no title bar.
	titleBarHidden: number;
	hideNewWindow: boolean;
	jumpTo: boolean;
	jumpToSeason?: number | "all" | "career" | "peak";
	dropdown?: TitleBarDropdown;
	moreInfoSeason?: number;
	moreInfoTid?: number;
	stickyFooterAd: boolean;
	stickyFormButtons: boolean;
} & {
	[Key in Exclude<GameAttributesSyncedToUi, "lid">]: GameAttributesLeague[Key];
};

export type PartialTopMenu = {
	email: string;
	goldCancelled: boolean;
	goldUntil: number;
	mailingList: boolean;
	username: string;
};

export type Phase = -2 | -1 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8;

export type PhaseReturn = {
	redirect?: {
		url: string;
		text: string;
	};
	updateEvents?: UpdateEvents;
};

// A flat contract, the same amount every season through exp. This is used for contract demands (what a player is asking for), and for snapshots of contracts in events and trades. Signed contracts are Contract objects in p.contracts.
// Realistic front offices (CBA-lite, free agency in stages): how a contract was
// signed - the rule it fit under, and what was special about it - kept in its
// event as the league's history.
export type SigningHow = {
	path?: "room" | "bird" | "midLevel" | "taxpayerMidLevel" | "minimum";
	extension?: true;
	option?: "player" | "team";
	// A "prove it" deal: one season, no Bird rights.
	proveIt?: true;
	// A restricted free agent's offer sheet: matched by his team, or not.
	offerSheet?: "matched" | "notMatched";
	// The free agency stage (STAGES index), when signed in one.
	stage?: number;
	// Seasons and total money (thousands) - with raises, not amount x years.
	years?: number;
	total?: number;
	// A human team's re-signing offer: the chance he had of taking it.
	chance?: number;
};

export type FlatContractInfo = {
	amount: number;
	exp: number;
	rookie?: true; // If present, this is (or signing it would make) a rookie contract. Could be either a rookie scale auto sign, or negotiated.
};

// "unknown" is for contracts where the type can't be determined, like contracts migrated from before contracts were tracked, or a rookie contract with an extension merged into it.
export type ContractType = "rookie" | "reSign" | "freeAgent" | "unknown";

export type ContractPayment = {
	season: number;
	tid: number; // PLAYER.DOES_NOT_EXIST if unknown, like for payments migrated from before contracts were tracked
	amount: number;
};

// When a contract ended before it was fully paid, like when a player retires or is released. Why it ended is tracked elsewhere, like p.retiredYear or a "release" event.
export type ContractEndedEarly = {
	season: number;
	phase: Phase;

	// Team that released the player, which still owes the rest of the contract. Deleted once the contract is fully paid, so p.owedByTids only has teams that still owe something. After that, payments say which team paid.
	tid?: number;
};

export type Contract = {
	type: ContractType;

	// The "freeAgent" or "reSigned" event for this signing, which says when and by which team it was signed. Undefined if there is none, like for rookie contracts (see p.draft instead), real players' contracts, contracts that came with a league file or imported player, and contracts created in Customize Player. The event can also be missing if old events were deleted.
	eid?: number;

	start: number; // First season paid
	amounts: number[]; // One per season, so exp = start + amounts.length - 1
	payments: ContractPayment[]; // Actually paid, added to every game
	endedEarly?: ContractEndedEarly;

	// Realistic front offices (CBA-lite): an option on the final season, the
	// player's or the team's, decided as the re-signing phase opens.
	option?: "player" | "team";
	// Signed well under his value (a "prove it" deal): one season, and no Bird
	// rights from it.
	discount?: true;
};

export type PlayerFeatWithoutKey = {
	fid?: number;
	pid: number;
	name: string;
	pos: string;
	season: number;
	tid: number;
	oppTid: number;
	playoffs: boolean;
	gid: number;
	stats: any;
	result: "W" | "L" | "T";
	score: string;
	overtimes: number;
	numPeriods: number;
};

export type PlayerFeat = PlayerFeatWithoutKey & {
	fid: number;
};

// On the NBA calendar: the games on his team's schedule an injury's days take
// in, shown beside the days (worker/core/game/injuryGamesOut.ts).
export type GamesOut = {
	n: number;
	// More may come: the days run past what's on the schedule (into the
	// playoffs, an "if necessary" game, the next round).
	more?: true;
	// An estimate, in the offseason, before next season's schedule is made.
	about?: true;
};

export type PlayerInjury = {
	gamesRemaining: number;
	type: string;
	score?: number;
	// On the NBA calendar: the calendar days gamesRemaining comes to, which is
	// what the game shows (worker/core/game/refreshCalendarDays.ts).
	daysRemaining?: number;
	// And the games on his team's schedule those days take in.
	gamesOut?: GamesOut;
};

// Only for legacy league files and the migration from before contracts were tracked
type PlayerSalary = {
	amount: number;
	season: number;
};

type PlayerStatsCommon = {
	jerseyNumber?: string;
	playoffs: boolean;
	season: number;
	tid: number;
	yearsWithTeam: number;
};

// Input to processPlayerStats. Not just PlayerStats, it can also be a box score row, player feat, or sums of multiple rows (with extra properties like hasTot), and old rows can be missing stats or have ones that are no longer stored. So it is too varied to type precisely
export type PlayerStatsToProcess = any;

// Stats row as stored in the database, in p.stats. Like PlayerStatsPlus, this has the stats from all sports, because there is no good way to make it depend on the current sport. Numeric stats can be undefined in historical data from before a stat was tracked (even gp and min)
export type PlayerStats = Omit<
	MergeBySport<
		PlayerStatsBaseball,
		PlayerStatsBasketball,
		PlayerStatsFootball,
		PlayerStatsHockey
	>,
	keyof PlayerStatsCommon
> &
	PlayerStatsCommon;

export type RelativeType = "brother" | "father" | "son";

export type Relative = {
	type: RelativeType;
	pid: number;
	name: string;
};

// A player's year of daily progs (worker/core/player/dailyProgs.ts).
export type DailyProgYear = {
	// The season whose ratings (his last row) the year moves.
	season: number;
	age: number;
	coachingLevel: number;
	// Steps of the year done: 0 at preseason, YEAR_STEPS at its end.
	step: number;
	// The ratings the year started from, in dailyProgs.ts DAILY_KEYS order.
	// An edit to the row during the year (an injury's loss, God Mode) moves
	// them with it.
	from: number[];
	// Each rating's average change for the year.
	mean: number[];
	// The ratings the year last put on the row.
	shown: number[];
	// The dice paths: each die's value then its momentum (in units of its own
	// spread), in thousandths, comma separated - one short field a day.
	dice: string;
	// Applied after the formula, in order: Real Player Determinism's pull,
	// the college level's (collegeLevel/realProgs.ts). Null where a pull has
	// nothing for a rating.
	pulls?: { weight: number; to: (number | null)[] }[];
	// Pot's estimates during the year draw from this (so pot moves with the
	// ratings, not with the estimate's own noise).
	seed: number;
	// The dice's variance at preseason (dailyProgs.ts START_DICE_VARIANCE).
	// Absent on years begun before 2026-12-18, which go on as they began.
	startVariance?: number;
	// When the year ends: with the regular season (dailyProgsLeague.ts THE
	// YEAR'S CLOCK). Absent on years begun before 2026-12-22, which go on to
	// the end of the playoffs as they began.
	ends?: "regularSeason";
};

// A season's ratings day by day, with daily progs (common/ratingsLog.ts):
// his ratings on opening night, then every day something on the row changed.
// Days count from opening night, 0. Every season he plays, till he retires.
export type RatingsLog = {
	// His ratings on opening night (ratingsLog.ts LOG_KEYS order, "," between)
	// - or on day `since`, for a log begun after it.
	open: string;
	// Every day the row changed after that, oldest first, ";" between: the
	// day, its playoff round ("r1", league days only), ":", then each change as
	// its LOG_KEYS index "=" the new value, "," between.
	days: string;
	// On the NBA calendar, opening night ("YYYY-MM-DD"): day n is n days after
	// it. Absent: league days, day n the Day n+1 of the schedule.
	start?: string;
	// League days: how many days the regular season had (its playoffs are the
	// days after).
	regular?: number;
	// A log begun with the season under way (a year of daily progs from an
	// older build, a player who arrived): the day it begins on.
	since?: number;
	// The last day of the season, once its year of progs closed.
	end?: number;
	// The season's ratings rows after its first (a long injury's loss of
	// athleticism starts one): the day each began, in order. The row before it
	// is his ratings through the day before. A row already there when the log
	// began is at the log's first day less one. Absent: one row so far, or a
	// log from before 2026-12-21, which didn't keep them.
	rows?: number[];
};

// A season's ratings day by day as a page shows them (player.format's
// ratings attr "daily", from the season's RatingsLog): each state as the row
// is shown - fuzzed, and on the tens digit where the row is.
export type RatingsHistoryState = {
	ratings: Record<string, number>;
	pos: string;
	skills: string[];
};
export type RatingsHistory = Omit<RatingsLog, "open" | "days"> & {
	open: RatingsHistoryState;
	days: (RatingsHistoryState & { day: number; round?: number })[];
	// The last day the season has gone through (the player view's).
	through?: number;
	// League days: the playoff rounds' names, by round.
	roundNames?: string[];
};

export type MinimalPlayerRatings = {
	ovr: number;
	pot: number;
	fuzz: number;
	pos: string;
	skills: string[];
	season: number;
	// Only in sports with position-specific ratings (not basketball), where they have a value for every position
	ovrs?: Record<string, number>;
	pots?: Record<string, number>;
	injuryIndex?: number;
	hgt: number;
	spd: number;
	endu: number;
	locked?: boolean;
	// Set if these ratings were changed in God Mode (progs rerolled or cleared, edited on the Customize Player page, or locked so progs were skipped), otherwise not present
	godMode?: true;
	// With daily progs (worker/core/player/dailyProgs.ts), this season's row
	// moves through the season; its ovr and pot on opening night (every
	// rating's is on the year while it goes on: DailyProgYear.opening).
	opening?: { ovr: number; pot: number };
};

export type PlayerWithoutKey<PlayerRatings = MinimalPlayerRatings> = {
	awards: PlayerAward[];
	born: {
		year: number;
		loc: string;
	};
	college: string;
	// College leagues only: season of his freshman year.
	collegeYear0?: number;
	// Why he left school, once he has.
	collegeExit?: "graduated" | "draft";
	// On a pro league's college level: his school and college career.
	school?: PlayerSchool;
	// A high school senior being recruited (tid PLAYER.COLLEGE, no school
	// yet): collegeLevel/recruiting.ts.
	recruit?: Recruit;
	// His year of daily progs while it's going on, preseason to the end of
	// the playoffs (worker/core/player/dailyProgs.ts).
	dailyProgs?: DailyProgYear;
	// With daily progs, each recent season's ratings day by day, by season.
	ratingsLog?: Record<number, RatingsLog>;
	// Every recruitment of his that's over, oldest first: out of high school
	// and through the transfer portal (collegeLevel/recruitments.ts).
	recruitments?: PlayerRecruitment[];
	// A real prospect (real players league) not in college yet when the
	// schools arrived: his real college is hidden, and he's recruited with
	// the class whose first college season this is
	// (collegeLevel/realRecruits.ts).
	collegeRecruitYear0?: number;
	// A real player's ratings on his real draft day (season), which his
	// college progs head for (collegeLevel/realProgs.ts).
	collegeRealTarget?: { season: number; ratings: Record<string, number> };
	// A returning player's stay-or-leave decision after the season
	// (collegeLevel/stay.ts).
	stay?: CollegeStay;
	collegeProfile?: CollegeProfile;
	// Recruiting stars coming out of high school.
	collegeStars?: number;
	collegePromises?: CollegePromise[];
	collegeRetention?: CollegeRetention;
	recruiting?: CollegeRecruiting;

	// What the player is asking for. Defined for free agents, draft prospects, and players on a team who need a new contract (unsigned draft picks, or expiring contracts while re-signing).
	contractDemand?: FlatContractInfo & {
		temp?: true; // Used only during league creation, to mark demands that need to be normalized
	};

	// Every contract the player signed, oldest first. If he's on a team, his current contract is the last one, unless it ended early.
	contracts: Contract[];

	customMoodItems?: {
		amount: number;
		text: string;
		tid?: number;
	}[];
	diedYear?: number;
	draft: {
		round: number;
		pick: number;
		tid: number;
		originalTid: number;
		year: number;
		pot: number;
		ovr: number;
		skills: string[];
		dpid?: number;
	};
	face: FaceConfig;
	// The photo a face was drawn from, kept when a face replaces imgURL (see
	// updatePlayerFace) so the photo can still be shown next to the face later.
	faceSourceURL?: string;
	// What this player looked like in past seasons, recorded only when the
	// look actually changed. Absent for anyone who has always looked the
	// same, which is most players. See common/playerAppearance.ts.
	appearances?: PlayerAppearance[];
	// His gear in the 3D game, the pieces someone picked for him (Customize
	// Player). Absent for a player all of whose gear is automatic, which is
	// most players. See common/playerGear.ts.
	gear?: PlayerGear;
	// The real shoes Real Team Info has him wearing, by the season each pair
	// starts (pictures' links - see common/realShoes.ts). Under his gear's
	// shoes, if someone picked those.
	realShoes?: Record<string, string>;
	// What the real man wore, from Real Team Info, by the season each starts
	// (see common/realGear.ts). Under his gear's picks, over his own.
	realGear?: Record<string, PlayerGear>;
	// The hand the real man shoots with (worker/core/league/realHand.ts). Under
	// a hand picked in his gear.
	hand?: Hand;
	firstName: string;
	gamesUntilTradable: number;
	// On the NBA calendar: the calendar days gamesUntilTradable comes to.
	daysUntilTradable?: number;
	// On the NBA calendar: the night he can first be traded, by the NBA's
	// dates ("YYYY-MM-DD", game/tradableOn.ts).
	tradableOn?: string;
	hgt: number;
	hof?: 1; // Would rather be boolean, but can't index boolean
	// In the College Hall of Fame, as hof is the pros' (collegeLevel/hallOfFame.ts).
	collegeHof?: 1;
	imgURL: string;
	injury: PlayerInjury;
	injuries: {
		season: number;
		games: number;
		// On the NBA calendar, the days it was for, and the games on his
		// team's schedule they took in.
		days?: number;
		gamesOut?: GamesOut;
		type: string;
		ovrDrop?: number;
		potDrop?: number;
	}[];
	jerseyNumber?: string; // Should be undefined only for a player who has never been on a team, or a player signed to his first team before the preseason
	lastName: string;
	moodTraits: MoodTrait[];
	numPlayersTradedAwayNormalized?: Record<number, number>;
	note?: string;
	noteBool?: 1; // Keep in sync with note - for indexing
	numDaysFreeAgent: number;

	// Teams that released this player and still owe him money, from endedEarly.tid of his contracts. This is only so the database can index players who are still owed, since IndexedDB can't index inside p.contracts. Missing if nobody owes him. Update with updateOwedByTids whenever endedEarly.tid changes.
	owedByTids?: number[];

	pid?: number;
	pos?: string; // Only in players from custom league files
	ptModifier: number;
	ratings: NonEmptyArray<PlayerRatings>;
	real?: boolean;
	relatives: Relative[];
	retiredYear: number;
	rosterOrder: number;
	srID?: string;
	stats: PlayerStats[];
	statsTids: number[];
	tid: number;
	transactions?: (
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "draft";
				pickNum: number;
		  }
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "freeAgent";
				eid?: number;
		  }
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "trade";
				fromTid: number;
				eid?: number;
		  }
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "godMode";
		  }
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "import";
		  }
		| {
				season: number;
				phase: Phase;
				tid: number;
				type: "sisyphus";
				fromTid: number;
		  }
	)[]; // Only optional cause I'm worried about upgrades
	value: number;
	valueNoPot: number;
	valueFuzz: number;
	valueNoPotFuzz: number;
	watch?: number;
	// The tid this player is marked "untouchable" (protected from trade offers)
	// for. Team-dependent: he counts as untouchable only while untouchableTid ===
	// his current tid, so a trade to a new team automatically clears it.
	untouchableTid?: number;
	weight: number;
	yearsFreeAgent: number;

	// Only for hockey goalies
	numConsecutiveGamesG?: number;

	// Only for baseball pitchers
	pFatigue?: number;
};

export type Player<PlayerRatings = MinimalPlayerRatings> = {
	pid: number;
} & PlayerWithoutKey<PlayerRatings>;

// Contract info in the format from before p.contracts (league DB version 75). This can still be in league files, player exports, and real players data.
export type LegacyPlayerContractInfo = {
	contract?: FlatContractInfo & {
		rookieResign?: true;
		temp?: true;
	};
	salaries?: PlayerSalary[];
};

export type PlayerStatType = "per36" | "perGame" | "totals";

// For keys present in multiple sports, the value type is the union of the types from each sport
type MergeBySport<A, B, C, D> = {
	[K in keyof A | keyof B | keyof C | keyof D]:
		| (K extends keyof A ? A[K] : never)
		| (K extends keyof B ? B[K] : never)
		| (K extends keyof C ? C[K] : never)
		| (K extends keyof D ? D[K] : never);
};

// Season rows are [value, gid]. Career rows add [abbrev, tid, season] of when the max happened. null means not yet initialized, undefined is for upgraded rows from before this existed
export type PlayerStatMax =
	| [number, number]
	| [number, number, string, number, number]
	| null
	| undefined;

// Not using a homomorphic mapped type, so optional properties become required but still include undefined, since player.formatAll always sets the key
type PlayerKey = keyof Player;
type PlayerAllKeys = {
	[K in PlayerKey]: Player[K];
};

type PlayerAttrsPlus<Contract = FlatContractInfo> = Omit<
	PlayerAllKeys,
	"diedYear" | "draft" | "hof" | "jerseyNumber" | "ratings" | "stats" | "watch"
> & {
	abbrev: string;
	age: number;
	ageAtDeath: number | null;
	contract: Contract;
	diedYear: number | null;
	draft: Player["draft"] & {
		age: number;
	};
	draftAbbrev: string;
	draftPosition: number;
	experience: number;
	hof: boolean;
	jerseyNumber: string | undefined;
	lastSalary: number | undefined;
	latestTransaction: string;
	latestTransactionSeason: number | undefined;
	name: string;
	// The last season of his this device has been shown exact by his being on
	// its own team (common/coarsenRating.ts revealedThrough).
	revealedThrough: number | undefined;
	// Which of his rows this device shows with only the tens digit
	// (common/coarsenRating.ts seasonShownCoarse, coarsenPlayerForDisplay).
	coarseFacts: CoarseRowFacts;
	numAllStar: number;
	numBrothers: number;
	numFathers: number;
	numSons: number;
	salaries: PlayerSalaryRow[];
	salariesTotal: number;
	salary: number;
	untradable: boolean;
	watch: number;
};
export type PlayerAttr = keyof PlayerAttrsPlus;

// One row per season of each contract, for the player page
export type PlayerSalaryRow = {
	amount: number; // Paid for past seasons, contracted for current and future seasons
	season: number;
	type: "past" | "current" | "future";

	// Teams that paid for this season (past), or are expected to pay (current/future), with the largest first. tid is PLAYER.DOES_NOT_EXIST (abbrev "DNE") if unknown, like for salaries from before this was tracked.
	payers: {
		tid: number;
		abbrev: string;
		amount: number;
		released: boolean;
	}[];
};

// Rating keys from all sports, like RATINGS
export type PlayerRatingKey =
	| RatingKeyBaseball
	| RatingKeyBasketball
	| RatingKeyFootball
	| RatingKeyHockey;

type PlayerRatingsPlus = Record<PlayerRatingKey, number> & {
	abbrev: string;
	age: number;
	dovr: number;
	dpot: number;
	// With daily progs: the season's ratings day by day, on the scale the
	// row is shown on (on the season's last row; undefined without).
	daily: RatingsHistory | undefined;
	// Whether the row came back floored to the tens digit (Coarse Ratings).
	coarse: boolean;
	fuzz: number;
	injuryIndex: number | undefined;
	locked: boolean | undefined;
	ovr: number;
	pos: string;
	pot: number;
	godMode?: true;
	season: number;
	skills: string[];
	tid: number | undefined;

	// Not in basketball
	ovrs: Record<PositionBaseball | PositionFootball | PositionHockey, number>;
	pots: Record<PositionBaseball | PositionFootball | PositionHockey, number>;
};
export type PlayerRatingAttr = keyof PlayerRatingsPlus;

type PlayerStatsPlusCommon = {
	abbrev: string;
	age: number;
	jerseyNumber: string | undefined;
	playoffs: boolean | "combined";
	season: number;
	tid: number;
	yearsWithTeam: number;
};
type PlayerStatsPlus = Omit<
	MergeBySport<
		PlayerStatsPlusBaseball,
		PlayerStatsPlusBasketball,
		PlayerStatsPlusFootball,
		PlayerStatsPlusHockey
	>,
	keyof PlayerStatsPlusCommon
> &
	PlayerStatsPlusCommon;
export type PlayerStatAttr = keyof PlayerStatsPlus;

export type PlayerStatsTables = Record<
	string,
	{
		name: string;
		onlyShowIf?: PlayerStatAttr[];

		// "pos" is not a real stat, it's a column in baseball fielding tables filled in by expandFieldingStats
		stats: (PlayerStatAttr | "pos")[];

		superCols?: SuperCol[];

		// Show career totals scaled to a full season, which is when the sum of gamesStats is fullSeasonFraction * numGames
		scaledCareer?: {
			gamesStats: PlayerStatAttr[];
			fullSeasonFraction: number;
		};
	}
>;

export type PlayerSummary = Record<
	string,
	{
		name: string;

		// Positions, not stats
		onlyShowIf?: string[];

		stats: PlayerStatAttr[];
		superCols?: SuperCol[];
	}
>;

export type PlayerSeasonType = "regularSeason" | "playoffs" | "combined";

export type PlayerFormatOptions = {
	season?: number;
	seasonRange?: [number, number];
	// An arbitrary set of seasons to include (for a selected-rows subtotal). Like
	// seasonRange but non-contiguous; applied to the stat rows that feed
	// careerStats.
	seasons?: number[];
	tid?: number;
	attrs?: Readonly<PlayerAttr[]>;
	ratings?: Readonly<PlayerRatingAttr[]>;
	stats?: Readonly<PlayerStatAttr[]>;

	// A single value means exactly one season type, so if season is also specified then stats will be a single object. An array means stats will always be an array. Default is "regularSeason"
	seasonType?: PlayerSeasonType | Readonly<PlayerSeasonType[]>;

	showNoStats?: boolean;
	showRookies?: boolean;
	showDraftProspectRookieRatings?: boolean;
	showRetired?: boolean;
	fuzz?: boolean;
	// The "hide the ones digit" display mode floors every rating to its tens
	// digit. Set false when the ratings feed a CALCULATION rather than a screen -
	// a team ovr built from 0-10 inputs is meaningless, and ranking players by a
	// number with a tenth of the resolution turns any ordering into a coin flip
	// among everyone in the same decade. Coarsen at the point of display instead.
	// "always": coarse whatever the open league's settings say, for a player from
	// another league that is (an exhibition game's).
	coarsenRatings?: boolean | "always";
	// The output is written down for the whole league to read (the cloud
	// glance), so it's coarsened by the league's rule alone - never spared for
	// this device's own team under "Your team exempt".
	sharedWithLeague?: boolean;
	oldStats?: boolean;
	statType?: PlayerStatType;
	mergeStats?: "none" | "totOnly" | "totAndTeams";

	// With no season, also return career stats for each team, in careerStatsByTeam
	careerStatsByTeam?: boolean;

	// With no season, also return career stats scaled to a full season, in careerStatsScaled under the same keys
	careerStatsScaled?: Readonly<Record<string, CareerStatsScaledOptions>>;

	// Pages only: games still being played live on somebody's screen taken
	// back out of the stats shown (worker/util/liveGameShown.ts).
	liveShown?: LiveShown;

	// Which of his stats rows: his pro rows (the default) or his college
	// lines, the rows with a school's tid (common/college.ts statsRowsAt).
	level?: "pro" | "college";
};

// What a page shows of a row while a game it counts is still being played
// live: a copy with that game taken back out, or the row itself when it
// counts none. Display only - never pass it to anything that decides
// something (worker/util/liveGameShown.ts).
export type LiveShown = {
	player: <P extends Pick<Player<any>, "pid" | "stats" | "injury">>(p: P) => P;
	teamSeason: <T extends Pick<TeamSeason, "tid" | "season">>(ts: T) => T;
	teamStats: <T extends Pick<TeamStats, "tid" | "season" | "playoffs">>(
		ts: T,
	) => T;
	headToHead: (row: HeadToHead) => HeadToHead;
	// A season's bracket as it stood going in (undefined: not drawn up yet).
	playoffSeries: <
		S extends Pick<PlayoffSeries, "currentRound" | "playIns" | "series">,
	>(
		row: S,
	) => S | undefined;
	// A college season's awards without the MVP of a tournament whose final is
	// one of them.
	awards: (row: Awards) => Awards;
	// The Top 25 polls that were out before them.
	schoolPolls: (polls: SchoolPolls | undefined) => SchoolPolls | undefined;
	// The All-Star Game's season row, before its game: no score, no MVP.
	allStars: (row: AllStars) => AllStars;
	// News stories that don't give one of these games away: the game's own
	// stories, a series it ended, an injury picked up in it.
	events: <
		E extends {
			eid?: number;
			type: string;
			text?: string;
			pids?: number[];
			tids?: number[];
			season?: number;
		},
	>(
		events: E[],
	) => E[];
	// A game counted in the rows above, still being played live.
	hides: (gid: number | undefined) => boolean;
	// One of them is the Finals' last game, whose tip-off ended the season:
	// its awards, retirements and stories are not to be seen yet (player
	// above takes them back out of a player).
	seasonEnd: boolean;
};

export type CareerStatsScaledOptions = {
	// Stats that add up to the number of games played, like gpPit and gsPit for pitchers
	gamesStats: Readonly<PlayerStatAttr[]>;

	// Total of gamesStats in a full season
	fullSeasonGames: number;
};

// Is SeasonType one of the values in the seasonType option? Distributes over unions, so if seasonType is a union of single values (like "playoffs" | "regularSeason"), the result is boolean because it's not known which one it is
type SeasonTypeIncluded<
	SeasonTypeOption extends PlayerFormatOptions["seasonType"],
	SeasonType extends PlayerSeasonType,
> =
	SeasonTypeOption extends Readonly<(infer Values)[]>
		? SeasonType extends Values
			? true
			: false
		: SeasonType extends SeasonTypeOption
			? true
			: false;

// Single seasonType value means a single stats row, array means an array of stats rows
type SeasonTypeSingle<
	SeasonTypeOption extends PlayerFormatOptions["seasonType"],
> = SeasonTypeOption extends Readonly<unknown[]> ? false : true;

type RowOrRows<
	Single extends boolean,
	Row,
	SingleExtra = never,
> = Single extends true ? Row | SingleExtra : Row[];

// Rows added by showNoStats have no playoffs value
type PlayerStatsRow<
	Stats extends Readonly<PlayerStatAttr[]>,
	Combined extends boolean,
	ShowNoStats extends boolean,
> = Pick<PlayerStatsPlus, Stats[number]> & {
	playoffs:
		| boolean
		| ([Combined] extends [false] ? never : "combined")
		| ([ShowNoStats] extends [false] ? never : undefined);
	hasTot?: true;
};

// playoffs has the same value as in the rows being summed - false for careerStats, true for careerStatsPlayoffs, "combined" for careerStatsCombined
type PlayerCareerStatsRow<
	Stats extends Readonly<PlayerStatAttr[]>,
	PlayoffsValue extends boolean | "combined",
> = Omit<Pick<PlayerStatsPlus, Stats[number]>, "playoffs"> & {
	playoffs: PlayoffsValue;
	hasTot?: true;
};

// Career stats are only present when season is undefined and the corresponding flag is true. If either is ambiguous, it's optional
type CareerStatsKey<
	Key extends string,
	Row,
	Season extends number | undefined,
	Flag extends boolean,
> = [Season] extends [number]
	? unknown
	: [Flag] extends [false]
		? unknown
		: [Season] extends [undefined]
			? [Flag] extends [true]
				? { [K in Key]: Row }
				: { [K in Key]?: Row }
			: { [K in Key]?: Row };

// A contract for showing in the UI. amount (what the player is paid this season, in millions of dollars) and exp are a summary of it, which is all most of the UI needs.
export type FormattedContract = FlatContractInfo & {
	// Breakdown of the summary by season, from this season through exp (amounts in millions of dollars). Only present if the amounts are different in different seasons, since otherwise the summary already describes the contract.
	remainingSeasons?: {
		season: number;
		amount: number;
	}[];
};

// With seasonRange and no season, contract is the sum of salaries in the range, with exp set to the (undefined) season
type PlayerContractFiltered<
	Season extends number | undefined,
	SeasonRange extends [number, number] | undefined,
> = [SeasonRange] extends [undefined]
	? FormattedContract
	: [Season] extends [number]
		? FormattedContract
		: Omit<FlatContractInfo, "exp"> & { exp: number | undefined };

type PlayerAttrsPart<
	Attrs extends Readonly<PlayerAttr[]>,
	Season extends number | undefined,
	SeasonRange extends [number, number] | undefined,
> = Pick<
	PlayerAttrsPlus<PlayerContractFiltered<Season, SeasonRange>>,
	Attrs[number]
> &
	("untradable" extends Attrs[number] ? { untradableMsg?: string } : unknown);

type PlayerRatingsPart<
	Ratings extends Readonly<PlayerRatingAttr[]>,
	Season extends number | undefined,
> = {
	// Never empty, because player.formatAll filters out players with no ratings rows
	ratings: Season extends number
		? Pick<PlayerRatingsPlus, Ratings[number]>
		: NonEmptyArray<Pick<PlayerRatingsPlus, Ratings[number]>>;
};

// For a single season, stats can be undefined if showRookies kept a player with no stats rows. showNoStats prevents that by adding an empty row
type PlayerStatsSingleUndefined<
	ShowNoStats extends boolean,
	ShowRookies extends boolean,
> = [ShowRookies] extends [false]
	? never
	: [ShowNoStats] extends [true]
		? never
		: undefined;

// Present if that season type was requested, optional if that's ambiguous
type SeasonTypeKey<
	Key extends PlayerSeasonType,
	Value,
	Flag extends boolean,
> = [Flag] extends [false]
	? unknown
	: [Flag] extends [true]
		? { [K in Key]: Value }
		: { [K in Key]?: Value };

type CareerStatsBySeasonType<
	Stats extends Readonly<PlayerStatAttr[]>,
	Playoffs extends boolean,
	RegularSeason extends boolean,
	Combined extends boolean,
> = SeasonTypeKey<
	"regularSeason",
	PlayerCareerStatsRow<Stats, false>,
	RegularSeason
> &
	SeasonTypeKey<"playoffs", PlayerCareerStatsRow<Stats, true>, Playoffs> &
	SeasonTypeKey<"combined", PlayerCareerStatsRow<Stats, "combined">, Combined>;

type CareerStatsTeam<Row> = {
	tid: number;
	abbrev: string;
	numSeasons: number;
	stats: Row;
};

type CareerStatsByTeamBySeasonType<
	Stats extends Readonly<PlayerStatAttr[]>,
	Playoffs extends boolean,
	RegularSeason extends boolean,
	Combined extends boolean,
> = SeasonTypeKey<
	"regularSeason",
	CareerStatsTeam<PlayerCareerStatsRow<Stats, false>>[],
	RegularSeason
> &
	SeasonTypeKey<
		"playoffs",
		CareerStatsTeam<PlayerCareerStatsRow<Stats, true>>[],
		Playoffs
	> &
	SeasonTypeKey<
		"combined",
		CareerStatsTeam<PlayerCareerStatsRow<Stats, "combined">>[],
		Combined
	>;

// Whether an option was requested, or boolean if that's ambiguous
type OptionRequested<Option> = [Option] extends [undefined]
	? false
	: undefined extends Option
		? boolean
		: true;

type PlayerStatsPart<
	Stats extends Readonly<PlayerStatAttr[]>,
	Season extends number | undefined,
	Single extends boolean,
	Playoffs extends boolean,
	RegularSeason extends boolean,
	Combined extends boolean,
	ShowNoStats extends boolean,
	ShowRookies extends boolean,
	CareerStatsByTeam extends boolean,
	CareerStatsScaled extends PlayerFormatOptions["careerStatsScaled"],
> = {
	stats: Season extends number
		? RowOrRows<
				Single,
				PlayerStatsRow<Stats, Combined, ShowNoStats>,
				PlayerStatsSingleUndefined<ShowNoStats, ShowRookies>
			>
		: PlayerStatsRow<Stats, Combined, ShowNoStats>[];
} & CareerStatsKey<
	"careerStats",
	PlayerCareerStatsRow<Stats, false>,
	Season,
	RegularSeason
> &
	CareerStatsKey<
		"careerStatsPlayoffs",
		PlayerCareerStatsRow<Stats, true>,
		Season,
		Playoffs
	> &
	CareerStatsKey<
		"careerStatsCombined",
		PlayerCareerStatsRow<Stats, "combined">,
		Season,
		Combined
	> &
	CareerStatsKey<
		"careerStatsByTeam",
		CareerStatsByTeamBySeasonType<Stats, Playoffs, RegularSeason, Combined>,
		Season,
		CareerStatsByTeam
	> &
	CareerStatsKey<
		"careerStatsScaled",
		Record<
			keyof NonNullable<CareerStatsScaled>,
			CareerStatsBySeasonType<Stats, Playoffs, RegularSeason, Combined>
		>,
		Season,
		OptionRequested<CareerStatsScaled>
	>;

// If it's not known whether attrs/ratings/stats were requested (like the type includes undefined), then its properties are optional
type PlayerFilteredInner<
	Attrs extends Readonly<PlayerAttr[]> | undefined,
	Ratings extends Readonly<PlayerRatingAttr[]> | undefined,
	Stats extends Readonly<PlayerStatAttr[]> | undefined,
	Season extends number | undefined,
	SeasonRange extends [number, number] | undefined,
	Single extends boolean,
	Playoffs extends boolean,
	RegularSeason extends boolean,
	Combined extends boolean,
	ShowNoStats extends boolean,
	ShowRookies extends boolean,
	CareerStatsByTeam extends boolean,
	CareerStatsScaled extends PlayerFormatOptions["careerStatsScaled"],
> = ([Attrs] extends [undefined]
	? unknown
	: [Attrs] extends [Readonly<PlayerAttr[]>]
		? PlayerAttrsPart<Attrs, Season, SeasonRange>
		: Partial<PlayerAttrsPart<NonNullable<Attrs>, Season, SeasonRange>>) &
	// Empty ratings array is the same as not requesting ratings
	([Ratings] extends [undefined]
		? unknown
		: [NonNullable<Ratings>[number]] extends [never]
			? unknown
			: [Ratings] extends [Readonly<PlayerRatingAttr[]>]
				? PlayerRatingsPart<Ratings, Season>
				: Partial<PlayerRatingsPart<NonNullable<Ratings>, Season>>) &
	([Stats] extends [undefined]
		? unknown
		: [Stats] extends [Readonly<PlayerStatAttr[]>]
			? PlayerStatsPart<
					Stats,
					Season,
					Single,
					Playoffs,
					RegularSeason,
					Combined,
					ShowNoStats,
					ShowRookies,
					CareerStatsByTeam,
					CareerStatsScaled
				>
			: Partial<
					PlayerStatsPart<
						NonNullable<Stats>,
						Season,
						Single,
						Playoffs,
						RegularSeason,
						Combined,
						ShowNoStats,
						ShowRookies,
						CareerStatsByTeam,
						CareerStatsScaled
					>
				>);

// Value of an option, or its default value if it may be missing. Uses Options[Key] rather than inferring from an optional property, because that would drop undefined from the type
type PlayerFormatOptionValue<
	Options,
	Key extends keyof PlayerFormatOptions,
	Default,
> = Key extends keyof Options
	? | Exclude<Options[Key], undefined>
		| (undefined extends Options[Key] ? Default : never)
	: Default;

type PlayerFilteredWithSeasonType<
	Options extends PlayerFormatOptions,
	SeasonTypeOption extends PlayerFormatOptions["seasonType"],
> = PlayerFilteredInner<
	PlayerFormatOptionValue<Options, "attrs", undefined>,
	PlayerFormatOptionValue<Options, "ratings", undefined>,
	PlayerFormatOptionValue<Options, "stats", undefined>,
	PlayerFormatOptionValue<Options, "season", undefined>,
	PlayerFormatOptionValue<Options, "seasonRange", undefined>,
	SeasonTypeSingle<SeasonTypeOption>,
	SeasonTypeIncluded<SeasonTypeOption, "playoffs">,
	SeasonTypeIncluded<SeasonTypeOption, "regularSeason">,
	SeasonTypeIncluded<SeasonTypeOption, "combined">,
	PlayerFormatOptionValue<Options, "showNoStats", false>,
	PlayerFormatOptionValue<Options, "showRookies", false>,
	PlayerFormatOptionValue<Options, "careerStatsByTeam", false>,
	PlayerFormatOptionValue<Options, "careerStatsScaled", undefined>
>;

// Output of player.formatAll for a given set of options
export type PlayerFiltered<Options extends PlayerFormatOptions> =
	PlayerFilteredWithSeasonType<
		Options,
		PlayerFormatOptionValue<Options, "seasonType", "regularSeason">
	>;

export type Race = "asian" | "black" | "brown" | "white";

// Jersey number -> relative weight. Only numbers listed here can be generated, and a weight of 0 disables a number
export type JerseyNumberWeights = Record<string, number>;

export type JerseyNumbers = {
	// Used for positions without their own entry, and as a uniform fallback when all of a position's numbers are taken
	default: JerseyNumberWeights;

	positions?: Record<string, JerseyNumberWeights>;
};

export type PlayerBioInfo = {
	// This either overwrites a built-in country, or adds a new country
	countries?: Record<
		string,
		{
			// If any of these properties is undefined, fall back to default, then whatever the built-in value is (if it exists)
			first?: Record<string, number>;
			last?: Record<string, number>;
			colleges?: Record<string, number>;
			fractionSkipCollege?: number;
			races?: Record<Race, number>;
			flag?: string;
		}
	>;

	default?: {
		// Applies to all built-in countries, since there is just one global country list to override
		colleges?: Record<string, number>;

		// Applies to all built-in countries except US and Canada, where it's overridden to 0.02 by default
		fractionSkipCollege?: number;

		// Applies to no built-in countries, since they all have built-in defaults
		races?: Record<Race, number>;
	};

	// This specifies which countries (from the built-in database, and supplemented by "data" above)
	frequencies?: Record<string, number>;
};

export type PlayerBioInfoProcessed = {
	countries: Record<
		string,
		{
			first: [string, number][];
			last: [string, number][];
			colleges?: [string, number][];
			fractionSkipCollege?: number;
			races?: [Race, number][];
		}
	>;

	default: {
		colleges: [string, number][];
		fractionSkipCollege: number;
		races: [Race, number][];
	};

	// This specifies which countries (from the built-in database, and supplemented by "data" above)
	frequencies: [string, number][];
};

export type Local = {
	autoPlayUntil?: {
		reject: (error: Error) => void;
		resolve: () => void;
		phase: number;
		season: number;

		// Time in milliseconds of the start of auto play
		start: number;

		// Whoever started it takes each step itself (a league's own server,
		// which saves one before the next).
		byStep?: boolean;
	};
	autoSave: boolean;
	email: string | undefined;
	eightyTwoZeroDraft?: {
		round: number;
		picks: {
			p: Player;
			teamAbbrev: string;
			season: number;
		}[];
		eliteBallKnowerMode: boolean;
		lockTopPlayers: boolean;
		lifelinesUsed: {
			newTeam: boolean;
			newSeason: boolean;
			unlock: boolean;
		};
		currentTeam:
			| ({
					players: {
						p: Player;
						locked: boolean;
					}[];
					season: number;
					seasonInfo?: {
						won: number;
						lost: number;
						tied: number;
						otl: number;
						roundsWonText?: string;
					};
					srID: string;
			  } & Pick<
					Team,
					"abbrev" | "imgURL" | "imgURLSmall" | "name" | "region" | "tid"
			  >)
			| undefined;
	};
	exhibitionGamePlayers?: Record<number, Player>;
	fantasyDraftResults: (Player<any> & {
		prevAbbrev: string | undefined;
		prevTid: number;
	})[];
	goldUntil: number;
	leagueLoaded: boolean;
	// Till when a page can be taken to have a 3D picture up (it says so over and
	// over).
	courtUpUntil: number;
	liveSimRatingsStatsPopoverPlayers: Record<number, Player> | undefined;
	// The gid of the live sim whose playback is currently in progress, if any.
	// Lets onLiveSimOver ignore "the game is over" reports from OTHER live game
	// pages (a finished game in a second tab, a replay reaching its end), which
	// used to clear liveGameInProgress globally and un-hide everything that flag
	// exists to hide - a season-ending live sim had the draft lottery ready-up
	// pop over Game 4 of the finals at Q1.
	liveSimGid: number | undefined;
	mailingList: boolean;
	minFractionDiffs:
		| Record<
				number,
				{
					tid: number;
					diff: number;
				}
		  >
		| undefined;
	phaseText: string;
	playerBioInfo?: PlayerBioInfoProcessed;
	playerOvrMean: number;
	playerOvrStd: number;
	playerOvrMeanStdStale: boolean;
	playingUntilEndOfRound: boolean;
	realPlayerActiveSeasons:
		| Record<
				string,
				Record<number, number | undefined> & {
					retiredUntil?: Record<number, number>;
				}
		  >
		| undefined;
	seasonLeaders: SeasonLeaders | undefined;
	// What the league's own server is simming for this commissioner
	// (worker/core/sync/leagueServer.ts).
	serverDoing: string | undefined;
	// When it's back, while it's shut so as not to cost its owner too much.
	serverResting: string | undefined;
	statusText: string;
	undoLog: UndoLog;
	unviewedSeasonSummary: boolean;
	username: string | undefined;
};

export type PlayoffSeriesTeam = {
	abbrev?: string;
	cid: number;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	pendingPlayIn?: true;
	region?: string;
	regularSeason?: {
		won: number;
		lost: number;
		tied?: number;
		otl?: number;
	};
	seed: number;
	tid: number;
	won: number;

	// pts and sPts are basically only used when there is one game in the series, but they're tracked as the sum of all games for some reason. Beside the one game use case, pts is used in a couple places to identify if a series has started or not. Might be good to improve that some day.
	pts?: number; // undefined means game hasn't happened yet
	sPts?: number; // undefined means game hasn't happened yet or there was no shootout
};

export type PlayoffSeriesTeamAugmented = PlayoffSeriesTeam & {
	abbrev: string;
	colors: [string, string, string];
	region: string;
	regularSeason: NonNullable<PlayoffSeriesTeam["regularSeason"]>;
	// A college conference tournament's: the school's conference record.
	confRecord?: { won: number; lost: number };
};

type PlayInMatchup = {
	home: PlayoffSeriesTeam;
	away: PlayoffSeriesTeam;
	gids?: number[];
	// On the NBA calendar, the night of each game (see playoffCalendar.ts).
	dates?: string[];
};

// Each entry is the 2 first round games (7/8 and 9/10) and the 1 game between the loser of the 7/8 game and the winner of the 9/10 game
export type PlayInTournament =
	| [PlayInMatchup, PlayInMatchup]
	| [PlayInMatchup, PlayInMatchup, PlayInMatchup];

export type ByConf = number | false;

export type PlayoffSeries = {
	byConf?: ByConf; // undefined is for upgraded leagues and real players leagues
	currentRound: number;
	season: number;
	series: {
		home: PlayoffSeriesTeam;
		away?: PlayoffSeriesTeam;
		gids?: number[];
		// On the NBA calendar, the night of each game, Game 1 on, including
		// the ones that may not be needed (see playoffCalendar.ts).
		dates?: string[];
	}[][];

	// undefined means no play-in tournament
	playIns?: PlayInTournament[];

	// A college level tournament (common/collegePlayoffSeries.ts): its row is
	// keyed apart from the pros' seasons, and this says which one it is.
	college?: CollegePlayoffInfo;
};

export type CollegePlayoffInfo = {
	// The real season (the row's season is its key).
	season: number;
	kind: "event" | "confTourney" | "ncaa" | "nit";
	name: string;
	cid?: number;
	regions?: string[];
	champion?: number;
	mvp?: { pid: number; name: string; tid: number };
	// An early-season event: the day its first round is played (a round a
	// day after it), and its placing games (consolation bracket) by round,
	// in the series' shape: round r's games for places below the ones its
	// series round decides, best places first.
	firstDay?: number;
	placing?: PlayoffSeries["series"];
	// Each round's nights: the first half of the bracket's games, the
	// second half's (made on the real calendar, collegeLevel/calendar.ts;
	// rows from before have none).
	nights?: [number, number][];
	// The national tournament's (from 12-07): which of its round's two
	// nights each matchup is played on (0 the first), by its place in the
	// round (round 0's 64 places, an opening game's or 0), drawn by pod and
	// region as the real one's are (collegeLevel/postseason.ts). Without it,
	// a round's first half of matchups plays the first night.
	gameNights?: number[][];
	// Rounds played at the better seed's home.
	campusRounds?: number;
	// Teams (tids) that host their first game whatever their seed (the
	// second tournament's exempt bids, from 2027).
	hosts?: number[];
};

export type ContractInfo = {
	pid: number;
	firstName: string;
	lastName: string;
	skills: string[];
	pos: string;
	injury: PlayerInjury;
	jerseyNumber: string | undefined;
	amount: number; // Current amount, as counted in payroll
	exp: number;

	// Amount for each season, starting with start
	start: number;
	amounts: number[];

	released: boolean;
	watch: number;
};

export type ScheduleGameWithoutKey = {
	gid?: number;
	awayTid: number;
	homeTid: number;
	forceWin?: number | "tie"; // either awayTid or homeTid, if defined
	finals?: boolean; // Used for easily checking neutralSite "finals" setting
	// Where a game on a neutral floor is played (college: see GameSite).
	site?: GameSite;
	day: number; // In the playoffs the values are kind of weird
	// The night it's played ("YYYY-MM-DD"), on a calendar schedule. Absent on
	// classic numbered days.
	date?: string;
	// When it tips, in minutes after midnight ET of its night (1170, 7:30 PM
	// ET - common/tipTimes.ts). Absent on a row from before tip times, till
	// the next day's end gives it one (season/setTips.ts).
	tip?: number;
};

export type ScheduleGame = ScheduleGameWithoutKey & {
	gid: number;
};

export type SortOrder = "asc" | "desc";

export type SortType =
	| "country"
	| "draftPick"
	| "lastTen"
	| "name"
	| "number"
	| "record"
	| "string"
	| "pos";

export type Col = {
	// Rows with nothing in this column sort to the bottom whichever way it
	// points, instead of to the top when it's ascending.
	blanksLast?: boolean;
	// Default is right for sortType "number", left otherwise
	align?: "left" | "center" | "right";
	classNames?: any; // Just header
	desc?: string;
	// The getCols lookup key ("Ovr", "rating:hgt"), as distinct from the display
	// title. Absent on hand-built columns.
	key?: string;
	noSearch?: boolean;
	sortSequence?: ReadonlyArray<SortOrder>;
	sortType?: SortType;
	searchType?: SortType;
	// For a column with wrapping text, so it doesn't wrap at every word when the table is too wide for the screen
	minWidth?: string;
	title: string;
	titleReact?: ReactNode;
	width?: string;
};

export type SuperCol = {
	colspan: number;
	desc?: string;
	title: ReactNode;
};

// A CPU team's Play Through Injuries, player by player, decided by the smart
// CPU (smartCpu/playThrough.ts) for this season's regular season or playoffs:
// each hurt player plays with `limits[pid]` classic days left or fewer.
export type PlayThroughPlan = {
	season: number;
	playoffs: boolean;
	limits: Record<number, number>;
};

export type Team = {
	tid: number;
	cid: number;
	did: number;
	region: string;
	// Where the team plays, for travel, when its region isn't a city on the
	// map - see teamLocation.ts.
	homeCity?: HomeCity;
	name: string;
	abbrev: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors: [string, string, string];
	jersey?: string;
	budget: Record<
		// ticketPrice is in dollars, others are levels
		"ticketPrice" | "scouting" | "coaching" | "health" | "facilities",
		number
	>;
	// initialBudget is for when starting a new league, it can use initialBudget as values for the past 2 seasons when no data exists
	initialBudget: Record<
		"scouting" | "coaching" | "health" | "facilities",
		number
	>;
	strategy: "contending" | "rebuilding";
	// Vanilla+ front offices (worker/core/vanillaPlus/lanes.ts): the team's
	// plan, and the review that set it.
	lane?: "rebuild" | "retool" | "playoff" | "allIn";
	laneReview?: string;
	depth?:
		| {
				QB: number[];
				RB: number[];
				WR: number[];
				TE: number[];
				OL: number[];
				DL: number[];
				LB: number[];
				CB: number[];
				S: number[];
				K: number[];
				P: number[];
				KR: number[];
				PR: number[];
		  }
		| {
				F: number[];
				D: number[];
				G: number[];
		  }
		| {
				L: number[]; // Lineup
				LP: number[]; // Lineup (no DH)
				D: number[]; // Defense
				DP: number[]; // Defense (no DH)
				P: number[]; // Pitching
		  };
	firstSeasonAfterExpansion?: number;
	srID?: string;

	// The rotation plan the coach follows during a simmed game, when the league
	// has rotation plans turned on and this team has taken control of its own.
	// Basketball only. See common/rotation.ts.
	rotation?: TeamRotation;

	pop: number;
	stadiumCapacity: number;

	// College leagues only: program prestige (1-100) and home state.
	prestige?: number;
	state?: string;
	// College: facilities (1-100), seasons the coach has been there, players
	// sent to the pros in recent seasons (oldest first), and how well it keeps
	// its promises (0-1).
	collegeFacilities?: number;
	collegeCoachYears?: number;
	collegePros?: number[];
	collegePromiseRep?: number;
	// Blue bloods never fall below this.
	collegePrestigeFloor?: number;

	adjustForInflation: boolean;
	disabled: boolean;
	keepRosterSorted: boolean;

	// Optional because no upgrade - undefined is true, like the default
	restInGarbageTime?: boolean;

	// Under auto play's real clock, this user's team's games are simmed at their
	// tips like the rest of the league's. Otherwise they're the user's to sim
	// until the day ends.
	simAtTip?: boolean;

	// [regular season, playoffs]
	playThroughInjuries: [number, number];
	// On the NBA calendar, the user's choice in days instead - set once the
	// slider moves there (see playThroughCalendar).
	playThroughInjuryDays?: [number, number];
	// A CPU team's own call for each hurt player, with the smart CPU on
	// (smartCpu/playThrough.ts).
	playThroughPlan?: PlayThroughPlan;

	// Optional because no upgrade
	autoTicketPrice?: boolean;

	// Optional because no upgrade. Otherwise, would make this empty array by default
	retiredJerseyNumbers?: {
		number: string;
		seasonRetired: number;
		seasonTeamInfo: number;
		pid?: number;
		score?: number;
		text: string;
	}[];
	// Numbers the team will retire when the player retires (pre-retired,
	// player/preRetiredJerseyNumbers.ts). Till then only he wears it here.
	preRetiredJerseyNumbers?: {
		number: string;
		pid: number;
		// When it was promised.
		season: number;
	}[];

	draftLottery?:
		| {
				type: "cola";
				chances: number;
				optOut?: true;
				// Last season updateColaAfterPlayoffs processed this team, making the
				// update idempotent: chance changes COMPOUND (+= alpha, or *= playoff
				// factor), so a repeated run for the same season - a phase change
				// replayed, raced, or otherwise applied twice - must be a no-op.
				updatedAfterPlayoffs?: number;
		  }
		| {
				type: "nba2027";
				restricted1?: true; // True if team got the top pick last year
				restricted5?: 1 | 2; // Number of prior seasons in a row that team got a top 5 pick (2 is max to track, undefined is 0)
		  }
		| {
				type: "tiered";
				// Straight seasons in the lottery without a top 7 pick or a
				// conference finals trip, each worth 12.5% more balls next time
				dryYears: number;
				// The season whose lottery last updated dryYears, and the count
				// before that, so this season's lottery keeps using it and a
				// lottery run twice counts once (tiered.ts)
				season?: number;
				dryYearsBefore?: number;
		  };

	// The team's COLA chances from when the league switched to another draft
	// type, and which of that season's updates they already had, so switching
	// back picks up from them (cola.ts).
	colaAside?: {
		chances: number;
		season: number;
		afterPlayoffs: boolean;
		afterLottery: boolean;
	};

	// Per-team court styling for the basketball live-game graphic. Optional (no
	// upgrade); when absent the court falls back to the team's colors + logo. All
	// fields optional so a partial customization is fine. See common/court.ts.
	court?: CourtStyle;

	// Its own broadcast's score bug for the 3D game (see ScoreBugStyle), in
	// place of the league's. Optional.
	scoreBug?: ScoreBugStyle;

	// Its home building as broadcasts name it, and the town they put it in
	// ("TD Garden", "Boston", "MA"), from Team Info: a broadcast's lead-in
	// writes it (court3d/LeadIn.tsx). Optional.
	venue?: VenueName;

	// The style of the banners in its arena's rafters, from Team Info (see
	// common/realBanners.ts): the game's own banners if not.
	banners?: BannerSet;

	// Football: the team's home stadium and its helmet in the 3D game, as it
	// has set them. Optional; anything left out is picked for it.
	stadium?: StadiumLook;
	helmet?: HelmetLook;

	// Realistic front offices: the team's standing offers to free agents, best
	// first (realisticFrontOffice/freeAgency.ts).
	offerBoard?: {
		pid: number;
		amount: number;
		exp: number;
		// CBA-lite (free agency in stages): yearly raise as a share of the
		// first year, and an option on the final season.
		raise?: number;
		option?: "player" | "team";
	}[];

	// Lowball offers it made free agents this stage (patience, stages.ts).
	faStrikes?: { pid: number; season: number; stage: number; strikes: number }[];
	// Extension offers its players turned down this season (extensions.ts).
	extensionDeclines?: { pid: number; season: number; count: number }[];

	// Its home and away uniforms for the 3D live game, drawn from pictures:
	// ids of JerseySkin rows. Optional (no upgrade).
	jerseySkins?: JerseySkinIds;

	// Its own gear in the 3D game, home and road (Team Gear - see
	// common/playerGear.ts). Optional (no upgrade).
	gear?: TeamGear;

	// Play-money sportsbook wallet for this team (see worker/core/sportsbook).
	// Purely a fun side feature, completely separate from the real game economy:
	// every preseason each team is granted more virtual "$", which rolls over
	// year to year. Stored on the team record so it syncs to the whole room.
	// Optional (no upgrade); absent means "not initialized yet" (treated as 0).
	sportsbook?: {
		// Current virtual-$ balance.
		balance: number;
		// Open (unsettled) bets. Settled bets move to `history`.
		bets?: SportsbookBet[];
		// Recently settled bets, newest first (bounded).
		history?: SportsbookBet[];
	};
};

// One placed bet in the play-money sportsbook. `stake` is debited when placed;
// on a win the team is credited `stake * decimalOdds` (stake back + profit).
export type SportsbookBet = {
	betID: number;
	// When placed: season + a real-clock timestamp for display/sorting.
	season: number;
	placedAt: number;
	// American odds shown when the bet was placed, and the decimal multiplier
	// used to pay it out (locked in at placement).
	americanOdds: number;
	decimalOdds: number;
	stake: number;
	// Human-readable description of what was bet ("Lakers to win the title",
	// "Warriors -4.5 vs Suns", "LeBron James MVP").
	label: string;
	// What kind of market this is, so settlement knows how to resolve it. For a
	// parlay (see `legs`) this is a copy of the first leg's market and is never
	// used to settle - the legs are.
	market: SportsbookMarket;
	// A parlay: two or more legs combined into one ticket. All legs must win for
	// the bet to win (top-level decimalOdds is what they pay together). A leg
	// that pushes or voids drops out and the payout is recomputed from the
	// surviving legs at settlement. Absent/empty for an ordinary single
	// (straight) bet.
	legs?: SportsbookBetLeg[];
	// How legs from the same game go together, as it was priced (ParlayLinks in
	// sameGameParlay.ts). Absent with every leg from a different game.
	links?: number[][];
	// Filled in at settlement. "void" is an administrative refund (stake back,
	// no win/loss either way) for a market that can no longer be resolved at
	// all - e.g. its game's box score was deleted before settlement, or a
	// division/conference/champion couldn't be determined from the league's
	// data. Distinct from "push" (a legitimate tied outcome, like a total
	// landing exactly on the line) even though both refund the stake.
	result?: "won" | "lost" | "push" | "void";
	settledAt?: number;
};

// One leg of a parlay. Its own market + locked-in price; its per-leg outcome is
// filled in at settlement so the UI can show which leg sank the ticket.
export type SportsbookBetLeg = {
	market: SportsbookMarket;
	americanOdds: number;
	decimalOdds: number;
	label: string;
	result?: "won" | "lost" | "push" | "void";
};

// The market a bet belongs to, carrying just enough to settle it later.
// The matchup and day a game market was placed on. The playoff schedule is
// rebuilt every day and a row can come back under a new gid, so the gid alone
// is not a safe key for grading; home, away and day are stable.
export type SportsbookGameRef = {
	gid: number;
	homeTid?: number;
	awayTid?: number;
	day?: number;
};

export type SportsbookMarket =
	| ({ type: "gameMoneyline"; pickTid: number } & SportsbookGameRef)
	| ({ type: "gameSpread"; pickTid: number; line: number } & SportsbookGameRef)
	| ({
			type: "gameTotal";
			side: "over" | "under";
			line: number;
	  } & SportsbookGameRef)
	| { type: "champion"; pickTid: number; season: number }
	// The college book's: reaches the national tournament's semifinals.
	| { type: "finalFour"; pickTid: number; season: number }
	| { type: "conf"; pickTid: number; cid: number; season: number }
	| { type: "div"; pickTid: number; did: number; season: number }
	| {
			// A playoff series between two teams (seriesBets.ts).
			type: "series";
			season: number;
			tids: [number, number];
			pick:
				| { on: "winner"; tid: number }
				| { on: "spread"; tid: number; line: number }
				| { on: "games"; side: "over" | "under"; line: number }
				| { on: "exact"; tid: number; games: number };
			// Its next game when the bet was made: they don't go in one parlay.
			nextGid?: number;
			// The game that decided it, once it's graded.
			decidedGid?: number;
	  }
	| {
			type: "winTotal";
			pickTid: number;
			side: "over" | "under";
			line: number;
			season: number;
	  }
	| {
			type: "award";
			award: "mvp" | "dpoy" | "roy" | "smoy" | "mip";
			pid: number;
			season: number;
	  }
	| {
			// Makes the All-Star Team (either roster, any role - captain,
			// starter, reserve). See worker/core/allStar.
			type: "allStarTeam";
			pid: number;
			season: number;
	  }
	| {
			// Makes All-League Team `tier` (1 = First Team, 2 = Second, 3 = Third).
			type: "allLeagueTeam";
			pid: number;
			tier: 1 | 2 | 3;
			season: number;
	  }
	| {
			// Makes All-Defensive Team `tier`. Basketball only.
			type: "allDefensiveTeam";
			pid: number;
			tier: 1 | 2 | 3;
			season: number;
	  }
	| {
			// Makes the All-Rookie Team (a single unranked tier).
			type: "allRookieTeam";
			pid: number;
			season: number;
	  }
	| {
			// A single player's stat line in one specific game. "pra"/"pr"/"pa" are
			// the standard combo props (points+rebounds+assists, points+rebounds,
			// points+assists). See worker/core/sportsbook/getGameProps.ts.
			type: "playerProp";
			gid: number;
			pid: number;
			stat:
				| "pts"
				| "trb"
				| "ast"
				| "stl"
				| "blk"
				| "tp"
				| "tov"
				| "pra"
				| "pr"
				| "pa";
			side: "over" | "under";
			line: number;
	  }
	| {
			// Single-outcome "yes" prop: did this player record a double-double /
			// triple-double in this specific game.
			type: "playerMilestone";
			gid: number;
			pid: number;
			milestone: "dd" | "td";
	  }
	| {
			// A team's stat total in one specific game (as opposed to the
			// whole-game combined `gameTotal` market above).
			type: "teamGameProp";
			gid: number;
			tid: number;
			stat: "pts" | "trb" | "ast" | "tp";
			side: "over" | "under";
			line: number;
	  }
	| {
			// Single-outcome "yes" prop on the game itself.
			type: "gameProp";
			gid: number;
			prop: "overtime";
	  };

// How a team's basketball court is drawn in the live-game view. Stored on the
// team record (so it syncs to the whole room) and edited from Manage Teams.
// WHERE AN IMAGE SITS ON THE FLOOR, and how big.
//
// Every image slot on the court gets the same four knobs, so "make it bigger
// and shift it left" means the same thing wherever you are - a court logo, a
// baseline script and a sideline banner are all just an image somewhere on a
// 94x50 floor. The defaults are the slot's built-in placement, so an untouched
// court renders exactly as it always did.
export type CourtImageAdjust = {
	// Multiplier on the slot's default size. 1 = as designed.
	scale?: number;
	// 0 = invisible, 1 = opaque. Undefined keeps the slot's own default, which
	// is usually a little under 1 so the floor reads through.
	opacity?: number;
	// Nudge, in feet, along the court's length (dx) and across its width (dy) -
	// the same units the court itself is drawn in, so 5 is five feet.
	dx?: number;
	dy?: number;
	// Degrees, clockwise, about the image's own center.
	rotate?: number;
	// "contain" keeps the image's proportions inside its box; "fill" stretches
	// it to the box. Banners usually want fill, logos contain.
	fit?: "contain" | "fill";
};

// Every image the court can carry. Named by where it lands rather than by what
// a team happens to put there.
export type CourtImageSlot =
	| "logo" // center court
	| "trophy" // center court, championship look
	| "secondary" // one in each half-court
	| "sideline" // both sideline aprons
	| "bench" // bench-side apron only
	| "baseline" // on the floor in each backcourt
	| "corner" // the four quarter-court corners
	| "rail" // the raised strip behind each baseline
	| "floor" // the whole floor, apron and all (floorImageURL)
	| "cover"; // a floor picture's own center logo, painted out for the finals

// WHERE IN THE BUILDING A SPONSOR GOES: the boards that change over as the
// game goes - the scorer's table, the lit box on each basket, the ribbons
// (and the board over center court) - and the places that are one
// sponsor's all night: the ends of the table (the first of them the left
// end, the next the right), the arm of each basket by the glass, the
// baskets' pads, and the signs over and under an old building's scoreboard.
export type ArenaAdSpot =
	| "table"
	| "basket"
	| "ribbon"
	| "plate"
	| "arm"
	| "pad"
	| "boardTop"
	| "boardFoot";
export type ArenaAdStyle = {
	text?: string;
	sub?: string;
	bg?: string;
	fg?: string;
	imageURL?: string;
	// Without it, every board that changes over.
	on?: ArenaAdSpot[];
};

export type CourtStyle = {
	// A picture of the whole floor seen from above - the court and the apron
	// round it, edge to edge (see the editor's template) - laid down as it is
	// in place of the floor drawn from the settings below: wood, paint,
	// lettering and logos all as pictured.
	floorImageURL?: string;
	// The floor picture has its own lines: the game draws none over it.
	floorLines?: "picture";
	floor?: string; // hardwood tone (hex)
	floorPattern?:
		| "hardwood"
		| "parquet"
		| "herringbone"
		| "diagonal"
		| "chevron"
		| "solid";
	lines?: string; // court line color (hex)
	// Lines a color of their own (hex) - see courtInks.ts.
	lineColors?: Partial<Record<CourtLineName, string>>;
	// The sides of the old 12 ft lane painted inside the 16 ft one.
	innerLane?: boolean;
	paint?: string; // painted key fill (hex); "" / undefined = no paint fill
	// The lane either side of the old 12 ft one (hex): a key in two tones.
	paintOuter?: string;
	// The free throw circle filled in (hex): its half inside the lane, and
	// the half out past the line.
	paintCircle?: string;
	paintTop?: string;
	// A band of color just inside the lane lines (hex), on the paint or the
	// wood.
	paintTrim?: string;
	// A two-tone floor: the wood inside each three-point line stained this
	// tone (hex) - the floor color the rest of it.
	insideFloor?: string;
	// The center circle filled in (hex), under the center logo.
	centerCircle?: string;
	apron?: string; // sideline/baseline rail color (hex); default team color 0
	apronText?: string; // rail team-name text color (hex); default team color 1
	// The apron left as wood, this stain (hex), not painted.
	apronFloor?: string;
	// A stripe round the court, between it and the apron (hex).
	border?: string;
	// What the rails say - both of them, or the first, and the other the
	// second (the city at one end, say, the name at the other). Default the
	// team name.
	railText?: string;
	railText2?: string;
	// The floor's lettering - the rails, the center-court and bench text:
	// bold block capitals (the default), or another (see COURT_LETTERING).
	lettering?: CourtLettering;
	// The rails' lettering as big as an NBA floor's: each rail's words on the
	// near half of its baseline, clear of the basket ("near"), or both rails'
	// words on each, one either side of the basket ("large").
	railSize?: "near" | "large";
	// Words along the near sideline's apron.
	sideText?: string;
	// What is stained into the wood and painted on the lane and the apron
	// (see courtArt.ts), the first of it at the bottom.
	art?: CourtArt[];
	logoURL?: string; // center-court logo; default the team's imgURL
	trophyURL?: string; // finals center-court trophy; default the league default
	secondaryLogoURL?: string; // secondary logo shown in each half-court
	// Turned round center court, not mirrored across it (see CourtPair).
	secondaryPair?: "diagonal";
	sidelineImageURL?: string; // image stretched lengthwise along each sideline
	// Deep-customization slots, so a court can match a real arena floor (quarter-
	// court logos, baseline branding, bench sponsor text, center-court script):
	centerText?: string; // script text above the center logo (e.g. "The Finals")
	centerTextColor?: string; // center script color (hex); default rail color
	baselineImageURL?: string; // logo/script in each backcourt, behind the baseline
	cornerLogoURL?: string; // logo repeated in the four quarter-court corners
	benchImageURL?: string; // banner along the bench (bottom) sideline only
	// The building's sponsors on its LED boards - the scorer's table, along
	// the stands, behind the baskets, the board over center court - in turn
	// with the team's own screens: each its words (and a line under them),
	// colors, or a picture, and where in the building it goes. Left out,
	// made-up sponsors.
	arenaAds?: ArenaAdStyle[];
	benchText?: string; // sponsor text along the bench sideline (e.g. "celtics.com")
	benchTextColor?: string; // bench text color (hex); default rail text color
	// An image on the raised strip behind each baseline - the place the team
	// name is written by default, and the first place people look for one.
	railImageURL?: string;
	// Drop the team name from the rails, so an image (or the bare color) has
	// them to itself. Implied when railImageURL is set.
	hideRailText?: boolean;
	// Per-slot size/opacity/position, keyed by CourtImageSlot. Absent means
	// every image sits where it was designed to.
	adjust?: Partial<Record<CourtImageSlot, CourtImageAdjust>>;
	// Its own pictures on top for its home opener, the playoffs and the
	// finals (see CourtVersion). The finals, having none of their own, have
	// the playoffs'.
	versions?: Partial<Record<CourtVersionName, CourtVersion>>;
	// The league's decals laid on it for the game being shown (see
	// CourtDecal) - and its own version's pictures - put there by the game,
	// never saved with a team.
	decals?: CourtDecalPlaced[];
	// A school's floor picture painted without its conference's marks: where
	// they go (see CourtConfSlot), for the game to paint in the conference
	// the school is in that season.
	confSlots?: CourtConfSlot[];
};

// WHERE A CONFERENCE'S MARK GOES ON A SCHOOL'S FLOOR (a lane, say): the
// mark as the real floor has it, while the school is still in that
// conference; else the logo of the one it is in now, fitted to the room
// there and painted in the floor's colors; none, a bare floor.
export type CourtConfSlot = {
	// The conference the floor was painted for (its School Info key).
	conf: string;
	// Its center, in feet on the 94 x 50 court (x from the left baseline, y
	// from the far sideline), and the room a logo has there (w x h, upright:
	// before it is turned).
	x: number;
	y: number;
	w: number;
	h: number;
	// Degrees clockwise the top of the mark is turned from the far sideline.
	rot?: number;
	// The mark as painted (upright), and its size in feet - and the
	// conference logo it was painted from: the conference's logo changed
	// since, the new one is painted in.
	mark?: string;
	markW?: number;
	markH?: number;
	logo?: string;
	// A new logo's colors: its main (dark) parts, its light parts (left out,
	// the floor shows through), and a ring round the whole of it (ringW feet
	// wide, gapW feet out from it, the gap in `gap` or the floor).
	ink?: string;
	light?: string;
	ring?: string;
	ringW?: number;
	gap?: string;
	gapW?: number;
};

// A COURT FOR AN OCCASION: the team's home opener (its first home game of
// the regular season), a playoff game, a finals game - the court as ever,
// with pictures of its own laid on it, each where it is put: at center
// court, moved, sized and turned as the court's own pictures are - and, a
// pair, one on each half (see CourtPair).
export type CourtVersionName = "homeOpener" | "playoffs" | "finals";
export type CourtVersion = {
	pictures?: CourtVersionPicture[];
};
export type CourtVersionPicture = {
	// A URL, or a picture uploaded to the league ("pic:<id>").
	image: string;
	adjust?: CourtImageAdjust;
	pair?: CourtPair;
};
// One on each half: mirrored across center court (true), or turned round
// it ("diagonal") - one near each sideline, as the league's own logos are
// laid on an NBA floor.
export type CourtPair = true | "diagonal";

// A FOOTBALL TEAM'S HOME STADIUM in the 3D game, as the team has set it.
// Anything left out is picked for it from who it is, the same every game
// (see LiveGame/field3d/venue.ts). The first of what a stadium editor will
// set.
export type StadiumLook = {
	roof?: "open" | "dome";
	turf?: "grass" | "artificial";
	endZones?: "solid" | "green" | "striped";
	// Its home games all in the afternoon, or all under the lights; left out,
	// each game's own.
	sky?: "day" | "night";
	// The field's own color (blue, say); left out, green. And its lines and
	// numbers; left out, white (or, on a field too light for it, black).
	turfColor?: string;
	lineColor?: string;
	// The ground round the field, past its white border; left out, the
	// field's own, a shade darker.
	sidelineColor?: string;
	// The end zones' color (on green ones, the letters'), what is lettered
	// across them ("" for nothing) and in what color - left out, the team's
	// own colors and name.
	endZoneColor?: string;
	endZoneText?: string;
	// The other end zone's (the city at one end, say, the name at the
	// other); left out, the same as the first.
	endZoneText2?: string;
	endZoneTextColor?: string;
	// The end zones' lettering: bold block capitals, a serif, or a slanted
	// italic; left out, picked for the team.
	lettering?: "block" | "serif" | "italic";
	// The team's logo at midfield; false for bare grass. Or a picture of its
	// own there - and, for the championship game, the trophy's - a URL, or
	// one uploaded to the league ("pic:<id>").
	midLogo?: false;
	midLogoURL?: string;
	trophyURL?: string;
	// A picture across the end zones in place of the lettering (a wordmark,
	// say), as the midfield one is.
	endZoneURL?: string;
	// A logo of its own on the field in each half, at the 25-yard lines (the
	// 3D court's secondary logo).
	secondaryLogoURL?: string;
	// A picture of the whole field seen from above - end line to end line,
	// sideline to sideline, and the white border round it (see the stadium
	// page's template) - laid down in place of the field painted from the
	// settings above: turf, end zones and logos all as pictured (the 3D
	// court's floor picture).
	fieldURL?: string;
	// The field picture has its own lines: the game paints none on it.
	fieldLines?: "picture";
	// Those two moved, sized, turned and faded from where they sit (as a
	// court's pictures are) - and, for the championship game, where a field
	// picture's own midfield logo is painted out (see coverMidfield).
	adjust?: Partial<Record<"logo" | "secondary" | "cover", CourtImageAdjust>>;
	// The stands' seats; left out, from the team's colors.
	seatColor?: string;
	// Words of its own along the boards round the field, in turn with the
	// team's name: the stadium's name, a sponsor's. And a picture of its own
	// there in turn with them (the 3D court's rail picture).
	boardText?: string;
	boardURL?: string;
	// The stadium's sponsors on those boards, in turn with the team's own
	// screens - up to four, as a court's arena ads are (see
	// CourtStyle.arenaAds). Left out, made-up sponsors.
	arenaAds?: CourtStyle["arenaAds"];
	// Its own pictures on the field for its home opener, the playoffs and
	// the finals (see CourtVersion), laid at midfield and moved from there.
	// The finals, having none of their own, have the playoffs'.
	versions?: Partial<Record<CourtVersionName, CourtVersion>>;
	// The league's decals laid on its field for the game being shown (see
	// CourtDecal) - and its own version's pictures - put there by the game,
	// never saved with a team.
	decals?: CourtDecalPlaced[];
};

// A FOOTBALL TEAM'S HELMET in the 3D game, as the team has set it - and the
// uniform under it: colors as hex. Anything left out comes from the team's
// colors (see LiveGame/field3d/kit.ts).
export type HelmetLook = {
	shell?: string;
	// Down the middle, front to back, and the thin edge either side of it;
	// "" for none.
	stripe?: string;
	stripeEdge?: string;
	facemask?: string;
	// The team's logo on the sides; false for a bare shell.
	logo?: boolean;
	// The jersey, the numbers on it and the pants, at home and on the road.
	homeJersey?: string;
	homeNumber?: string;
	homePants?: string;
	awayJersey?: string;
	awayNumber?: string;
	awayPants?: string;
};

// A picture the league lays on every court on an occasion - opening night,
// the playoffs, the finals, or every game - in the seasons given, if any:
// an anniversary logo, a playoff decal, an era's look.
export type CourtDecal = {
	// A URL, or a picture uploaded to the league ("pic:<id>").
	image: string;
	when: "always" | "openingNight" | "playoffs" | "finals";
	// The first and last seasons it is laid down in (either may be left open).
	from?: number;
	to?: number;
	// Where it sits: at center court, moved, sized and turned as a court's
	// own pictures are - and, with `pair`, one on each half (see CourtPair).
	adjust?: CourtImageAdjust;
	pair?: CourtPair;
};
// A SCORE BUG for the 3D game, in place of the default - the league's own,
// or a team's (Team.scoreBug, its broadcast's): a box `width` x `height`
// units, laid along the bottom of the picture (`place`), spanning `span` of
// its width, with its pieces placed in those units. Colors are any CSS -
// a color, a gradient - with a team's own written in as "away0".."away2",
// "home0".."home2" - and "awayInk", "homeInk": white or black, whichever
// reads on that side's main color.
export type ScoreBugStyle = {
	width: number;
	height: number;
	span?: number;
	place?: "center" | "left" | "right";
	background?: string;
	// A picture behind it all: a URL, or one uploaded ("pic:<id>").
	image?: string;
	radius?: number;
	// How far up off the bottom of the picture it sits, and in from the side
	// it's placed on (not centered), as shares of the picture's width.
	bottom?: number;
	edge?: number;
	// Its shadow (CSS box-shadow; "none" for none), and its lettering unless
	// a piece says otherwise.
	shadow?: string;
	font?: string;
	// Lettering it brings: a `font` names one. `src`: a URL, or one uploaded
	// ("pic:<id>").
	fonts?: { name: string; src: string }[];
	// The colors the broadcast shows a team in, by its abbreviation, in place
	// of the team's own ("NYK": ["#1d428a", "#f58426"]) - a team it shows in
	// black, say.
	teamColors?: Record<string, string[]>;
	// The timeouts it shows a team with, if not TV's seven (college's four):
	// that many, less those the game has used.
	timeouts?: number;
	// (None: a broadcast whose own bug isn't drawn - its lead-in known, say,
	// and not its bug: the game's own bug in its place, see bugDrawn.)
	pieces: ScoreBugPiece[];
	// Set when a game carries a team's own bug (never in a looks file): the
	// team whose broadcast it is, whose lead "homeLead" shows.
	ownTid?: number;
	// Its broadcast's own lead-in graphics (see LeadInBars): a team's own
	// broadcast's, with its bug - picked with it, watched on it.
	leadIn?: LeadInBars;
};
// A NATIONAL NETWORK: the biggest game on each of its nights carries its
// score bug, over any team's - and in the playoffs, every game of the
// series it has (every network with nights shares them out), and of the
// Finals if it has those.
export type NationalBroadcast = {
	network: string;
	// What the boards of the building show on its games, in place of the
	// home team's own sponsors: the league's partners.
	arenaAds?: ArenaAdStyle[];
	// "Mon".."Sun". (With no calendar, opening night is a Tuesday.)
	nights?: string[];
	// One of the NBA calendar's special nights instead (see NationalSlate):
	// every national game of it, over the weekday's networks - and none of
	// the weekdays or the playoffs.
	slate?: NationalSlate;
	finals?: boolean;
	// The seasons it's on, `from` the first and `to` the last (each the year
	// a season ends, 2004 for 2003-04): without them, every one - so a
	// network's looks over the years are one each.
	from?: number;
	to?: number;
	// Its playoffs bug: the network's in the playoffs (and the Finals), over
	// its others - and none of the regular season.
	playoffs?: boolean;
	// How many of a night's games it has (2, a doubleheader): without it, as
	// the NBA's TV deal from 2025-26 has them (see nationalGamesOn).
	games?: number;
	// The network's logo on its games' previews: a link, or a picture written
	// in (without one, its name) - and `logoDark`, the one for a dark page
	// (without one, the same).
	logo?: string;
	logoDark?: string;
	scoreBug: ScoreBugStyle;
	// Its lead-in's own bars (or its bug's - see ScoreBugStyle's).
	leadIn?: LeadInBars;
};
// THE NBA CALENDAR'S SPECIAL NIGHTS for national TV: opening night, Christmas,
// MLK Day and Rivals Week (the Tuesday to Saturday after MLK Day).
export type NationalSlate =
	| "openingNight"
	| "christmas"
	| "mlkDay"
	| "rivalsWeek";
// A game's national network as its preview shows it: the name, and the
// logos ready to show (if it has them).
export type NationalTag = { network: string; logo?: string; logoDark?: string };
export type ScoreBugShow =
	| "awayLogo"
	| "homeLogo"
	| "awayAbbrev"
	| "homeAbbrev"
	| "awayRegion"
	| "homeRegion"
	| "awayName"
	| "homeName"
	| "awayScore"
	| "homeScore"
	| "awayFouls"
	| "homeFouls"
	| "awayTimeouts"
	| "homeTimeouts"
	| "awayRecord"
	| "homeRecord"
	| "awayBall"
	| "homeBall"
	// Shown only while that side is in the bonus: `text`, or BONUS.
	| "awayBonus"
	| "homeBonus"
	// The broadcast's team's lead, signed (+4, -4, 0): `text` with {n}, or the
	// number - on a team's own bug that team's (see ownTid), the home team's
	// otherwise.
	| "homeLead"
	// In the playoffs, the series as it stands ("Game 3 · BOS leads 2-1",
	// smaller if longer than its `text` or `letters`); otherwise its `text`.
	| "series"
	| "period"
	| "clock"
	| "shotClock"
	// Between periods and at the end, the word for it (HALF, END 1ST, FINAL),
	// for a bug that puts it up its own way, not where its clock was (a clock
	// with `when` "play").
	| "break"
	// Football's down and distance.
	| "down"
	| "box"
	| "text"
	| "image";
export type ScoreBugPiece = {
	show: ScoreBugShow;
	x: number;
	y: number;
	w: number;
	h: number;
	// (A gradient, on a piece with no background: the letters shaded.)
	color?: string;
	background?: string;
	// Lettering: its size (in the bug's units), weight, font, alignment.
	size?: number;
	weight?: number;
	font?: string;
	align?: "left" | "center" | "right";
	italic?: boolean;
	// Letter spacing, in the bug's units (for the timeouts, the room between
	// their marks); all capitals.
	spacing?: number;
	upper?: boolean;
	// Its figures each as wide as it is (a narrow 1), not all the same width.
	proportional?: boolean;
	// Its corners' (for the timeouts, each mark's).
	radius?: number;
	opacity?: number;
	// CSS, as given (team colors written in): its outline ("2px solid
	// home1"), its shape ("polygon(8% 0, 100% 0, 92% 100%, 0 100%)"), its
	// lettering's shadow, how it blends with what's under it ("multiply").
	border?: string;
	clip?: string;
	shadow?: string;
	blend?: string;
	// For a team's name, region or abbreviation, or the series: how many
	// letters fit at its size - a longer one set smaller to fit
	// ("TIMBERWOLVES").
	letters?: number;
	// What's in it turned (degrees - BONUS standing on end), and made bigger
	// within its box (a logo bigger than its row, cut off by it).
	rotate?: number;
	zoom?: number;
	// For BONUS, or a "text": its letters one under another, each upright,
	// `spacing` between them.
	stacked?: boolean;
	// For "text": what it says. For a record, what it says, with {rec} the
	// record, {rank} where the team stands in its conference ("2nd") and
	// {conf} which ("East", {CONF} "EAST") - "{rec} ({rank} in {CONF})"; {crec}
	// a school's conference record ("{rec}, {crec}": 26-2, 16-1); with
	// no {rec}, nothing till the standing is known. For the fouls,
	// what they say ("FOULS: {n}"), and `limit`, what they say once the
	// other side is in the bonus ("FOUL LIMIT"); {tally}, a stroke for
	// each ("FLS III", nothing at none). For the timeouts, what they
	// say ("TO: {n}") in place of a mark for each; `off`, a mark's color once
	// taken (the default dim). For "text" and "series", {DAY} is the game's
	// weekday ("TUESDAY"; {Day}, "Tuesday") - and `undated`, what it says
	// instead when the game has no date (the NBA calendar off). For the
	// period, what it says of a quarter, {n} its number and {th} the ending
	// ("{n}{th} Qtr", 2nd Qtr), {word} the quarter in words ("{word}
	// quarter"), overtime as it is.
	text?: string;
	undated?: string;
	// For a record: the size of what follows it - where the team stands -
	// smaller than the record ("11-3 (2nd IN EAST)").
	sub?: number;
	// And its weight: a Top 25 rank before a name ("{poll} {region}").
	subWeight?: number;
	// For a record: the font of what follows it, where the broadcast's differs.
	subFont?: string;
	// And how far it stands up off the name's baseline (in the bug's units -
	// a raised rank, as FOX writes it).
	subRaise?: number;
	// For "series": 2 - a line longer than its `letters` set on two lines (split
	// at the space nearest its middle) at `sub` size, as the March Madness
	// bug's "NCAA EAST / 2ND ROUND" (`subRaise` lifts the two). For "break":
	// 2 - "END 1ST" on two lines, at `sub` size.
	lines?: number;
	// Its background behind its writing only (the box's height), with this
	// room [left, right] in the bug's units - the March Madness bug's tile
	// under a seed, as wide as the seed.
	hug?: [number, number];
	limit?: string;
	off?: string;
	// How far it moves over (in the bug's units, left if less than 0) while
	// its side's BONUS mark shows, to make room for it: the fouls - or, as
	// TV does, that side's end of the bar sliding out, its logo and
	// abbreviation with it.
	bonusShift?: number;
	// The same, down (up, below 0).
	bonusDrop?: number;
	// Whose bonus moves it, for a piece not named for a side (a box).
	side?: "away" | "home";
	// Shown only till either side is in the bonus ("noBonus" - the records,
	// say), or only once one is ("bonus" - the timeouts in their place), or
	// once that side is ("awayBonus", "homeBonus" - its fouls), or once both
	// are ("bothBonus" - BONUS where the fouls were) or till then
	// ("notBothBonus"). Or only while the shot clock's on ("shotClock"), or
	// off ("noShotClock" - the period moved into its place). Or only while a
	// period's being played ("play"), or between them and at the end
	// ("break").
	when?:
		| "noBonus"
		| "bonus"
		| "awayBonus"
		| "homeBonus"
		| "bothBonus"
		| "notBothBonus"
		| "shotClock"
		| "noShotClock"
		| "play"
		| "break";
	// For "image": a URL, or "pic:<id>" - and how it fills its box
	// ("contain", the default; "cover"; "fill").
	image?: string;
	fit?: "contain" | "cover" | "fill";
	// For "period": "Q3" as "3rd" - its letters raised ("sup") or smaller
	// ("small"). For "series" "small": a round's "2nd" so. For a record,
	// "sup": where the team stands with its letters raised (10TH).
	ordinal?: "plain" | "sup" | "small";
	// For "clock" and "shotClock": the way the broadcasts write them,
	// ":09.2" and ":24".
	colon?: boolean;
	// For "shotClock": its color and background in its last seconds - under
	// `lowAt` (5 unless said).
	low?: string;
	lowBackground?: string;
	lowAt?: number;
};

// A NETWORK'S LEAD-IN GRAPHICS (a file's, never the game's own - see
// common/leadInBar.ts): the bars its broadcast puts up before the tip, each
// drawn as a score bug is, its pieces in its own units. `matchup`, the two
// teams over the first look at the building (`matchupTitled`, the same with
// the game's own line over it - an event's name, a tournament's round);
// `starters`, a side's five, across the bottom (`startersAway`,
// `startersHome`: the road side's, the home side's, in place of it - a
// network putting the two up differently); and `lineups`, both sides' fives
// on one graphic, up over both sides' looks (in place of `starters`).
export type LeadInBars = {
	matchup?: LeadInBarStyle;
	matchupTitled?: LeadInBarStyle;
	starters?: LeadInBarStyle;
	startersAway?: LeadInBarStyle;
	startersHome?: LeadInBarStyle;
	lineups?: LeadInBarStyle;
	// How it comes on the air, all over the picture (see LeadInOpen).
	open?: LeadInOpen;
	// Its wipe between two looks (a star's card and the arena's), all over the
	// picture, covering all of it halfway through (550 ms in): `side` "home"
	// or "away", either way the team it is for.
	wipe?: LeadInBarStyle;
	// The star it is in close on: his name over the foot of the picture, and
	// his own card, all over it - each piece's `slot` 0 his (see
	// LeadInBarPiece's `text` for what he has done).
	name?: LeadInBarStyle;
	star?: LeadInBarStyle;
	// Its look for the lead-in's story cards (see common/leadInCards.ts).
	cards?: LeadInCardSkin;
};
// HOW A BROADCAST COMES ON THE AIR (see ui court3d/leadInFront.ts), all over
// the picture, each part laid out as a bar is, on a stage the picture's own
// shape: `title`, its own - its name, its show's - up for its `ms`; then
// `hold`, the two teams' in its look, up for as long as the game takes to be
// there, and going by its `out` as the arena comes in under it. (With no
// hold, its title is what holds; with no title, straight to the hold.)
// `over` "city": the hold over the last of the city the game is in, held
// still (its own `background` and `image` behind it where there's none) - and
// with no hold, its matchup bar goes up there, over `image` where there's no
// city, and not again over the building.
export type LeadInOpen = {
	title?: LeadInBarStyle;
	hold?: LeadInBarStyle;
	over?: "city";
	image?: string;
};
// A BROADCAST'S LOOK FOR THE STORY CARDS (see LeadInCard.tsx): the same
// cards every broadcast puts up, drawn in its fonts and colors. Colors may
// name a side's - "team0" to "team3", "teamInk" - each side's own on its
// half of the card, the broadcast's teamColors (else its matchup bar's) in
// place of the team's where it has them.
export type LeadInCardSkin = {
	// Titles, names and figures (`font`); labels and small writing
	// (`bodyFont`) - each a font of its own `fonts`, or of its bars'.
	font?: string;
	bodyFont?: string;
	fonts?: { name: string; src: string }[];
	teamColors?: Record<string, string[]>;
	upper?: boolean;
	italic?: boolean;
	// Letter spacing of the titles, ems; how much bigger `font`'s writing
	// is drawn (a narrow font, say).
	spacing?: number;
	fontScale?: number;
	// The card: its background (a picture laid over it, `image`, at
	// `imageOpacity` - tiled this many ems tall, `imageSize`, or covering
	// it), its corners (ems), its edge, its shadow.
	background?: string;
	image?: string;
	imageOpacity?: number;
	imageSize?: number;
	radius?: number;
	border?: string;
	shadow?: string;
	// Its writing, and its dimmer writing.
	ink?: string;
	dim?: string;
	// The title's band, its writing, and the broadcast's mark on it.
	head?: string;
	headInk?: string;
	mark?: string;
	// A line along the top of the card, and between its rows.
	edge?: string;
	rule?: string;
	// Each side's band with its name (team colors), and its writing.
	team?: string;
	teamInk?: string;
	// The figure ahead: its pill and its writing.
	lead?: string;
	leadInk?: string;
	// The bars under the figures: each side's share, and the track.
	meter?: string;
	track?: string;
	// The middle column's labels.
	label?: string;
	labelInk?: string;
};
// A starter's piece's own look while he is the one being called out (see
// LeadInBarPiece's `called`), eased to from its own and back: seen or not
// (`opacity`), its colors, its shadow and border, its writing or picture
// bigger (`scale`, round its middle).
export type LeadInCalled = {
	opacity?: number;
	color?: string;
	background?: string;
	shadow?: string;
	border?: string;
	scale?: number;
};
// A move of a piece (or of the whole bar), at `t` ms after the bar starts
// coming in - or going out: moved over (`x`, `y`, in the bar's units),
// see-through (`opacity`, 0 to 1), bigger (`scale`, or `scaleX`/`scaleY`) -
// on its way to the next move (`ease`, a CSS easing: "linear" unless said).
// Before the first, as the first; after the last, as the last.
export type LeadInMove = {
	t: number;
	x?: number;
	y?: number;
	opacity?: number;
	scale?: number;
	scaleX?: number;
	scaleY?: number;
	// Turned: round the picture's own middle axis (`turn`, degrees clockwise),
	// or in depth - about the line across it (`tilt`), the one down it
	// (`swing`).
	turn?: number;
	tilt?: number;
	swing?: number;
	ease?: string;
};
export type LeadInMotion = {
	moves: LeadInMove[];
	// What it's made bigger round (CSS transform-origin: "0 50%", the left).
	origin?: string;
	// Its writing (its picture) moved within its box, cut off by it, not the
	// box itself.
	inside?: boolean;
};
export type LeadInBarStyle = {
	width: number;
	height: number;
	// As a score bug's (see ScoreBugStyle).
	span?: number;
	place?: "center" | "left" | "right";
	bottom?: number;
	background?: string;
	image?: string;
	shadow?: string;
	font?: string;
	fonts?: { name: string; src: string }[];
	// As a score bug's - and a fourth, "away3"/"home3", for a bar's own use
	// ("away1Ink": what is read on its second, as "awayInk" is on its first).
	teamColors?: Record<string, string[]>;
	pieces: LeadInBarPiece[];
	// How the whole bar goes, once its pieces' own `out` moves start.
	out?: LeadInMotion;
	// An opening's (see LeadInOpen): how long its title is up, ms - or its
	// picture of the teams, at least.
	ms?: number;
};
// Its pieces: a box; a picture; a team's logo (`side`); words; one of the
// starters' heads (`slot`, 0 to 4) - or, on a star's card, all of him from
// the thigh up, stood at the foot of its box ("portrait"). In the starters bar both sides are the
// team whose starters they are; in the lineups bar, a starter is his
// `side`'s.
export type LeadInBarPiece = {
	show: "box" | "image" | "logo" | "text" | "head" | "portrait";
	x: number;
	y: number;
	w: number;
	h: number;
	// Whose: for a logo, and for a team's words and colors in its writing
	// ("away0" stays the away side's wherever it's written).
	side?: "away" | "home";
	// For a starter's words or head: which (0 to 4, as they're listed).
	slot?: number;
	// What it says, all as the score bug writes it (color, size in the bar's
	// units, font, weight, align, upper, spacing, shadow, italic) - with
	// {region} {name} {abbrev} the side's names, {poll} its Top 25 rank (at
	// `sub` size and `subWeight`, raised `subRaise`; gone with no rank), {rec}
	// its record, {crec} its conference record ("{rec} ({crec})": 14-2
	// (5-0); none before conference play), {conf} its conference; a pro team's
	// place in its conference, {ord} ("1st") and {group} ("West"): "{ord} in
	// {group}"; {title} the game's own line; {arena}
	// {city} {state} where it's played ({stateName}: the state or province
	// written out, "Ontario" for ON); a starter's {first} {last} {number}
	// {class} {height}, {initial} ("L.") and {position} ("Forward"); a star's
	// figures: {label} what they are of ("This season"), and each row's
	// {stat0} {val0} {note0} to {stat4} {val4} {note4}; and what he has done
	// lately, for under his name: {lately} what it is ("Last game vs MIA"), its
	// figures - all on one line, {figs} ("31 PTS, 8 REB, 5 AST"), or each,
	// {fig0} {of0} ("31" "PTS") to {fig3} {of3} - and one thing more, {more}
	// ("Season high"). A team's word with its side named, {away.name}
	// {home.rec} and so on, is that side's whoever the piece is for ("{away.region}
	// {away.name} |vs| {home.region} {home.name}" on one line). Anything
	// after a "|" is written in `subFont` (and `subColor`), at `sub` size if
	// given - till the next "|", if there is one, after which the words are
	// the piece's own again.
	text?: string;
	// There only when these words come to something ("{more}": a strip under
	// a man's name only with something to say on it).
	needs?: string;
	color?: string;
	background?: string;
	size?: number;
	weight?: number;
	font?: string;
	align?: "left" | "center" | "right";
	italic?: boolean;
	upper?: boolean;
	spacing?: number;
	// (On a logo or a picture: round its shape, as CSS drop-shadows.)
	shadow?: string;
	// A logo or a picture drawn in this one color (team colors written in):
	// `inkAs` "flat", its shape alone (the default); "tone", its shading in
	// shades of the color; "lines", only its drawing - where its colors meet,
	// its edge, its darkest parts - as lines `inkLine` of its longer side
	// wide (0.02 unless said); "edges", those with nothing dark filled in. See ui/util/logoInk.ts.
	ink?: string;
	inkAs?: "flat" | "tone" | "lines" | "edges";
	inkLine?: number;
	// Turned this many degrees (clockwise) round its middle, its words fitted
	// to its box as it was before it was turned.
	turn?: number;
	sub?: number;
	subWeight?: number;
	subRaise?: number;
	subFont?: string;
	subColor?: string;
	// Room kept clear inside its box, before its writing [left, right] (its
	// box still cutting off what moves in it).
	pad?: [number, number];
	// Its background, border and corners behind its writing only (the box's
	// height), with this room [left, right] - a starter's number's tab, as
	// wide as his number.
	hug?: [number, number];
	// After a {poll} rank, this much room (else a space) - and {pollRoom}
	// keeps the same room clear, the rank unseen.
	subGap?: number;
	// Writing too long for its room is squeezed to no narrower than this
	// (else 0.8), then made smaller as well; and writing with the same
	// `together` (a matchup's two names) is all fitted as the tightest of it.
	squeeze?: number;
	together?: string;
	// As a score bug piece's.
	radius?: number | string;
	opacity?: number;
	border?: string;
	clip?: string;
	blend?: string;
	image?: string;
	fit?: "contain" | "cover" | "fill";
	// Flipped upside down (a logo's reflection under it), blurred (px in the
	// bar's units).
	flip?: boolean;
	blur?: number;
	// All over the picture (see LeadInOpen): out past the stage's edges, on a
	// picture of another shape than its own (a phone's is squarer) - a
	// backdrop, or a scene laid out in the middle of it that may lose its
	// sides. Under everything that doesn't.
	bleeds?: boolean;
	// A head: framed with the piece this many of his head's radii across (a
	// square piece's side) and the foot of his chin this far down it (see
	// leadInHeads.ts) - 6.8 and 0.47 when not given.
	headSpan?: number;
	headChin?: number;
	// A starter's piece (`slot`): its look while he is the one called out -
	// the starters introduced one by one, as the building's announcer does,
	// each side's turn long enough for all five (see leadIn.ts LeadInPace).
	// One man's card at a time: each man's pieces unseen (`opacity` 0) but
	// while he is called (`opacity` 1), crossing over from one to the next.
	// (Its `opacity`, and its own, are kept apart from its moves'.)
	called?: LeadInCalled;
	in?: LeadInMotion;
	out?: LeadInMotion;
	// Moving all the while it is up, there and back, over and over.
	loop?: LeadInMotion;
};

export type CourtDecalPlaced = {
	href: string;
	adjust?: CourtImageAdjust;
	pair?: CourtPair;
	// Put in a box of its own instead (a conference's mark, see
	// CourtConfSlot): its center and size in feet on the court, turned `rot`
	// degrees clockwise, the picture fitted inside it.
	at?: { x: number; y: number; w: number; h: number; rot: number };
};

export type TeamAttr = keyof Team;

type TeamSeasonPlus = Omit<TeamSeason, "lastTen"> & {
	winp: number;
	revenue: number;
	profit: number;
	salaryPaid: number;
	payroll: number;
	payrollOrSalaryPaid: number;
	lastTen: string;
	streak: string;
	pts: number;
	ptsDefault: number;
	ptsMax: number;
	ptsPct: number;
	avgAge: number | undefined;
	gp: number;
	// A school's seed in its conference tournament (the college level's rows:
	// collegeTypes.ts SchoolSeason).
	confSeed: number | undefined;
};
export type TeamSeasonAttr = keyof TeamSeasonPlus;

import type {
	PlayerStats as PlayerStatsBaseball,
	PlayerStatsPlus as PlayerStatsPlusBaseball,
	Position as PositionBaseball,
	RatingKey as RatingKeyBaseball,
	TeamStatAttr as TeamStatAttrBaseball,
	TeamStatAttrByPos as TeamStatAttrByPosBaseball,
} from "./types.baseball.ts";
import type {
	PlayerStats as PlayerStatsBasketball,
	PlayerStatsPlus as PlayerStatsPlusBasketball,
	RatingKey as RatingKeyBasketball,
	TeamStatAttr as TeamStatAttrBasketball,
} from "./types.basketball.ts";
import type {
	PlayerStats as PlayerStatsFootball,
	PlayerStatsPlus as PlayerStatsPlusFootball,
	Position as PositionFootball,
	RatingKey as RatingKeyFootball,
	TeamStatAttr as TeamStatAttrFootball,
} from "./types.football.ts";
import type {
	PlayerStats as PlayerStatsHockey,
	PlayerStatsPlus as PlayerStatsPlusHockey,
	Position as PositionHockey,
	RatingKey as RatingKeyHockey,
	TeamStatAttr as TeamStatAttrHockey,
} from "./types.hockey.ts";
import type { REAL_DRAFT_RATINGS, TIEBREAKERS } from "./constants.ts";
import type { BannerSet } from "./realBanners.ts";
import { realBannersSchema } from "./realBannersSchema.ts";
import type { ScheduleRule } from "./scheduleTime.ts";
import type { LeagueClock } from "./leagueClock.ts";
import type { CoarseRowFacts } from "./coarsenRating.ts";
import type { TitleBarDropdown } from "../ui/components/Dropdown.tsx";
import type { LookingForState } from "../ui/views/TradingBlock/useLookingForState.ts";
import type { ALWAYS_WRAP } from "../worker/core/league/loadGameAttributes.ts";
import type {
	KeyboardShortcuts,
	KeyboardShortcutsLocal,
} from "../ui/util/keyboardShortcuts.ts";
import type { gameAttributesSyncedToUi } from "./gameAttributesSyncedToUi.ts";
import type { DraftStart, DraftTimeOut } from "./draftTimes.ts";
import type { UndoLog } from "../worker/util/UndoLog.ts";
import type { LeagueUrlParts } from "../ui/router/types.ts";

type TeamStatsPlus = Record<TeamStatAttrBaseball, number> &
	Record<TeamStatAttrByPosBaseball, number[]> &
	Record<TeamStatAttrBasketball, number> &
	Record<TeamStatAttrFootball, number> &
	Record<TeamStatAttrHockey, number> & {
		season: number;
		playoffs: boolean;
	};
export type TeamStatAttr = keyof TeamStatsPlus;

export type TeamFiltered<
	Attrs extends Readonly<TeamAttr[]> | undefined = undefined,
	SeasonAttrs extends Readonly<TeamSeasonAttr[]> | undefined = undefined,
	StatAttrs extends Readonly<TeamStatAttr[]> | undefined = undefined,
	Season extends number | undefined = undefined,
> = (Attrs extends Readonly<TeamAttr[]>
	? Pick<Team, Attrs[number]>
	: Record<string, unknown>) &
	(SeasonAttrs extends Readonly<TeamSeasonAttr[]>
		? {
				seasonAttrs: Season extends number
					? Pick<TeamSeasonPlus, SeasonAttrs[number]>
					: Pick<TeamSeasonPlus, SeasonAttrs[number]>[];
			}
		: Record<string, unknown>) &
	(StatAttrs extends Readonly<TeamStatAttr[]>
		? {
				stats: Season extends number
					? Pick<TeamStatsPlus, StatAttrs[number]> & { playoffs: boolean }
					: (Pick<TeamStatsPlus, StatAttrs[number]> & { playoffs: boolean })[];
			}
		: Record<string, unknown>);

export type TeamBasic = {
	tid: number;
	cid: number;
	did: number;
	region: string;
	name: string;
	abbrev: string;
	pop: number;
	imgURL?: string;
	imgURLSmall?: string;
	colors: [string, string, string];
	jersey?: string;
};

export type TeamStatType = "perGame" | "totals";

export type TeamSeasonWithoutKey = {
	rid?: number;
	tid: number;
	season: number;
	gpHome: number; // Includes playoff games! Used for attendance average
	att: number;
	cash: number;
	won: number;
	lost: number;
	tied: number;
	otl: number;
	wonHome: number;
	lostHome: number;
	tiedHome: number;
	otlHome: number;
	wonAway: number;
	lostAway: number;
	tiedAway: number;
	otlAway: number;
	wonDiv: number;
	lostDiv: number;
	tiedDiv: number;
	otlDiv: number;
	wonConf: number;
	lostConf: number;
	tiedConf: number;
	otlConf: number;
	lastTen: (-1 | 0 | 1 | "OTL")[];
	streak: number;
	playoffRoundsWon: number;
	// -1: didn't make playoffs. 0: lost in first round. ... N: won championship
	hype: number;
	pop: number;
	stadiumCapacity: number;
	revenues: {
		luxuryTaxShare: number;
		merch: number;
		sponsor: number;
		ticket: number;
		nationalTv: number;
		localTv: number;
	};
	expenses: {
		luxuryTax: number;
		minTax: number;
		salary: number;
		coaching: number;
		health: number;
		facilities: number;
		scouting: number;
	};
	// These are cumsums per game, divide by gp for the average
	expenseLevels: {
		coaching: number;
		facilities: number;
		health: number;
		scouting: number;
	};
	payrollEndOfSeason: number;
	ownerMood?: OwnerMood;
	numPlayersTradedAway: number;
	// Each player behind numPlayersTradedAway, from 12-21 (trades before then
	// are only in the sum).
	tradedAway?: TradedAwayEntry[];
	note?: string;
	noteBool?: 1; // Keep in sync with note - for indexing

	// w - clinched play-in tournament
	// x - clinched playoffs
	// y - if byes exist - clinched bye
	// z - clinched #1 seed advantage
	// o - eliminated
	clinchedPlayoffs?: "w" | "x" | "y" | "z" | "o";

	// Value only written here after the end of the season
	avgAge?: number;

	// Start of first game, and end of regular season
	ovrStart?: number;
	ovrEnd?: number;

	// The sportsbook's lines as the regular season began - the title price in
	// American odds and the win total - kept the way Basketball Reference keeps
	// them, long after the futures board has moved on. Basketball only.
	preseasonOdds?: {
		title?: number;
		winTotal?: number;
	};

	// The sportsbook's measure of this team in playoff games, played on the
	// game engine itself (sportsbook/playoffStrength.ts): per opponent tid,
	// the games played and the sum of how far each one's margin ran past the
	// formula's number, from this team's side - and the rotation (best first)
	// they were played with. Basketball only.
	playoffEngine?: {
		rotation: number[];
		vs: Record<number, [number, number]>;
	};

	// On an NBA calendar, the teams it plays in Rivals Week as one of the
	// league's rivalries (season/rivalries.ts), for that week's national
	// games. Basketball only.
	rivals?: number[];

	// Copied over from Team
	cid: number;
	did: number;
	region: string;
	name: string;
	abbrev: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors: [string, string, string];
	jersey?: string;

	// A past season's floor and 3D uniforms as Real Team Info has the team
	// that season (League Settings' Apply Team Info), for that season's saved
	// replays that kept no looks of their own (see ReplayLooks). There: as that
	// season - no court is the stock floor of the team as named then, no
	// jerseys today's. Not there: as today.
	// `teamInfo`: put on by Apply Team Info - the whole of Team Info's look
	// that season, its team score bug and banners' style too (none listed:
	// none), which every saved replay of the season shows over what it kept,
	// but for a picture someone uploaded (see replayRealLooks.ts).
	realLooks?: {
		court?: CourtStyle;
		jerseySkins?: JerseySkinIds;
		scoreBug?: ScoreBugStyle;
		banners?: BannerSet;
		// What its building was called.
		venue?: VenueName;
		teamInfo?: true;
	};

	// On a team's first row only: the looks it wore before the league began, as
	// Real Team Info has them (its franchise's earlier cities too), oldest
	// first, each worn from its season until the next one's - for the players
	// who came into the league with a career behind them (see looksBefore.ts).
	// `jerseySkins` not there: no picture known.
	looksBefore?: LookBefore[];

	// Only used in historical leagues when realStats="all"
	srID?: string;
};

export type LookBefore = {
	season: number;
	colors: [string, string, string];
	jersey?: string;
	jerseySkins?: JerseySkinIds;
};

export type TeamSeason = TeamSeasonWithoutKey & {
	rid: number;
};

// opp stats (except Blk) can be undefined
export type TeamStatsWithoutKey = any;

export type TeamStats = TeamStatsWithoutKey & {
	rid: number;
};

export type TradePickValues = {
	[key: string]: number[] | undefined;
	default: number[];
};
export type TradeSummaryPick = {
	dpid: number;
	season: DraftPickSeason;
	round: number;
	pick: number;
	desc: string;
};
export type TradeSummaryPlayer = PlayerFiltered<{
	attrs: ["pid", "name", "contract", "draft"];
	season: number;
	showRookies: true;
	showNoStats: true;
}>;
type TradeSummaryTeam = {
	name: string;
	ovrAfter: number;
	ovrBefore: number;
	payrollAfterTrade: number;
	payrollBeforeTrade: number;
	// What it gives up, and the salaries of its players among it.
	picks: TradeSummaryPick[];
	total: number;
	trade: TradeSummaryPlayer[];
	// What it gets, and from whom.
	gets: {
		picks: (TradeSummaryPick & { fromTid: number })[];
		total: number;
		trade: (TradeSummaryPlayer & { fromTid: number })[];
	};
};

export type TradeSummary = {
	teams: [TradeSummaryTeam, TradeSummaryTeam, ...TradeSummaryTeam[]];
	warning?: string;
	warningAmount?: number;
};

export type TradeTeam = {
	dpids: number[];
	dpidsExcluded: number[];
	pids: number[];
	pidsExcluded: number[];
	tid: number;
	// In a trade of three teams or more, the team (tid) each of its pieces goes
	// to, by pid and dpid. One that isn't here goes to the first of the others,
	// as everything does with two (common/tradeSides.ts destinationOf).
	to?: TradeDestinations;
	warning?: string | null;
	warningAmount?: number;
};

export type TradeDestinations = {
	pids: Record<number, number>;
	dpids: Record<number, number>;
};

// `hash`: the trade (hashSavedTrade), the team of whoever offers it first.
// `agreed`: the GMs of other teams in it who have said yes since, where it
// takes more than one.
// `accepted`: just now, there for whoever made it to be told.
export type TradeOffer = {
	hash: string;
	at: number;
	agreed?: number[];
	accepted?: true;
};

// The teams in a trade: the user's first (or the one that started it).
export type TradeTeams = [TradeTeam, TradeTeam, ...TradeTeam[]];

export type Trade = {
	rid: 0;
	teams: TradeTeams;
	// Teams that were in it and aren't any more: what was ruled out of each, and
	// if the team itself was (trade/changeTeams.ts).
	left?: (Pick<TradeTeam, "tid" | "pidsExcluded" | "dpidsExcluded"> & {
		out?: true;
	})[];
};

export type UpdateEvent =
	| "account"
	| "allStarDunk"
	| "allStarThree"
	| "firstRun"
	| "g.goatFormula"
	| "g.goatSeasonFormula"
	| "g.tradeProposalsSeed"
	| "gameAttributes"
	| "gameSim"
	| "leagues"
	| "newPhase"
	| "notes"
	| "options"
	| "playerMovement"
	| "playoffs"
	| "savedTrades"
	| "scheduledEvents"
	| "retiredJerseys"
	| "tradingCards"
	| "team"
	| "teamFinances"
	| "draftLottery"
	| "undoTrade"

	// A follower asking the liveGame view to serve the cached multiplayer
	// broadcast payload (recovery when the navigation carrying it was dropped).
	| "mpLiveBroadcast"
	| "mpLiveChat"

	// A game started or finished being played live somewhere in a shared
	// league, so pages that show it as in progress (see liveGameGate.ts) redo it.
	| "liveGames"

	// Background-simulated game spreads landed, so the sportsbook can re-render

	// This should be used for things that do stuff like "select all players on watch list", not updating the watch property for individual players. crossTabEmit handles that automatically.
	| "watchList";

export type UpdateEvents = UpdateEvent[];

const idSchema = z.object({ id: z.string() });

const faceConfigStrictSchema = z.object({
	fatness: z.number(),
	teamColors: z.tuple([z.string(), z.string(), z.string()]),
	hairBg: idSchema,
	body: z.object({ id: z.string(), color: z.string(), size: z.number() }),
	jersey: idSchema,
	ear: z.object({ id: z.string(), size: z.number() }),
	head: z.object({ id: z.string(), shave: z.string() }),
	eyeLine: idSchema,
	smileLine: z.object({ id: z.string(), size: z.number() }),
	miscLine: idSchema,
	facialHair: idSchema,
	eye: z.object({ id: z.string(), angle: z.number() }),
	eyebrow: z.object({ id: z.string(), angle: z.number() }),
	hair: z.object({ id: z.string(), color: z.string(), flip: z.boolean() }),
	mouth: z.object({ id: z.string(), flip: z.boolean() }),
	nose: z.object({ id: z.string(), flip: z.boolean(), size: z.number() }),
	glasses: idSchema,
	accessories: idSchema,
});

// Compile error if FaceConfig and the schema ever differ, in either direction
true satisfies IsExact<FaceConfig, z.infer<typeof faceConfigStrictSchema>>;

// Unknown properties are kept rather than rejected or stripped
const faceConfigSchema = faceConfigStrictSchema.loose();

// Each value is either an imgURL or a facesjs face. Not z.union, because that only reports "Invalid input" for a bad face, rather than which property of the face is wrong.
const realPlayerPhotoSchema = z
	.unknown()
	.transform((value, ctx): string | FaceConfig => {
		const result = (
			typeof value === "string" ? z.string() : faceConfigSchema
		).safeParse(value);
		if (!result.success) {
			for (const issue of result.error.issues) {
				ctx.addIssue({ ...issue });
			}
			return z.NEVER;
		}
		return result.data;
	});

export const realPlayerPhotosSchema = z.record(
	z.string(),
	realPlayerPhotoSchema,
);
export type RealPlayerPhotos = z.infer<typeof realPlayerPhotosSchema>;

export const individualRealTeamInfoSchema = z.object({
	abbrev: z.string().exactOptional(),
	region: z.string().exactOptional(),
	name: z.string().exactOptional(),
	pop: z.number().exactOptional(),
	colors: z.tuple([z.string(), z.string(), z.string()]).exactOptional(),
	imgURL: z.string().exactOptional(),
	imgURLSmall: z.string().exactOptional(),
	jersey: z.string().exactOptional(),
	// Its look in the 3D game (see common/realTeamLooks.ts).
	jerseySkins: realJerseySkinsSchema.exactOptional(),
	court: realCourtSchema.exactOptional(),
	scoreBug: realScoreBugSchema.exactOptional(),
	banners: realBannersSchema.exactOptional(),
	// Its home building as broadcasts name it, and its town (see
	// Team.venue).
	venue: z
		.object({
			name: z.string(),
			sign: z.string().exactOptional(),
			board: z
				.object({
					bin: z.string().startsWith("https://"),
					light: z.string().startsWith("https://"),
				})
				.exactOptional(),
			city: z.string().exactOptional(),
			state: z.string().exactOptional(),
			// (One this version can't put up is left out: the rest still count.)
			ads: z
				.array(z.unknown())
				.transform(
					(ads) =>
						ads.filter(
							(ad) => arenaAdsProblem([ad]) === undefined,
						) as NonNullable<CourtStyle["arenaAds"]>,
				)
				.exactOptional(),
		})
		.exactOptional(),
});
export type IndividualRealTeamInfo = z.infer<
	typeof individualRealTeamInfoSchema
>;

export const realTeamInfoSchema = z.record(
	z.string(),
	individualRealTeamInfoSchema.extend({
		seasons: z.record(z.number(), individualRealTeamInfoSchema).exactOptional(),
	}),
);
export type RealTeamInfo = z.infer<typeof realTeamInfoSchema>;

// SCHOOL INFO (Global Settings), Team Info for the college level: real
// names, colors and logos for the built-in schools and conferences, each
// keyed by its built-in abbreviation. Put on a league by League Settings'
// Apply Team Info (collegeLevel/schoolInfo.ts), never built in
// (licensing).
const collegeTourneyRoundsSchema = z.object({
	national: z.array(z.string()).exactOptional(),
	second: z.array(z.string()).exactOptional(),
	conf: z.array(z.string()).exactOptional(),
	event: z.array(z.string()).exactOptional(),
});

// A neutral floor in a School Info file (see GameSite): where a
// tournament's round, a conference's tournament or an event is played.
const collegeSiteSchema = z.object({
	city: z.string(),
	state: z.string().exactOptional(),
	arena: z.string().exactOptional(),
	seats: z.number().int().positive(),
	latitude: z.number().min(-90).max(90).exactOptional(),
	longitude: z.number().min(-180).max(180).exactOptional(),
	kind: z.enum(["arena", "dome", "gym", "ballroom"]).exactOptional(),
	building: z.string().exactOptional(),
	court: z
		.object({
			floorImageURL: z.string(),
			secondDayFloorImageURL: z.string().exactOptional(),
			floorLines: z.literal("picture").exactOptional(),
			teamSlots: z
				.array(
					z.object({
						bench: z.enum(["left", "right"]),
						x: z.number(),
						y: z.number(),
						w: z.number().positive(),
						h: z.number().positive(),
						rot: z.number().exactOptional(),
						ink: z.string().exactOptional(),
						light: z.string().exactOptional(),
					}),
				)
				.exactOptional(),
		})
		.exactOptional(),
});
// Each round's sites (common/collegeSites.ts NationalSites).
const collegeNationalSitesSchema = z.object({
	opening: z.array(collegeSiteSchema).exactOptional(),
	first: z.array(collegeSiteSchema).exactOptional(),
	regional: z.array(collegeSiteSchema).exactOptional(),
	final: collegeSiteSchema.exactOptional(),
	second: collegeSiteSchema.exactOptional(),
});

export const realSchoolInfoSchema = z.object({
	schools: z
		.record(
			z.string(),
			z.object({
				region: z.string().exactOptional(),
				name: z.string().exactOptional(),
				abbrev: z.string().exactOptional(),
				colors: z.tuple([z.string(), z.string(), z.string()]).exactOptional(),
				imgURL: z.string().exactOptional(),
				imgURLSmall: z.string().exactOptional(),
				// Two-letter state (recruiting and realignment go by region).
				state: z.string().exactOptional(),
				// Its home town, for travel.
				location: z
					.object({
						city: z.string(),
						latitude: z.number().min(-90).max(90),
						longitude: z.number().min(-180).max(180),
					})
					.exactOptional(),
				// Arena seats.
				stadiumCapacity: z.number().int().positive().exactOptional(),
				// Its conference: a key of conferences below, or a built-in
				// conference's abbreviation.
				conf: z.string().exactOptional(),
				// Its uniforms and floor, as Real Team Info's (put on by
				// schoolInfo.ts putSchoolLooks).
				jerseySkins: realJerseySkinsSchema.exactOptional(),
				court: realCourtSchema.exactOptional(),
				// Its home building as broadcasts name it (School's venue).
				venue: z
					.object({
						name: z.string(),
						sign: z.string().exactOptional(),
						city: z.string().exactOptional(),
						state: z.string().exactOptional(),
					})
					.exactOptional(),
				// Its own building (see SchoolArena).
				arena: z
					.object({
						building: z.string(),
						bin: z.string().startsWith("https://").exactOptional(),
						light: z.string().startsWith("https://").exactOptional(),
						seat: z.string().exactOptional(),
						seatDark: z.string().exactOptional(),
						seatThird: z.string().exactOptional(),
						bench: z.string().exactOptional(),
						trim: z.string().exactOptional(),
						paint: z.record(z.string(), z.string()).exactOptional(),
						pads: z.tuple([z.string(), z.string()]).exactOptional(),
						band: z.string().exactOptional(),
					})
					.exactOptional(),
			}),
		)
		.exactOptional(),
	// Keyed by built-in abbreviation, or by any other key for a conference
	// the file adds (it needs a name and a tier then).
	conferences: z
		.record(
			z.string(),
			z.object({
				name: z.string().exactOptional(),
				abbrev: z.string().exactOptional(),
				tier: z
					.union([z.literal(1), z.literal(2), z.literal(3), z.literal(4)])
					.exactOptional(),
				imgURL: z.string().exactOptional(),
				// Its tournament's name, and where it's played.
				tourney: z.string().exactOptional(),
				tourneySite: collegeSiteSchema.exactOptional(),
				// Season by season ("2026"), where it moves or has its real
				// floor that year: before tourneySite.
				tourneySites: z.record(z.string(), collegeSiteSchema).exactOptional(),
			}),
		)
		.exactOptional(),
	// League Settings' tournament names, and the rest of what the college
	// level calls its tournaments and events (common/collegeTourneyNames.ts).
	tourneyNames: z
		.object({
			national: z.string().exactOptional(),
			second: z.string().exactOptional(),
			regions: z.array(z.string()).length(4).exactOptional(),
			rounds: collegeTourneyRoundsSchema.exactOptional(),
			bug: z
				.object({
					national: z.string().exactOptional(),
					second: z.string().exactOptional(),
					conf: z.string().exactOptional(),
					event: z.string().exactOptional(),
					challenge: z.string().exactOptional(),
				})
				.exactOptional(),
			bugRounds: collegeTourneyRoundsSchema.exactOptional(),
			events: z
				.array(
					z.object({
						name: z.string(),
						size: z.union([z.literal(4), z.literal(8)]),
						when: z.enum(["early", "feast", "xmas"]).exactOptional(),
						site: collegeSiteSchema.exactOptional(),
					}),
				)
				.exactOptional(),
			challenges: z
				.array(
					z.object({
						confs: z.tuple([z.string(), z.string()]),
						name: z.string(),
					}),
				)
				.exactOptional(),
			showcases: z
				.array(
					z.object({
						name: z.string(),
						schools: z.tuple([z.string(), z.string(), z.string(), z.string()]),
						when: z.enum(["nov", "dec"]),
						// Where, season by season in turn.
						sites: z.array(collegeSiteSchema).exactOptional(),
						// A season's own pairings ("2027": two pairs).
						seasons: z
							.record(z.string(), z.array(z.tuple([z.string(), z.string()])))
							.exactOptional(),
					}),
				)
				.exactOptional(),
			// The national tournament's sites (and the second one's last
			// rounds'): by season ("2027"), and for the seasons not listed, in
			// turn from the pool.
			sites: z
				.object({
					seasons: z
						.record(z.string(), collegeNationalSitesSchema)
						.exactOptional(),
					pool: collegeNationalSitesSchema
						.extend({ finals: z.array(collegeSiteSchema).exactOptional() })
						.exactOptional(),
				})
				.exactOptional(),
		})
		.exactOptional(),
	// The real names and logos of the college pages, poll and national
	// awards (common/collegeBrands.ts, unknown keys left off when put on).
	brands: z
		.record(
			z.string(),
			z.object({
				name: z.string().exactOptional(),
				imgURL: z.string().exactOptional(),
			}),
		)
		.exactOptional(),
	// TV networks for college games, each with its score bug (see
	// common/collegeNetworks.ts, checked when put on).
	networks: z.array(z.unknown()).exactOptional(),
	// Rivalries (collegeLevel/rivalries.ts), schools by built-in
	// abbreviation; listed, they replace the built-in ones.
	rivalries: z
		.array(
			z.object({
				schools: z.tuple([z.string(), z.string()]),
				name: z.string().exactOptional(),
				when: z.enum(["nov", "dec", "holiday"]).exactOptional(),
				neutral: z.boolean().exactOptional(),
			}),
		)
		.exactOptional(),
});
export type RealSchoolInfo = z.infer<typeof realSchoolInfoSchema>;

export type RealDraftRatings = (typeof REAL_DRAFT_RATINGS)[number];

// Either one mode, or a weighted mixture of several
export type RealDraftRatingsSetting =
	| RealDraftRatings
	| Record<RealDraftRatings, number>;

export type GetLeagueOptionsReal = {
	type: "real";
	season: number;
	phase: Phase;
	randomDebuts: boolean;
	randomDebutsKeepCurrent: boolean;
	realDraftRatings: RealDraftRatingsSetting;
	realStats: "none" | "lastSeason" | "allActive" | "allActiveHOF" | "all";
	includePlayers: boolean;

	// For callers that need historical team records/players attached to teams
	includeSeasonInfo?: boolean;
	preservePlayerOvrContext?: boolean;
	pidOffset?: number;
};

export type GetLeagueOptions =
	| GetLeagueOptionsReal
	| {
			type: "legends";
			decade:
				| "1950s"
				| "1960s"
				| "1970s"
				| "1980s"
				| "1990s"
				| "2000s"
				| "2010s"
				| "2020s"
				| "all";
	  };

// Would probably be better to have this all at the root, and store one object per (season, t0, t1) but it's awkward to separate t0 and t1 and IndexedDB does not let you make a compound index that includes a multiEntry index, so maybe this is better?
export type HeadToHead = {
	season: number;

	// The keys are team IDs. First should be the lowest of the pair
	regularSeason: Record<
		number,
		Record<
			number,
			{
				won: number;
				lost: number;
				tied: number;
				otl: number;
				pts: number;
				oppPts: number;

				// Needed because we're only storing one record per (tid, tid) pair, and we swap the results when returning the other
				otw: number;
			}
		>
	>;

	playoffs: Record<
		number,
		Record<
			number,
			// This assumes you can only play one playoff series against a given team in a season
			{
				round: number;
				result: "won" | "lost" | undefined;
				won: number;
				lost: number;
				pts: number;
				oppPts: number;
			}
		>
	>;
};

export type SeasonLeaders = {
	season: number;
	age: number;
	regularSeason: Record<string, unknown>;
	playoffs: Record<string, unknown>;
	combined?: Record<string, unknown>;
	ratings: Record<string, unknown>;

	// Optional because we can't compute this for real players leagues without scanning the whole history (slow, tedious) and probably nobody cares
	ratingsFuzz?: Record<string, unknown>;
};

export type SavedTrade = {
	hash: string;
	tid: number;
};

export type SavedTradingBlock = {
	rid: 0;
	dpids: number[];
	pids: number[];
	tid: number;
	offers: {
		dpids: number[];
		pids: number[];
		tid: number;

		// What it was an offer for, when it was asked for: the block may have changed since. (Not in older ones, where it's what's on the block.)
		dpidsUser?: number[];
		pidsUser?: number[];
	}[];

	// Those with a third team in them, as trades are saved (common/hashSavedTrade.ts)
	multiTeamOffers?: string[];
	lookingFor?: LookingForState;
};

export type TeamNum = 0 | 1;

// A college season's nights on the pro days (collegeLevel/proDays.ts):
// days[d - 1] is the pro day college night d is played with. Dated: the
// pros were on the real calendar, so the nights show their own dates.
export type CollegeDayMap = {
	dated: boolean;
	days: number[];
};

export type RosterCompositionPlayer = {
	pid: number;
	name: string;
	age: number;

	// The player's main position, which can be different from the position being ranked
	pos: string;

	// Only shown, not used in the ranks, which are for a healthy roster
	injury: PlayerInjury;

	// At the position being ranked, except in basketball where it's the player's normal ovr and pot
	ovr: number;
	pot: number;

	// The rating being ranked, in basketball. Otherwise it's the same as ovr.
	value: number;

	contract: Pick<FormattedContract, "amount" | "rookie" | "remainingSeasons">;
	draft: {
		year: number;
	};
};

// Starters and bench, or in hockey each line (pair for defensemen) and then the bench
export type DepthGroupType = "starters" | "line" | "pair" | "bench";

export type RosterCompositionGroup = {
	type: DepthGroupType;
	// Counting from 1 within its type, like Line 2
	number: number;
	rank: number;
	// From -1 to 1, for how far that part of team ovr is below or above the league average, scaled so it's comparable across keys and so larger values mean a larger effect on team ovr
	strength: number;
	players: RosterCompositionPlayer[];
};

export type RosterComposition = {
	// For each of TEAM_OVR_RANK_KEYS, the team's players who count towards that part of team ovr, split into groups ending with the bench, and how the team compares to all teams in each group
	byKey: Record<string, RosterCompositionGroup[]>;
};
