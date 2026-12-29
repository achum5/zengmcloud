import { FlowLog, type FinishKind } from "../../../common/gameFlow.ts";
import g from "../../util/g.ts";
import { simHelpers as helpers } from "../../util/simHelpers.ts";
import { STARTING_NUM_TIMEOUTS } from "../../../common/constants.ts";
import jumpBallWinnerStartsThisPeriodWithPossession from "./jumpBallWinnerStartsThisPeriodWithPossession.ts";
import { synergyForLineup, type SynergySkills } from "./synergy.ts";
import { ShiftLog } from "./shiftLog.ts";
import { TimelineLog } from "./timelineLog.ts";
import {
	lineupAt,
	sanitizeRotation,
	type RotationStint,
	type TeamRotation,
} from "../../../common/rotation.ts";
import type {
	GameAttributesLeague,
	PlayerInjury,
	TeamNum,
} from "../../../common/types.ts";
import GameSimBase from "../GameSim/GameSimBase.ts";
import { GarbageTime } from "../GameSim/GarbageTime.ts";
import { maxBy } from "../../../common/utils.ts";
import {
	type BlockType,
	type FgaType,
	type FgMakeType,
	type FgMissType,
} from "./PlayByPlayLogger.ts";
import getWinner from "../../../common/getWinner.ts";
import { formatClock } from "../../../common/formatClock.ts";
import PlayByPlayLogger from "./PlayByPlayLogger.ts";
import { choice, truncGauss, uniform } from "../../../common/random.ts";
import {
	foundInTime,
	kickOutThree,
	OWN_MISS,
	secondChance,
	shotsOffTheGlass,
	threwItHimself,
	type MissedFrom,
	type SecondChance,
} from "./secondChance.ts";
import { assistedOdds, blockedOdds, pastTheBlock } from "./shotOdds.ts";
import { getSituation, lateShot, type Situation } from "./situation.ts";
import type { BallGot, GameSoFar } from "../../../common/liveFacts.ts";

const SHOT_CLOCK = 24;
// const NUM_TIMEOUTS_MAX_FINAL_PERIOD = 4;
// const NUM_TIMEOUTS_MAX_FINAL_PERIOD_LAST_3_MIN = 2;
const NUM_TIMEOUTS_OVERTIME = 2;

const TIMEOUTS_STOP_CLOCK = 2; // [minutes]

// FROM THE BALL WON TO THE SHOT, by how it was won. Live - a defensive rebound,
// a steal kept in play - it is run back at the defense some of the time, and
// the shot goes up within seconds (`mean`, `sd` [seconds], from when it was
// won). How often goes by the shot he is going to get (`share`): a break ends
// at the rim or with an open three, seldom posted up or pulling up. Otherwise
// it is brought up and played in the half court: SET_MEAN is how long that
// lasts once it is over half court - long enough that a game has as many
// possessions as it would if nobody ever ran.
//
// Fit to the NBA's: a shot inside six seconds on 33% of possessions off a
// defensive rebound and 63% off a steal, 46% of those at the rim, 40% threes
// (2024-25 play-by-play); a median 9.3, 5.4 and 14.7 s to the shot off a
// defensive rebound, a steal and a basket (2015-16 tracking).
const BREAKS = {
	drb: {
		share: { atRim: 0.72, lowPost: 0.24, midRange: 0.12, threePointer: 0.42 },
		mean: 5,
		sd: 2,
	},
	stl: {
		share: { atRim: 0.95, lowPost: 0.5, midRange: 0.25, threePointer: 0.78 },
		mean: 3.8,
		sd: 2,
	},
};
const BREAK_SOONEST = 1.2; // [seconds]
const SET_MEAN = 8.7; // [seconds]
// (Teams that hold for the last shot and work the clock late have a possession
// fewer now and then, so the rest are a touch quicker: as many points a game.)
const SMART_SET_MEAN = 8.4; // [seconds]
const BRING_UP_MEAN = 4; // [seconds]
const FRONTCOURT_MEAN = 6.25; // [seconds] - possessions that start there
const AFTER_TIMEOUT_MEAN = 9.6; // [seconds] - the same, after a timeout
// (No set is over in under 2 seconds, so they last this much longer than their
// mean, near enough.)
const SET_OVER = 0.6; // [seconds]

// Straight back up with an own board (secondChance.ts): a tip, or gathered.
const BACK_UP = {
	tip: { make: 0.52, missAndFoul: 0.062, andOne: 0.035, blocked: 0.27 },
	gather: { make: 0.57, missAndFoul: 0.42, andOne: 0.11, blocked: 1.5 },
};

// When the ball is lost, and when the defense fouls (no shot in it), as parts of
// the time the shot would have taken. The NBA's, 2022-24: 8.2 s in off a
// defensive rebound and 15.2 off a basket (shots 9.5 and 16.5), fouls 6.1 and
// 12.6; after an own board 1.7 s in (shots 4.8).
const LOST_AT = [0.7, 1.1] as const;
const FOULED_AT = { set: [0.3, 1.05], again: [0, 0.8] } as const;

// How far the best passer on the floor stands above the rest of them in
// assists. (Shots he makes for himself are nobody else's assist, so less than
// the 10 it was when every shot was as likely to be passed.)
const PASSER_POWER = 8.7;

const TIP_IN_ONLY_LIMIT = 0.2; // [seconds] - only tip-ins from an inbound with less than this much time

// Too many players shooting 3s at the high end - scale 0.55-1.0 to 0.55-0.85
const scaleHighThree = (rating: number) =>
	rating > 0.55 ? 0.55 + (rating - 0.55) * (0.3 / 0.45) : rating;

type ShotType =
	| "atRim"
	| "ft"
	| "lowPost"
	| "midRange"
	| "threePointer"
	| "tipIn"
	| "putBack";
const missedFrom = (type: ShotType): MissedFrom =>
	type === "threePointer"
		? "three"
		: type === "midRange"
			? "mid"
			: type === "lowPost"
				? "post"
				: "rim";
type Stat =
	| "ast"
	| "ba"
	| "blk"
	| "drb"
	| "fg"
	| "fgAtRim"
	| "fgLowPost"
	| "fgMidRange"
	| "fga"
	| "fgaAtRim"
	| "fgaLowPost"
	| "fgaMidRange"
	| "ft"
	| "fta"
	| "gp"
	| "gs"
	| "min"
	| "orb"
	| "pf"
	| "pts"
	| "stl"
	| "tov"
	| "tp"
	| "tpa"
	| "sAtt"
	| "sPts";
type CompositeRating =
	| "blocking"
	| "fouling"
	| "passing"
	| "rebounding"
	| "stealing"
	| "turnovers"
	| "usage"
	| "jumpBall";

// College games: their players' ratings sit well below pros' (most never go
// pro), so a few pro formulas need help to give D1's numbers
// (collegeLevel/simGame.ts COLLEGE_TUNING).
export type CollegeSimTuning = {
	// A free throw goes in at least base + slope x his FT composite (the pro
	// line, 0.45 + 0.6 x, takes over for good shooters).
	ftFloor: [number, number];
	// Times the shooting fouls a shooter draws (missed and fouled, and-ones),
	// on top of foulRateFactor, which also sets the other fouls.
	shootingFoulFactor: number;
	// Added to a composite only when picking which man gets the stat (who
	// grabs the rebound, who made the pass), so a team's college players
	// spread the stat between them as pros who stand where they do among
	// their peers would.
	pickShift: Partial<Record<CompositeRating, number>>;
	// Times how fast men on the floor tire (college starters play more of a
	// 40-minute game than the pro rate gives them).
	fatigueScale: number;
	// Added to how well a man finishes at the rim when settling whether he goes
	// back up with an own board.
	atRimShift: number;
	// Added to a player's three-point composite when deciding whether he
	// shoots a three (not whether it goes in), so a college shooter takes
	// threes as often as a pro who stands where he does among his peers.
	threeTendencyShift: number;
};

// Whose players they are: a college game's both sides, or, in an exhibition of
// a pro team against a school, the school's alone.
export type CollegeSides = [
	CollegeSimTuning | undefined,
	CollegeSimTuning | undefined,
];

type PlayerGameSim = {
	id: number;
	name: string;
	age: number;
	pos: string;
	valueNoPot: number;
	stat: any;
	compositeRating: any;
	skills: string[];
	injured: boolean;
	newInjury: boolean;
	injury: PlayerInjury & {
		playingThrough: boolean;
	};
	ptModifier: number;
	energy: number;
	courtTime: number;
	benchTime: number;
	injuryRate: number;
};
type TeamGameSim = {
	id: number;
	pace: number; // mean number of possessions the team likes to have in a game
	stat: any;
	compositeRating: any;
	player: PlayerGameSim[];
	synergy: {
		def: number;
		off: number;
		reb: number;
	};
	// Whether its coach rests his players in garbage time (loadTeams)
	restInGarbageTime: boolean;
	// The rotation plan, when the league runs them and this team has taken
	// control of its own. See common/rotation.ts.
	rotation?: TeamRotation;
};

// A plan's edge in the substitution scoring. Every player's score is his value
// times a handful of factors near one, so this puts anybody the plan names
// above anybody it does not, while leaving the named men to sort among
// themselves the way they would have anyway.
const ROTATION_PLAN_BONUS = 1000;

// A shot settled as the ball is won: a fast break (no `dt`: the ball won live
// but not run back), or an own board played on. Whoever set it up, if known.
type Quick = {
	shooter: PlayerGameSim;
	type: "threePointer" | "midRange" | "atRim" | "lowPost";
	dt: number | undefined;
	passer?: PlayerGameSim;
};

type PossessionOutcome =
	| "tov"
	| "stl"
	| "endOfPeriod"
	| "nonShootingFoul"
	| "drb"
	| "orb"
	| "fg"
	| "ft"
	| "timeout"
	| "outOfBoundsDefense"
	| "outOfBoundsOffense";

type ClockFactor = ReturnType<GameSim["getClockFactor"]>;

const teamNums: [TeamNum, TeamNum] = [0, 1];

// A GAME PICKED UP PARTWAY (pickUp): with more than this left in the period,
// from where the possession under way began.
const PICK_UP_REWIND_UNTIL = 35; // [seconds]
const PICKED_UP_STATS = [
	"pts",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"stl",
	"blk",
	"tov",
	"pf",
] as const;
const OUTCOME_OF: Record<BallGot, PossessionOutcome> = {
	score: "fg",
	drb: "drb",
	orb: "orb",
	stl: "stl",
	tov: "tov",
};

// Return the indexes of the elements in ovrs, sorted from smallest to largest.
// So [50, 70, 10, 20, 60] => [2, 3, 0, 4, 1]
// Ties are handled with the later entry in ovrs coming first, like:
// [0, 0, 0, 0, 0] => [4, 3, 2, 1, 0]
const getSortedIndexes = (ovrs: number[]) => {
	const indexes = ovrs.map((ovr, i) => i);
	indexes.sort((a, b) => {
		const ovrA = ovrs[a]!;
		const ovrB = ovrs[b]!;

		// Comparison rather than subtraction, because ovrs can contain -Infinity
		if (ovrA !== ovrB) {
			return ovrA < ovrB ? -1 : 1;
		}

		return b - a;
	});

	return indexes;
};

// In garbage time, starters fully rest. So do the reserves in the rest of a normal rotation, partly, and more for the top reserves, so the end of the bench plays most of the minutes. This is the rest for the top reserve, decreasing linearly to 0 after the last key reserve.
const KEY_RESERVE_MAX_REST = 0.75;

const getGarbageTimeRest = (
	isStarter: boolean,
	reserveIndex: number,
	numKeyReserves: number,
) => {
	if (isStarter) {
		return 1;
	}

	return (
		(KEY_RESERVE_MAX_REST * Math.max(0, numKeyReserves - reserveIndex)) /
		numKeyReserves
	);
};

// Use if denominator of prob might be 0
const boundProb = (prob: number) => helpers.bound(prob, 0.001, 0.999);

class GameSim extends GameSimBase {
	team: [TeamGameSim, TeamGameSim];

	playersOnCourt: [PlayerGameSim[], PlayerGameSim[]];

	// Lineup-level scoring: every ten-man matchup, its possessions and points.
	// See shiftLog.ts.
	shiftLog: ShiftLog;

	// When each of it happened: stints, scores, period ends. See timelineLog.ts.
	timelineLog: TimelineLog;

	// Seconds of game played so far, on the clock minutes are counted on.
	elapsed = 0;

	// Where the possession being played started on that clock, and how long its
	// inbound took - so a score inside it lands at the right moment. Undefined
	// between possessions.
	possessionStart: number | undefined;
	possessionInbound = 0;

	// Each team's rotation plan, already reduced to what can be followed, or
	// undefined for a team the coach runs himself. See plannedLineup.
	rotationStints: [RotationStint[] | undefined, RotationStint[] | undefined];

	// The team that had the ball on the last possession, so that an offensive
	// rebound continuing a possession is not counted as a second one.
	lastOffensiveTeam: TeamNum | undefined;

	t: number;

	numPeriods: number;

	quarterLength: number;

	foulsNeededToFoulOut: number;

	foulsThisQuarter: [number, number];

	foulsLastTwoMinutes: [number, number];

	paceFactor: number;

	garbageTime: GarbageTime;

	synergyFactor: number;

	lastScoringPlay: {
		team: TeamNum;
		player: PlayerGameSim;
		type: ShotType;
		time: number;
	}[];

	clutchPlays: {
		text: string;
		showNotification: boolean;
		pids: [number];
		tids: [number];
	}[];

	// Every score as it happens, summarized for the recap once the game is
	// over. See common/gameFlow.ts.
	flow: FlowLog;

	// What the points being recorded right now came from. Set by doFg and
	// doFt before they record points, because recordStat is the one funnel
	// every point goes through and it does not otherwise know the shot.
	flowKind: FinishKind | undefined;

	// And who set it up, for a made field goal.
	flowAst: number | undefined;

	o: TeamNum;

	d: TeamNum;

	playByPlay: PlayByPlayLogger;

	elam: boolean;

	elamActive: boolean;

	elamDone: boolean;

	elamTarget: number;

	// Each side's.
	fatigueFactor: [number, number];

	numPlayersOnCourt: number;

	gender: GameAttributesLeague["gender"];

	timeouts: [number, number] = [STARTING_NUM_TIMEOUTS!, STARTING_NUM_TIMEOUTS!];

	isClockRunning = true;

	// Individual possession state
	prevPossessionOutcome: PossessionOutcome | undefined;
	possessionLength = 0;
	lastOrbPlayer: PlayerGameSim | undefined;
	lastOrbFrom: MissedFrom | undefined;

	ratingArrayCache: number[];

	// What each man on the floor gets off his own team's misses, as parts of
	// the team's shots (shotsOffTheGlass), for the lineup out there.
	offTheGlass: [number[], number[]] = [[], []];

	// Seconds on a full shot clock: 24, or 30 in college games.
	shotClock: number;
	// Each side's, if it is a school (collegeLevel/simGame.ts COLLEGE_TUNING).
	college: CollegeSides;

	// What the score, the clock and the ball are worth, in a league whose teams
	// play the end of a period by it (setting smartLateGame).
	situation: Situation | undefined;

	// Picked up partway through (pickUp), not begun here: the period it was in
	// is still to be finished before anything else.
	pickedUp = false;
	// Who has the first possession of the game, when that has been and gone.
	openedWith: TeamNum | undefined;

	// A player's fractional skills do not change during a game, and synergy is
	// recomputed on every substitution, so compute each man's eight sigmoids
	// once.
	synergySkillsCache = new WeakMap<PlayerGameSim, SynergySkills>();

	/**
	 * Initialize the two teams that are playing this game.
	 *
	 * When an instance of this class is created, information about the two teams is passed to GameSim. Then GameSim.run will actually simulate a game and return the results (i.e. stats) of the simulation. Also see core.game where the inputs to this function are generated.
	 */
	constructor({
		gid,
		day,
		teams,
		doPlayByPlay,
		homeCourtFactor,
		allStarGame,
		baseInjuryRate,
		neutralSite,
		shotClock,
		college,
		playoffs,
		soFar,
	}: {
		gid: number;
		day?: number;
		teams: [TeamGameSim, TeamGameSim];
		doPlayByPlay: boolean;
		homeCourtFactor: number;
		allStarGame: boolean;
		baseInjuryRate: number;
		neutralSite: boolean;
		shotClock?: number;
		college?: CollegeSides;
		// Playoff rules whatever the phase (see GameSimBase).
		playoffs?: boolean;
		// A game already being played: where it stands, to play the rest of
		// (see pickUp).
		soFar?: GameSoFar;
	}) {
		super({
			gid,
			day,
			allStarGame,
			baseInjuryRate,
			neutralSite,
			playoffs,
		});
		this.playByPlay = new PlayByPlayLogger(doPlayByPlay);
		this.shotClock = shotClock ?? SHOT_CLOCK;
		this.playByPlay.shotClockSource = () =>
			this.shotClock - this.possessionLength;

		this.team = teams; // If a team plays twice in a day, this needs to be a deep copy
		this.college = college ?? [undefined, undefined];
		if (g.get("smartLateGame")) {
			this.situation = getSituation({
				shotClock: this.shotClock,
				threePointers: g.get("threePointers"),
				twoFactor: g.get("twoPointAccuracyFactor"),
				threeFactor: g.get("threePointAccuracyFactor"),
				ftp: Math.min(0.95, 0.45 + 0.33 * g.get("ftAccuracyFactor")),
			});
		}

		// A plan is followed only where the league runs them, never in the
		// All-Star game, and only once a team has taken control of its own.
		// Reduced here to what the sim can follow (see common/rotation.ts) so
		// every dead ball after this is a lookup.
		this.rotationStints = [undefined, undefined];
		if (!allStarGame && g.get("rotationPlans")) {
			const numPeriods = g.get("numPeriods");
			for (const t of teamNums) {
				const rotation = sanitizeRotation(
					this.team[t].rotation,
					new Set(this.team[t].player.map((p) => p.id)),
					numPeriods,
				);
				if (rotation && !rotation.auto && rotation.stints.length > 0) {
					this.rotationStints[t] = rotation.stints;
				}
			}
		}
		// Modulate by pace - since injuries are evaluated per possession, but really probably happen per minute played
		this.initInjuryRates(
			this.team,
			this.baseInjuryRate * (100 / g.get("pace")),
		);

		// Read every possession, so cache them rather than calling g.get each time. Needs to be before updatePlayersOnCourt.
		this.quarterLength = g.get("quarterLength");
		this.foulsNeededToFoulOut = g.get("foulsNeededToFoulOut");

		this.paceFactor = g.get("pace") / 100;
		this.paceFactor +=
			0.025 * helpers.bound((this.paceFactor - 1) / 0.2, -1, 1);

		// Sanity check for very small values - things behave weirdly below this
		this.paceFactor = Math.max(this.paceFactor, 0.1);

		const smart = g.get("smartLateGame");

		// sdPerSqrtTime was measured in simulated games with default settings, and more possessions mean the margin changes more. sdNoTime is higher than measured, so coaches don't empty the bench at the end of games that were competitive until late. With these values, starters begin to rest with about a 24 point lead and 9 minutes left, 19 and 4, or 15 and 30 seconds, and they fully rest with about a 35 point lead and 12 minutes left or 24 and 3. A 15 point lead with 6 minutes left is not garbage time at all.
		this.garbageTime = new GarbageTime(
			{
				sdPerSqrtTime: (smart ? 2.8 : 2.1) * Math.sqrt(this.paceFactor),
				sdNoTime: smart ? 3.5 : 4.5,
				zStart: smart ? 2.25 : 3.15,
				zFull: smart ? 5.2 : 4.1,
			},
			teams,
		);

		// Starting lineups, which will be reset by updatePlayersOnCourt. This must be done because of injured players in the top 5.
		this.numPlayersOnCourt = g.get("numPlayersOnCourt");
		this.playersOnCourt = [
			this.team[0].player.slice(0, this.numPlayersOnCourt),
			this.team[1].player.slice(0, this.numPlayersOnCourt),
		];
		this.ratingArrayCache = new Array(this.numPlayersOnCourt);
		this.shiftLog = new ShiftLog();
		this.timelineLog = new TimelineLog();

		this.updatePlayersOnCourt({
			recordStarters: true,
		});
		this.updateSynergy();

		this.t = this.quarterLength * 60; // Game clock, in seconds
		this.numPeriods = g.get("numPeriods");
		this.gender = g.get("gender");

		this.foulsThisQuarter = [0, 0];
		this.foulsLastTwoMinutes = [0, 0];

		// Parameters
		this.synergyFactor = 0.1; // How important is synergy?

		this.lastScoringPlay = [];
		this.clutchPlays = [];
		this.flow = new FlowLog();
		this.flowKind = undefined;
		this.flowAst = undefined;
		this.elam = this.allStarGame ? g.get("elamASG") : g.get("elam");
		this.elamActive = false;
		this.elamDone = false;
		this.elamTarget = 0;

		this.fatigueFactor = [0, 0];
		for (const t of teamNums) {
			this.fatigueFactor[t] = 0.055 * (this.college[t]?.fatigueScale ?? 1);
		}

		if (this.playoffs) {
			for (const t of teamNums) {
				this.fatigueFactor[t] /= 1.85;
			}
			this.synergyFactor *= 2.5;
		}

		if (!neutralSite) {
			this.homeCourtAdvantage(homeCourtFactor);
		}

		this.o = 0;
		this.d = 1;
		this.lastOffensiveTeam = this.o;

		if (soFar) {
			this.pickUp(soFar);
		}
	}

	// PICKS UP A GAME WHERE IT STANDS, so run() plays what's left of it: the
	// clock, the box score, who's on the floor and how long everyone has been on
	// or off (which is how tired they are), the fouls, and whose ball it is. What
	// comes out is a whole game's box score, as if all of it had been played
	// here. The teams are as they tipped off. (Live betting:
	// core/sportsbook/simGameOutcomes.ts.)
	pickUp(soFar: GameSoFar) {
		const { period, byPeriod, ball } = soFar;

		// The possession under way is played again from its start: it took its
		// time to get where it is. (Not at the end of a period, where the seconds
		// that are left are what count.)
		const from = soFar.played + soFar.left - this.periodSeconds(period);
		const back =
			ball && soFar.left > PICK_UP_REWIND_UNTIL
				? Math.min(ball.since, this.shotClock, soFar.played - from)
				: 0;
		const now = soFar.played - back;

		this.pickedUp = true;
		this.openedWith = soFar.openedWith;
		this.overtimes = Math.max(0, period + 1 - this.numPeriods);
		if (this.overtimes > 0) {
			this.timeouts = [NUM_TIMEOUTS_OVERTIME, NUM_TIMEOUTS_OVERTIME];
		}
		this.t = soFar.left + back;
		this.elapsed = now;
		this.foulsThisQuarter = [...soFar.fouls];
		this.foulsLastTwoMinutes = [...soFar.lateFouls];

		for (const t of teamNums) {
			const teamStat = this.team[t].stat;
			teamStat.ptsQtrs = [...byPeriod[t]];
			const men = new Map(soFar.teams[t].map((man) => [man.pid, man]));
			const onFloor: PlayerGameSim[] = [];
			for (const p of this.team[t].player) {
				p.stat.gs = 0;
				p.stat.gp = 0;
				const man = men.get(p.id);
				if (!man) {
					continue;
				}
				const line = { ...man, drb: man.trb - man.orb };
				for (const s of PICKED_UP_STATS) {
					p.stat[s] = line[s];
					teamStat[s] += line[s];
				}
				if (man.out) {
					p.injured = true;
					p.newInjury = true;
				}
				if (man.on && onFloor.length < this.numPlayersOnCourt) {
					onFloor.push(p);
				}

				// (As updatePlayingTime has it, a stretch at a time.)
				let at = 0;
				for (const [on, off] of man.spans) {
					if (on >= now && now > 0) {
						break;
					}
					this.rest(p, (on - at) / 60);
					const min = (Math.min(off, now) - on) / 60;
					this.tire(p, min, t);
					p.stat.min += min;
					teamStat.min += min;
					at = Math.min(off, now);
				}
				if (man.spans[0]) {
					p.stat.gp = 1;
					p.stat.gs = man.spans[0][0] === 0 ? 1 : 0;
				}
				const off = (now - at) / 60;
				this.rest(p, off);
				p.benchTime = off + uniform(-2, 2);
				p.courtTime =
					(at - (man.spans.findLast(([on]) => on < now)?.[0] ?? at)) / 60 +
					uniform(-2, 2);
			}

			// (Five of them, whatever the rounding of the times makes of a
			// substitution this second.)
			for (const p of this.team[t].player) {
				if (onFloor.length >= this.numPlayersOnCourt) {
					break;
				}
				if (!p.injured && !onFloor.includes(p)) {
					onFloor.push(p);
				}
			}
			this.playersOnCourt[t] = onFloor;
		}
		this.updateSynergy();
		this.updateGarbageTime();

		if (ball) {
			// (simPossession swaps them at the top.)
			this.o = ball.side === 0 ? 1 : 0;
			this.d = ball.side;
			this.prevPossessionOutcome =
				back > 0 || ball.since <= 1 ? OUTCOME_OF[ball.got] : undefined;
		} else if (soFar.left > 0) {
			const opened = this.openedWith ?? (Math.random() < 0.5 ? 0 : 1);
			const starts =
				this.overtimes > 0
					? Math.random() < 0.5
						? 0
						: 1
					: jumpBallWinnerStartsThisPeriodWithPossession(
								period + 1,
								this.numPeriods,
						  )
						? opened
						: opened === 0
							? 1
							: 0;
			this.o = starts === 0 ? 1 : 0;
			this.d = starts;
		}
		this.lastOffensiveTeam = this.o;
	}

	periodSeconds(period: number) {
		return (
			60 *
			(period < this.numPeriods ? this.quarterLength : this.getOvertimeLength())
		);
	}

	/**
	 * Home court advantage.
	 *
	 * Scales composite ratings, giving home players bonuses and away players penalties.
	 *
	 */
	homeCourtAdvantage(homeCourtFactor: number) {
		const homeCourtModifier =
			homeCourtFactor *
			helpers.bound(1 + g.get("homeCourtAdvantage") / 100, 0.01, Infinity);

		for (const t of teamNums) {
			let factor;

			if (t === 0) {
				factor = homeCourtModifier; // Bonus for home team
			} else {
				factor = 1.0 / homeCourtModifier; // Penalty for away team
			}

			for (let p = 0; p < this.team[t].player.length; p++) {
				for (const r of Object.keys(this.team[t].player[p]!.compositeRating)) {
					if (r !== "endurance") {
						if (r === "turnovers" || r === "fouling") {
							// These are negative ratings, so the bonus or penalty should be inversed
							this.team[t].player[p]!.compositeRating[r] /= factor;
						} else {
							// Apply bonus or penalty
							this.team[t].player[p]!.compositeRating[r] *= factor;
						}
					}
				}
			}
		}

		// The opening lineup's synergy was computed before this rescaling, so
		// the memo holds every starter's skills at the wrong ratings. Drop it;
		// the next updateSynergy refills it from the ratings the game is
		// actually played at.
		this.synergySkillsCache = new WeakMap();
	}

	/**
	 * Simulates the game and returns the results.
	 *
	 * Also see core.game where the outputs of this function are used.
	 *
	 * @return {Array.<Object>} Game result object, an array of two objects similar to the inputs to GameSim, but with both the team and player "stat" objects filled in and the extraneous data (pace, valueNoPot, compositeRating) removed. In other words...
	 *     {
	 *         "gid": 0,
	 *         "overtimes": 0,
	 *         "team": [
	 *             {
	 *                 "id": 0,
	 *                 "stat": {},
	 *                 "player": [
	 *                     {
	 *                         "id": 0,
	 *                         "stat": {},
	 *                         "skills": [],
	 *                         "injured": false
	 *                     },
	 *                     ...
	 *                 ]
	 *             },
	 *         ...
	 *         ]
	 *     }
	 */
	run() {
		// Simulate the game up to the end of regulation
		if (this.overtimes === 0) {
			this.simRegulation();
		} else {
			// (Picked up in an overtime.)
			while (this.t > 0 && !this.elamDone) {
				this.simPossession();
			}
		}

		// Play overtime periods if necessary
		while (
			this.team[0].stat.pts === this.team[1].stat.pts &&
			this.overtimes < this.maxOvertimes
		) {
			this.checkGameTyingShot();
			this.simOvertime();
		}

		this.checkGameWinner();

		this.doShootout();

		this.playByPlay.logEvent({
			type: "gameOver",
		});

		this.deleteGameSimOnlyProperties(this.team as any);

		const out = {
			gid: this.id,
			day: this.day,
			overtimes: this.overtimes,
			team: this.team,
			clutchPlays: this.clutchPlays,
			flow: this.flow.summary(this.numPeriods),
			playByPlay: this.playByPlay.getPlayByPlay(this.team),
			numPlayersOnCourt: this.numPlayersOnCourt,
			neutralSite: this.neutralSite,
			shifts: this.shiftLog.getShifts(),
			onFloor: this.shiftLog.getOnFloor(),
			timeline: this.timelineLog.finish(this.elapsed),
			// scoringSummary: this.playByPlay.scoringSummary,
		};
		return out;
	}

	doShootoutShot(t: TeamNum, p: PlayerGameSim) {
		// 20% to 80%
		const probMake = p.compositeRating.shootingThreePointer * 0.6 + 0.2;

		const made = Math.random() < probMake;

		this.recordStat(t, undefined, "sAtt");
		if (made) {
			this.recordStat(t, undefined, "sPts");
		}

		this.playByPlay.logEvent({
			type: "shootoutShot",
			t,
			pid: p.id,
			made,
		});
	}

	doShootout() {
		if (
			this.shootoutRounds <= 0 ||
			this.team[0].stat.pts !== this.team[1].stat.pts
		) {
			return;
		}

		this.shootout = true;
		this.t = 1; // So fast-forward to end of period stops before the shootout
		this.team[0].stat.sPts = 0;
		this.team[0].stat.sAtt = 0;
		this.team[1].stat.sPts = 0;
		this.team[1].stat.sAtt = 0;

		this.playByPlay.logEvent({
			type: "shootoutStart",
			rounds: this.shootoutRounds,

			// So fast-forward to end of period stops before the shootout
			clock: this.t,
		});

		const shooters = teamNums.map((t) => {
			// Find best shooter - slight bias towards high usage players
			return maxBy(
				this.team[t].player,
				(p) =>
					p.compositeRating.shootingThreePointer +
					0.2 * p.compositeRating.usage -
					(p.injured ? 1000 : 0),
			)!;
		}) as [PlayerGameSim, PlayerGameSim];

		this.runShootoutShots({
			format: "teamByTeam",
			getSPts: () => [this.team[0].stat.sPts, this.team[1].stat.sPts],
			onTeamStart: (t) => {
				this.playByPlay.logEvent({
					type: "shootoutTeam",
					t,
					pid: shooters[t].id,
				});
			},
			onTie: () => {
				this.playByPlay.logEvent({
					type: "shootoutTie",
				});
			},
			shoot: (t) => {
				this.doShootoutShot(t, shooters[t]);
			},
		});

		// Log winner
		const winner = this.team[0].stat.sPts > this.team[1].stat.sPts ? 0 : 1;
		const loser = winner === 0 ? 1 : 0;
		this.clutchPlays.push({
			text: `<a href="${helpers.leagueUrl(["player", shooters[winner].id])}">${
				shooters[winner].name
			}</a> defeated <a href="${helpers.leagueUrl(["player", shooters[loser].id])}">${
				shooters[loser].name
			}</a> in a shootout`,
			showNotification: this.team[winner].id === g.get("userTid"),
			pids: [shooters[winner].id],
			tids: [this.team[winner].id],
		});
	}

	jumpBall() {
		const jumpers = teamNums.map((t) => {
			const ratios = this.ratingArray("jumpBall", t, 1, this.ratingArrayCache);
			const maxRatio = Math.max(...ratios);
			let ind = ratios.indexOf(maxRatio);
			if (ind < 0) {
				ind = 0;
			}
			return this.playersOnCourt[t][ind];
		}) as [PlayerGameSim, PlayerGameSim];
		const prob =
			0.5 *
			(jumpers[0].compositeRating.jumpBall /
				jumpers[1].compositeRating.jumpBall) **
				3;

		// Team assignments are the opposite of what you'd expect, cause in simPossession it swaps possession at top
		this.o = Math.random() < prob ? 1 : 0;
		this.d = this.o === 0 ? 1 : 0;

		// A new period starts a new possession sequence. this.o currently holds
		// the team that will NOT have the ball, because simPossession swaps at
		// the top, so recording it here makes the first swap read as a change of
		// hands rather than a continuation.
		this.lastOffensiveTeam = this.o;
		this.playByPlay.logEvent({
			type: "jumpBall",
			t: this.d,
			pid: jumpers[this.d].id,
			pid2: jumpers[this.o].id,
			clock: this.t,
		});
		return this.d;
	}

	checkElamEnding() {
		if (
			this.elam &&
			!this.elamActive &&
			((g.get("elamOvertime") &&
				this.team[0].stat.ptsQtrs.length > this.numPeriods) ||
				(!g.get("elamOvertime") &&
					this.team[0].stat.ptsQtrs.length >= this.numPeriods &&
					this.t <= g.get("elamMinutes") * 60))
		) {
			const maxPts = Math.max(
				this.team[this.d].stat.pts,
				this.team[this.o].stat.pts,
			);
			this.elamTarget = maxPts + g.get("elamPoints");
			this.elamActive = true;
			this.t = Infinity; // This disables any late clock effects
			this.playByPlay.logEvent({
				type: "elamActive",
				target: this.elamTarget,
			});
		}
	}

	logTimeouts() {
		this.playByPlay.logEvent({
			type: "timeouts",
			timeouts: [...this.timeouts],
		});
	}

	// Set the number of timeouts for each team to maxTimeouts, unless it's already lower than that in which case do nothing
	/*setMaxTimeouts(maxTimeouts: number) {
		this.timeouts = this.timeouts.map(timeouts => {
			return Math.min(timeouts, maxTimeouts);
		}) as [number, number];
		this.logTimeouts();
	}*/

	simRegulation() {
		let period = this.pickedUp ? this.team[0].stat.ptsQtrs.length : 1;
		const wonJump = this.pickedUp
			? (this.openedWith ?? (Math.random() < 0.5 ? 0 : 1))
			: this.jumpBall();
		// let doneSettingTimeoutsLastThreeMinutes = false;

		while (!this.elamDone) {
			if (period !== 1 && !this.pickedUp) {
				this.doSubstitutionsIfDeadBall({
					type: "newPeriod",
				});
			}

			const finalPeriod = period === this.numPeriods;
			/*if (finalPeriod) {
				this.setMaxTimeouts(NUM_TIMEOUTS_MAX_FINAL_PERIOD);
			}*/

			// (Already under way, and the ball somebody's, in a game picked up.)
			if (!this.pickedUp) {
				// Team assignments are the opposite of what you'd expect, cause in simPossession it swaps possession at top
				if (
					jumpBallWinnerStartsThisPeriodWithPossession(period, this.numPeriods)
				) {
					this.o = wonJump === 0 ? 1 : 0;
				} else {
					this.o = wonJump === 0 ? 0 : 1;
				}
				this.d = this.o === 0 ? 1 : 0;

				// A new period starts a new possession sequence. this.o currently holds
				// the team that will NOT have the ball, because simPossession swaps at
				// the top, so recording it here makes the first swap read as a change of
				// hands rather than a continuation.
				this.lastOffensiveTeam = this.o;
			}
			this.pickedUp = false;

			this.checkElamEnding(); // Before loop, in case it's at 0
			while (this.t > 0 && !this.elamDone) {
				/*if (
					finalPeriod &&
					!doneSettingTimeoutsLastThreeMinutes &&
					this.t <= 3 * 60
				) {
					this.setMaxTimeouts(NUM_TIMEOUTS_MAX_FINAL_PERIOD_LAST_3_MIN);
					doneSettingTimeoutsLastThreeMinutes = true;
				}*/

				this.simPossession();
				this.checkElamEnding();
			}

			if (finalPeriod) {
				break;
			}

			period += 1;

			this.timelineLog.endPeriod(this.elapsed);
			// A new period is a fresh shot clock: the lines logged before its
			// first possession (the period itself) must not carry the last one's.
			this.possessionLength = 0;
			this.prevPossessionOutcome = undefined;
			this.team[0].stat.ptsQtrs.push(0);
			this.team[1].stat.ptsQtrs.push(0);
			this.foulsThisQuarter = [0, 0];
			this.foulsLastTwoMinutes = [0, 0];
			this.lastScoringPlay = [];
			this.t = this.quarterLength * 60;
			this.playByPlay.logEvent({
				type: "period",
				period: this.team[0].stat.ptsQtrs.length,
				clock: this.t,
			});
		}
	}

	simOvertime() {
		this.t = 60 * this.getOvertimeLength();
		// (A fresh shot clock, as at the start of any period.)
		this.possessionLength = 0;
		this.prevPossessionOutcome = undefined;

		this.timeouts = [NUM_TIMEOUTS_OVERTIME, NUM_TIMEOUTS_OVERTIME];
		this.logTimeouts();

		this.lastScoringPlay = [];
		this.overtimes += 1;
		this.timelineLog.endPeriod(this.elapsed);
		this.team[0].stat.ptsQtrs.push(0);
		this.team[1].stat.ptsQtrs.push(0);
		this.foulsThisQuarter = [0, 0];
		this.foulsLastTwoMinutes = [0, 0];
		this.playByPlay.logEvent({
			type: "overtime",
			period: this.team[0].stat.ptsQtrs.length,
			clock: this.t,
		});

		// Check for elamOvertime
		this.checkElamEnding();

		this.doSubstitutionsIfDeadBall({
			type: "newPeriod",
		});

		this.jumpBall();

		while (this.t > 0 && !this.elamDone) {
			this.simPossession();
		}
	}

	// Where the team with the ball stands, when the horn is what ends it: how far
	// ahead it is, whether this is the last period, and what that is worth.
	// undefined unless teams play the end of a period by it.
	readSituation() {
		if (!this.situation || this.elamActive) {
			return;
		}

		const last = this.team[this.o].stat.ptsQtrs.length >= this.numPeriods;
		if (last && this.elam && !g.get("elamOvertime")) {
			return;
		}

		return {
			situation: this.situation,
			lead: this.team[this.o].stat.pts - this.team[this.d].stat.pts,
			last,
		};
	}

	getClockFactor() {
		if (this.elamActive) {
			return;
		}

		if (this.shouldIntentionalFoul()) {
			return "intentionalFoul";
		}

		const period = this.team[this.o].stat.ptsQtrs.length;
		const pointDifferential =
			this.team[this.o].stat.pts - this.team[this.d].stat.pts;

		// Run out the clock if winning
		if (
			period >= this.numPeriods &&
			this.t <= this.shotClock &&
			pointDifferential > 0
		) {
			return "runOutClock" as const;
		}

		// (The rest is in when the shot goes up, see getPossessionOutcome)
		if (this.readSituation()) {
			return;
		}

		if (
			this.t <= this.shotClock + 2 &&
			(period < this.numPeriods || pointDifferential >= 0)
		) {
			return "holdForLastShot" as const;
		}

		if (
			period >= this.numPeriods &&
			((this.t <= 3 * 60 && pointDifferential <= -10) ||
				(this.t <= 2 * 60 && pointDifferential <= -5) ||
				(this.t <= 1 * 60 && pointDifferential < 0))
		) {
			return "catchUp";
		}
		if (
			period >= this.numPeriods &&
			((this.t <= 3 * 60 && pointDifferential > 10) ||
				(this.t <= 2 * 60 && pointDifferential > 5) ||
				(this.t <= 1 * 60 && pointDifferential > 0))
		) {
			return "maintainLead";
		}

		if (this.t >= 32 && this.t <= 52) {
			return "twoForOne";
		}
	}

	// Call this before running clock for possession
	shouldIntentionalFoul() {
		const read = this.readSituation();
		if (read) {
			return (
				read.last &&
				this.t > 0.3 &&
				this.getNumFoulsUntilBonus() <= 10 &&
				Math.random() < read.situation.foul(this.t, read.lead)
			);
		}

		const diff = this.team[this.o].stat.pts - this.team[this.d].stat.pts;
		const offenseWinningByABit = diff > 0 && diff <= 6;
		const intentionalFoul =
			offenseWinningByABit &&
			this.team[0].stat.ptsQtrs.length >= this.numPeriods &&
			this.t < 27 &&
			this.t > 0.3 &&
			this.getNumFoulsUntilBonus() <= 10;

		return intentionalFoul;
	}

	probNonShootingFoul() {
		let probability = 0.08;
		const defensiveLead =
			this.team[this.d].stat.pts - this.team[this.o].stat.pts;

		// Protect a close lead (or a tie) without giving away free throws. Keep
		// fouls to give and intentional fouling separate from this adjustment.
		// Calibrated to 2021-24 NBA play-by-play: roughly 4-5 non-shooting
		// penalty fouls per 100 possessions in this situation. The probability
		// here is per check, so it is not directly a per-possession rate.
		if (
			!this.elamActive &&
			this.team[this.o].stat.ptsQtrs.length >= this.numPeriods &&
			this.t <= 60 &&
			defensiveLead >= 0 &&
			defensiveLead <= 2 &&
			this.getNumFoulsUntilBonus() <= 1
		) {
			probability *= 0.5;
		}

		return probability * g.get("foulRateFactor");
	}

	// When a shot is made and the clock is still running, some time runs off the clock before the next possession starts. No need to worry about going into negative clock values, since the clock stops after made baskets with under 2 minutes left
	dtInbound() {
		let dt = 0;

		if (
			(this.prevPossessionOutcome === "fg" ||
				this.prevPossessionOutcome === "ft") &&
			this.isClockRunning
		) {
			// Time to gather ball after shot was made, and then to inbound it too
			dt += uniform(1, 5);
		}

		return dt;
	}

	doSubstitutionsIfDeadBall(
		info:
			| {
					type: "afterPossession";
					injuries: boolean;
			  }
			| {
					type: "newPeriod";
			  },
	) {
		this.updateGarbageTime();

		const outcome = this.prevPossessionOutcome;
		const deadBall =
			info.type === "newPeriod" ||
			(info.type === "afterPossession" && info.injuries) ||
			outcome === "timeout" ||
			outcome === "outOfBoundsDefense" ||
			outcome === "outOfBoundsOffense" ||
			outcome === "nonShootingFoul" ||
			outcome === "ft";
		if (deadBall) {
			const substitutions = this.updatePlayersOnCourt();

			if (substitutions) {
				this.updateSynergy();
			}
		}
	}

	simPossession() {
		// Possession change
		this.o = this.o === 1 ? 0 : 1;
		this.d = this.o === 1 ? 0 : 1;
		this.updateTeamCompositeRatings();

		// An offensive rebound sends the same team back out, and this function
		// runs again for what is still one possession. Only a change of hands
		// is a new one.
		if (this.o !== this.lastOffensiveTeam) {
			this.lastOffensiveTeam = this.o;
			this.shiftLog.addPossession(this.o);
		}

		const dtInbound = this.dtInbound();
		this.t -= dtInbound;
		this.possessionLength = 0;
		this.possessionStart = this.elapsed;
		this.possessionInbound = dtInbound;
		this.isClockRunning = true; // Set after computing dtIinbound!

		const clockFactor = this.getClockFactor();
		const outcome = this.getPossessionOutcome(clockFactor);

		// Swap o and d so that o will get another possession when they are swapped again at the beginning of the loop.
		if (
			outcome === "orb" ||
			outcome === "nonShootingFoul" ||
			outcome === "timeout" ||
			outcome === "outOfBoundsDefense"
		) {
			this.o = this.o === 1 ? 0 : 1;
			this.d = this.o === 1 ? 0 : 1;
		}

		const possessionTime = dtInbound + this.possessionLength;
		this.updatePlayingTime(possessionTime);
		this.possessionStart = undefined;

		// Nobody can get hurt if no time elapsed, otherwise a player could be injured immediately after subbing in, with 0 minutes played
		const injuries = possessionTime > 0 ? this.injuries() : false;

		this.prevPossessionOutcome = outcome;

		// With 0 on the clock, either the game is over (no subs) or the subs should happen at start of next period
		if (this.t > 0 && !this.elamDone) {
			this.doSubstitutionsIfDeadBall({
				type: "afterPossession",
				injuries,
			});
		}
	}

	// Who the plan means to have on the floor right now. Undefined when no
	// plan applies to this team, and in overtime, which no plan covers.
	plannedLineup(t: TeamNum): Set<number> | undefined {
		const stints = this.rotationStints[t];
		if (!stints) {
			return undefined;
		}

		const period = this.team[t].stat.ptsQtrs.length - 1;
		if (period < 0 || period >= g.get("numPeriods")) {
			return undefined;
		}

		// Before the first possession the clock is not set yet, and the plan's
		// opening lineup is the one that applies.
		const periodSeconds = g.get("quarterLength") * 60;
		const remaining =
			typeof this.t === "number" && Number.isFinite(this.t)
				? this.t
				: periodSeconds;
		const fraction = Math.min(
			1 - 1e-9,
			Math.max(0, 1 - remaining / periodSeconds),
		);

		return lineupAt(stints, period, fraction);
	}

	updateGarbageTime() {
		let remainingMinutes;
		if (this.elamActive) {
			// There's no clock, so estimate how long it will take the leading team to reach the target score, based on how fast teams have scored so far
			const ptsToTarget =
				this.elamTarget -
				Math.max(this.team[0].stat.pts, this.team[1].stat.pts);
			const minutesPlayed = this.team[0].stat.min / this.numPlayersOnCourt;
			const ptsPerTeamPerMinute =
				(this.team[0].stat.pts + this.team[1].stat.pts) / 2 / minutesPlayed;
			remainingMinutes = ptsToTarget / ptsPerTeamPerMinute;
		} else {
			const quarter = this.team[0].stat.ptsQtrs.length;
			remainingMinutes =
				Math.max(0, this.numPeriods - quarter) * this.quarterLength +
				this.t / 60;
		}

		this.garbageTime.update(
			this.team[0].stat.pts - this.team[1].stat.pts,
			remainingMinutes,
		);
	}

	isLateGame() {
		const quarter = this.team[0].stat.ptsQtrs.length;
		let lateGame;
		if (this.elamActive) {
			const ptsToTarget =
				this.elamTarget -
				Math.max(this.team[this.d].stat.pts, this.team[this.o].stat.pts);
			lateGame = ptsToTarget <= 15;
		} else {
			lateGame = quarter >= this.numPeriods && this.t < 6 * 60;
		}

		return lateGame;
	}

	/**
	 * Convert energy into fatigue, which can be multiplied by a rating to get a fatigue-adjusted value.
	 *
	 * @param {number} energy A player's energy level, from 0 to 1 (0 = lots of energy, 1 = none).
	 * @return {number} Fatigue, from 0 to 1 (0 = lots of fatigue, 1 = none).
	 */
	fatigue(energy: number, skip?: boolean): number {
		energy += 0.016;

		if (energy > 1) {
			energy = 1;
		}
		if (skip) {
			return energy;
		}

		// Late in games, or in OT, fatigue matters less
		if (this.isLateGame()) {
			const factor = this.elamActive ? 2 : 6 - this.t / 60;
			return (energy + factor) / (1 + factor);
		}

		return energy;
	}

	getFoulTroubleLimit() {
		const foulsNeededToFoulOut = this.foulsNeededToFoulOut;

		// No foul trouble in overtime or late in 4th quarter
		const quarter = this.team[0].stat.ptsQtrs.length;
		if (
			this.overtimes > 0 ||
			this.elamActive ||
			(quarter === this.numPeriods && this.t < 8 * 60)
		) {
			return foulsNeededToFoulOut;
		}

		const gameCompletionFraction =
			(quarter - this.t / (this.quarterLength * 60)) / this.numPeriods;

		// For default settings, the limit by quarter is 2/3/5/5. (Last quarter is 5 because of that Math.min)
		let foulLimit = Math.ceil(gameCompletionFraction * foulsNeededToFoulOut);
		if (foulLimit < 2) {
			// Don't worry about 1 foul
			foulLimit = 2;
		} else if (foulLimit >= foulsNeededToFoulOut) {
			// Worry about actually fouling out, otherwise this does nothing
			foulLimit = foulsNeededToFoulOut - 1;
		}

		return foulLimit;
	}

	// 1 -> no foul trouble
	// less than 1 -> decreases
	getFoulTroubleFactor(p: PlayerGameSim, foulLimit: number) {
		if (p.stat.pf === foulLimit) {
			// More likely to sub off at limit
			return 0.75;
		} else if (p.stat.pf > foulLimit) {
			// Very likely to sub off beyond limit
			return 0.1;
		}

		return 1;
	}

	/**
	 * Perform appropriate substitutions.
	 *
	 * Can this be sped up?
	 *
	 * @return {boolean} true if a substitution occurred, false otherwise.
	 */
	updatePlayersOnCourt({
		recordStarters = false,
		shooter = undefined,
	}: {
		recordStarters?: boolean;
		shooter?: PlayerGameSim;
	} = {}) {
		let substitutions = false;
		// A close finish is the coach's, not the plan's: he plays the best five
		// he has, which is what he is for.
		let closeEndgame = false;
		const lateGame = this.isLateGame();

		const foulsNeededToFoulOut = this.foulsNeededToFoulOut;

		if (this.o !== undefined && this.d !== undefined) {
			const diff = Math.abs(
				this.team[this.d].stat.pts - this.team[this.o].stat.pts,
			);
			closeEndgame = lateGame && diff <= 10;
		}

		const foulLimit = this.getFoulTroubleLimit();

		for (const t of teamNums) {
			// How much this team rests its players in garbage time, 0 when the
			// game is competitive or its coach doesn't rest them
			const restLevel = this.garbageTime.getRestLevel(t);

			// The plan, when it is in charge right now. It steps aside in
			// garbage time and in a close finish, where the coach's own judgment
			// is the point.
			const plannedNow =
				restLevel > 0 || closeEndgame ? undefined : this.plannedLineup(t);

			const players = this.team[t].player;

			const getOvrs = (includeFouledOut: boolean) => {
				// Overall values scaled by fatigue, etc. Same order as players, which is faster than a Map keyed by pid.
				const ovrs: number[] = [];
				let numEligiblePlayers = 0;

				// Healthy reserves so far, in roster order
				let reserveIndex = 0;

				for (let i = 0; i < players.length; i++) {
					const p = players[i]!;

					// Injured or fouled out players can't play
					if (
						p.injured ||
						(!includeFouledOut &&
							foulsNeededToFoulOut > 0 &&
							p.stat.pf >= foulsNeededToFoulOut)
					) {
						ovrs.push(-Infinity);
					} else {
						let ovr =
							p.valueNoPot *
							this.fatigue(p.energy) *
							(!lateGame ? uniform(0.9, 1.1) : 1);

						// The playing-time settings are the coach's dial, and a plan
						// in charge replaces them for as long as it is in charge.
						if (!this.allStarGame && !plannedNow) {
							ovr *= p.ptModifier;
						}

						// Garbage time rests the starters, and the top reserves partly
						const isStarter = p.stat.gs > 0;
						ovr *=
							1 -
							restLevel *
								getGarbageTimeRest(
									isStarter,
									reserveIndex,
									this.numPlayersOnCourt - 1,
								);
						if (!isStarter) {
							reserveIndex += 1;
						}

						const foulTroubleFactor = this.getFoulTroubleFactor(p, foulLimit);
						ovr *= foulTroubleFactor;

						// The plan's edge. A man in foul trouble is the coach's
						// call, not the plan's, so he gets none of it.
						if (plannedNow?.has(p.id) && foulTroubleFactor === 1) {
							ovr += ROTATION_PLAN_BONUS;
						}

						ovrs.push(ovr);
						if (ovr > -Infinity) {
							numEligiblePlayers += 1;
						}
					}
				}

				return { ovrs, numEligiblePlayers };
			};

			const result = getOvrs(false);
			let ovrs = result.ovrs;

			// What if too many players fouled out? Play them. Ideally would force non fouled out players to play first, but whatever. Without this, it would only play bottom of the roster guys (tied at -Infinity)
			if (result.numEligiblePlayers < this.numPlayersOnCourt) {
				ovrs = getOvrs(true).ovrs;
			}

			const ovrsOnCourt = this.playersOnCourt[t].map(
				(p) => ovrs[players.indexOf(p)]!,
			);

			const pids = [];
			const pidsOff = [];

			// Sub off the lowest ovr guy first
			for (const pp of getSortedIndexes(ovrsOnCourt)) {
				const p = this.playersOnCourt[t][pp]!;
				const onCourtOvr = ovrsOnCourt[pp]!;
				const onCourtIsIneligible = onCourtOvr === -Infinity;
				this.playersOnCourt[t][pp] = p; // Don't sub out guy shooting FTs!

				if (t === this.o && p === shooter) {
					continue;
				}
				// Nobody comes off under 2 minutes in - unless a plan is in charge,
				// which is allowed to (planDriven below), so the shortcut stands
				// aside for it.
				if (!plannedNow && !(p.courtTime > 2) && !onCourtIsIneligible) {
					continue;
				}

				// The other lineup slots stay fixed until a substitute is accepted.
				let positions:
					| { numG: number; numPG: number; numF: number; numC: number }
					| undefined;

				// Loop through bench players (in order of current roster position) to see if any should be subbed in)
				//
				// With a plan in charge the bench is tried best first instead, so
				// the man the plan names is reached before somebody who merely
				// rates above the one coming off.
				const benchOrder = plannedNow
					? getSortedIndexes(ovrs).reverse()
					: undefined;
				for (let k = 0; k < players.length; k++) {
					const j = benchOrder ? benchOrder[k]! : k;
					const b = players[j]!;
					if (this.playersOnCourt[t].includes(b)) {
						continue;
					}

					// A planned man replacing an unplanned one goes in now. The
					// throttle below keeps the coach from churning his own
					// lineup; it has no business delaying a change the plan asked
					// for.
					const planDriven =
						plannedNow !== undefined &&
						plannedNow.has(b.id) &&
						!plannedNow.has(p.id);

					const benchIsValidAndBetter =
						(planDriven || (p.courtTime > 2 && b.benchTime > 2)) &&
						ovrs[j]! > onCourtOvr;
					const benchIsEligible = ovrs[j] !== -Infinity;

					if (
						benchIsValidAndBetter ||
						(onCourtIsIneligible && benchIsEligible)
					) {
						// Check if position of substitute makes for a valid lineup
						// Require 2 Gs (or 1 PG) and 2 Fs (or 1 C)
						if (positions === undefined) {
							positions = { numG: 0, numPG: 0, numF: 0, numC: 0 };
							for (let j = 0; j < this.playersOnCourt[t].length; j++) {
								if (j !== pp) {
									const pos = this.playersOnCourt[t][j]!.pos;
									positions.numG += Number(pos.includes("G"));
									positions.numPG += Number(pos === "PG");
									positions.numF += Number(pos.includes("F"));
									positions.numC += Number(pos === "C");
								}
							}
						}
						const numG = positions.numG + Number(b.pos.includes("G"));
						const numPG = positions.numPG + Number(b.pos === "PG");
						const numF = positions.numF + Number(b.pos.includes("F"));
						const numC = positions.numC + Number(b.pos === "C");

						const cutoff =
							this.numPlayersOnCourt >= 5
								? 2
								: this.numPlayersOnCourt >= 3
									? 1
									: 0;
						// The planner chose his five; the position rule is for a
						// coach choosing them himself.
						if (
							!planDriven &&
							((numG < cutoff && numPG === 0) || (numF < cutoff && numC === 0))
						) {
							if (this.fatigue(p.energy) > 0.728 && !onCourtIsIneligible) {
								// Exception for ridiculously tired players, so really unbalanced teams won't play starters whole game
								continue;
							}
						}

						substitutions = true;

						// Substitute player
						this.playersOnCourt[t][pp] = b;
						b.courtTime = uniform(-2, 2);
						b.benchTime = uniform(-2, 2);
						p.courtTime = uniform(-2, 2);
						p.benchTime = uniform(-2, 2);

						/*// Keep track of deviations from the normal starting lineup for the play-by-play
						if (this.playByPlay?.active) {
							this.playByPlay.push({
								type: "sub",
								t,
								on: b.id,
								off: p.id,
							});
						}*/

						// It's only a "substitution" if it's not the starting lineup
						if (!recordStarters) {
							pids.push(b.id);
							pidsOff.push(p.id);
						}

						break;
					}
				}
			}

			if (pids.length > 0) {
				this.playByPlay.logEvent({
					type: "sub",
					t,
					pids,
					pidsOff,
					clock: this.t,
				});
			}
		}

		// Record starters if that hasn't been done yet. This should run the first time this function is called, and never again.
		for (const t of teamNums) {
			for (const p of this.playersOnCourt[t]) {
				if (recordStarters) {
					this.recordStat(t, p, "gs");
				}
				this.recordStat(t, p, "gp");
			}
		}

		// Whatever else happened above, the floor is now whatever it is. Told
		// here rather than at the call sites because a player can also leave in
		// the middle of this function, on the sixth foul during free throws.
		this.shiftLog.setLineups(
			this.playersOnCourt[0].slice(0, this.numPlayersOnCourt).map((p) => p.id),
			this.playersOnCourt[1].slice(0, this.numPlayersOnCourt).map((p) => p.id),
		);
		this.timelineLog.setLineups(
			[
				...this.playersOnCourt[0].slice(0, this.numPlayersOnCourt),
				...this.playersOnCourt[1].slice(0, this.numPlayersOnCourt),
			].map((p) => p.id),
			this.elapsed,
		);

		return substitutions;
	}

	/**
	 * Update synergy.
	 *
	 * This should be called after this.updatePlayersOnCourt as it only produces different output when the players on the court change.
	 */
	updateSynergy() {
		for (const t of teamNums) {
			this.offTheGlass[t] = shotsOffTheGlass(
				this.ratingArray("rebounding", t, 5, []),
				this.playersOnCourt[t].map(
					(p) =>
						p.compositeRating.shootingAtRim +
						(this.college[t]?.atRimShift ?? 0),
				),
			);
		}

		// The maths moved to synergy.ts unchanged, so the front office can ask
		// what a lineup is worth off exactly the code that will grade it on game
		// night. See the header there.
		for (const t of teamNums) {
			this.team[t].synergy = synergyForLineup(
				this.playersOnCourt[t].slice(0, this.numPlayersOnCourt),
				this.synergySkillsCache,
			);
		}
	}

	/**
	 * Update team composite ratings.
	 *
	 * This should be called once every possession, after this.updatePlayersOnCourt and this.updateSynergy as they influence output, to update the team composite ratings based on the players currently on the court.
	 */
	updateTeamCompositeRatings() {
		const foulLimit = this.getFoulTroubleLimit();

		// Scale composite ratings
		for (const t of teamNums) {
			const oppT = teamNums[1 - t]!;
			const diff = this.team[t].stat.pts - this.team[oppT].stat.pts;

			const perfFactor = 1 - 0.2 * Math.tanh(diff / 60);

			// Only update ones that are actually used
			let dribbling = 0;
			let passing = 0;
			let rebounding = 0;
			let defense = 0;
			let defensePerimeter = 0;
			let blocking = 0;
			for (const p of this.playersOnCourt[t]) {
				const ratings = p.compositeRating;
				const fatigue = this.fatigue(p.energy);
				const pf = p.stat.pf;
				const foulLimitFactor =
					pf === foulLimit ? 0.9 : pf > foulLimit ? 0.75 : 1;

				dribbling += ratings.dribbling * fatigue * perfFactor;
				passing += ratings.passing * fatigue * perfFactor;
				rebounding += ratings.rebounding * fatigue * perfFactor;
				defense += ratings.defense * fatigue * perfFactor * foulLimitFactor;
				defensePerimeter +=
					ratings.defensePerimeter * fatigue * perfFactor * foulLimitFactor;
				blocking += ratings.blocking * fatigue * perfFactor * foulLimitFactor;
			}

			const ratings = this.team[t].compositeRating;
			const synergy = this.team[t].synergy;

			ratings.dribbling = dribbling / 5 + this.synergyFactor * synergy.off;
			ratings.passing = passing / 5 + this.synergyFactor * synergy.off;
			ratings.rebounding = rebounding / 5 + this.synergyFactor * synergy.reb;
			ratings.defense = defense / 5 + this.synergyFactor * synergy.def;
			ratings.defensePerimeter =
				defensePerimeter / 5 + this.synergyFactor * synergy.def;
			ratings.blocking = blocking / 5 + this.synergyFactor * synergy.def;
		}
	}

	/**
	 * Update playing time stats.
	 *
	 * This should be called once every possession, at the end, to record playing time and bench time for players.
	 */
	updatePlayingTime(possessionLength: number) {
		const min = possessionLength / 60;
		this.elapsed += possessionLength;
		this.shiftLog.addTime(possessionLength);
		for (const t of teamNums) {
			const playersOnCourt = this.playersOnCourt[t];

			// Update minutes (overall, court, and bench)
			for (const p of this.team[t].player) {
				if (playersOnCourt.includes(p)) {
					p.stat.min += min;
					this.team[t].stat.min += min;
					if (this.playByPlay.active) {
						this.playByPlay.logStat(t, p.id, "min", min);
					}

					p.courtTime += min;
					this.tire(p, min, t);
				} else {
					p.benchTime += min;
					this.rest(p, min);
				}
			}
		}
	}

	// So many minutes on the floor, and on the bench.
	tire(p: PlayerGameSim, min: number, t: TeamNum) {
		// This used to be 0.04. Increase more to lower PT
		p.energy +=
			-min * this.fatigueFactor[t] * (1 - p.compositeRating.endurance);

		if (p.energy < 0) {
			p.energy = 0;
		}
	}

	rest(p: PlayerGameSim, min: number) {
		p.energy += min * 0.094;

		if (p.energy > 1) {
			p.energy = 1;
		}
	}

	/**
	 * See if any injuries occurred this possession, and handle the consequences.
	 *
	 * This doesn't actually compute the type of injury, it just determines if a player is injured bad enough to miss the rest of the game.
	 */
	injuries() {
		if (this.baseInjuryRate === 0) {
			return false;
		}

		let newInjury = false;

		for (const t of teamNums) {
			for (const p of this.team[t].player) {
				// Only players on the court can be injured
				if (this.playersOnCourt[t].includes(p)) {
					if (Math.random() < p.injuryRate) {
						p.injured = true;
						p.newInjury = true;
						newInjury = true;
						this.playByPlay.logEvent({
							type: "injury",
							t,
							pid: p.id,
							clock: this.t,
						});
					}
				}
			}
		}

		return newInjury;
	}

	getNumFoulsUntilBonus() {
		const foulsUntilBonus = g.get("foulsUntilBonus");

		// Different cutoff for OT/regulation
		const normal =
			foulsUntilBonus[this.overtimes >= 1 ? 1 : 0] -
			this.foulsThisQuarter[this.d];

		// Also check last 2 minutes limit, when appropriate;
		if (this.t <= 2 * 60) {
			return Math.min(
				normal,
				foulsUntilBonus[2] - this.foulsLastTwoMinutes[this.d],
			);
		}

		// Not in last 2 minutes
		return normal;
	}

	advanceClockSeconds(seconds: number) {
		if (this.t === 0) {
			throw new Error("advanceClockSeconds called with 0 already on the clock");
		}

		// Adjust for pace up until near the end of the period, so we don't make end of game stuff too weird
		const secondsAdjusted =
			this.t - seconds / this.paceFactor > 40
				? seconds / this.paceFactor
				: seconds;

		if (secondsAdjusted > this.t) {
			this.possessionLength += this.t;
			this.t = 0;
		} else {
			this.possessionLength += secondsAdjusted;
			this.t -= secondsAdjusted;
		}
	}

	timeoutAdvancesBall() {
		return (
			this.team[this.o].stat.ptsQtrs.length >= this.numPeriods &&
			this.t <= TIMEOUTS_STOP_CLOCK * 60
		);
	}

	doOutOfBounds(probOffenseRetainsBall: number) {
		this.isClockRunning = false;
		const offenseRetainsBall = Math.random() < probOffenseRetainsBall;
		this.playByPlay.logEvent({
			type: "outOfBounds",
			on: offenseRetainsBall ? "defense" : "offense",
			t: offenseRetainsBall ? this.d : this.o,
			clock: this.t,
		});
		return offenseRetainsBall ? "outOfBoundsDefense" : "outOfBoundsOffense";
	}

	getPossessionOutcome(clockFactor: ClockFactor): PossessionOutcome {
		// If winning at end of game, just run out the clock
		if (clockFactor === "runOutClock") {
			this.advanceClockSeconds(Infinity);
			this.playByPlay.logEvent({
				type: "endOfPeriod",
				t: this.o,
				clock: this.t,
				reason: "runOutClock",
			});
			return "endOfPeriod";
		}

		const tipInFromOutOfBounds =
			this.t <= TIP_IN_ONLY_LIMIT && this.sideOutOfBounds();
		const again = this.afterOwnBoard();
		if (again?.up) {
			return this.doShot(this.lastOrbPlayer!, clockFactor, true, false, again);
		}

		// With not much time on the clock at the end of a quarter, possession might end with the clock running out
		if (this.t <= 6 && !tipInFromOutOfBounds) {
			if (this.t <= 0.1 || Math.random() > (this.t / 8) ** (1 / 6)) {
				const period = this.team[this.o].stat.ptsQtrs.length;
				const pointDifferential =
					this.team[this.o].stat.pts - this.team[this.d].stat.pts;
				this.advanceClockSeconds(Infinity);
				this.playByPlay.logEvent({
					type: "endOfPeriod",
					t: this.o,
					clock: this.t,
					reason:
						clockFactor === "intentionalFoul"
							? "intentionalFoul"
							: period >= this.numPeriods && pointDifferential > 0
								? "runOutClock"
								: "noShot",
				});
				return "endOfPeriod";
			}
		}

		const read = this.readSituation();
		const timeoutAdvancesBall = this.timeoutAdvancesBall();
		const possessionStartsInFrontcourt =
			this.prevPossessionOutcome === "orb" ||
			this.prevPossessionOutcome === "nonShootingFoul" ||
			(this.prevPossessionOutcome === "timeout" && timeoutAdvancesBall);

		if (
			!possessionStartsInFrontcourt &&
			timeoutAdvancesBall &&
			this.t < 120 &&
			this.timeouts[this.o] > 0
		) {
			const pointDifferential =
				this.team[this.o].stat.pts - this.team[this.d].stat.pts;
			let takeTimeout = false;
			if (read) {
				const live = this.prevPossessionOutcome;
				takeTimeout =
					Math.random() <
					read.situation.timeout(
						this.t,
						read.lead,
						live === "drb" || live === "stl",
					);
			} else if (pointDifferential === 0) {
				if (this.t <= 10) {
					takeTimeout = true;
				}
			} else if (pointDifferential < 0) {
				// If comeback is very unlikely, no point in taking a timeout
				let comebackAttempt = false;
				if (this.t > 60 && pointDifferential >= -21) {
					comebackAttempt = true;
				} else if (this.t > 30 && pointDifferential >= -18) {
					comebackAttempt = true;
				} else if (this.t > 20 && pointDifferential >= -15) {
					comebackAttempt = true;
				} else if (this.t > 10 && pointDifferential >= -12) {
					comebackAttempt = true;
				} else if (this.t > 5 && pointDifferential >= -9) {
					comebackAttempt = true;
				} else if (this.t > 2 && pointDifferential >= -6) {
					comebackAttempt = true;
				} else if (pointDifferential >= -3) {
					comebackAttempt = true;
				}

				if (comebackAttempt) {
					if (this.t < 10) {
						// If time is really low, definitely take a timeout to advance ball
						takeTimeout = true;
					} else if (this.t < 25 && this.isClockRunning) {
						// If time is somewhat low, definitely take a timeout to advance ball
						takeTimeout = true;
					} else if (this.t < 60 && this.isClockRunning) {
						// If time is a little low, sometimes take a timeout to advance ball
						if ((this.t - 25) / (60 - 25) < Math.random()) {
							takeTimeout = true;
						}
					}
				}
			}

			if (takeTimeout) {
				this.isClockRunning = false;
				this.timeouts[this.o] -= 1;
				this.logTimeouts();
				this.playByPlay.logEvent({
					type: "timeout",
					clock: this.t,
					t: this.o,
					numLeft: this.timeouts[this.o],
					advancesBall: this.timeoutAdvancesBall(),
				});
				return "timeout";
			}
		}

		// With the horn in mind, who takes the shot and when is settled first: they
		// can lose the ball any time until then.
		const plan = read
			? this.planShot(
					read,
					clockFactor,
					possessionStartsInFrontcourt,
					!tipInFromOutOfBounds,
					again,
				)
			: undefined;

		// Simulate backcourt events, only if necessary
		if (!possessionStartsInFrontcourt) {
			// Turnover in backcourt? Actually for possessions starting in backcourt, currently this simulates
			if (this.t > 0.2 && Math.random() < this.probTov()) {
				let dt;
				if (plan?.seconds !== undefined && clockFactor !== "intentionalFoul") {
					dt = Math.max(
						Math.min(1, this.t / 2),
						plan.seconds * Math.sqrt(Math.random()),
					);
				} else if (this.t < 8 || clockFactor === "intentionalFoul") {
					dt = uniform(0.1, Math.min(this.t, 5));
				} else {
					dt = this.partOfTrip(LOST_AT, plan?.quick, clockFactor, false);
				}
				this.advanceClockSeconds(dt);
				return this.doTov();
			}

			// Offense loses ball out of bounds, but retains possession
			if (Math.random() < 0.01) {
				return this.doOutOfBounds(1);
			}
		}

		const quick = plan ? plan.quick : again && this.playedOn(again);
		const shooter = plan?.shooter ?? quick?.shooter ?? this.pickShooter();

		// Run back at them before they are set?
		const run =
			quick ?? (plan ? undefined : this.fastBreak(shooter, clockFactor));

		// Non-shooting foul?
		if (
			Math.random() < this.probNonShootingFoul() ||
			clockFactor === "intentionalFoul"
		) {
			let dt;
			if (clockFactor === "intentionalFoul") {
				if (this.t < 8) {
					if (this.t <= 0.2 || (this.t < 1 && Math.random() > this.t)) {
						// Time ran out while trying to foul
						this.advanceClockSeconds(Infinity);
						this.playByPlay.logEvent({
							type: "endOfPeriod",
							t: this.o,
							clock: this.t,
							reason: "intentionalFoul",
						});
						return "endOfPeriod";
					}
					dt = uniform(0.1, Math.min(this.t - 0.2, 4));
				} else {
					dt = uniform(1, 5);
				}
			} else {
				if (this.t < 2) {
					dt = uniform(0, this.t);
				} else {
					dt = this.partOfTrip(
						again ? FOULED_AT.again : FOULED_AT.set,
						run,
						clockFactor,
						possessionStartsInFrontcourt,
					);
				}
			}
			this.advanceClockSeconds(dt);
			this.isClockRunning = false;

			// In the bonus? Checks offset by 1, because the foul counter won't increment until doPf is called below
			const numFoulsUntilBonus = this.getNumFoulsUntilBonus();
			const inBonus = numFoulsUntilBonus <= 1;
			const onPurpose = clockFactor === "intentionalFoul";

			if (this.t <= 0) {
				throw new Error("Clock at 0 for non-shooting foul");
			}

			if (inBonus) {
				this.doPf({ t: this.d, type: "pfBonus", shooter, onPurpose });
			} else {
				this.doPf({ t: this.d, type: "pfNonShooting", onPurpose });
			}

			if (inBonus) {
				return this.doFt(shooter, 2);
			}

			return "nonShootingFoul";
		}

		const shotAt =
			plan?.seconds === undefined ? undefined : this.t - plan.seconds;

		// Time to advance ball to frontcourt
		if (!possessionStartsInFrontcourt && !run?.dt) {
			const upperLimitMin =
				clockFactor === "catchUp" ? 1 : clockFactor === "maintainLead" ? 4 : 2;
			const min = Math.max(Math.min(this.t - 0.3, upperLimitMin), 0);
			const upperLimitMax =
				clockFactor === "catchUp" ? 4 : clockFactor === "maintainLead" ? 8 : 6;
			const max = Math.max(Math.min(this.t - 0.3, upperLimitMax), 0);
			let dt = uniform(min, max);
			if (shotAt !== undefined) {
				dt = Math.min(dt, (this.t - shotAt) / 2);
			}
			this.advanceClockSeconds(dt);
		}

		// Shot!
		return this.doShot(
			shooter,
			clockFactor,
			possessionStartsInFrontcourt,
			tipInFromOutOfBounds,
			run,
			shotAt,
		);
	}

	// Seconds a set lasts on average, once the ball is over half court
	setMean(clockFactor: ClockFactor, possessionStartsInFrontcourt: boolean) {
		return clockFactor === "catchUp"
			? 5
			: clockFactor === "maintainLead"
				? 12
				: possessionStartsInFrontcourt
					? FRONTCOURT_MEAN
					: this.situation
						? SMART_SET_MEAN
						: SET_MEAN;
	}

	// Something ends the trip before the shot (a turnover, a foul): how many
	// seconds in. A part of what the shot would have taken - quick on a break,
	// late in a set.
	partOfTrip(
		[from, to]: readonly [number, number],
		run: Quick | undefined,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
	) {
		const latest = Math.min(
			this.t - 0.1,
			this.shotClock - this.possessionLength,
		);
		const quick = (run ?? this.fastBreak(this.pickShooter(), clockFactor))?.dt;
		const shot =
			quick ??
			(possessionStartsInFrontcourt ? 0 : uniform(2, 6)) +
				truncGauss(
					this.setMean(clockFactor, possessionStartsInFrontcourt),
					5,
					2,
				);
		return Math.min(latest, Math.max(0.3, shot * uniform(from, to)));
	}

	// An own board, just now: straight back up with it, or played on, and how
	// many seconds till the shot (see secondChance.ts)
	afterOwnBoard(): SecondChance | undefined {
		if (
			this.prevPossessionOutcome !== "orb" ||
			!this.lastOrbPlayer ||
			!this.playersOnCourt[this.o].includes(this.lastOrbPlayer) ||
			this.t <= 0.1
		) {
			return;
		}
		return secondChance(
			this.lastOrbPlayer.compositeRating.shootingAtRim +
				(this.college[this.o]?.atRimShift ?? 0),
			this.t,
			Math.min(this.shotClock, this.t - 0.1),
			this.lastOrbFrom,
		);
	}

	// An own board played on: who shoots, what, and off whose pass.
	playedOn({ dt }: SecondChance): Quick {
		const threes = kickOutThree(dt);
		if (this.numPlayersOnCourt > 1 && Math.random() < threwItHimself(dt)) {
			const passer = this.lastOrbPlayer!;
			const shooter = this.pickShooter(0, passer);
			return { shooter, passer, type: this.pickShotType(shooter, threes), dt };
		}
		const shooter = this.pickShooter();
		const passer =
			this.numPlayersOnCourt > 1 && Math.random() < foundInTime(dt)
				? this.pickPlayer("passing", this.o, PASSER_POWER, shooter)
				: undefined;
		return { shooter, passer, type: this.pickShotType(shooter, threes), dt };
	}

	// Who a shot from a set is for: his usage is his part of all the shots his
	// team takes, those he gets off its misses among them.
	pickShooter(stars = 0, exempt?: PlayerGameSim) {
		return this.pickPlayer(
			"usage",
			this.o,
			1.25 + stars,
			exempt,
			(ratio, i, total) =>
				Math.max(
					0.3 * ratio,
					ratio - (this.offTheGlass[this.o][i] ?? 0) * total,
				),
		);
	}

	// Who takes the shot, and - if the end of the period has a say in it - how
	// many seconds from now (see situation.ts)
	planShot(
		read: NonNullable<ReturnType<GameSim["readSituation"]>>,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		timed: boolean,
		again: SecondChance | undefined,
	): { shooter: PlayerGameSim; seconds?: number; quick?: Quick } {
		const quick = again && this.playedOn(again);
		const shooter =
			quick?.shooter ??
			this.pickShooter(read.last ? read.situation.stars(this.t, read.lead) : 0);
		const run = quick ?? this.fastBreak(shooter, clockFactor);

		const mean =
			SET_OVER +
			(!possessionStartsInFrontcourt
				? BRING_UP_MEAN + SMART_SET_MEAN
				: this.prevPossessionOutcome === "timeout"
					? AFTER_TIMEOUT_MEAN
					: FRONTCOURT_MEAN);
		const seconds = timed
			? read.situation.shotTime({
					t: this.t,
					lead: read.lead,
					last: read.last,
					soonest: possessionStartsInFrontcourt ? 1 : 3,
					latest: Math.min(this.shotClock - 1, this.t - 0.1),
					mean,
					sd: 5,
					fastBreak: run?.dt,
				})
			: undefined;
		if (seconds === undefined || seconds === run?.dt) {
			return { shooter, quick: run };
		}

		return { shooter, seconds };
	}

	// The ball won live, with time to run: the shot he is going for, and - on a
	// fast break - how long from the ball won to it (see BREAKS).
	fastBreak(p: PlayerGameSim, clockFactor: ClockFactor): Quick | undefined {
		const won = this.prevPossessionOutcome;
		if (
			(won !== "drb" && won !== "stl") ||
			clockFactor === "maintainLead" ||
			this.t < 4
		) {
			return;
		}

		const type = this.pickShotType(p);
		const { share, mean, sd } = BREAKS[won];
		return {
			shooter: p,
			type,
			dt:
				Math.random() < share[type]
					? truncGauss(mean, sd, BREAK_SOONEST, this.t - 0.3)
					: undefined,
		};
	}

	/**
	 * Probability of the current possession ending in a turnover.
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probTov() {
		return boundProb(
			(g.get("turnoverFactor") *
				(0.14 * this.team[this.d].compositeRating.defense)) /
				(0.5 *
					(this.team[this.o].compositeRating.dribbling +
						this.team[this.o].compositeRating.passing)),
		);
	}

	/**
	 * Turnover.
	 *
	 * @return {string} Either "tov" or "stl" depending on whether the turnover was caused by a steal or not.
	 */
	doTov(pOverride?: PlayerGameSim) {
		const p = pOverride ?? this.pickPlayer("turnovers", this.o, 2);
		this.recordStat(this.o, p, "tov");

		if (this.probStl() > Math.random()) {
			return this.doStl(p);
		}

		// Ball could go out of bounds on the turnover
		const outOfBounds = Math.random() < 0.3;
		if (outOfBounds) {
			this.isClockRunning = false;
		}

		this.playByPlay.logEvent({
			type: "tov",
			t: this.o,
			pid: p.id,
			outOfBounds,
			clock: this.t,
		});
		return outOfBounds ? "outOfBoundsOffense" : ("tov" as const);
	}

	/**
	 * Probability that a turnover occurring in this possession is a steal.
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probStl() {
		return boundProb(
			g.get("stealFactor") *
				((0.45 * this.team[this.d].compositeRating.defensePerimeter) /
					(0.5 *
						(this.team[this.o].compositeRating.dribbling +
							this.team[this.o].compositeRating.passing))),
		);
	}

	/**
	 * Steal.
	 *
	 * @return {string} Currently always returns "stl".
	 */
	doStl(pStoleFrom: PlayerGameSim) {
		// Ball could go out of bounds on the steal
		const outOfBounds = Math.random() < 0.1;
		if (outOfBounds) {
			this.isClockRunning = false;
		}

		const p = this.pickPlayer("stealing", this.d, 4);
		this.recordStat(this.d, p, "stl");
		this.playByPlay.logEvent({
			type: "stl",
			t: this.d,
			pid: p.id,
			pidTov: pStoleFrom.id,
			outOfBounds,
			clock: this.t,
		});
		return outOfBounds ? "outOfBoundsOffense" : ("stl" as const);
	}

	sideOutOfBounds() {
		return (
			this.prevPossessionOutcome === "nonShootingFoul" ||
			(this.prevPossessionOutcome === "timeout" &&
				this.timeoutAdvancesBall()) ||
			this.prevPossessionOutcome === "outOfBoundsDefense" ||
			this.prevPossessionOutcome === "outOfBoundsOffense"
		);
	}

	// The shot he goes for, with time to pick one. A three can be likelier than
	// usual (its odds times `threes`): thrown out to him off an own board.
	pickShotType(p: PlayerGameSim, threes = 1) {
		const shootingThreePointerScaled = scaleHighThree(
			p.compositeRating.shootingThreePointer,
		);

		// Too many players shooting 3s at the low end - scale 0.35-0.45 to 0.1-0.45, and 0-0.35 to 0-0.1
		const threeTendencyShift = this.college[this.o]?.threeTendencyShift ?? 0;
		let shootingThreePointerScaled2 =
			threeTendencyShift === 0
				? shootingThreePointerScaled
				: scaleHighThree(
						p.compositeRating.shootingThreePointer + threeTendencyShift,
					);
		if (shootingThreePointerScaled2 < 0.35) {
			shootingThreePointerScaled2 =
				0 + shootingThreePointerScaled2 * (0.1 / 0.35);
		} else if (shootingThreePointerScaled2 < 0.45) {
			shootingThreePointerScaled2 =
				0.1 + (shootingThreePointerScaled2 - 0.35) * (0.35 / 0.1);
		}

		let probThree =
			0.67 * shootingThreePointerScaled2 * g.get("threePointTendencyFactor");
		const read = this.readSituation();
		if (read?.last && probThree < 1) {
			const need = read.situation.three(this.t, read.lead);
			probThree = (probThree * need) / (1 - probThree + probThree * need);
		}
		if (threes !== 1 && probThree < 1) {
			probThree = (probThree * threes) / (1 - probThree + probThree * threes);
		}
		if (Math.random() < probThree) {
			return "threePointer" as const;
		}

		const r1 = 0.8 * Math.random() * p.compositeRating.shootingMidRange;
		const r2 =
			Math.random() *
			(p.compositeRating.shootingAtRim +
				this.synergyFactor *
					(this.team[this.o].synergy.off - this.team[this.d].synergy.def)); // Synergy makes easy shots either more likely or less likely

		const r3 =
			Math.random() *
			(p.compositeRating.shootingLowPost +
				this.synergyFactor *
					(this.team[this.o].synergy.off - this.team[this.d].synergy.def)); // Synergy makes easy shots either more likely or less likely

		if (r1 > r2 && r1 > r3) {
			return "midRange" as const;
		}
		return r2 > r3 ? ("atRim" as const) : ("lowPost" as const);
	}

	getShotInfo({
		currentFatigue,
		p,
		passer,
		tipInFromOutOfBounds,
		up,
		goingFor,
		canBePassedIt,
	}: {
		currentFatigue: number;
		p: PlayerGameSim;
		passer: PlayerGameSim | undefined;
		tipInFromOutOfBounds: boolean;
		up: SecondChance["up"];
		goingFor: ReturnType<GameSim["pickShotType"]> | undefined;
		canBePassedIt: boolean;
	}) {
		const shootingThreePointerScaled = scaleHighThree(
			p.compositeRating.shootingThreePointer,
		);

		// In some situations (4th quarter late game situations depending on score, and last second heaves in other quarters) players shoot more 3s
		const diff = this.team[this.d].stat.pts - this.team[this.o].stat.pts;
		const quarter = this.team[this.o].stat.ptsQtrs.length;
		const read = this.readSituation();
		const forceThreePointer =
			(!read &&
				diff >= 3 &&
				diff <= 10 &&
				this.t <= 10 &&
				quarter >= this.numPeriods &&
				Math.random() > this.t / 60) ||
			(quarter < this.numPeriods &&
				this.t < 2 &&
				this.possessionLength <= 3 &&
				!this.sideOutOfBounds());

		const rushed = this.t < 2 && this.possessionLength < 6;

		if (this.t <= 0) {
			throw new Error("Clock at 0 when a shot is taken");
		}

		// Pick the type of shot and store the success rate (with no defense) in probMake and the probability of an and one in probAndOne
		let probAndOne;
		let probMake;
		let probMissAndFoul;
		const picked = forceThreePointer
			? "threePointer"
			: (goingFor ?? this.pickShotType(p));
		if (canBePassedIt && this.probAst(p, picked) > Math.random()) {
			passer = this.pickPlayer("passing", this.o, PASSER_POWER, p);
		}
		let type: ShotType = picked;
		let fgaLogType: FgaType | "fgaTpFake" | "fgaTp" | "fgaTipIn";
		if (tipInFromOutOfBounds && passer !== undefined) {
			fgaLogType = "fgaTipIn";
			type = "tipIn";
			probMissAndFoul = 0.02;
			probMake = 0.1 + p.compositeRating.shootingAtRim * 0.1;
			probAndOne = 0.01;
		} else if (up) {
			// In a crowd, and a tip has little on it: fewer go in than of his
			// other shots at the rim (NBA 54% of tips, 61% gathered, 2022-24)
			type = "putBack";
			fgaLogType = "fgaPutBack";
			const way = BACK_UP[up];
			probMissAndFoul = way.missAndFoul;
			probMake =
				(p.compositeRating.shootingAtRim * 0.3 + way.make) *
				g.get("twoPointAccuracyFactor");
			probAndOne = way.andOne;
		} else if (picked === "threePointer") {
			// Three pointer
			fgaLogType = g.get("threePointers") ? "fgaTp" : "fgaTpFake";
			probMissAndFoul = 0.02;
			probMake = shootingThreePointerScaled * 0.3 + 0.36;
			probAndOne = 0.01;

			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.02;
			}
			probMake *= g.get("threePointAccuracyFactor");
		} else {
			if (picked === "midRange") {
				// Two point jumper
				fgaLogType = "fgaMidRange";
				probMissAndFoul = 0.07;
				probMake = p.compositeRating.shootingMidRange * 0.32 + 0.42;
				probAndOne = 0.05;
			} else if (picked === "atRim") {
				// Dunk, fast break or half court
				fgaLogType = "fgaAtRim";
				probMissAndFoul = 0.37;
				probMake = p.compositeRating.shootingAtRim * 0.41 + 0.54;
				probAndOne = 0.25;
			} else {
				// Post up
				fgaLogType = "fgaLowPost";
				probMissAndFoul = 0.33;
				probMake = p.compositeRating.shootingLowPost * 0.32 + 0.34;
				probAndOne = 0.15;
			}
			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.1;
			}

			probMake *= g.get("twoPointAccuracyFactor");
		}

		let blocked;
		const usualBlk = this.probBlk() * (up ? BACK_UP[up].blocked : 1);
		const probBlk = blockedOdds(usualBlk, type);
		if (probBlk > Math.random()) {
			blocked = true;
		} else {
			blocked = false;

			let foulFactor =
				0.65 *
				(p.compositeRating.drawingFouls / 0.5) ** 2 *
				g.get("foulRateFactor") *
				(this.college[this.o]?.shootingFoulFactor ?? 1);

			if (this.allStarGame) {
				foulFactor *= 0.4;
			}

			probMissAndFoul *= foulFactor;
			probAndOne *= foulFactor;
			probMake =
				(probMake -
					0.25 * this.team[this.d].compositeRating.defense +
					this.synergyFactor *
						(this.team[this.o].synergy.off - this.team[this.d].synergy.def)) *
				currentFatigue;

			if (!tipInFromOutOfBounds && !up) {
				// Adjust probMake for end of quarter situations, where shot quality will be lower without much time
				if (rushed) {
					probMake *= Math.sqrt(this.possessionLength / 8);
				} else if (read) {
					probMake *= lateShot(this.t, picked === "threePointer");
				}

				// Assisted shots are easier
				if (passer !== undefined) {
					probMake += 0.025;
				}
			}

			if (probBlk !== usualBlk) {
				({ probMake, probMissAndFoul } = pastTheBlock(
					{ probMake, probMissAndFoul },
					usualBlk,
					probBlk,
				));
			}
		}

		return {
			blocked,
			desperation: forceThreePointer || rushed,
			fgaLogType,
			passer,
			probAndOne,
			probMake,
			probMissAndFoul,
			type,
		};
	}

	doShot(
		p: PlayerGameSim,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		tipInFromOutOfBounds: boolean,
		quick?: Quick | Extract<SecondChance, { up: string }>,
		shotAt?: number,
	) {
		// Straight back up with an own board?
		const up = quick && "up" in quick ? quick.up : undefined;
		const run = quick && "shooter" in quick ? quick : undefined;

		const currentFatigue = this.fatigue(p.energy);

		// Is this an "assisted" attempt (i.e. an assist will be recorded if it's made)? Known already, or it depends on the shot (getShotInfo)
		const inbounder =
			tipInFromOutOfBounds && !up && this.numPlayersOnCourt > 1
				? this.pickPlayer("passing", this.o, PASSER_POWER, p)
				: undefined;
		const canBePassedIt =
			!run?.passer &&
			!tipInFromOutOfBounds &&
			!up &&
			this.t > 1 &&
			this.numPlayersOnCourt > 1;

		// Ball is already in frontcourt. How long until the shot goes up?
		let lowerLimit = Math.min(this.t / 2, 2);
		let upperLimit = Math.min(
			this.shotClock - this.possessionLength,
			this.t - 0.1,
		);
		if (upperLimit < 0) {
			lowerLimit = 0;
			upperLimit = 0;
		}

		// Time from the ball being in the frontcourt to a shot
		let dt;
		if (tipInFromOutOfBounds) {
			dt = 0;
		} else if (quick?.dt !== undefined) {
			dt = quick.dt;
		} else if (shotAt !== undefined) {
			dt = this.t - shotAt;
		} else if (this.t <= 0.3) {
			dt = uniform(0, upperLimit);
		} else if (this.t < 1) {
			// Less than 1 second left
			dt = uniform(0.2, upperLimit);
		} else if (lowerLimit > upperLimit) {
			// Less than 2 seconds left
			dt = uniform(0.5, upperLimit);
		} else if (upperLimit - lowerLimit < 4) {
			// Due to being near the end of the quarter, upperLimit and lowerLimit are close
			dt = uniform(lowerLimit, upperLimit);
		} else {
			dt = truncGauss(
				this.setMean(clockFactor, possessionStartsInFrontcourt),
				5,
				lowerLimit,
				upperLimit,
			);
		}
		this.advanceClockSeconds(dt);

		// Turnovers for possessions that start in the frontcourt only (other turnovers are already handled above for the entire possession, although I guess it'd be better to do it here)
		if (possessionStartsInFrontcourt && !up) {
			if (Math.random() < this.probTov()) {
				return this.doTov(inbounder);
			}

			// Offense loses ball out of bounds, but retains possession
			if (Math.random() < 0.01) {
				return this.doOutOfBounds(1);
			}
		}

		const {
			blocked,
			desperation,
			fgaLogType,
			passer,
			probAndOne,
			probMake,
			probMissAndFoul,
			type,
		} = this.getShotInfo({
			currentFatigue,
			p,
			passer: run?.passer ?? inbounder,
			tipInFromOutOfBounds,
			up,
			goingFor: run?.type,
			canBePassedIt,
		});

		const baseLogInformation = {
			t: this.o,
			pid: p.id,
			clock: this.t,
		};
		const tipped = up === "tip" ? { tip: true as const } : undefined;
		if (
			fgaLogType === "fgaLowPost" ||
			fgaLogType === "fgaMidRange" ||
			fgaLogType === "fgaAtRim"
		) {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
			});
		} else if (fgaLogType === "fgaPutBack") {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				...tipped,
			});
		} else if (fgaLogType === "fgaTp" || fgaLogType === "fgaTpFake") {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				desperation,
			});
		} else if (fgaLogType === "fgaTipIn" && passer !== undefined) {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				pidPass: passer.id,
			});
		}
		if (blocked) {
			return this.doBlk(p, type); // orb or drb
		}

		const advanceClock = () => {
			if (!this.isClockRunning) {
				// Time between shot and foul being called, rarely
				if (Math.random() < 0.1) {
					this.advanceClockSeconds(uniform(0, 0.2));
				}
				return;
			}

			// Time between the shot being released and the shot being decided (either make or miss, not including time to rebound)
			this.advanceClockSeconds(
				uniform(
					...((type === "atRim" || type === "tipIn" || type === "putBack"
						? [0.2, 0.5]
						: type === "lowPost"
							? [0.7, 1.1]
							: type === "midRange"
								? [0.9, 1.3]
								: [1.2, 1.9]) as [number, number]),
				),
			);
		};

		// Make
		if (probMake > Math.random()) {
			const andOne = probAndOne > Math.random();
			if (andOne) {
				this.isClockRunning = false;
			}
			advanceClock();
			return this.doFg(p, passer, type, andOne, tipped);
		}

		// Miss, but fouled
		if (probMissAndFoul > Math.random()) {
			this.isClockRunning = false;
			advanceClock();
			const threePointer = type === "threePointer" && g.get("threePointers");

			this.doPf({
				t: this.d,
				type: threePointer ? "pfTP" : "pfFG",
				shooter: p,
			});

			if (threePointer) {
				return this.doFt(p, 3);
			}

			return this.doFt(p, 2);
		}

		// Miss
		advanceClock();
		this.recordStat(this.o, p, "fga");
		let fgMissLogType: FgMissType | undefined;
		if (type === "tipIn") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missTipIn";
		} else if (type === "putBack") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missPutBack";
		} else if (type === "atRim") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missAtRim";
		} else if (type === "lowPost") {
			this.recordStat(this.o, p, "fgaLowPost");
			fgMissLogType = "missLowPost";
		} else if (type === "midRange") {
			this.recordStat(this.o, p, "fgaMidRange");
			fgMissLogType = "missMidRange";
		} else if (type === "threePointer") {
			this.recordStat(this.o, p, "tpa");
			fgMissLogType = "missTp";
		} else {
			throw new Error(`Should never happen ${fgMissLogType}`);
		}

		this.playByPlay.logEvent({
			type: fgMissLogType,
			t: this.o,
			pid: p.id,
			clock: this.t,
			...tipped,
		});

		return this.doReb(p, missedFrom(type));
	}

	/**
	 * Probability that a shot taken this possession is blocked, before what kind of shot it is (shotOdds.ts).
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probBlk() {
		return (
			g.get("blockFactor") *
			0.2 *
			this.team[this.d].compositeRating.blocking ** 2
		);
	}

	/**
	 * Blocked shot.
	 *
	 * @param {number} shooter Integer from 0 to 4 representing the index of this.playersOnCourt[this.o] for the shooting player.
	 * @return {string} Output of this.doReb.
	 */
	doBlk(p: PlayerGameSim, type: ShotType) {
		this.recordStat(this.o, p, "ba");
		this.recordStat(this.o, p, "fga");

		if (type === "atRim" || type === "tipIn" || type === "putBack") {
			this.recordStat(this.o, p, "fgaAtRim");
		} else if (type === "lowPost") {
			this.recordStat(this.o, p, "fgaLowPost");
		} else if (type === "midRange") {
			this.recordStat(this.o, p, "fgaMidRange");
		} else if (type === "threePointer") {
			this.recordStat(this.o, p, "tpa");
		}

		const p2 = this.pickPlayer("blocking", this.d, 10);
		this.recordStat(this.d, p2, "blk");
		let blockLogType: BlockType | undefined;
		if (type === "tipIn") {
			blockLogType = "blkTipIn";
		} else if (type === "putBack") {
			blockLogType = "blkPutBack";
		} else if (type === "lowPost") {
			blockLogType = "blkLowPost";
		} else if (type === "midRange") {
			blockLogType = "blkMidRange";
		} else if (type === "threePointer") {
			blockLogType = "blkTp";
		} else if (type === "atRim") {
			blockLogType = "blkAtRim";
		} else {
			throw new Error(`Should never happen ${type}`);
		}
		this.playByPlay.logEvent({
			type: blockLogType,
			t: this.d,
			pid: p2.id,
			clock: this.t,
		});
		return this.doReb(p, missedFrom(type));
	}

	/**
	 * Field goal.
	 *
	 * Simulate a successful made field goal.
	 *
	 * @param {number} shooter Integer from 0 to 4 representing the index of this.playersOnCourt[this.o] for the shooting player.
	 * @param {number} shooter Integer from 0 to 4 representing the index of this.playersOnCourt[this.o] for the passing player, who will get an assist. -1 if no assist.
	 * @param {number} type 2 for a two pointer, 3 for a three pointer.
	 * @return {string} fg, orb, or drb (latter two are for and ones)
	 */
	doFg(
		p: PlayerGameSim,
		passer: PlayerGameSim | undefined,
		type: ShotType,
		andOne: boolean = false,
		tipped?: { tip: true },
	) {
		const pid = p.id;
		this.recordStat(this.o, p, "fga");
		this.recordStat(this.o, p, "fg");
		this.flowKind =
			type === "threePointer"
				? "tp"
				: type === "lowPost"
					? "post"
					: type === "midRange"
						? "mid"
						: "rim";
		this.flowAst = passer?.id;
		this.recordStat(this.o, p, "pts", 2); // 2 points for 2's

		let fouler;
		if (andOne) {
			fouler = this.pickPlayer("fouling", this.d, 1);
		}

		let fgMakeLogType: FgMakeType | undefined;
		if (type === "tipIn") {
			this.recordStat(this.o, p, "fgaAtRim");
			this.recordStat(this.o, p, "fgAtRim");
			fgMakeLogType = andOne ? "fgTipInAndOne" : "fgTipIn";
		} else if (type === "putBack") {
			this.recordStat(this.o, p, "fgaAtRim");
			this.recordStat(this.o, p, "fgAtRim");
			fgMakeLogType = andOne ? "fgPutBackAndOne" : "fgPutBack";
		} else if (type === "atRim") {
			this.recordStat(this.o, p, "fgaAtRim");
			this.recordStat(this.o, p, "fgAtRim");
			fgMakeLogType = andOne ? "fgAtRimAndOne" : "fgAtRim";
		} else if (type === "lowPost") {
			this.recordStat(this.o, p, "fgaLowPost");
			this.recordStat(this.o, p, "fgLowPost");
			fgMakeLogType = andOne ? "fgLowPostAndOne" : "fgLowPost";
		} else if (type === "midRange") {
			this.recordStat(this.o, p, "fgaMidRange");
			this.recordStat(this.o, p, "fgMidRange");
			fgMakeLogType = andOne ? "fgMidRangeAndOne" : "fgMidRange";
		} else if (type === "threePointer") {
			if (g.get("threePointers")) {
				this.recordStat(this.o, p, "pts"); // Extra point for 3's
			}
			this.recordStat(this.o, p, "tpa");
			this.recordStat(this.o, p, "tp");
			fgMakeLogType = andOne ? "tpAndOne" : "tp";
		} else {
			throw new Error(`Should never happen ${type}`);
		}
		if (passer !== undefined) {
			this.recordStat(this.o, passer, "ast");
		}

		const baseLogInformation = {
			t: this.o,
			pid,
			clock: this.t,
			pidFoul: fouler?.id,
		};

		// assign correct log events
		if (fgMakeLogType === "fgPutBackAndOne" || fgMakeLogType === "fgPutBack") {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgMakeLogType,
				...tipped,
			});
		} else if (
			fgMakeLogType === "fgAtRimAndOne" ||
			fgMakeLogType === "fgAtRim"
		) {
			// Randomly pick a name to be dunked on
			const pidDefense =
				fouler?.id ?? this.pickPlayer("blocking", this.d, 5).id;

			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgMakeLogType,
				pidDefense,
				pidAst: passer?.id,
			});
		} else {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgMakeLogType,
				pidAst: passer?.id,
			});
		}
		this.recordLastScore(this.o, p, type);

		if (andOne && !this.elamDone) {
			this.doPf({ t: this.d, type: "pfAndOne", shooter: p, fouler });
			return this.doFt(p, 1); // fg, orb, or drb
		}

		// In the last 2 minutes of a period, stop clock after made FG
		if (this.t <= 2 * 60) {
			this.isClockRunning = false;
		}

		return "fg";
	}

	/**
	 * Probability that this shot is assisted.
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probAst(p: PlayerGameSim, type: ReturnType<GameSim["pickShotType"]>) {
		return assistedOdds(
			((0.632 * (2 + this.team[this.o].compositeRating.passing)) /
				(2 + this.team[this.d].compositeRating.defense)) *
				g.get("assistFactor"),
			type,
			p.compositeRating,
			this.playersOnCourt[this.o].map((p2) => p2.compositeRating),
		);
	}

	// This runs before an overtime period is played, so all these shots lead to another overtime period, not the end of the game
	checkGameTyingShot() {
		// can assume that the last scoring play tied the game
		const play = this.lastScoringPlay.at(-1);

		if (!play || this.elamActive) {
			return;
		}

		let shotType = "a basket";

		switch (play.type) {
			case "atRim":
			case "tipIn":
			case "putBack":
			case "lowPost":
			case "midRange":
				break;

			case "threePointer":
				shotType = "a three-pointer";
				break;

			case "ft": {
				shotType = "a free throw";

				const prevPlay = this.lastScoringPlay.at(-2);
				if (play && prevPlay) {
					if (prevPlay.team === play.team) {
						switch (prevPlay.type) {
							case "atRim":
							case "tipIn":
							case "putBack":
							case "lowPost":
							case "midRange":
								shotType = "a three-point play";
								break;

							case "threePointer":
								shotType = "a four-point play";
								break;

							case "ft":
								if (
									this.lastScoringPlay.at(-3)?.team === play.team &&
									this.lastScoringPlay.at(-3)?.type === "ft"
								) {
									shotType = "three free throws";
								} else {
									shotType = "two free throws";
								}

								break;

							default:
						}
					}
				}

				break;
			}

			default:
		}

		const team = this.team[play.team];
		const p = play.player;
		let eventText = `<a href="${helpers.leagueUrl(["player", p.id])}">${
			p.name
		}</a> made ${shotType}`;

		if (play.time > 0) {
			eventText += ` with ${formatClock(play.time)} seconds remaining`;
		} else {
			eventText +=
				play.type === "ft" ? " with no time on the clock" : " at the buzzer";
		}

		eventText += ` to force ${helpers.overtimeCounter(
			this.team[0].stat.ptsQtrs.length - this.numPeriods + 1,
		)} overtime`;
		this.clutchPlays.push({
			text: eventText,
			showNotification: team.id === g.get("userTid"),
			pids: [p.id],
			tids: [team.id],
		});
	}

	// This runs after the game ends (except shootout) so it could be a game-tying shot if the game will end in a tie or shootout
	checkGameWinner() {
		if (this.lastScoringPlay.length === 0) {
			return;
		}

		const winner = getWinner([this.team[0].stat, this.team[1].stat])!;
		const loser = winner === 0 ? 1 : 0;
		const finalMargin =
			winner === -1
				? 0
				: this.team[winner].stat.pts - this.team[loser].stat.pts;
		let margin = finalMargin;

		// work backwards from last scoring plays, check if any resulted in a tie-break or lead change
		let pts = 0;
		let shotType = "basket";
		for (let i = this.lastScoringPlay.length - 1; i >= 0; i--) {
			const play = this.lastScoringPlay[i]!;

			switch (play.type) {
				case "atRim":
				case "tipIn":
				case "putBack":
				case "lowPost":
				case "midRange":
					pts = 2;
					break;

				case "threePointer":
					shotType = "three-pointer";
					pts = 3;
					break;

				case "ft":
					// Special handling for free throws
					shotType = "free throw";

					if (i > 0) {
						const prevPlay = this.lastScoringPlay[i - 1]!;

						if (prevPlay.team === play.team) {
							switch (prevPlay.type) {
								// cases where the basket ties the game, and the and-one wins it
								case "atRim":
								case "tipIn":
								case "putBack":
								case "lowPost":
								case "midRange":
									shotType = "three-point play";
									break;

								case "threePointer":
									shotType = "four-point play";
									break;

								default:
							}
						}
					}

					pts = 1;
					break;

				default:
			}

			margin -= winner === -1 || play.team === winner ? pts : -pts;

			if (margin <= 0) {
				const team = this.team[play.team];
				const p = play.player;

				const winningOrTying = winner === -1 ? "game-tying" : "game-winning";

				let eventText = `<a href="${helpers.leagueUrl([
					"player",
					p.id,
				])}">${p.name}</a> made a ${winningOrTying} ${shotType}`;

				if (!this.elamActive) {
					if (play.time > 0) {
						eventText += ` with ${formatClock(play.time)} seconds remaining`;
					} else {
						eventText +=
							play.type === "ft"
								? " with no time on the clock"
								: " at the buzzer";
					}
				}

				if (winner === -1 && this.shootoutRounds > 0) {
					eventText += " to force a shootout";
				}

				this.clutchPlays.push({
					text: eventText,
					showNotification: team.id === g.get("userTid"),
					pids: [p.id],
					tids: [team.id],
				});
				return;
			}
		}
	}

	recordLastScore(teamnum: TeamNum, playernum: PlayerGameSim, type: ShotType) {
		// only record plays in the fourth quarter or overtime...
		if (this.team[0].stat.ptsQtrs.length < this.numPeriods) {
			return;
		}

		// ...in the last 24 seconds...
		if (this.t > 24) {
			return;
		}

		// ...when the lead is 3 or less
		if (Math.abs(this.team[0].stat.pts - this.team[1].stat.pts) > 4) {
			return;
		}

		const currPlay = {
			team: teamnum,
			player: playernum,
			type,
			time: this.t,
		};

		if (!this.lastScoringPlay[0]) {
			this.lastScoringPlay.push(currPlay);
		} else {
			const lastPlay = this.lastScoringPlay[0];

			if (lastPlay.time !== currPlay.time) {
				this.lastScoringPlay = [];
			}

			this.lastScoringPlay.push(currPlay);
		}
	}

	doFt(p: PlayerGameSim, amount: number) {
		// 95% max, a 75 FT rating gets you 90%, and a 25 FT rating gets you 60%
		let ftp =
			g.get("ftAccuracyFactor") * p.compositeRating.shootingFT * 0.6 + 0.45;
		const college = this.college[this.o];
		if (college) {
			const [base, slope] = college.ftFloor;
			ftp = Math.max(ftp, base + slope * p.compositeRating.shootingFT);
		}
		ftp = helpers.bound(ftp, 0, 0.95);

		let outcome: PossessionOutcome | undefined;

		for (let i = 0; i < amount; i++) {
			this.recordStat(this.o, p, "fta");

			const read = i === amount - 1 ? this.readSituation() : undefined;
			const onPurpose =
				read?.last === true &&
				Math.random() < read.situation.missOnPurpose(this.t, read.lead);

			if (!onPurpose && Math.random() < ftp) {
				// Between 60% and 90%
				this.recordStat(this.o, p, "ft");
				this.flowKind = "ft";
				this.flowAst = undefined;
				this.recordStat(this.o, p, "pts");
				this.playByPlay.logEvent({
					type: "ft",
					t: this.o,
					pid: p.id,
					clock: this.t,
				});
				outcome = "ft";
				this.recordLastScore(this.o, p, "ft");

				if (this.elamDone) {
					break;
				}
			} else {
				this.playByPlay.logEvent({
					type: "missFt",
					t: this.o,
					pid: p.id,
					clock: this.t,
				});
				outcome = undefined;
			}
		}

		if (outcome === "ft") {
			this.isClockRunning = false;
		} else {
			this.isClockRunning = true;
			outcome = this.doReb(p, "ft");
		}

		return outcome;
	}

	/**
	 * Personal foul.
	 *
	 * @param {number} t Team (0 or 1, this.o or this.d).
	 */
	doPf(
		info:
			| {
					t: TeamNum;
					type: "pfNonShooting";
					shooter?: undefined;
					fouler?: PlayerGameSim;
					onPurpose?: boolean;
			  }
			| {
					t: TeamNum;
					type: "pfBonus" | "pfFG" | "pfTP" | "pfAndOne";
					shooter: PlayerGameSim;
					fouler?: PlayerGameSim;
					onPurpose?: boolean;
			  },
	) {
		const t = info.t;
		const p = info.fouler ?? this.pickPlayer("fouling", t, 1);
		this.recordStat(t, p, "pf");

		// pfAndOne is handled in the shot event
		if (info.type !== "pfAndOne") {
			const baseLogInformation = {
				t,
				pid: p.id,
				clock: this.t,
				...(info.onPurpose ? { onPurpose: true as const } : {}),
			};
			if (info.type === "pfNonShooting") {
				this.playByPlay.logEvent({
					...baseLogInformation,
					type: info.type,
				});
			} else {
				this.playByPlay.logEvent({
					...baseLogInformation,
					type: info.type,
					pidShooting: info.shooter.id,
				});
			}
		}

		// Foul out
		const foulsNeededToFoulOut = this.foulsNeededToFoulOut;
		if (foulsNeededToFoulOut > 0 && p.stat.pf >= foulsNeededToFoulOut) {
			this.playByPlay.logEvent({
				type: "foulOut",
				t,
				pid: p.id,
				clock: this.t,
			});

			// Force substitutions now
			this.updatePlayersOnCourt({
				shooter: info.shooter,
			});
			this.updateSynergy();
		}

		this.foulsThisQuarter[t] += 1;

		if (this.t <= 2 * 60) {
			this.foulsLastTwoMinutes[t] += 1;
		}
	}

	doReb(shooter: PlayerGameSim, from: MissedFrom) {
		let p;

		if (this.t === 0) {
			return "endOfPeriod";
		}

		this.advanceClockSeconds(uniform(0.1, 0.7));

		if (this.t === 0) {
			return "endOfPeriod";
		}

		if (Math.random() < 0.1) {
			return this.doOutOfBounds(0.1);
		}

		let probDrb =
			(0.75 * (2 + this.team[this.d].compositeRating.rebounding)) /
			(g.get("orbFactor") * (2 + this.team[this.o].compositeRating.rebounding));
		const read = from === "ft" ? undefined : this.readSituation();
		if (read?.last) {
			probDrb = 1 - (1 - probDrb) * read.situation.crash(this.t, read.lead);
		}

		if (probDrb > Math.random()) {
			p = this.pickPlayer("rebounding", this.d, 3);
			this.recordStat(this.d, p, "drb");
			this.playByPlay.logEvent({
				type: "drb",
				t: this.d,
				pid: p.id,
				clock: this.t,
			});
			return "drb" as const;
		}

		this.lastOrbPlayer = this.pickPlayer(
			"rebounding",
			this.o,
			5,
			undefined,
			(ratio, i) =>
				this.playersOnCourt[this.o][i] === shooter
					? ratio * OWN_MISS[from]
					: ratio,
		);
		this.lastOrbFrom = from;
		p = this.lastOrbPlayer;
		this.recordStat(this.o, p, "orb");
		this.playByPlay.logEvent({
			type: "orb",
			t: this.o,
			pid: p.id,
			clock: this.t,
		});
		return "orb" as const;
	}

	/**
	 * Generate an array of composite ratings.
	 *
	 * @param {string} rating Key of this.team[t].player[p].compositeRating to use.
	 * @param {number} t Team (0 or 1, this.or or this.d).
	 * @param {number=} power Power that the composite rating is raised to after the components are linearly combined by  the weights and scaled from 0 to 1. This can be used to introduce nonlinearities, like making a certain stat more uniform (power < 1) or more unevenly distributed (power > 1) or making a composite rating an inverse (power = -1). Default value is 1.
	 * @return {Array.<number>} Array of composite ratings of the players on the court for the given rating and team.
	 */
	ratingArray(
		rating: CompositeRating,
		t: TeamNum,
		power: number,
		array: number[],
	) {
		const foulLimit = rating === "fouling" ? this.getFoulTroubleLimit() : 0;
		const shift = this.college[t]?.pickShift[rating] ?? 0;
		let total = 0;

		// Scale composite ratings
		for (let i = 0; i < this.numPlayersOnCourt; i++) {
			const p = this.playersOnCourt[t][i]!;

			let compositeRating = p.compositeRating[rating] + shift;

			if (rating === "fouling") {
				const pf = p.stat.pf;
				if (pf === foulLimit - 1) {
					compositeRating *= 0.8;
				} else if (pf === foulLimit) {
					compositeRating *= 0.5;
				} else if (pf > foulLimit) {
					compositeRating *= 0.25;
				}
			}

			const value = (compositeRating * this.fatigue(p.energy)) ** power;

			array[i] = value;
			total += value;
		}

		// Set floor (5% of total)
		const floor = 0.05 * total;

		for (let i = 0; i < this.numPlayersOnCourt; i++) {
			if (array[i]! < floor) {
				array[i] = floor;
			}
		}

		return array;
	}

	pickPlayer(
		rating: CompositeRating,
		t: TeamNum,
		power: number,
		exempt?: PlayerGameSim,
		// (his part, who, all of theirs) -> what he counts for this time
		counts?: (ratio: number, i: number, total: number) => number,
	) {
		const ratios = this.ratingArray(rating, t, power, this.ratingArrayCache);
		const playersOnCourt = this.playersOnCourt[t];

		if (counts) {
			let total = 0;
			for (const ratio of ratios) {
				total += ratio;
			}
			for (const [i, ratio] of ratios.entries()) {
				ratios[i] = counts(ratio, i, total);
			}
		}

		if (exempt !== undefined) {
			const index = playersOnCourt.indexOf(exempt);
			if (index >= 0) {
				ratios[index] = 0;
			}
		}

		let sum = 0;
		for (const ratio of ratios) {
			sum += ratio;
		}

		// Special case for all 0 rated players - randomly pick one
		if (sum === 0) {
			const candidates = playersOnCourt.filter((p) => p !== exempt);
			return choice(candidates);
		}

		const rand = Math.random() * sum;

		let runningSum = 0;

		for (let i = 0; i < ratios.length; i++) {
			runningSum += ratios[i]!;
			if (rand < runningSum) {
				return playersOnCourt[i]!;
			}
		}

		return playersOnCourt[0]!;
	}

	/**
	 * Increments a stat (s) for a player (p) on a team (t) by amount (default is 1).
	 *
	 * @param {number} t Team (0 or 1, this.or or this.d).
	 * @param {number} p Integer index of this.team[t].player for the player of interest.
	 * @param {string} s Key for the property of this.team[t].player[p].stat to increment.
	 * @param {number} amt Amount to increment (default is 1).
	 */
	recordStat(
		t: TeamNum,
		p: PlayerGameSim | undefined,
		s: Exclude<Stat, "min">,
		amt: number = 1,
	) {
		if (p !== undefined) {
			if (s === "gp") {
				p.stat[s] = 1;
			} else {
				p.stat[s] += amt;
			}
		}

		if (s !== "gs" && s !== "gp") {
			const teamStat = this.team[t].stat;
			teamStat[s] += amt; // Record quarter-by-quarter scoring too
			this.shiftLog.addStat(t, s, amt);
			const at =
				this.possessionStart === undefined
					? this.elapsed
					: this.possessionStart +
						this.possessionInbound +
						this.possessionLength;
			if (p) {
				this.timelineLog.addStat(p.id, s, at);
			}

			if (s === "pts") {
				teamStat.ptsQtrs[teamStat.ptsQtrs.length - 1] += amt;

				this.shiftLog.addPoints(t, amt);
				this.timelineLog.addPoints(
					t,
					amt,
					at,
					p?.id,
					this.flowKind !== undefined && this.flowKind !== "ft",
				);
				this.flow.addPoints(
					t,
					amt,
					this.team[t].stat.ptsQtrs.length,
					this.t,
					p?.id,
					this.flowKind,
					this.flowAst,
				);

				for (const i of [0, 1] as const) {
					for (let j = 0; j < this.numPlayersOnCourt; j++) {
						const p2 = this.playersOnCourt[i][j]!;
						p2.stat.pm += i === t ? amt : -amt;
					}
				}

				if (
					this.elamActive &&
					(this.team[this.d].stat.pts >= this.elamTarget ||
						this.team[this.o].stat.pts >= this.elamTarget)
				) {
					this.elamDone = true;
				}
			}
		}

		if (this.playByPlay?.active) {
			this.playByPlay.logStat(t, p === undefined ? undefined : p.id, s, amt);
		}
	}
}

export default GameSim;
