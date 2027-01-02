import {
	makeSeededRandom,
	truncGauss,
	uniform,
} from "../../../common/random.ts";
import { inOrder } from "../../../common/whoGuards.ts";
import g from "../../util/g.ts";
import {
	CALLED_WITHIN,
	callsTime,
	COLLEGE_BREAKS,
	LAST_MINUTES,
	NBA_BREAKS,
	tvBreaks,
	type BreakRules,
} from "./breaks.ts";
import {
	boardSeconds,
	FLIGHT,
	goesOut,
	kindOf,
	ownBoardOdds,
	type Miss,
	type MissedFrom,
} from "./boards.ts";
import { Coach } from "./coach.ts";
import {
	BLOCKS,
	FOULS,
	Matchups,
	STEALS,
	tradedAgo,
	type Kind,
	type Won,
} from "./matchups.ts";
import { touchesOf, type Ended, type WonBy } from "./passes.ts";
import type { TeamNum } from "../../../common/types.ts";
import type { FgaType, FgMissType } from "./PlayByPlayLogger.ts";
import {
	ANOTHER_SOONEST,
	byAnother,
	foundInTime,
	keptIt,
	secondChance,
	shotsOffTheGlass,
	threwItHimself,
	type SecondChance,
} from "./secondChance.ts";
import {
	assistedOn,
	timeForOnePass,
	easier,
	liveSoonest,
	liveSeconds,
	liveUsual,
	lookAt,
	ranDown,
	STOLEN_LATER,
	threeOdds,
	twoFrom,
	type Live,
	type Look,
	type PickedShot,
} from "./shotChoice.ts";
import {
	assistedOdds,
	blockedOdds,
	pastTheBlock,
	setUp,
	withOdds,
} from "./shotOdds.ts";
import {
	catcher,
	COURT,
	howLost,
	mayCatch,
	LOST_ON_THROW_IN,
	meantFor,
	otherWay,
	soonKind,
	STARTS_AT,
	thrower,
	throwInLost,
	upFront,
	whereLost,
	type Loss,
	type ThrowInFrom,
} from "./turnovers.ts";
import { getSituation, lateShot, type Situation } from "./situation.ts";
import {
	fouledOn,
	FOULED,
	GOALTENDER,
	goaltended,
	GOES_FOR_IT,
	IN_THE_WAY,
	KEEPS_JUMP,
	looseBallFoul,
	lostOn,
	playStops,
	STOLEN,
	type Began,
	type LooseBall,
	type Stop,
} from "./whistles.ts";
import GameSim, {
	getGarbageTimeRest,
	TIP_IN_ONLY_LIMIT,
	type ClockFactor,
	type PlayerGameSim,
	type PossessionOutcome,
	type ShotType,
} from "./index.ts";

// THE REALISTIC ENGINE (league setting gameSimEngine): the original one
// (index.ts), with what happens on the floor decided the way it does in the
// NBA - fast breaks, own boards put back up, what the score and the clock are
// worth late, who blocks and who sets up which shot. The players, their ratings
// and everything around the decisions (rotations, fatigue, fouls, box score)
// are the original's, so a change to those goes there, and a change to what
// teams do goes here.

// FROM THE BALL WON TO THE SHOT: won live (a defensive board, a steal) the team
// runs with it (shotChoice.ts LIVE). Otherwise it is brought up and played in
// the half court: SET_MEAN is how long that lasts once it is over half court -
// long enough that a game has as many possessions as it would if nobody ran.
const SET_MEAN = 9.15; // [seconds]
const BRING_UP_MEAN = 4; // [seconds]
const FRONTCOURT_MEAN = 6.25; // [seconds] - possessions that start there
const FULL_CLOCK_MEAN = 9.6; // [seconds] - the same, after a timeout or the ball lost there
// (No set is over in under 2 seconds, so they last this much longer than their
// mean, near enough.)
const SET_OVER = 0.6; // [seconds]
// Hurrying it from under their own basket, a shot comes no sooner than about this:
// of the NBA's 326 right after a made free throw with half a minute or less left,
// one in ten by 3.4 and a quarter by 4.5. (Hardly more left: what there is time for.)
const LENGTH_SOONEST = 4; // [seconds]
const LENGTH_TIME = 6; // [seconds]

// Straight back up with an own board (secondChance.ts): a tip, or gathered.
const BACK_UP = {
	tip: { make: 0.52, missAndFoul: 0.058, andOne: 0.027, blocked: 0.27 },
	gather: { make: 0.57, missAndFoul: 0.37, andOne: 0.085, blocked: 1.5 },
};

// When the ball is lost, and when the defense fouls (no shot in it), as parts of
// the time the shot would have taken. The NBA's, 2022-24: 8.2 s in off a
// defensive rebound and 15.2 off a basket (shots 9.5 and 16.5), fouls 6.1 and
// 12.6; after an own board 1.7 s in (shots 4.8).
const LOST_AT = { set: [0.7, 1.1], again: [0, 1] } as const;
const FOULED_AT = { set: [0.3, 1.05], again: [0, 0.8] } as const;
// The original loses it this often, its hands being as good as the defense is
const USUALLY_LOST = 0.14;

// How much a man's drawing fouls counts: more than there (2), as there are fewer
// of them and it is to be worth as much
const DRAWS_FOULS = 2.5;

// The ball is over half court by now, more often than not
const BROUGHT_UP = 5; // [seconds]
// The circles there is a jump ball at, from the baseline of either side [feet]
const CIRCLES = [19, 47, 75];

// A shot this soon after a throw-in is by the man who got it, off that pass
const OFF_THE_THROW_IN = 1.2; // [seconds]

// How far the best passer on the floor stands above the rest of them in
// assists. (Shots he makes for himself are nobody else's assist, so less than
// the 10 it was when every shot was as likely to be passed.)
const PASSER_POWER = 8.7;

// How many of his shots a good shooter takes from three (NBA: 39% of all shots)
const THREES = 0.765;

// Too many players shooting 3s at the high end - scale 0.55-1.0 to 0.55-0.85
const scaleHighThree = (rating: number) =>
	rating > 0.55 ? 0.55 + (rating - 0.55) * (0.3 / 0.45) : rating;

const MISSED_FROM = {
	atRim: "rim",
	lowPost: "post",
	midRange: "mid",
	threePointer: "three",
	putBack: "tip",
	tipIn: "tip",
	ft: "ft",
} as const satisfies Record<ShotType, MissedFrom>;

const tenths = (clock: number) => Math.round(clock * 10) / 10;

// (Play was stopped, whoever had it)
const STOPPED: Ended = { how: "stopped" };
const anybody = () => true;

// The shot clock after a miss of theirs that got to the rim, or a foul with less
// than that on it [seconds]: the NBA's and the colleges'.
const AGAIN = { nba: 14, college: 20 };
const COLLEGE_CLOCK = 30;

// How fast men tire on the floor and recover on the bench, next to the original,
// where they come and go every two minutes: turns here are an NBA team's, seven
// minutes and more. And what halftime is worth [minutes on the bench].
const TIRES = 0.65;
const RECOVERS = 0.5;
const HALFTIME = 5;

// How a trip began, for who has whom (matchups.ts): an own board and it just goes
// on, any other whistle and there is time to find your own.
const WON: Record<string, Won | "same"> = {
	fg: "basket",
	ft: "basket",
	drb: "board",
	stl: "steal",
	orb: "same",
};
// ... and the defense is set this soon, with the ball brought up [seconds]
const SET_IN = 6;

// A set drawn up in a timeout takes this much longer
const DRAWN_UP = 1.3; // [seconds]

// From here on the less tired legs count, the nearer the end of the half - and of
// the game, as fatigue() has it [minutes]
const REST_NEARS = 6;

// A man on the bench is not always at the table by the time of the first of two
// free throws
const READY_AT_ONCE = 0.1;

// Who a shot is for, and how many seconds from the ball won to it, known as it is
// won: live, or an own board played on. Whoever set it up, if known.
type Quick = {
	shooter: PlayerGameSim;
	dt: number;
	passer?: PlayerGameSim;
	alone?: boolean;
};

class RealisticGameSim extends GameSim {
	// What the score, the clock and the ball are worth: everything a team does
	// with the end of a period in mind asks it (see situation.ts).
	situation: Situation;

	// What each man on the floor gets off his own team's misses, as a part of
	// its shots: his other shots are that much fewer (see pickShooter).
	// (Worked out while the game is being set up, so no value here: it would
	// wipe that.)
	declare offTheGlass: [number[], number[]];

	// The miss the last trip ended with, if it did
	missed: Miss | undefined;

	// The ball has been over half court on this trip
	overHalf = false;

	// Where the ball was lost last, and where this trip starts from [feet from the
	// baseline the team with it goes at]
	lostAt: number | undefined;
	startsAt = STARTS_AT.tip;
	// A period begins with a throw-in, unless there was a jump ball
	tippedOff = true;
	// Who won the last jump ball: to somebody else, he can't catch it himself
	jumper: PlayerGameSim | undefined;
	// This trip began with one: from where
	throwInFrom: ThrowInFrom | undefined;

	// What the shot clock starts from: a new trip, and the same team's again
	fullShotClock: number;
	shotClockAgain: number;

	// Each team's coach, and whether he is sending out his five for a new half.
	// (Made in the middle of setting the game up too, if it is picked up partway.)
	declare coaches: [Coach, Coach];
	declare opensHalf: [boolean, boolean];

	// Play last stopped for a timeout, or a period to begin: the clock, the
	// score, and who has called one since this period began
	breakRules: BreakRules;
	tvBreaks: number[];
	lastBreak: { t: number; lead: number };
	calledThisPeriod: TeamNum[] = [];
	atBreak = false;

	// This trip begins out of a timeout
	drawnUp = false;

	// What only the play-by-play tells, and nothing in the game turns on, is drawn
	// from here: the game is the same one with and without it.
	toldRandom: () => number;

	// Who each team's men have on them when it has to defend (matchups.ts)
	matchups: [Matchups<PlayerGameSim>, Matchups<PlayerGameSim>];

	// Fouled under the boards by the side that missed, which is in the penalty:
	// his team has the ball now, and first he shoots two
	atTheLine: PlayerGameSim | undefined;

	constructor(options: ConstructorParameters<typeof GameSim>[0]) {
		super(options);
		this.fullShotClock = this.shotClock;
		this.shotClockAgain = Math.min(
			this.shotClock,
			this.shotClock >= COLLEGE_CLOCK ? AGAIN.college : AGAIN.nba,
		);
		this.hireCoaches();
		const matchups = (t: TeamNum) =>
			new Matchups<PlayerGameSim>(this.college[t]?.pickShift.blocking);
		this.matchups = [matchups(0), matchups(1)];
		this.toldRandom = makeSeededRandom(Math.random() * 2 ** 32);
		this.breakRules =
			(this.college[0] ?? this.college[1]) ? COLLEGE_BREAKS : NBA_BREAKS;
		this.tvBreaks = tvBreaks(this.breakRules, this.quarterLength);
		this.lastBreak = { t: this.t, lead: this.leadOf(0) };
		if (this.overtimes === 0) {
			const { timeouts, lastPeriod } = this.breakRules;
			// (Picked up partway: as many as are usually gone by then.)
			const period = this.team[0].stat.ptsQtrs.length;
			const left = options.soFar
				? Math.min(
						period >= this.numPeriods ? lastPeriod : timeouts,
						Math.round(
							timeouts * (1 - (0.75 * (period - 1)) / this.numPeriods),
						),
					)
				: timeouts;
			this.timeouts = [left, left];
		}
		this.situation = getSituation({
			shotClock: this.shotClock,
			threePointers: g.get("threePointers"),
			twoFactor: g.get("twoPointAccuracyFactor"),
			threeFactor: g.get("threePointAccuracyFactor"),
			ftp: Math.min(0.95, 0.45 + 0.33 * g.get("ftAccuracyFactor")),
		});
	}

	// Real coaches leave their best in longer
	override garbageTimeSettings() {
		return {
			sdPerSqrtTime: 2.8 * Math.sqrt(this.paceFactor),
			sdNoTime: 3.5,
			zStart: 2.25,
			zFull: 5.2,
		};
	}

	override homeCourtAdvantage(homeCourtFactor: number) {
		super.homeCourtAdvantage(homeCourtFactor);

		// What the starters bring to synergy was worked out before this, and goes
		// by the ratings this changed.
		this.synergySkillsCache = new WeakMap();
	}

	hireCoaches() {
		if (!this.coaches) {
			const coach = (t: TeamNum) => {
				const college = this.college[t];
				return new Coach(this.team[t].player, {
					tires: this.fatigueFactor[t] / (0.055 * (college?.fatigueScale ?? 1)),
					playsTheBest: college?.playsTheBest ?? 1,
				});
			};
			this.coaches = [coach(0), coach(1)];
			this.opensHalf = [false, false];
		}
	}

	override pickUp(soFar: Parameters<GameSim["pickUp"]>[0]) {
		this.hireCoaches();
		super.pickUp(soFar);

		const half = this.halfStarts(soFar.period + 1);
		for (const t of [0, 1] as const) {
			const spans = new Map(soFar.teams[t].map((man) => [man.pid, man.spans]));
			this.coaches[t].playedSoFar(
				this.team[t].player.map((p) => spans.get(p.id) ?? []),
				half * this.quarterLength * 60,
				this.elapsed,
			);
		}
	}

	// The first period of the half this one is in: halftime is the long rest
	halfStarts(period: number) {
		const second = Math.ceil(this.numPeriods / 2);
		return period > second && this.numPeriods > 1 ? second : 0;
	}

	// How near the long rest is: 0 while it is out of sight
	restNears(lateGame: boolean) {
		const near = Math.max(0, REST_NEARS - this.t / 60);
		if (lateGame) {
			return this.elamActive ? 2 : near;
		}
		const half =
			this.numPeriods > 1 &&
			this.team[0].stat.ptsQtrs.length === Math.ceil(this.numPeriods / 2);
		return half ? near / 2 : 0;
	}

	leadOf(t: TeamNum) {
		return this.team[t].stat.pts - this.team[t === 0 ? 1 : 0].stat.pts;
	}

	// How the last one ended says nothing about the first possession of this one
	override startPeriod() {
		super.startPeriod();
		this.shotClock = this.fullShotClock;
		this.prevPossessionOutcome = undefined;
		this.tippedOff = false;
	}

	override jumpBall() {
		this.tippedOff = true;
		const t = super.jumpBall();
		const ratios = this.ratingArray("jumpBall", t, 1, this.ratingArrayCache);
		this.jumper = this.playersOnCourt[t][ratios.indexOf(Math.max(...ratios))];
		return t;
	}

	// What is on the shot clock: as much as was left if the ball never got to the
	// rim or there was a whistle, never less than another good look after one, and
	// all of it for a team that has just won it.
	override startTrip() {
		const left = Math.max(0, this.shotClock - this.possessionLength);
		switch (this.prevPossessionOutcome) {
			case "orb":
				this.shotClock = this.missed?.blocked ? left : this.shotClockAgain;
				break;
			case "outOfBoundsDefense":
				this.shotClock =
					this.missed?.blocked === false ? this.shotClockAgain : left;
				break;
			case "nonShootingFoul":
			case "heldBall":
				this.shotClock = Math.max(left, this.shotClockAgain);
				break;
			case "timeout":
				this.shotClock = left;
				break;
			default:
				this.shotClock = this.fullShotClock;
		}

		this.startsAt = this.tripStartsAt();
		this.lostAt = undefined;
	}

	tripStartsAt() {
		switch (this.prevPossessionOutcome) {
			case undefined:
				return this.tippedOff ? STARTS_AT.tip : STARTS_AT.ownBasket;
			case "orb":
				return STARTS_AT.ownBoard;
			case "drb":
				return STARTS_AT.board;
			case "heldBall":
				return this.lostAt!;
			case "stl":
			case "outOfBoundsOffense":
				return this.lostAt === undefined
					? STARTS_AT.ownBasket
					: otherWay(this.lostAt);
			case "nonShootingFoul":
				return STARTS_AT.side;
			case "outOfBoundsDefense":
				return this.overHalf ? STARTS_AT.side : STARTS_AT.ownBasket;
			case "timeout":
				return this.timeoutAdvancesBall() ? STARTS_AT.side : this.startsAt;
			default:
				return STARTS_AT.ownBasket;
		}
	}

	// Is this trip thrown in, and by whom to whom? (The next line of the
	// play-by-play says so, for who watches it.)
	throwIn() {
		const won = this.prevPossessionOutcome;
		this.throwInFrom =
			won === "drb" ||
			won === "stl" ||
			won === "orb" ||
			won === "heldBall" ||
			(won === undefined && this.tippedOff) ||
			this.numPlayersOnCourt === 1
				? undefined
				: won === "fg" || won === "ft"
					? "basket"
					: upFront(this.startsAt)
						? "front"
						: "ownEnd";
		if (this.throwInFrom && this.playByPlay.active) {
			this.threwItIn(
				thrower(
					this.throwInFrom,
					this.playersOnCourt[this.o],
					undefined,
					this.toldRandom,
				),
			);
		}
	}

	// Who has whom on this trip
	matchUp() {
		const ours = this.playersOnCourt[this.d];
		const theirs = this.playersOnCourt[this.o];
		const won = WON[this.prevPossessionOutcome ?? "tip"] ?? "dead";
		const matchups = this.matchups[this.d];
		matchups.begin(ours, theirs, won === "same" ? undefined : won);
		this.sayGuards();
	}

	// (The next line of the play-by-play says so, for who watches it.)
	sayGuards() {
		if (this.playByPlay.active) {
			const ours = this.playersOnCourt[this.d];
			const { now } = this.matchups[this.d];
			this.playByPlay.guards = inOrder(
				this.playersOnCourt[this.o].map((p, i) => [p.id, ours[now[i]!]!.id]),
			);
		}
	}

	// It comes to something with him: two of the defense may have traded by now
	comesTo(p: PlayerGameSim, look: Look, passer?: PlayerGameSim) {
		const theirs = this.playersOnCourt[this.o];
		const set = upFront(this.startsAt) ? 0 : SET_IN * (1 - look.early);
		const seconds = Math.max(0, this.possessionLength - set);
		const traded = this.matchups[this.d].trades(
			theirs.indexOf(p),
			look.early,
			seconds,
			passer ? theirs.indexOf(passer) : -1,
		);
		if (traded !== undefined && this.playByPlay.active) {
			this.sayGuards();
			const ago = tradedAgo(look.early, seconds, this.toldRandom);
			if (ago !== undefined) {
				this.playByPlay.switched = [
					p.id,
					theirs[traded]!.id,
					tenths(this.t + ago),
				];
			}
		}
	}

	// Who had the ball from when this trip began till now, it having come to
	// something (see passes.ts). (The next line of the play-by-play says so, for
	// who watches it.)
	sayTouches(
		ended: Ended,
		endsWith: (p: PlayerGameSim) => boolean,
		passer?: PlayerGameSim,
	) {
		if (!this.playByPlay.active) {
			return;
		}

		const five = this.playersOnCourt[this.o];
		const last = this.prevPossessionOutcome;
		const won: WonBy =
			this.throwInFrom === "basket"
				? "basket"
				: last === "drb"
					? "board"
					: last === "orb"
						? "ownBoard"
						: last === "stl"
							? "steal"
							: "dead";
		const seconds = this.possessionLength;

		// Who began with it
		const { thrownIn } = this.playByPlay;
		const thrower = thrownIn && five.find((p) => p.id === thrownIn[0]);
		const first =
			thrownIn && seconds < OFF_THE_THROW_IN
				? thrownIn[1]
				: last === "orb"
					? this.lastOrbPlayer?.id
					: last === "drb" || last === "stl"
						? this.wonBy?.id
						: undefined;
		const jumper =
			(last === undefined && this.tippedOff) ||
			last === "heldBall" ||
			last === "stl"
				? five.find((p) => p === this.jumper)
				: undefined;
		const begins = jumper
			? undefined
			: five.some((p) => p.id === first)
				? five.map((p) => (p.id === first ? 1 : 0))
				: this.throwInFrom && thrownIn
					? mayCatch(this.throwInFrom, five, thrower)
					: undefined;

		const touches = touchesOf({
			won,
			ended,
			five,
			begins,
			jumper: jumper && five.indexOf(jumper),
			thrower: thrower && five.indexOf(thrower),
			passer: passer && five.indexOf(passer),
			endsWith: (i) => endsWith(five[i]!),
			seconds,
			random: this.toldRandom,
		});
		this.playByPlay.touches = touches.map(({ man, at }) => [
			five[man]!.id,
			tenths(this.t + seconds - at),
		]);
		if (thrownIn) {
			thrownIn[1] = five[touches[0]!.man]!.id;
		}
	}

	// The man on him
	hisMan(p: PlayerGameSim): PlayerGameSim | undefined {
		const at = this.playersOnCourt[this.o].indexOf(p);
		return this.playersOnCourt[this.d][this.matchups[this.d].now[at] ?? -1];
	}

	// Who does it to him: one of theirs, his own man this much likelier
	pickOnHim(
		rating: Parameters<GameSim["pickPlayer"]>[0],
		{ his, power }: { his: number; power: number },
		p: PlayerGameSim,
		counts = (ratio: number, _p2: PlayerGameSim) => ratio,
	) {
		const man = this.hisMan(p);
		const five = this.playersOnCourt[this.d];
		return this.pickPlayer(rating, this.d, power, undefined, (ratio, i) =>
			counts(five[i] === man ? ratio * his : ratio, five[i]!),
		);
	}

	override whoBlocks(p: PlayerGameSim, type: ShotType) {
		return this.pickOnHim("blocking", BLOCKS[type as Kind], p);
	}

	override whoFouls(p: PlayerGameSim) {
		return this.pickOnHim("fouling", FOULS.shot, p);
	}

	override whoIsDunkedOn(p: PlayerGameSim) {
		return this.whoBlocks(p, "atRim");
	}

	threwItIn(throws: PlayerGameSim, catches?: PlayerGameSim) {
		if (this.throwInFrom && this.playByPlay.active) {
			const five = this.playersOnCourt[this.o];
			this.playByPlay.thrownIn = [
				throws.id,
				(catches ?? catcher(this.throwInFrom, five, throws, this.toldRandom))
					.id,
			];
		}
	}

	// He did something with it right off the throw-in: then it was thrown to him
	rightOffTheThrowIn(p: PlayerGameSim, passer?: PlayerGameSim) {
		if (
			this.throwInFrom &&
			this.playByPlay.active &&
			this.possessionLength < OFF_THE_THROW_IN
		) {
			this.threwItIn(
				passer ??
					thrower(
						this.throwInFrom,
						this.playersOnCourt[this.o],
						p,
						this.toldRandom,
					),
				p,
			);
		}
	}

	override simRegulation() {
		if (!this.pickedUp) {
			this.logTimeouts();
		}
		super.simRegulation();
	}

	override doSubstitutionsIfDeadBall(
		info: Parameters<GameSim["doSubstitutionsIfDeadBall"]>[0],
	) {
		this.updateGarbageTime();
		this.drawnUp = false;

		let atBreak;
		if (info.type === "newPeriod") {
			const period = this.team[0].stat.ptsQtrs.length;
			const half =
				this.overtimes === 0 && this.halfStarts(period) === period - 1;
			if (half) {
				for (const { player } of this.team) {
					for (const p of player) {
						this.rest(p, HALFTIME);
					}
				}
				this.opensHalf = [true, true];
				this.coaches[0].halftime(this.elapsed);
				this.coaches[1].halftime(this.elapsed);
			}
			if (this.overtimes === 0 && period === this.numPeriods) {
				this.atMost(this.breakRules.lastPeriod);
			}
			this.calledThisPeriod = [];
			this.lastBreak = { t: this.t, lead: this.leadOf(0) };
			atBreak = true;
		} else {
			const outcome = this.prevPossessionOutcome;
			const whistle =
				outcome === "outOfBoundsDefense" ||
				outcome === "outOfBoundsOffense" ||
				outcome === "nonShootingFoul" ||
				outcome === "tov";
			atBreak =
				outcome === "timeout" ||
				((whistle || outcome === "fg") && this.callsTime(whistle, this.d));
			if (!atBreak && !whistle && !info.injuries) {
				return;
			}
			this.drawnUp = atBreak;
		}
		this.makeChanges(atBreak);
	}

	override tire(p: PlayerGameSim, min: number, t: TeamNum) {
		super.tire(p, min * TIRES, t);
	}

	override rest(p: PlayerGameSim, min: number) {
		super.rest(p, min * RECOVERS);
	}

	makeChanges(atBreak: boolean, shooter?: PlayerGameSim) {
		this.atBreak = atBreak;
		if (this.updatePlayersOnCourt({ shooter })) {
			this.updateSynergy();
		}
	}

	// Nobody has more than this many timeouts left now
	atMost(timeouts: number) {
		if (this.timeouts[0] > timeouts || this.timeouts[1] > timeouts) {
			this.timeouts = [
				Math.min(timeouts, this.timeouts[0]),
				Math.min(timeouts, this.timeouts[1]),
			];
			this.logTimeouts();
		}
	}

	// Play has stopped (a whistle), or a basket has gone in: does it stop for a
	// timeout? (See breaks.ts. With the ball and two minutes or less left, a team
	// has more to gain from one: see situation.ts timeout.)
	callsTime(whistle: boolean, withBall: TeamNum) {
		const last = this.team[0].stat.ptsQtrs.length >= this.numPeriods;
		if (this.elamActive || (last && this.t <= 120)) {
			return false;
		}
		const { tvCharged, lastMinutes } = this.breakRules;

		const marks = this.overtimes > 0 ? [] : this.tvBreaks;
		const owes = (mark: number, i: number) =>
			tvCharged
				? this.calledThisPeriod.length <= i
				: this.lastBreak.t > mark + 30;
		const owed = marks.some((mark, i) => this.t < mark && owes(mark, i));
		const saved = last && this.t <= LAST_MINUTES;
		if (saved && !owed) {
			this.atMost(lastMinutes);
		}

		if (whistle && owed) {
			// Television's: the home team's to pay for, or whoever didn't pay for
			// the period's first
			if (!tvCharged) {
				this.stopFor(withBall, true);
				return true;
			}
			const pays = this.calledThisPeriod[0] === 0 ? 1 : 0;
			const caller = this.timeouts[pays] > 0 ? pays : pays === 0 ? 1 : 0;
			if (this.timeouts[caller] > 0) {
				this.stopFor(caller);
				return true;
			}
			return false;
		}

		const soon =
			!owed &&
			marks.some(
				(mark, i) => this.t >= mark && this.t < mark + 60 && owes(mark, i),
			);
		const game = this.numPeriods * this.quarterLength * 60;
		for (const t of whistle
			? ([withBall, withBall === 0 ? 1 : 0] as const)
			: [withBall]) {
			const has = this.timeouts[t];
			if (
				has > 0 &&
				Math.random() <
					callsTime({
						lost: (t === 0 ? 1 : -1) * (this.lastBreak.lead - this.leadOf(0)),
						since: this.lastBreak.t - this.t,
						left: this.t,
						owed,
						soon,
						lastPeriod: last,
						whistle,
						has,
						of: this.breakRules.timeouts,
						played: this.elapsed / game,
						spare:
							last && !saved && this.t < LAST_MINUTES + 60 && has > lastMinutes,
					})
			) {
				if (!whistle && this.isClockRunning) {
					// (The clock runs on till it is called)
					const seconds = Math.min(this.t / 2, uniform(0, CALLED_WITHIN));
					this.t -= seconds;
					this.updatePlayingTime(seconds);
				}
				this.stopFor(t);
				return true;
			}
		}
		return false;
	}

	stopFor(t: TeamNum, official = false) {
		if (!official) {
			this.timeouts[t] -= 1;
			this.logTimeouts();
			this.calledThisPeriod.push(t);
		}
		this.isClockRunning = false;
		this.lastBreak = { t: this.t, lead: this.leadOf(0) };
		this.playByPlay.logEvent({
			type: "timeout",
			clock: this.t,
			t,
			numLeft: this.timeouts[t],
			advancesBall: false,
			...(official ? { official: true as const } : {}),
		});
	}

	override beforeFreeThrow(shooter: PlayerGameSim, i: number, amount: number) {
		const stops = i === 0 && this.callsTime(true, this.o);
		if (
			stops ||
			i === amount - 1 ||
			(i === 0 && Math.random() < READY_AT_ONCE)
		) {
			// What has been played of this is the men's who played it
			const played = this.possessionInbound + this.possessionLength;
			this.updatePlayingTime(played - this.minutesIn);
			this.minutesIn = played;
			this.updateGarbageTime();
			this.makeChanges(stops, shooter);
		}
	}

	override coachChanges(
		t: TeamNum,
		{
			foulLimit,
			lateGame,
			planned,
			recordStarters,
			restLevel,
			shooter,
		}: Parameters<GameSim["coachChanges"]>[1],
	) {
		if (recordStarters) {
			return;
		}

		const now = this.playersOnCourt[t];
		const coach = this.coaches[t];
		coach.settle(this.elapsed, now);
		const opens = this.opensHalf[t];
		this.opensHalf[t] = false;
		if (planned) {
			return;
		}

		// What each man is worth to him now. The one that is hurt or has fouled out
		// can't play - unless there is nobody else.
		const players = this.team[t].player;
		const out = (p: PlayerGameSim, foulsToo: boolean) =>
			p.injured ||
			(foulsToo &&
				this.foulsNeededToFoulOut > 0 &&
				p.stat.pf >= this.foulsNeededToFoulOut);
		let canPlay = 0;
		for (const p of players) {
			canPlay += out(p, true) ? 0 : 1;
		}
		const foulsToo = canPlay >= this.numPlayersOnCourt;
		let reserve = 0;
		const worth = players.map((p) => {
			if (out(p, foulsToo)) {
				return -Infinity;
			}
			const isStarter = p.stat.gs > 0;
			const rest =
				restLevel *
				getGarbageTimeRest(isStarter, reserve, this.numPlayersOnCourt - 1);
			if (!isStarter) {
				reserve += 1;
			}
			return (
				(this.allStarGame ? 1 : p.ptModifier) *
				(1 - rest) *
				this.getFoulTroubleFactor(p, foulLimit)
			);
		});

		const starters = opens ? players.filter((p) => p.stat.gs > 0) : [];
		const five = coach.changes({
			on: starters.length === now.length ? starters : now,
			worth,
			stop: opens ? "opening" : this.atBreak ? "break" : "whistle",
			stays: t === this.o ? shooter : this.atTheLine,
			restNears: this.restNears(lateGame),
		});

		const off = now.filter((p) => !five.includes(p));
		const on = five.filter((p) => !now.includes(p));
		for (const [i, p] of on.entries()) {
			const gone = off[i]!;
			now[now.indexOf(gone)] = p;
			p.courtTime = 0;
			p.benchTime = 0;
			gone.courtTime = 0;
			gone.benchTime = 0;
		}
		return { pids: on.map((p) => p.id), pidsOff: off.map((p) => p.id) };
	}

	override updateSynergy() {
		const offTheGlass = (t: 0 | 1) =>
			shotsOffTheGlass(
				this.ratingArray("rebounding", t, 5, []),
				this.playersOnCourt[t].map(
					(p) =>
						p.compositeRating.shootingAtRim +
						(this.college[t]?.twoShift.atRim ?? 0),
				),
			);
		this.offTheGlass = [offTheGlass(0), offTheGlass(1)];

		super.updateSynergy();
	}

	// Where the team with the ball stands, when the horn is what ends it: how far
	// ahead it is, whether this is the last period, and what that is worth.
	readSituation() {
		if (this.elamActive) {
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

	override getClockFactor(): ClockFactor {
		const clockFactor = super.getClockFactor();
		if (
			clockFactor === "intentionalFoul" ||
			clockFactor === "runOutClock" ||
			!this.readSituation()
		) {
			return clockFactor;
		}

		// (The rest is in when the shot goes up, see getPossessionOutcome)
	}

	override shouldIntentionalFoul() {
		const read = this.readSituation();
		if (!read) {
			return super.shouldIntentionalFoul();
		}

		return (
			read.last &&
			this.t > 0.3 &&
			this.getNumFoulsUntilBonus() <= 10 &&
			Math.random() < read.situation.foul(this.t, read.lead)
		);
	}

	// How this trip began, for what stops one short (see whistles.ts)
	began(): Began {
		switch (this.prevPossessionOutcome) {
			case "orb":
				return "ownBoard";
			case "stl":
				return "stl";
			case "nonShootingFoul":
			case "outOfBoundsDefense":
			case "heldBall":
				return "kept";
			default:
				return "fresh";
		}
	}

	override probTov() {
		return lostOn(
			this.began(),
			super.probTov(),
			USUALLY_LOST * g.get("turnoverFactor"),
		);
	}

	override probStl() {
		return super.probStl() * STOLEN;
	}

	override probNonShootingFoul() {
		return super.probNonShootingFoul() * FOULED[this.began()];
	}

	override getPossessionOutcome(clockFactor: ClockFactor): PossessionOutcome {
		const fouled = this.atTheLine;
		if (fouled) {
			this.atTheLine = undefined;
			this.overHalf = true;
			return this.doFt(
				this.playersOnCourt[this.o].includes(fouled)
					? fouled
					: this.pickPlayer("usage", this.o, 1),
				2,
			);
		}

		this.throwIn();
		this.matchUp();

		// If winning at end of game, just run out the clock
		if (clockFactor === "runOutClock") {
			this.advanceClockSeconds(Infinity);
			this.sayTouches(STOPPED, anybody);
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
		this.missed = undefined;
		if (again?.up) {
			return this.takeShot(
				this.lastOrbPlayer!,
				clockFactor,
				true,
				false,
				again,
			);
		}

		// With not much time on the clock at the end of a quarter, possession might end with the clock running out
		if (this.t <= 6 && !tipInFromOutOfBounds) {
			if (this.t <= 0.1 || Math.random() > (this.t / 8) ** (1 / 6)) {
				const period = this.team[this.o].stat.ptsQtrs.length;
				const pointDifferential =
					this.team[this.o].stat.pts - this.team[this.d].stat.pts;
				this.advanceClockSeconds(Infinity);
				this.sayTouches(STOPPED, anybody);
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
			((this.prevPossessionOutcome === "outOfBoundsDefense" ||
				this.prevPossessionOutcome === "heldBall") &&
				this.overHalf) ||
			(this.prevPossessionOutcome === "outOfBoundsOffense" &&
				upFront(this.startsAt)) ||
			(this.prevPossessionOutcome === "timeout" && timeoutAdvancesBall);
		this.overHalf = possessionStartsInFrontcourt;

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
				this.playByPlay.tripBegins();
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
				const loss = this.losesIt();
				let dt;
				if (loss.seconds !== undefined) {
					dt = loss.seconds;
				} else if (
					plan?.seconds !== undefined &&
					clockFactor !== "intentionalFoul"
				) {
					dt = Math.max(
						Math.min(1, this.t / 2),
						plan.seconds * Math.sqrt(Math.random()),
					);
				} else if (this.t < 8 || clockFactor === "intentionalFoul") {
					dt = uniform(0.1, Math.min(this.t, 5));
				} else {
					dt = this.partOfTrip(
						LOST_AT.set,
						plan?.quick?.dt ?? this.liveSeconds(),
						clockFactor,
						false,
						loss,
					);
				}
				return this.lose(loss, dt);
			}
		}

		const run = plan ? plan.quick : again ? this.playedOn(again) : this.runIt();
		const shooter = plan?.shooter ?? run?.shooter ?? this.pickShooter();

		// Something stops it, and they keep it or jump for it
		const stop =
			clockFactor === "intentionalFoul" || this.t < 2 || tipInFromOutOfBounds
				? undefined
				: playStops();
		if (stop) {
			const dt = this.partOfTrip(
				again ? FOULED_AT.again : FOULED_AT.set,
				run?.dt ?? plan?.seconds,
				clockFactor,
				possessionStartsInFrontcourt,
			);
			return this.stops(stop, shooter, dt);
		}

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
						this.sayTouches(STOPPED, anybody);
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
						run?.dt,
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

			// (On purpose, it is the man with the ball they foul)
			if (onPurpose) {
				this.rightOffTheThrowIn(shooter);
			}
			this.sayTouches(STOPPED, onPurpose ? (p) => p === shooter : anybody);

			if (inBonus) {
				const fouler = this.pickOnHim("fouling", FOULS.other, shooter);
				this.doPf({ t: this.d, type: "pfBonus", shooter, fouler, onPurpose });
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
		if (!possessionStartsInFrontcourt && !run) {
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
		return this.takeShot(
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
					? this.upFrontMean()
					: SET_MEAN + (this.drawnUp ? DRAWN_UP : 0);
	}

	// ... and when it starts there: what is left of it, or all of a new one
	upFrontMean() {
		const began = this.prevPossessionOutcome;
		return began === "timeout" || began === "outOfBoundsOffense"
			? FULL_CLOCK_MEAN
			: FRONTCOURT_MEAN;
	}

	// Something ends the trip before the shot (a turnover, a foul): how many
	// seconds in. A part of what the shot would have taken (`live`, with the ball
	// won live) - quick on the run, late in a set.
	partOfTrip(
		[from, to]: readonly [number, number],
		live: number | undefined,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		{ when, soonest }: Pick<Loss, "when" | "soonest"> = {
			when: 1,
			soonest: 0.3,
		},
	) {
		const latest = Math.min(
			this.t - 0.1,
			this.shotClock - this.possessionLength,
		);
		const shot =
			live ??
			(possessionStartsInFrontcourt ? 0 : uniform(2, 6)) +
				truncGauss(
					this.setMean(clockFactor, possessionStartsInFrontcourt),
					5,
					2,
				);
		return Math.min(
			latest,
			Math.max(0.3, soonest, shot * when * uniform(from, to)),
		);
	}

	// The ball is going to be lost on this trip: by whom and how (turnovers.ts).
	// `seconds`: and when, if that is settled with it.
	losesIt(inbounder?: PlayerGameSim): Loss & {
		p: PlayerGameSim;
		stolen: boolean;
		seconds?: number;
		throwsIn?: true;
	} {
		const from = this.throwInFrom;
		const five = this.playersOnCourt[this.o];
		if (from && (inbounder || Math.random() < LOST_ON_THROW_IN[from])) {
			const p = inbounder ?? thrower(from, five);
			const stolen = this.probStl() > Math.random();
			this.threwItIn(p);
			const loss = throwInLost(from, stolen);
			return {
				...loss,
				p,
				stolen,
				seconds: stolen ? Math.min(this.t / 2, uniform(0.1, 1)) : 0,
				throwsIn: true,
			};
		}

		const p = this.pickPlayer("turnovers", this.o, 2);
		const stolen = this.probStl() > Math.random();
		const shotClock = this.shotClock - this.possessionLength;
		const loss = howLost({
			p,
			five,
			stolen,
			latest: Math.min(this.t - 0.1, shotClock),
			runsOut: this.t > shotClock + 0.1,
			fouls: this.whistles(),
		});
		return {
			...loss,
			p,
			stolen,
			seconds: loss.kind === "shotClock" ? shotClock : undefined,
		};
	}

	lose(
		{
			p,
			kind: how,
			out,
			stolen,
			throwsIn,
		}: ReturnType<RealisticGameSim["losesIt"]>,
		seconds: number,
	) {
		if (how === "shotClock") {
			// (To its very end, however fast the league plays)
			this.t -= seconds;
			this.possessionLength += seconds;
		} else {
			this.advanceClockSeconds(seconds);
		}

		this.comesTo(p, this.look());
		const five = this.playersOnCourt[this.o];
		this.recordStat(this.o, p, "tov");
		const kind = soonKind(how, this.possessionLength);
		if (!throwsIn) {
			// (Called for a screen, or in the lane too long, he is without it)
			const without = kind === "screen" || kind === "threeSeconds";
			if (!without) {
				this.rightOffTheThrowIn(p);
			}
			this.sayTouches({ how: "lost" }, (p2) => (p2 === p) !== without);
		}
		const spot = whereLost(kind, this.possessionLength, this.startsAt);
		this.lostAt = spot[0];
		const to =
			kind === "badPass" && five.length > 1 ? meantFor(p, five) : undefined;
		const said = { kind, spot, ...(to ? { pidTo: to.id } : undefined) };

		if (stolen) {
			const catchers = to && this.hisMan(to);
			const thief = to
				? this.pickOnHim("stealing", STEALS.badPass, p, (ratio, p2) =>
						p2 === catchers ? ratio * STEALS.badPass.catchers : ratio,
					)
				: this.pickOnHim("stealing", STEALS.lostBall, p);
			this.wonBy = thief;
			this.jumper = undefined;
			this.recordStat(this.d, thief, "stl");
			this.playByPlay.logEvent({
				type: "stl",
				t: this.d,
				pid: thief.id,
				pidTov: p.id,
				outOfBounds: false,
				clock: this.t,
				...said,
			});
			return "stl" as const;
		}

		this.isClockRunning = false;
		this.playByPlay.logEvent({
			type: "tov",
			t: this.o,
			pid: p.id,
			outOfBounds: out,
			clock: this.t,
			...said,
		});
		if (kind === "charge" || kind === "screen") {
			// His foul, but none of his team's towards the bonus
			this.recordStat(this.o, p, "pf");
			this.foulsOut(this.o, p);
		}
		return "outOfBoundsOffense" as const;
	}

	// Play stops with nobody having lost it (see whistles.ts)
	stops(stop: Stop, p: PlayerGameSim, seconds: number): PossessionOutcome {
		this.advanceClockSeconds(seconds);
		this.overHalf ||= this.possessionLength > BROUGHT_UP;
		if (stop === "heldBall" && this.numPlayersOnCourt > 1) {
			this.sayTouches({ how: "lost" }, (p2) => p2 === p);
			return this.heldBall(p);
		}
		this.sayTouches(STOPPED, anybody);
		if (stop === "kicked" && this.overHalf) {
			this.isClockRunning = false;
			this.playByPlay.logEvent({
				type: "outOfBounds",
				on: "defense",
				t: this.d,
				clock: this.t,
				pidKicked: this.pickPlayer("blocking", this.d, 2).id,
			});
			// (As after a foul: in from the side, and time for another good look)
			return "nonShootingFoul";
		}
		return this.doOutOfBounds(1);
	}

	// Tied up with it, and the two of them jump for it at the nearest circle
	heldBall(p: PlayerGameSim): PossessionOutcome {
		const by = this.pickOnHim("stealing", { ...STEALS.lostBall, power: 2 }, p);
		const spot = whereLost("lostBall", this.possessionLength, this.startsAt);
		const near = (circle: number) => Math.abs(circle - spot[0]);
		this.lostAt = CIRCLES.toSorted((a, b) => near(a) - near(b))[0]!;
		const kept =
			Math.random() <
			withOdds(
				KEEPS_JUMP,
				(p.compositeRating.jumpBall / by.compositeRating.jumpBall) ** 3,
			);
		this.playByPlay.logEvent({
			type: "heldBall",
			t: this.o,
			pid: p.id,
			pidBy: by.id,
			spot,
			clock: this.t,
		});
		if (!kept) {
			this.recordStat(this.o, p, "tov");
			this.recordStat(this.d, by, "stl");
		}
		const [won, lost] = kept ? [p, by] : [by, p];
		this.jumper = won;
		this.playByPlay.logEvent({
			type: "jumpBall",
			t: kept ? this.o : this.d,
			pid: won.id,
			pid2: lost.id,
			clock: this.t,
			circle: kept ? this.lostAt : COURT - this.lostAt,
		});
		if (kept) {
			this.overHalf = upFront(this.lostAt);
			return "heldBall";
		}
		this.wonBy = by;
		return "stl";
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
				(this.college[this.o]?.twoShift.atRim ?? 0),
			this.t,
			Math.min(this.shotClock, this.t - 0.1),
			this.missed,
		);
	}

	// An own board played on: who shoots, and off whose pass.
	playedOn({ dt: soon }: SecondChance): Quick {
		const rebounder = this.lastOrbPlayer!;
		if (this.numPlayersOnCourt === 1 || Math.random() < keptIt(soon)) {
			return { shooter: rebounder, dt: soon, alone: true };
		}
		const dt = Math.min(
			byAnother(soon),
			Math.max(soon, Math.min(this.shotClock, this.t - 0.1)),
		);
		if (Math.random() < threwItHimself(dt)) {
			return {
				shooter: this.pickShooter(0, rebounder),
				passer: rebounder,
				dt,
			};
		}
		const shooter = this.pickShooter();
		const passer =
			Math.random() < foundInTime(dt)
				? this.pickPlayer("passing", this.o, PASSER_POWER, shooter)
				: undefined;
		return { shooter, passer, dt };
	}

	// How tightly it is called, where the ratings have no say in it: 1 is today's
	// NBA. (A college has more of the other fouls for its lower ratings, not for
	// its officials.)
	whistles() {
		return this.allStarGame ? 0.4 : Math.min(1, g.get("foulRateFactor"));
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
		read: NonNullable<ReturnType<RealisticGameSim["readSituation"]>>,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		timed: boolean,
		again: SecondChance | undefined,
	): { shooter: PlayerGameSim; seconds?: number; quick?: Quick } {
		const stars = read.last ? read.situation.stars(this.t, read.lead) : 0;
		const quick = again && this.playedOn(again);
		const live = quick ? undefined : this.wonLive();

		const mean =
			SET_OVER +
			(!possessionStartsInFrontcourt
				? BRING_UP_MEAN + SET_MEAN + (this.drawnUp ? DRAWN_UP : 0)
				: this.upFrontMean());
		const seconds = timed
			? read.situation.shotTime({
					t: this.t,
					lead: read.lead,
					last: read.last,
					soonest: live
						? liveSoonest(otherWay(this.startsAt)) + 0.5
						: again
							? ANOTHER_SOONEST
							: possessionStartsInFrontcourt
								? 1
								: this.t > LENGTH_TIME
									? LENGTH_SOONEST
									: 3,
					latest: Math.min(this.shotClock - 1, this.t - 0.1),
					mean,
					sd: 5,
					usual:
						live &&
						((after) => liveUsual(live, after, otherWay(this.startsAt))),
					goesOn: quick?.dt,
				})
			: undefined;
		if (seconds === undefined || seconds === quick?.dt) {
			const run = quick ?? this.runIt(stars);
			return { shooter: run?.shooter ?? this.pickShooter(stars), quick: run };
		}

		return {
			shooter: live
				? this.liveShooter(live, seconds, stars)
				: (quick?.shooter ?? this.pickShooter(stars)),
			seconds,
		};
	}

	// The ball won live, with time to do something with it: how.
	wonLive(): Live | undefined {
		const won = this.prevPossessionOutcome;
		return (won === "drb" || won === "stl") && this.t >= 4 ? won : undefined;
	}

	// ... how many seconds to the shot,
	liveSeconds() {
		const live = this.wonLive();
		return (
			live &&
			liveSeconds(
				live,
				Math.min(this.shotClock, this.t - 0.3),
				otherWay(this.startsAt),
			)
		);
	}

	// ... whose it is,
	liveShooter(live: Live, seconds: number, stars = 0) {
		const thief = this.wonBy;
		return live === "stl" &&
			thief &&
			this.playersOnCourt[this.o].includes(thief) &&
			Math.random() < ranDown(seconds, otherWay(this.startsAt))
			? thief
			: this.pickShooter(stars);
	}

	// ... and both.
	runIt(stars = 0): Quick | undefined {
		const live = this.wonLive();
		if (live) {
			const dt = this.liveSeconds()!;
			return { shooter: this.liveShooter(live, dt, stars), dt };
		}
	}

	// What a shot right now is up against (see shotChoice.ts)
	look(): Look {
		const won = this.prevPossessionOutcome;
		const live = won === "drb" || won === "stl";
		return lookAt({
			sinceWon:
				live || (won === "fg" && this.possessionInbound > 0)
					? Math.max(
							0,
							this.possessionInbound +
								this.possessionLength -
								(won === "stl" ? STOLEN_LATER : 0),
						)
					: undefined,
			sinceOwnBoard: won === "orb" ? this.possessionLength : undefined,
			shotClock: this.shotClock - this.possessionLength,
		});
	}

	// The shot he goes for: what the play gives him, and what he is good at.
	pickShotType(p: PlayerGameSim, look: Look): PickedShot {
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
			THREES * shootingThreePointerScaled2 * g.get("threePointTendencyFactor");
		const read = this.readSituation();
		if (read?.last && probThree < 1) {
			const need = read.situation.three(this.t, read.lead);
			probThree = (probThree * need) / (1 - probThree + probThree * need);
		}
		const threes = threeOdds(look);
		if (probThree < 1) {
			probThree = (probThree * threes) / (1 - probThree + probThree * threes);
		}
		if (Math.random() < probThree) {
			return "threePointer";
		}

		// Synergy makes easy shots either more likely or less likely
		const synergy =
			this.synergyFactor *
			(this.team[this.o].synergy.off - this.team[this.d].synergy.def);
		const shift = this.college[this.o]?.twoShift;
		return twoFrom(look, {
			atRim: p.compositeRating.shootingAtRim + synergy + (shift?.atRim ?? 0),
			lowPost:
				p.compositeRating.shootingLowPost + synergy + (shift?.lowPost ?? 0),
			midRange: p.compositeRating.shootingMidRange + (shift?.midRange ?? 0),
		});
	}

	getShotOdds({
		currentFatigue,
		p,
		passer,
		tipInFromOutOfBounds,
		up,
		canBePassedIt,
	}: {
		currentFatigue: number;
		p: PlayerGameSim;
		passer: PlayerGameSim | undefined;
		tipInFromOutOfBounds: boolean;
		up: SecondChance["up"];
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
		const look = this.look();
		const picked = forceThreePointer
			? "threePointer"
			: this.pickShotType(p, look);
		const ofBaskets = canBePassedIt ? this.probAssisted(p, picked, look) : 0;
		const pass = setUp(ofBaskets, picked);
		if (canBePassedIt && pass.ofShots > Math.random()) {
			passer = this.pickPasser(p);
		}
		this.comesTo(p, look, passer);
		const matchups = this.matchups[this.d];
		const place = this.playersOnCourt[this.o].indexOf(p);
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
			probMissAndFoul = 0.0135;
			probMake = shootingThreePointerScaled * 0.3 + 0.364;
			probAndOne = 0.008;

			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.02;
			}
			probMake *= g.get("threePointAccuracyFactor");
		} else {
			const shift = this.college[this.d] && this.college[this.o]?.twoShift;
			const from = (shot: "atRim" | "lowPost" | "midRange", rating: number) =>
				rating + (shift?.[shot] ?? 0);
			if (picked === "midRange") {
				// Two point jumper
				fgaLogType = "fgaMidRange";
				probMissAndFoul = 0.07;
				probMake =
					from("midRange", p.compositeRating.shootingMidRange) * 0.35 + 0.344;
				probAndOne = 0.038;
			} else if (picked === "atRim") {
				// Dunk, fast break or half court
				fgaLogType = "fgaAtRim";
				probMissAndFoul = 0.38;
				probMake = from("atRim", p.compositeRating.shootingAtRim) * 0.58 + 0.48;
				probAndOne = 0.09;
			} else {
				// Post up
				fgaLogType = "fgaLowPost";
				probMissAndFoul = 0.33;
				probMake =
					from("lowPost", p.compositeRating.shootingLowPost) * 0.35 + 0.336;
				probAndOne = 0.108;
			}
			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.1;
			}

			probMake *= g.get("twoPointAccuracyFactor");
		}

		let blocked;
		const usualBlk = this.probBlk() * (up ? BACK_UP[up].blocked : 1);
		const probBlk = withOdds(
			blockedOdds(usualBlk, type),
			matchups.blocksIt(place, type as Kind),
		);
		if (probBlk > Math.random()) {
			blocked = true;
		} else {
			blocked = false;

			let foulFactor =
				0.595 *
				(p.compositeRating.drawingFouls / 0.5) ** DRAWS_FOULS *
				g.get("foulRateFactor") *
				(this.college[this.o]?.shootingFoulFactor ?? 1);

			if (this.allStarGame) {
				foulFactor *= 0.4;
			}

			probMissAndFoul *= foulFactor;
			probAndOne *= foulFactor;
			probMake =
				(probMake -
					0.25 * this.team[this.d].compositeRating.defense -
					matchups.contests(place, type as Kind) +
					this.synergyFactor *
						(this.team[this.o].synergy.off - this.team[this.d].synergy.def)) *
				currentFatigue;

			if (!tipInFromOutOfBounds && !up) {
				// Adjust probMake for end of quarter situations, where shot quality will be lower without much time
				probMake = easier(probMake, picked, look);
				if (rushed) {
					probMake *= Math.sqrt(this.possessionLength / 8);
				} else if (read) {
					probMake *= lateShot(this.t, picked === "threePointer");
				}

				// Shots off a pass are easier, and a five that passes gets more of them
				if (canBePassedIt) {
					probMake += 0.025 * ofBaskets;
					probMake *= passer ? pass.times.passed : pass.times.alone;
				} else if (passer) {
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
			if (!tipInFromOutOfBounds && !up) {
				({ probMake, probMissAndFoul, probAndOne } = fouledOn(
					{ probMake, probMissAndFoul, probAndOne },
					look,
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

	takeShot(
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

		// Is this an "assisted" attempt (i.e. an assist will be recorded if it's made)? Known already, or it depends on the shot (getShotOdds)
		const inbounder =
			tipInFromOutOfBounds && !up && this.numPlayersOnCourt > 1
				? this.pickPlayer("passing", this.o, PASSER_POWER, p)
				: undefined;
		const canBePassedIt =
			!run?.passer &&
			!run?.alone &&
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
			// Less than 2 seconds left, on the shot clock if not in the period
			dt = uniform(Math.min(0.5, upperLimit / 2), upperLimit);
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

		// Turnovers for possessions that start in the frontcourt only (other turnovers are already handled above for the entire possession, although I guess it'd be better to do it here)
		if (possessionStartsInFrontcourt && !up && Math.random() < this.probTov()) {
			const loss = this.losesIt(inbounder);
			const [from, to] =
				LOST_AT[this.prevPossessionOutcome === "orb" ? "again" : "set"];
			this.overHalf = true;
			return this.lose(
				loss,
				loss.seconds ??
					Math.min(
						upperLimit,
						Math.max(loss.soonest, dt * loss.when * uniform(from, to)),
					),
			);
		}
		this.advanceClockSeconds(dt);
		this.overHalf = true;

		const {
			blocked,
			desperation,
			fgaLogType,
			passer,
			probAndOne,
			probMake,
			probMissAndFoul,
			type,
		} = this.getShotOdds({
			currentFatigue,
			p,
			passer: run?.passer ?? inbounder,
			tipInFromOutOfBounds,
			up,
			canBePassedIt,
		});
		this.rightOffTheThrowIn(p, passer);
		const shot = MISSED_FROM[type];
		if (shot !== "tip") {
			this.sayTouches(
				{ how: passer ? "assisted" : "alone", shot },
				(p2) => p2 === p,
				passer,
			);
		}

		const baseLogInformation = {
			t: this.o,
			pid: p.id,
			clock: this.t,
		};
		const tipped = up === "tip" ? ({ tip: true } as const) : undefined;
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

			// From his hand to the rim: in, or off it (the board comes later)
			this.advanceClockSeconds(uniform(...FLIGHT[MISSED_FROM[type]]));
		};

		// Make
		if (probMake > Math.random()) {
			const andOne = probAndOne > Math.random();
			if (andOne) {
				this.isClockRunning = false;
			}
			advanceClock();
			const swatted = !andOne && goaltended(type);
			if (swatted) {
				this.isClockRunning = false;
			}
			const said = swatted
				? {
						...tipped,
						goaltend: this.pickOnHim(
							"blocking",
							{ ...BLOCKS[type as Kind], power: GOALTENDER },
							p,
						).id,
					}
				: tipped;
			return this.doFg(p, passer, type, andOne, said);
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
				fouler: this.whoFouls(p),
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

		return this.doReb(p, type);
	}

	/**
	 * Probability that this shot is assisted.
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probAssisted(p: PlayerGameSim, type: PickedShot, look: Look) {
		const won = this.prevPossessionOutcome;
		return (
			assistedOdds(
				((0.637 * (2 + this.team[this.o].compositeRating.passing)) /
					(2 + this.team[this.d].compositeRating.defense)) *
					g.get("assistFactor"),
				type,
				p.compositeRating,
				this.playersOnCourt[this.o].map((p2) => p2.compositeRating),
				won === "drb" || won === "stl" ? assistedOn(look, p === this.wonBy) : 1,
			) *
			(p === this.hasJustWonIt()
				? 1 - timeForOnePass(this.possessionLength)
				: 1)
		);
	}

	// Who won the ball this trip began with, live, and had it first
	hasJustWonIt(): PlayerGameSim | undefined {
		const won = this.prevPossessionOutcome;
		const p =
			won === "orb"
				? this.lastOrbPlayer
				: won === "drb" || won === "stl"
					? this.wonBy
					: undefined;
		return p && p !== this.jumper && this.playersOnCourt[this.o].includes(p)
			? p
			: undefined;
	}

	// Who sets it up for him
	pickPasser(p: PlayerGameSim): PlayerGameSim {
		const first = this.hasJustWonIt();
		return first &&
			first !== p &&
			Math.random() < timeForOnePass(this.possessionLength)
			? first
			: this.pickPlayer("passing", this.o, PASSER_POWER, p);
	}

	override probFt(p: PlayerGameSim) {
		const ftp = super.probFt(p);
		const college = this.college[this.o];
		if (!college) {
			return ftp;
		}

		const [base, slope] = college.ftFloor;
		return Math.min(
			0.95,
			Math.max(ftp, base + slope * p.compositeRating.shootingFT),
		);
	}

	override missesFtOnPurpose() {
		const read = this.readSituation();
		return (
			read?.last === true &&
			Math.random() < read.situation.missOnPurpose(this.t, read.lead)
		);
	}

	// Whose board it is, by the miss (see boards.ts), and who gets it
	override doReb(shooter: PlayerGameSim, type: ShotType, blocked = false) {
		if (this.t === 0) {
			return "endOfPeriod";
		}

		const miss = { from: MISSED_FROM[type], blocked };
		const probOwn = this.probOwnBoard(miss);
		this.missed = miss;
		const out = goesOut(miss);
		this.advanceClockSeconds(boardSeconds(miss, out));
		if (this.t === 0) {
			return "endOfPeriod";
		}

		// (Blocked, it never got to the rim: the shot clock may be out by now.)
		const late = blocked && this.possessionLength >= this.shotClock;
		if (out) {
			return this.doOutOfBounds(out === "kept" && !late ? 1 : 0);
		}
		const foul = late ? undefined : looseBallFoul(miss, this.whistles());
		if (foul) {
			return this.foulsForIt(foul);
		}

		const { ownPower, otherPower, his, hisMan } = kindOf(miss);
		if (Math.random() < probOwn) {
			if (late) {
				return this.doOutOfBounds(0);
			}
			return this.getBoard(
				"orb",
				this.pickPlayer("rebounding", this.o, ownPower, undefined, (ratio, i) =>
					this.playersOnCourt[this.o][i] === shooter ? ratio * his : ratio,
				),
			);
		}
		return this.getBoard(
			"drb",
			this.pickOnHim("rebounding", { his: hisMan, power: otherPower }, shooter),
		);
	}

	// Going for the board he fouls somebody (see whistles.ts): one of his own side,
	// or one of the shooter's
	foulsForIt(foul: LooseBall): PossessionOutcome {
		const [t, t2] = foul === "own" ? [this.o, this.d] : [this.d, this.o];
		this.isClockRunning = false;
		const fouler = this.pickPlayer(
			"fouling",
			t,
			1,
			undefined,
			(ratio, i) =>
				ratio *
				Math.exp(
					GOES_FOR_IT[foul] *
						this.playersOnCourt[t][i]!.compositeRating.rebounding,
				),
		);
		// (Each has the other to box out)
		const has = (p: PlayerGameSim) =>
			t === this.d ? this.hisMan(p) === fouler : this.hisMan(fouler) === p;
		const loose = this.pickPlayer(
			"rebounding",
			t2,
			IN_THE_WAY,
			undefined,
			(ratio, i) =>
				has(this.playersOnCourt[t2][i]!) ? ratio * FOULS.looseBall.his : ratio,
		);
		if (this.getNumFoulsUntilBonus(t) > 1) {
			this.doPf({ t, type: "pfNonShooting", fouler, loose });
			return foul === "own" ? "outOfBoundsOffense" : "nonShootingFoul";
		}

		if (foul === "own") {
			// (Their ball, so their two shots are the first thing that happens next.)
			this.atTheLine = loose;
		}
		this.doPf({ t, type: "pfBonus", shooter: loose, fouler, loose });
		return foul === "own" ? "outOfBoundsOffense" : this.doFt(loose, 2);
	}

	probOwnBoard(miss: Miss) {
		const prob = ownBoardOdds(1 - this.probDrb(), miss, this.look());
		const read = miss.from === "ft" ? undefined : this.readSituation();
		return read?.last ? prob * read.situation.crash(this.t, read.lead) : prob;
	}
}

export default RealisticGameSim;
