// THE FLOOR IN THE GAME (see README.md): the play before a shot - the seconds
// shown at real speed - played by the floor's ten, each seeing and deciding
// for himself, in place of the director's script. The engine's word stays
// the truth: the same man shoots the same shot at the same moment from the
// same spot, in or out, off the same man's pass. Everything before and after
// is the director's, joined on where the floor leaves each man.

import { onFloor, type ShotFrame, shotFrame } from "../learned/closeRuns.ts";
import {
	pickShotRun,
	SHOT_RUN_OUT,
	SHOT_RUN_TILL,
	shotRunAt,
	STEP_BACK_OUT,
	steppedBack,
} from "../learned/shotRuns.ts";
import type { ShotSaid } from "../../../../../common/shotKinds.ts";
import { withAims } from "../aims.ts";
import { apart } from "../apart.ts";
import type {
	Act,
	BallEnd,
	BallSeg,
	CourtPlayer,
	CourtTimeline,
	Move,
	RawEvent,
	Sep,
	Track,
} from "../director.ts";
import type { Staged } from "../parts.ts";
import {
	BOARD_COAST,
	BOARD_STRIDE_MS,
	BOARD_UP_MS,
	type BoardMan,
	type BoardPick,
	type BoardTip,
	ballsWay,
	boardBall,
	boardOnBall,
	evenRun,
	LEAVE_LEAST,
	lineOf,
	pickBoard,
	upTo,
	BOARD_JUMP_MS,
	SNATCH_MS,
} from "../board.ts";
import { byFilm } from "../film/load.ts";
import { offGlass, ontoWay } from "../offGlass.ts";
import { EMBRACES } from "../embrace.ts";
import { foughtAs } from "../fight.ts";
import { handUp } from "../upForIt.ts";
import {
	BALL_R,
	attacks,
	COURT_H,
	COURT_W,
	other,
	type Pt,
	rimX,
	type Side,
} from "../geometry.ts";
import {
	atClock,
	DOWN,
	floorSpotOf,
	offRunsTo,
	forgetTurns,
	GRAVITY,
	runSpotOf,
	runSpotTo,
	SEP_MS,
	BACKSPIN,
} from "../evaluate.ts";
import { dunkSideFrom, SLAM_OWN_SIDE, sideOf } from "../dunkSide.ts";
import { BOUNCE_LEAST, hasItFrom } from "../noCarry.ts";
import { ballInPlay, kindOf, missStyleOf } from "../physics.ts";
import {
	type Finish,
	finishOf,
} from "../../../../../common/liveGameWording.basketball.ts";
import {
	type AnimName,
	bodyOf,
	LAYUPS,
	OVERHEAD_LET,
	OVERHEAD_UP,
	overheadHeights,
	standingReach,
	dunkKeysOf,
	ownWay,
} from "../poses.ts";
import {
	type HisRun,
	hisRunTo,
	pickUpsOf,
	thereForIt,
	thereToPickUp,
} from "./thereForIt.ts";
import {
	layTaken,
	netWayOf,
	offHands,
	outBy,
	reachedAt,
	type Taking,
	takenAt,
	takesIt,
} from "./offTheNet.ts";
import { throwWaits } from "../waitsToThrow.ts";
import { hash01 } from "../hash01.ts";
import { TIED_FOR } from "../howLost.ts";
import {
	dribbleBeat,
	beatsOnFloor,
	type Joins,
	type Sample,
	STEP_MS as CUT_STEP_MS,
	toMoves,
} from "../stepper.ts";
import type { BackUp } from "../carom.ts";
import {
	dunkThrough,
	dunkWayAt,
	outOfNet,
	slamDown,
	slamLeap,
} from "../dunkThrough.ts";
import { goesOffOne, letGoBy, meetsLob } from "../dunkUp.ts";
import {
	BOX_FROM,
	BOX_LEAST,
	boxOutsOf,
	GLASS_LAST,
	GLASS_LATEST,
} from "../glass.ts";
import {
	GLASS_ON,
	GLASS_TRIES,
	type GlassMan,
	type GlassShot,
	glassGoes,
	glassPairs,
} from "../glassGoes.ts";
import { glassRoomFor, roomOnGlass } from "../glassRoom.ts";
import {
	type Greet,
	LET_UP_STEP,
	type LetUp,
	letUpWays,
	type Stroller,
} from "../letUp.ts";
import { isPassed, liveBall } from "../liveBall.ts";
import {
	ARMS_LENGTH,
	COUNT,
	mayBeIn,
	outOfLane,
	toLeaveLane,
} from "../rules.ts";
import { FLY_BY_FROM, FLY_BY_TILL, flyBy } from "../flyBy.ts";
import {
	AFTER_SHOT_FROM,
	AFTER_SHOT_TILL,
	afterShotWay,
} from "../afterShot.ts";
import { type CourtRatings, levelOf, type RatingKey } from "../ratings.ts";
import { type Body, bodyAt, bodyOf as ownBodyOf } from "../possession/body.ts";
import {
	backOf,
	defenderOf,
	type Seen,
	ownSide,
	threatOf,
} from "../possession/defense.ts";
import {
	effortFor,
	effortToBrake,
	type Mover,
	pushOf,
} from "../possession/movement.ts";
import { LOOSE } from "../possession/loop.ts";
import {
	BITE_JUMP,
	BITE_LATE,
	BITE_MS,
	BITE_NEAR,
	BITE_ODDS,
	FAKE_MS,
	FAKE_ROOM,
	fakeOdds,
	fakeWhen,
	straightOn,
} from "./pumpFakes.ts";
import { finishFrom, finishOdds, pickFinish } from "../finishes.ts";
import { stage } from "./coach.ts";
import { pickRun } from "../runFives.ts";
import { type Lane, laneOn, type LanePass } from "./ownLane.ts";
import {
	type Backer,
	backStep,
	helpBack,
	type Trade,
	tradeMen,
	type OnFloor,
	type Trip,
} from "./gettingBack.ts";
import {
	catchedBy,
	learnedAfter,
	learnedFrames,
	learnedLoss,
	learnedTa,
	type OnFromShot,
} from "../learned/inGame.ts";
import { type Job, legsOf } from "../legs.ts";
import { shotSince } from "../withinShot.ts";
import type { Engine } from "../learned/load.ts";
import { cameBy, isWhole } from "../learned/whole.ts";
import type { Switched, Touches } from "../learned/saidTouches.ts";
import { stagingBeat } from "../stagingTick.ts";
import { markOf } from "../takeBack.ts";
import {
	LOB_CHANCE_MS,
	LOB_FOLLOW,
	LOB_HELD,
	LOB_PACE_MS,
	LOB_WIND,
	laidGo,
	laidOff,
	lobBoth,
	lobDunk,
	lobCatchOf,
	lobDraw,
	lobOdds,
	lobUpAt,
} from "../learned/lobs.ts";
import {
	BOUNCE_AT,
	BOUNCE_TIME,
	BOUNCE_TOP,
	OVER_AIR_MOST,
	OVER_ROOM,
	OVER_ENDS,
	overAirFor,
	overRoom,
	offAt,
	passSide,
	passWay,
} from "../learned/overTop.ts";
import type { LaneSet } from "../laneSet.ts";
import { between } from "../learned/offRoom.ts";
import { PASS_AIR_LEAST, passAirMs, passRoll } from "../learned/passAir.ts";
import { THROW_FROM, throwsTo } from "./hitAhead.ts";
import type { Start, TapeFrame } from "./floor.ts";
import type { Kind, Result } from "./world.ts";

const KIND: Record<string, Kind> = {
	fgaAtRim: "rim",
	fgaLowPost: "post",
	fgaMidRange: "mid",
	fgaTp: "three",
	fgaTpFake: "three",
};
const RESULT =
	/^(fg|miss|blk)(AtRim|LowPost|MidRange|Tp)(AndOne)?$|^tp(AndOne)?$/;

// The floor plays this long before the shot goes up at most (ms), and no
// less than LEAST: from the ball in a man's hands on the offense's end,
// this near the rim (feet), all ten on the floor.
const LEAD = 7000;
const LEAST = 3500;
// (The learned engine plays the whole of the half court: from as soon as it
// can have it.)
const LEARNED_LEAD = 24_000;
// (The whole possession at once, learned/whole.ts, all of the trip.)
const TRIP_LEAD = 25_000;
// (And from the end of the break on, however soon the shot: up quick out of
// it, the half court before it is the engine's too, not the director's.)
const LEARNED_LEAST = 1000;
// (So short a play, ms, it may well not be got to: one in two under 1.5 s, one
// in ten to 2.5.)
const SHORT_PLAY = 2500;
// (The learned engine's frames, ms apart.)
const FRAME_MS = 100;
const FRONT = 38;
const HALF = 48;
// (Or, where one of them never is before the shot goes up - a break finished with
// a man still trailing it - all but him, no farther from the rim than this. The
// director had those to itself, 8 shots a game: nobody ran in with the ball, or
// went after it once it was up. .07 of the shooter's mates were within 8 ft of
// the rim as he let it go, NBA .42.)
const TRAILS = 70;
// Looked for a start this often (ms) on from the earliest.
const START_STEP = 250;
// THE LEARNED ENGINE'S START: where the trips it learned from start, as soon as
// the ball is over half court and nobody is still coming back - looked for a
// frame at a time. Held till the ball was FRONT from the rim, as the floor's is,
// it began half a second late or more: no pass was thrown in that time, and NBA
// men have thrown one within a second of it on 14% of trips, ahead to a man out on
// the wing mostly (ours 6). (No nearer the line than this, ft: his next dribble is
// over it too.)
const OVER_LINE = 0.5;

// A shot the floor might play up to.
export type ShotWindow = {
	beat: number;
	team: Side;
	shooter: number;
	kind: Kind;
	made: boolean;
	ast?: number;
	// What shot it is, where the game says (see common/shotKinds.ts).
	said?: ShotSaid;
	// When the director has it let go, and where he shoots it from: on a jumper
	// the spot he leaves the floor at, not where he is in the air as it goes.
	release: number;
	at: Pt;
	// From when the floor has it.
	ta: number;
	// When the last of the ten came over half court this trip (see overAt),
	// where it is a shot's: the trip's start as NBA tracking has one.
	over?: number;
	// The sim's shot clock as the shot goes up, where its lines carry one.
	scShot?: number;
	// The game's clock then (s), whether it is the last period (or overtime),
	// and how far ahead they are.
	left?: number;
	last?: boolean;
	lead?: number;
	// (The game's last, run out: from `release`, given up - see letUp.ts.)
	letUp?: LetUp;
	// The line that says how it went (its index in the events).
	res?: number;
	// Cut off as it goes up (see shotWindows' `cut`): blocked, or fouled
	// (in or not) - `on` the man who does it, on him as it goes up. What
	// comes of it is the director's, the glass and the board too.
	cut?: { on: number; foul?: true };
	// From an offensive board: the man who has it back down on the floor
	// with it as it starts, holding it - not on his dribble yet.
	chinned?: true;
	// On from the shot before it, from the moment he has it (see ON FROM THE
	// SHOT): what he - and anybody up for it with him - is doing as he gets it
	// goes on.
	chained?: true;
	// A turnover, not a shot (see Result.lose): `shooter` the man with it
	// as it is lost, `release` the moment it is - caught by the thief
	// (`by`, the same), or the game's whistle or throw away; and a pass
	// jumped is this long in the air (s).
	lose?: {
		how: "pick" | "strip" | "keep";
		thief?: number;
		by: number;
		air?: number;
		// (`to`: the man he is on, if not the man with it - held off the
		// ball.)
		// (`spot`: on to where the director has him, not on a man - the
		// pass he jumps.)
		on?: { pid: number; at: Pt; to?: number; spot?: true };
	};
	// The man the floor has on a run out at the shooter as it goes up, and
	// which (see learned/closeRuns.ts).
	out?: { pid: number; run: number };
	// The way to his shot the shooter is on as it goes (see
	// learned/shotRuns.ts).
	hisRun?: number;
};

const lastT0 = (list: readonly { t0: number }[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t0 <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// Who has the ball in his hands at t, if anybody.
export const holderAt = (tl: CourtTimeline, t: number): number | undefined => {
	const s = tl.ball[lastT0(tl.ball, t)];
	return s?.kind === "hold" ? s.pid : undefined;
};

const sideAt = (tl: CourtTimeline, t: number): Side | undefined => {
	let side: Side | undefined;
	for (const [at, s] of tl.poss) {
		if (at > t) {
			break;
		}
		side = s;
	}
	return side;
};

const onCourt = (p: Pt) =>
	p.x >= 0 && p.x <= COURT_W && p.y >= 0 && p.y <= COURT_H;

// The ten on the floor at t, by team (none if not five a side).
export const tenAt = (
	tl: CourtTimeline,
	t: number,
): Map<number, { team: Side; at: Pt }> | undefined => {
	const out = new Map<number, { team: Side; at: Pt }>();
	const n = [0, 0];
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		const p = floorSpotOf(tr, t);
		if (p && onCourt(p)) {
			out.set(tr.pid, { team: tr.team, at: p });
			n[tr.team]! += 1;
		}
	}
	return n[0] === 5 && n[1] === 5 ? out : undefined;
};

// Whether all ten are over half court on `team`'s end at t.
const allOver = (tl: CourtTimeline, team: Side, t: number): boolean => {
	const mid = COURT_W / 2;
	const side = rimX(team) - mid;
	const ten = tenAt(tl, t);
	return !!ten && [...ten.values()].every((m) => (m.at.x - mid) * side > 0);
};

// In his hands off his own dribble: he has had it, and may not put it down
// again (Rule 10 II) - only his pass or his shot to come. Not the floor's to
// take up from, whose man goes with it when he likes.
const pickedUp = (tl: CourtTimeline, t: number): boolean => {
	let j = lastT0(tl.ball, t);
	const s = tl.ball[j];
	if (s?.kind !== "hold" || s.style !== "hold") {
		return false;
	}
	for (;;) {
		const p = tl.ball[--j];
		if (p?.kind !== "hold" || p.pid !== s.pid) {
			return false;
		}
		if (p.style !== "hold") {
			return true;
		}
	}
};

// THE TRIP'S START as NBA tracking has it (learned/ownTouch.ts, its odds by
// the trip's time): when the last of the ten came over half court - back
// from t as long as all ten were, no sooner than `lo`; or, a man still on
// his way at t, on from it till he is, no later than `hi` (t if never). A
// tenth at a time, as the tapes are.
export const overAt = (
	tl: CourtTimeline,
	team: Side,
	t: number,
	lo: number,
	hi: number,
): number => {
	if (allOver(tl, team, t)) {
		let at = t;
		for (let s = t - FRAME_MS; s >= lo && allOver(tl, team, s); s -= FRAME_MS) {
			at = s;
		}
		return at;
	}
	for (let s = t + FRAME_MS; s < hi; s += FRAME_MS) {
		if (allOver(tl, team, s)) {
			return s;
		}
	}
	return t;
};

// Whether the floor can have the play from t: the ball in play, in the hands
// of a man of `team`, on their end, and all ten up on that end - none still
// coming back.
export const canStart = (
	tl: CourtTimeline,
	live: Pick<ReturnType<typeof liveBall>, "deadAt">,
	team: Side,
	t: number,
	// (Or anywhere on their end: the learned engine's.)
	whole = false,
	far = HALF,
): boolean => {
	const rim = { x: rimX(team), y: COURT_H / 2 };
	const h = holderAt(tl, t);
	const H = h === undefined ? undefined : tl.tracks.get(h);
	if (!H || H.team !== team) {
		return false;
	}
	const p = floorSpotOf(H, t);
	if (live.deadAt(t) || !p) {
		return false;
	}
	// (The whole possession at once is the whole trip: from when they have it
	// in their hands, in bounds, wherever they all are.)
	if (far === Infinity) {
		return (
			p.x > 0 && p.x < COURT_W && p.y > 0 && p.y < COURT_H && !!tenAt(tl, t)
		);
	}
	if (
		whole
			? Math.abs(p.x - rim.x) > Math.abs(COURT_W / 2 - rim.x) - OVER_LINE
			: Math.hypot(p.x - rim.x, p.y - rim.y) > FRONT
	) {
		return false;
	}
	const ten = tenAt(tl, t);
	return (
		!!ten && ![...ten.values()].some((m) => Math.abs(m.at.x - rim.x) > far)
	);
};

// The first moment from `lo` to `till` it can, if any.
const firstStart = (
	tl: CourtTimeline,
	live: Pick<ReturnType<typeof liveBall>, "deadAt">,
	team: Side,
	lo: number,
	till: number,
	lead: number,
): number | undefined => {
	const whole = lead > LEAD;
	for (const far of lead >= TRIP_LEAD
		? [Infinity]
		: whole
			? [HALF, TRAILS]
			: [HALF]) {
		for (let t = lo; t <= till; t += whole ? FRAME_MS : START_STEP) {
			if (canStart(tl, live, team, t, whole, far)) {
				return t;
			}
		}
	}
	return undefined;
};

// THE PICTURE'S CUTS (see CourtTimeline's cuts): just after one, everyone
// may be somewhere else - a highlight reel's next clip, its men put where
// it starts. So the floor plays nothing across one: none of its plays from
// before one (see afterBeat), nobody's run after a shot on past the next
// (see spliceFloor). (They come in order.)
// The last at or before t, if any.
const cutBy = (tl: CourtTimeline, t: number): number => {
	let out = -Infinity;
	for (const c of tl.cuts) {
		if (c > t) {
			break;
		}
		out = c;
	}
	return out;
};
// The first after t, if any.
const cutAfter = (tl: CourtTimeline, t: number): number => {
	for (const c of tl.cuts) {
		if (c > t) {
			return c;
		}
	}
	return Infinity;
};

// The earliest the floor can have it after the line before: once that
// beat is over - or, off an offensive board, as soon as the man who got it
// is back down on the floor with it, and anybody up for it with him (not
// after he has stood there chinning it: the director's beat for that).
// `chinned` if it is the board's. And never from before the picture's last
// cut before `by` (the moment it plays up to): from once everyone is where
// the cut puts him - on the first step after it, stepped (see stepper.ts).
const afterBeat = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	prev: CourtTimeline["beats"][number] | undefined,
	by: number,
): { lo: number; chinned?: true } => {
	const got = afterLine(tl, events, prev);
	const cut = cutBy(tl, by) + CUT_STEP_MS;
	// (Nor, a part joined live to the one before, from before it takes over:
	// see parts.ts's A LIVE JOIN.)
	const { live, from } = tl as Staged;
	const lo = live ? Math.max(cut, from!) : cut;
	return lo > got.lo ? { lo } : got;
};
const afterLine = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	prev: CourtTimeline["beats"][number] | undefined,
): { lo: number; chinned?: true } => {
	if (!prev) {
		return { lo: -Infinity };
	}
	const pid = events[prev.i]?.pid;
	if (
		prev.type !== "orb" ||
		typeof pid !== "number" ||
		holderAt(tl, prev.actionStart + 1) !== pid
	) {
		return { lo: prev.end };
	}
	// (Down: the last of anybody's jump for it, in the air as he has it.)
	let down = prev.actionStart;
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		for (const a of tr.acts) {
			if (a.jump && a.t0 <= prev.actionStart && a.t1 > prev.actionStart) {
				down = Math.max(down, a.t0 + a.jump[1] * (a.t1 - a.t0));
			}
		}
	}
	down = Math.ceil(down);
	return down < prev.end ? { lo: down, chinned: true } : { lo: prev.end };
};

// (Who had the ball on the way to what a line of the game tells, if it says.)
const touchesAt = (events: readonly RawEvent[], i: number) => {
	const e = events[i];
	return Array.isArray(e?.touches) && typeof e.clock === "number"
		? {
				touches: e.touches as unknown as Touches,
				clock: e.clock,
				...(Array.isArray(e.switched)
					? { traded: (e.switched as unknown as Switched)[2] }
					: {}),
			}
		: undefined;
};

// Where the game stands at a line of it, asked in their order: how far ahead
// a side is, and whether it is the last period.
const gameSoFar = (tl: CourtTimeline, events: readonly RawEvent[]) => {
	const pts = [0, 0];
	let k = 0;
	// (No other period of regulation still to come.)
	const lastPeriod = events.findLastIndex((e) => e.type === "period");
	return (i: number, team: Side) => {
		for (; k < i; k++) {
			const e = events[k]!;
			if (e.type === "stat" && e.s === "pts" && typeof e.pid === "number") {
				const side = tl.tracks.get(e.pid)?.team;
				if (side !== undefined) {
					pts[side]! += e.amt as number;
				}
			}
		}
		return { last: i > lastPeriod, lead: pts[team]! - pts[1 - team]! };
	};
};

// (Time for a man to get to where he has to be, ms.)
const LEAST_RUN = 300;
type ShortShot = { shooter: number; on?: number; release: number };
// (His jump shot, let go at R, if it is one he goes straight up into off the
// floor; and when he leaves it.)
const jumperAt = (acts: readonly Act[], R: number): Act | undefined =>
	acts.find(
		(a) =>
			a.t0 < R &&
			a.t1 > R &&
			a.jump !== undefined &&
			a.rim === undefined &&
			!a.zKeys &&
			!a.flash &&
			!a.quiet &&
			a.anim.startsWith("shoot"),
	);
const leavesFloor = (a: Act): number => a.t0 + a.jump![0] * (a.t1 - a.t0);

// The shots the floor could play up to, each from the earliest moment it
// can have it.
export const shotWindows = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	lead = LEAD,
	// (Blocked shots and fouled ones too, in or not - the learned engine's:
	// the man who blocks or fouls him on him as it goes up.)
	cut = false,
	least = LEAST,
	// (Those too soon after whatever was before them for the floor to play: who
	// takes each, who fouls him on it or blocks it, and when he lets it go.)
	short?: ShortShot[],
): ShotWindow[] => {
	const out: ShotWindow[] = [];
	const beats = tl.beats;
	const live = liveBall(tl);
	const game = gameSoFar(tl, events);
	for (let bi = 0; bi < beats.length; bi++) {
		const b = beats[bi]!;
		const e = events[b.i];
		// (Out of the lane to a layup: his last strides take him to the rim. And
		// a floater is let go on the way in, from past the lane too - no
		// pull-up.)
		const kind =
			e?.kind === "layup"
				? "rim"
				: e?.kind === "floater"
					? "post"
					: KIND[b.type];
		// (Back up with a board: too soon after it, always.)
		const again = short !== undefined && b.type === "fgaPutBack";
		if ((!kind && !again) || !e || typeof e.pid !== "number") {
			continue;
		}
		const shooter = e.pid;
		// (The line that says how it went.)
		let res: RawEvent | undefined;
		let resAt = -1;
		let on: number | undefined;
		let foul = false;
		for (let k = b.i + 1; k < events.length && k < b.i + 40; k++) {
			const r = events[k]!;
			if (
				cut &&
				(r.type === "pfFG" || r.type === "pfTP") &&
				r.pidShooting === shooter &&
				typeof r.pid === "number"
			) {
				res = r;
				resAt = k;
				on = r.pid;
				foul = true;
				break;
			}
			if (typeof r.type === "string" && RESULT.test(r.type)) {
				res = r;
				resAt = k;
				if (cut && r.type.startsWith("blk") && typeof r.pid === "number") {
					on = r.pid;
				}
				if (cut && typeof r.pidFoul === "number") {
					on = r.pidFoul;
					foul = true;
				}
				break;
			}
		}
		if (!res || (res.pid !== shooter && on === undefined)) {
			continue;
		}
		// (Let go as the director has it: the ball off his hands to the rim.)
		let release: number | undefined;
		const by = letGoBy(tl.tracks.get(shooter)?.acts ?? [], b.actionStart);
		for (
			let k = Math.max(0, lastT0(tl.ball, b.actionStart - 2500));
			k < tl.ball.length;
			k++
		) {
			const s = tl.ball[k]!;
			if (s.t0 > by) {
				break;
			}
			// (Blocked, off his hand into the blocker's.)
			if (
				s.kind === "fly" &&
				"pid" in s.from &&
				s.from.pid === shooter &&
				(!("pid" in s.to) || (on !== undefined && s.to.pid === on))
			) {
				release = s.t0;
			}
		}
		const team = tl.tracks.get(shooter)?.team;
		if (release === undefined || team === undefined) {
			continue;
		}
		const shooterTr = tl.tracks.get(shooter)!;
		// (A jumper is taken from where his feet were: he drifts on in the air.)
		const jumper = jumperAt(shooterTr.acts, release);
		const at = floorSpotOf(
			shooterTr,
			jumper ? Math.min(release, leavesFloor(jumper)) : release,
		);
		if (!at) {
			continue;
		}
		// (No other line in between: a foul, a timeout, a substitution.)
		const after = afterBeat(tl, events, beats[bi - 1], release);
		let lo = Math.max(release - lead, after.lo);
		for (const [t, s] of tl.poss) {
			if (t <= release && t > lo - 1 && s === team) {
				lo = Math.max(lo, t);
			}
		}
		if (sideAt(tl, release - 1) !== team) {
			continue;
		}
		const ta = kind
			? firstStart(tl, live, team, lo, release - least, lead)
			: undefined;
		if (!kind || ta === undefined) {
			short?.push({ shooter, release, ...(on === undefined ? {} : { on }) });
			continue;
		}
		const chinned = after.chinned && ta === after.lo;
		out.push({
			beat: bi,
			team,
			shooter,
			kind,
			made: /^(fg|tp)/.test(res.type),
			...(typeof res.pidAst === "number" ? { ast: res.pidAst } : {}),
			...(typeof e.kind === "string" ? { said: e.kind as ShotSaid } : {}),
			...(typeof e.shotClock === "number" ? { scShot: e.shotClock } : {}),
			...(typeof e.clock === "number"
				? { left: e.clock, ...game(b.i, team) }
				: {}),
			res: resAt,
			...(on !== undefined
				? { cut: { on, ...(foul ? { foul: true as const } : {}) } }
				: {}),
			...(chinned ? { chinned } : {}),
			release,
			at,
			ta,
			over: overAt(tl, team, ta, lo, release),
		});
	}
	return out;
};

// THE TURNOVERS the floor might play up to, as the director has each
// happen: a pass of his into the thief's hands ("pick"), the ball poked off
// him into them ("strip") - or, with no steal or the ball knocked out, the
// moment the game's whistle or throw away takes it from the man with it
// ("keep").
export const lossWindows = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	lead = LEAD,
	least = LEAST,
	// (The learned engine's: up to the throw or the poke - the man with it
	// kept it till then - and the thief on to where the director has him
	// for it.)
	toThrow = false,
): ShotWindow[] => {
	const out: ShotWindow[] = [];
	const beats = tl.beats;
	const live = liveBall(tl);
	for (let bi = 0; bi < beats.length; bi++) {
		const b = beats[bi]!;
		if (b.type !== "tov" && b.type !== "stl") {
			continue;
		}
		const e = events[b.i];
		const stl = b.type === "stl";
		const victim = stl ? e?.pidTov : e?.pid;
		const thief = stl && typeof e?.pid === "number" ? e.pid : undefined;
		if (typeof victim !== "number") {
			continue;
		}
		// (Called for where he is: the learned engine's men stay in bounds, and
		// go where they like. The director plays that one, as it does a moving
		// screen - see below.)
		if (toThrow && CALLED_THERE.has(e?.kind as string)) {
			continue;
		}
		const fly =
			thief === undefined
				? undefined
				: tl.ball.find(
						(s) =>
							s.kind === "fly" &&
							"pid" in s.from &&
							s.from.pid === victim &&
							"pid" in s.to &&
							s.to.pid === thief &&
							Math.abs(s.t1 - b.actionStart) < 60,
					);
		let lose: NonNullable<ShotWindow["lose"]>;
		let ender: number | undefined;
		let stripped: boolean | undefined;
		if (fly && fly.kind === "fly") {
			// (Poked off him: the thief's hand at it as it goes - see the
			// director's poke. Otherwise a pass he got to, short or long.)
			const air = (fly.t1 - fly.t0) / 1000;
			const poked = tl.tracks
				.get(thief!)
				?.acts.some(
					(a) =>
						a.anim === "poke" && a.t0 >= fly.t1 - 600 && a.t0 <= fly.t1 + 100,
				);
			lose = toThrow
				? { how: "keep", by: fly.t0 }
				: poked
					? { how: "strip", thief, by: fly.t1 }
					: { how: "pick", thief, by: fly.t1, air };
			stripped = poked === true;
			ender = victim;
			if (holderAt(tl, fly.t0 - 1) !== victim) {
				continue;
			}
		} else {
			lose = { how: "keep", by: b.actionStart };
			ender = holderAt(tl, b.actionStart - 1);
			// (Thrown away - out of bounds, off a man's hands: the learned
			// engine's up to the throw, his till then.)
			const away = toThrow
				? tl.ball.findLast(
						(s) =>
							s.kind === "fly" &&
							s.t0 < b.actionStart &&
							s.t0 > b.actionStart - THROWN,
					)
				: undefined;
			if (
				ender === undefined &&
				thief === undefined &&
				away?.kind === "fly" &&
				"pid" in away.from &&
				away.from.pid === victim &&
				holderAt(tl, away.t0 - 1) === victim
			) {
				lose = { how: "keep", by: away.t0 };
				ender = victim;
			}
		}
		const L = lose.by;
		const team = ender === undefined ? undefined : tl.tracks.get(ender)?.team;
		if (ender === undefined || team === undefined) {
			continue;
		}
		if (sideAt(tl, L - 1) !== team) {
			continue;
		}
		const at = floorSpotOf(tl.tracks.get(ender)!, L);
		if (!at) {
			continue;
		}
		const call = tl.fx.find(
			(x) => x.kind === "whistle" && Math.abs(x.t - L) < 1500,
		)?.call;
		// Kept, with a man of theirs in on it - the thief who pokes it loose
		// (no pass, so no fly), the man who takes the charge: he has to be
		// where the director has him at it. A moving screen, no: the floor
		// has its own screens (the director plays that one).
		if (lose.how === "keep") {
			let on: number | undefined;
			if (thief !== undefined) {
				on = thief;
			} else if (toThrow && e?.outOfBounds === true) {
				// Thrown away or knocked out off him with no steal: by the man
				// of theirs up on him as it goes - the director's (see its
				// pressOn, the poke) - played in on it as a shot's blocker is,
				// not left wherever the man on a shooter would be (NBA men who
				// lost it out of bounds: the nearest of theirs 2.7 ft off them,
				// the median; Alex 2026-12-09, a man with the lane to the rim
				// his throwing it out of bounds).
				const me = floorSpotOf(tl.tracks.get(ender)!, L);
				let best = OOB_ON_MOST;
				for (const tr of tl.tracks.values()) {
					if (tr.pid < 0 || tr.team === team) {
						continue;
					}
					const q = floorSpotOf(tr, L);
					const d = q && me ? Math.hypot(q.x - me.x, q.y - me.y) : Infinity;
					if (d < best) {
						best = d;
						on = tr.pid;
					}
				}
			} else if (call === "offensive") {
				on = [...tl.tracks.values()].find(
					(tr) =>
						tr.pid >= 0 &&
						tr.team !== team &&
						tr.acts.some(
							(a) =>
								(a.anim === "chargeDown" || a.anim === "takeCharge") &&
								a.t0 >= L - 700 &&
								a.t0 <= L + 100,
						),
				)?.pid;
				if (on === undefined) {
					continue;
				}
			}
			const onAt =
				on === undefined ? undefined : floorSpotOf(tl.tracks.get(on)!, L);
			if (on !== undefined) {
				if (!onAt) {
					continue;
				}
				lose = {
					...lose,
					on: {
						pid: on,
						at: onAt,
						...(fly && stripped === false ? { spot: true as const } : {}),
					},
				};
			}
		}
		const after = afterBeat(tl, events, beats[bi - 1], L);
		let lo = Math.max(L - lead, after.lo);
		for (const [t, sd] of tl.poss) {
			if (t <= L && t > lo - 1 && sd === team) {
				lo = Math.max(lo, t);
			}
		}
		const ta = firstStart(tl, live, team, lo, L - least, lead);
		if (ta === undefined) {
			continue;
		}
		const chinned = after.chinned && ta === after.lo;
		// What he is about as he loses it, by where he is: in at the rim
		// (charged into a man, stripped on the way in), a jumper's range, out
		// on the line.
		const d = Math.hypot(at.x - rimX(team), at.y - COURT_H / 2);
		const kind: Kind =
			d <= 9 ||
			(stripped && d < 16) ||
			(lose.how === "keep" && call === "offensive" && ender === victim)
				? "rim"
				: d < 21
					? "mid"
					: "three";
		out.push({
			beat: bi,
			team,
			shooter: ender,
			kind,
			made: false,
			...(chinned ? { chinned } : {}),
			release: L,
			at,
			ta,
			lose,
		});
	}
	return out;
};

// (Over the sideline with it, back over half court, stood in the lane.)
const CALLED_THERE = new Set(["stepOut", "backcourt", "threeSeconds"]);
// (Thrown away no longer than this before the game takes it, ms.)
const THROWN = 2500;
// (Out of bounds off him with no steal: the man of theirs in on it, if one
// is within this of him (feet) as the director has it.)
const OOB_ON_MOST = 8;

// THE FOULS the learned engine plays up to (a reach, a hack - no shot up):
// kept, as a turnover is, by the man with it till the whistle - and the man
// who fouls on him, where the director has him at it. Away from the ball,
// the man he grabs: him on that man as it goes (Result.on's `to`).
export const foulWindows = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	lead = LEAD,
	least = LEAST,
): ShotWindow[] => {
	const out: ShotWindow[] = [];
	const beats = tl.beats;
	const live = liveBall(tl);
	for (let bi = 0; bi < beats.length; bi++) {
		const b = beats[bi]!;
		// (Tied up by him, the same: till he has his hands on it.)
		const held = b.type === "heldBall";
		if (b.type !== "pfNonShooting" && b.type !== "pfBonus" && !held) {
			continue;
		}
		const e = events[b.i];
		const fouler = held ? e?.pidBy : e?.pid;
		const L = b.actionStart - (held ? TIED_FOR : 0);
		const ender = holderAt(tl, L - 1);
		const team = ender === undefined ? undefined : tl.tracks.get(ender)?.team;
		const fTr = typeof fouler === "number" ? tl.tracks.get(fouler) : undefined;
		if (
			ender === undefined ||
			team === undefined ||
			!fTr ||
			fTr.team === team ||
			sideAt(tl, L - 1) !== team
		) {
			continue;
		}
		const at = floorSpotOf(tl.tracks.get(ender)!, L);
		const onAt = floorSpotOf(fTr, L);
		if (!at || !onAt) {
			continue;
		}
		// (Away from the ball: the man of theirs he has hold of - the one the whistle
		// has it on, or else the nearest him as the director has it.)
		const on = tl.fx.find(
			(x) =>
				x.kind === "whistle" &&
				x.pid === fouler &&
				x.on !== undefined &&
				Math.abs(x.t - L) < 50,
		)?.on;
		let to = on === ender ? undefined : on;
		if (
			on === undefined &&
			Math.hypot(at.x - onAt.x, at.y - onAt.y) > FOUL_ON
		) {
			let best = FOUL_ON;
			for (const tr of tl.tracks.values()) {
				const q =
					tr.pid >= 0 && tr.pid !== ender && tr.team === team
						? floorSpotOf(tr, L)
						: undefined;
				const d = q ? Math.hypot(q.x - onAt.x, q.y - onAt.y) : Infinity;
				if (d <= best) {
					best = d;
					to = tr.pid;
				}
			}
			if (to === undefined) {
				continue;
			}
		}
		const after = afterBeat(tl, events, beats[bi - 1], L);
		let lo = Math.max(L - lead, after.lo);
		for (const [t, sd] of tl.poss) {
			if (t <= L && t > lo - 1 && sd === team) {
				lo = Math.max(lo, t);
			}
		}
		const ta = firstStart(tl, live, team, lo, L - least, lead);
		if (ta === undefined) {
			continue;
		}
		const chinned = after.chinned && ta === after.lo;
		const d = Math.hypot(at.x - rimX(team), at.y - COURT_H / 2);
		out.push({
			beat: bi,
			team,
			shooter: ender,
			kind: d <= 9 ? "rim" : d < 21 ? "mid" : "three",
			made: false,
			...(chinned ? { chinned } : {}),
			release: L,
			at,
			ta,
			lose: {
				how: "keep",
				by: L,
				on: { pid: fTr.pid, at: onAt, ...(to !== undefined ? { to } : {}) },
			},
		});
	}
	return out;
};

// THE SMALL WHISTLES the floor plays nobody up to: the man who gets a foot to a pass
// and the one who throws it, the two who go for a board and one fouls the other, the
// two with their hands on the ball. Who has to be there, and when.
const smallWhistles = (
	tl: CourtTimeline & { from?: number },
	events: readonly RawEvent[],
): { pid: number; release: number }[] =>
	tl.beats
		.flatMap((b) => {
			const e = events[b.i];
			const t = b.actionStart;
			if (!e || t <= (tl.from ?? -Infinity)) {
				return [];
			}
			if (b.type === "heldBall") {
				return [e.pid, e.pidBy].map((pid) => ({ pid, release: t - TIED_FOR }));
			}
			if (e.pidKicked !== undefined) {
				const pass = tl.ball.findLast((s) => s.kind === "fly" && s.t0 < t);
				return [
					...(pass?.kind === "fly" && "pid" in pass.from
						? [{ pid: pass.from.pid, release: pass.t0 }]
						: []),
					{ pid: e.pidKicked, release: t },
				];
			}
			return e.pidLoose === undefined
				? []
				: [e.pidLoose, e.pid].map((pid) => ({ pid, release: t }));
		})
		.filter(({ pid }) => typeof pid === "number");

// THE CLOCK RUN OUT at the end of a period with no shot (the sim's
// "noShot": looking for one, never finding it): the man with it keeps it
// till the horn - up top, as far out as he likes - and the half court
// before it is the learned engine's, not the director's script. Or, a shot
// got up just too late (see the director's lateShot), till he picks it up
// for that. The end of a game won, run out on purpose ("runOutClock"): the
// engine's till the last of it, when the defense gives up on it and lets
// them dribble it out (the director's concede).
export const hornWindows = (
	tl: CourtTimeline,
	events: readonly RawEvent[],
	lead = LEAD,
	least = LEAST,
): ShotWindow[] => {
	const out: ShotWindow[] = [];
	const beats = tl.beats;
	const live = liveBall(tl);
	for (let bi = 0; bi < beats.length; bi++) {
		const b = beats[bi]!;
		const why = events[b.i]?.reason;
		if (
			b.type !== "endOfPeriod" ||
			(why !== "noShot" && why !== "runOutClock")
		) {
			continue;
		}
		const horn = b.actionStart;
		const ender = holderAt(tl, horn - 1);
		const tr = ender === undefined ? undefined : tl.tracks.get(ender);
		const team = tr?.team;
		if (
			ender === undefined ||
			!tr ||
			team === undefined ||
			sideAt(tl, horn - 1) !== team
		) {
			continue;
		}
		// (Up with it too late: up to the moment he gathers it for that.)
		const late = tl.ball.find(
			(s) =>
				s.kind === "fly" &&
				"pid" in s.from &&
				s.from.pid === ender &&
				s.t0 > horn - HORN_LATE &&
				s.t0 < horn + HORN_LATE,
		);
		// (Decided: played till it is given up - see letUp.ts - and on from
		// there to the horn, all ten of them strolling: letUpFrames.)
		const letUp =
			tl.letUp && Math.abs(tl.letUp.t1 - horn) < 1 ? tl.letUp : undefined;
		let L = letUp ? letUp.t0 : why === "runOutClock" ? horn - RUN_OUT : horn;
		if (late) {
			for (const a of tr.acts) {
				if (a.t0 >= late.t0 - HORN_LATE && a.t0 <= late.t0) {
					L = Math.min(L, a.t0);
				}
			}
			L = Math.min(L, late.t0) - FRAME_MS;
		}
		if (holderAt(tl, letUp ? L + 1 : L - 1) !== ender) {
			continue;
		}
		const at = floorSpotOf(tr, L);
		if (!at) {
			continue;
		}
		const after = afterBeat(tl, events, beats[bi - 1], L);
		let lo = Math.max(L - lead, after.lo);
		for (const [t, sd] of tl.poss) {
			if (t <= L && t > lo - 1 && sd === team) {
				lo = Math.max(lo, t);
			}
		}
		const ta = firstStart(tl, live, team, lo, L - least, lead);
		if (ta === undefined && !letUp) {
			continue;
		}
		const d = Math.hypot(at.x - rimX(team), at.y - COURT_H / 2);
		out.push({
			beat: bi,
			team,
			shooter: ender,
			...(letUp ? { letUp } : {}),
			kind: d <= 9 ? "rim" : d < 21 ? "mid" : "three",
			made: false,
			release: L,
			at,
			ta: ta ?? L,
			lose: { how: "keep", by: L },
		});
	}
	return out;
};
// (A shot let go this near the horn is the late one, ms. The last of a
// game run out, ms: the director's FINAL_DRIBBLE, his concede.)
const HORN_LATE = 2500;
const RUN_OUT = 3600;
// (The man who fouls him this near him as the director has it, feet - or
// it was away from the ball.)
const FOUL_ON = 6;

// The floor's word for where a man plays (see floor.ts setUp).
const posOf = (pos: string | undefined): string => {
	switch (pos) {
		case "PG":
		case "SG":
		case "G":
			return "G";
		case "GF":
			return "G-F";
		case "FC":
			return "F-C";
		case "C":
			return "C";
		default:
			return "F";
	}
};
const bigness = (pos: string) =>
	pos === "C" ? 3 : pos === "F-C" ? 2 : pos === "F" ? 1 : 0;

// Every way of pairing five with five.
const PERMS: number[][] = (() => {
	const out: number[][] = [];
	const go = (a: number[], rest: number[]) => {
		if (rest.length === 0) {
			out.push(a);
		}
		for (const r of rest) {
			go(
				[...a, r],
				rest.filter((x) => x !== r),
			);
		}
	};
	go([], [0, 1, 2, 3, 4]);
	return out;
})();

// ON A WAY OF THE FLOOR'S OWN from `from` till `to`: the director's steps aside
// on the way it would have had him go, off men who would have been there, are
// not his (see keepApart) - he is kept off whoever is really by him as he goes.
// Left in, a man down from a dunk went four feet over and back in a second,
// round nobody, at 16 ft/s. (One of them still on at either end is left.)
const noStepsAside = (tr: Track, from: number, to: number): void => {
	const all = (t0: number, t1: number) => t0 >= from && t1 <= to;
	if (tr.nudges?.some((n) => !n.thrown && all(n.t0, n.t1))) {
		tr.nudges = tr.nudges.filter((n) => n.thrown || !all(n.t0, n.t1));
	}
	const over = (q: Sep) => q.t0 + (q.dx.length - 1) * SEP_MS;
	if (tr.sep?.some((q) => all(q.t0, over(q)))) {
		tr.sep = tr.sep.filter((q) => !all(q.t0, over(q)));
	}
};

// The floor at the window's start, from where the director has each man: his
// spot and how he is going, who has the ball, who comes to screen for him,
// who guards whom (each defender the man nearest him, all five together).
export const startOf = (
	tl: CourtTimeline,
	players: readonly CourtPlayer[],
	win: ShotWindow,
): Start | undefined => {
	const ten = tenAt(tl, win.ta);
	const holder = holderAt(tl, win.ta);
	if (!ten || holder === undefined) {
		return undefined;
	}
	const pos = new Map(players.map((p) => [p.pid, posOf(p.pos)]));
	const men: Start["men"] = [];
	const before = Math.max(win.ta - 100, shotSince(tl.cuts, win.ta));
	for (const [pid, { team, at }] of ten) {
		const tr = tl.tracks.get(pid)!;
		const was = floorSpotOf(tr, before) ?? at;
		men.push({
			pid,
			off: team === win.team,
			x: at.x,
			y: at.y,
			vx: (at.x - was.x) / 0.1,
			vy: (at.y - was.y) / 0.1,
			name: String(pid),
			pos: pos.get(pid) ?? "F",
		});
	}
	const off = men.filter((m) => m.off);
	const def = men.filter((m) => !m.off);
	// (The shooter screens for it if it is a big's shot off the screen;
	// else the biggest man near the ball.)
	const H = off.find((m) => m.pid === holder)!;
	const shooter = off.find((m) => m.pid === win.shooter);
	let screener: number | undefined;
	if (shooter && shooter.pid !== holder && bigness(shooter.pos) >= 2) {
		screener = shooter.pid;
	} else {
		let best = -Infinity;
		for (const m of off) {
			if (m.pid === holder) {
				continue;
			}
			const s = bigness(m.pos) * 10 - Math.hypot(m.x - H.x, m.y - H.y) * 0.4;
			if (s > best) {
				best = s;
				screener = m.pid;
			}
		}
	}
	let pick: number[] = PERMS[0]!;
	let cost = Infinity;
	for (const p of PERMS) {
		let c = 0;
		for (let k = 0; k < 5; k++) {
			c += Math.hypot(def[k]!.x - off[p[k]!]!.x, def[k]!.y - off[p[k]!]!.y);
		}
		if (c < cost) {
			cost = c;
			pick = p;
		}
	}
	const guards: Record<string, number> = {};
	for (let k = 0; k < 5; k++) {
		guards[String(def[k]!.pid)] = off[pick[k]!]!.pid;
	}
	return {
		hoop: [rimX(win.team), COURT_H / 2],
		holder,
		screener: screener!,
		guards,
		men,
	};
};

// The engine's word, as the floor takes it.
export const resultOf = (win: ShotWindow): Result & { at: Pt } => {
	const lose = win.lose;
	if (lose) {
		// (Lost as he would have let it go: a pass jumped thrown its time in
		// the air before it is caught, a poke a beat before; kept, there
		// where the director has him as the game takes it.)
		const by = (lose.by - win.ta) / 1000;
		const air = Math.min(0.6, Math.max(0.3, lose.air ?? 0.4));
		return {
			t:
				lose.how === "pick"
					? by - 0.15 - air
					: lose.how === "strip"
						? by - 0.18
						: by,
			shooter: win.shooter,
			kind: win.kind,
			made: false,
			at: win.at,
			lose: {
				how: lose.how,
				...(lose.thief !== undefined ? { thief: lose.thief } : {}),
				by,
				...(lose.on ? { on: lose.on } : {}),
			},
		};
	}
	return {
		t: (win.release - win.ta) / 1000,
		shooter: win.shooter,
		kind: win.kind,
		made: win.made,
		...(win.ast !== undefined ? { ast: win.ast } : {}),
		at: win.at,
	};
};

// THE FLOOR'S PLAY PUT IN. Each man's runs from the window's start to the
// shot are the floor's; after it he goes after where the director has him
// (the rebound, the run back) the way a body does - speeding up and
// slowing no harder than a man can - till he is on it, and the ball goes as
// the floor threw it. (Runs are rebuilt from the last of the director's
// knots before the window to the first after the hand-back, so none is cut
// in two.)
// Going after it: how quick (a second and a bit to close most of a gap),
// how hard at most (ft/s each second); no quicker than he goes flat out
// (possession/body.ts); on it when this near (feet) going this nearly its pace (ft/s); at the most this long
// (ms), then eased onto it - what is left of the gap taken off as he goes,
// this long a foot of it (ms), so it adds no more than a few ft/s to his
// pace. (Eased over 300 ms after 3 s, a man still off it shot across in a
// tenth or two: a lurch at 30 ft/s, every few shots.)
export const CHASE_W = (2 * Math.PI) / 1.3;
export const CHASE_ACC = 20;
// (Of CHASE_ACC, the most he pulls up with onto the director's path.)
const ONTO_BRAKE = 0.8;
// A long way off it - more than a second's running: not after the spot it
// is at now, a man left behind running after it, but across to the first
// spot on ahead of it he gets to in time going no faster than this much of
// flat out - his own, see possession/body.ts - looked this far on for (ms) -
// straight at it, the way a man cuts across to where the play is going. (Flat
// out only for the ball coming to him or going from him: at that for every
// spot, men were over 20 ft/s 1 moment in 170, NBA men 1 in 270.)
const CUT_ACROSS = 0.86;
const CUT_AHEAD = 4000;
const CUT_FROM = 1000;
// Of the spots on ahead he gets to in time, the one that is the least
// running for him onto it and on with it to as far as he looks: across to
// where the play is going, not out to meet it and back with it. A spot it
// stays on a while, he gets to no quicker than this (ft/s: NBA, the four
// seconds after a shot, p90) - a man walking over to it, not sprinting. And
// never on past the ball coming to him or going from him - picked up off
// the floor, caught, thrown: there, then, where the director has him.
const CUT_EASE = 13.9;
const CUT_TIE = 0.5;
// (A pass he throws this soon after he is free to go up the floor comes first,
// ms. One he catches doesn't: he is off with the rest and it is thrown to him on
// his way. Ours waited for it, at 4 ft/s where NBA men went 9.)
const OUTLET_MS = 1900;
// (And one it can't yet be thrown to, looked at again this much later, ms.)
const PASS_AGAIN = 100;
// (Thrown to him no harder than this, ft/s: 3 in 100 of NBA teams' first passes
// off a board were.)
const PASS_HARD = 44;
// (Let go sooner than the director has it for a man farther off: by this much
// at the least, ms.)
const SOONER_LEAST = 20;
// (And he has it so long past where the next part takes over, ms.)
const JOIN_HAS = 150;
// (A spot he gets to slower than this (ft/s) while the play still runs
// through it faster: on along it instead, not there early and stood waiting
// on it, then off again - NBA defenders after a change set off from a stand
// 0.31 times a man-minute, ours 1.3, most of the floor's that.)
const CUT_ON = 2.5;
// (Going across to it, never further from it than where the director has
// him, by more than he makes up over this long (s): at a spot four seconds
// on, a man on his run back went over at the even jog that had him there
// just as the end of it - behind his spot all the way down the floor, and
// most when it ran hardest: NBA defenders 21.5 ft from the rim 5 s after a
// change, ours 26 to the director's 21.6.) But no more than this much quicker
// than the play goes there (ft/s): a man a few strides behind it hurries,
// he does not sprint.
const KEEP_UP = 1;
const HURRY = 2;
// (Going along that, his pace brought round to it this quickly, 1/s.)
const CUT_KV = 4;
// EASED IN TO A SPOT WITH NOTHING OF HIS TO DO THERE YET: the way an NBA man
// without the ball comes up the floor - slowing at 3 to 5 ft/s2 over his last
// 15 ft or so, less and less of it as he gets there, and there as he is due
// and still moving. Not run all the way to it, stopped in a stride and stood
// at the arc a second or two till the rest are up. Going at it at v, D (ft)
// off it and T (s) before it is due, he slows by v (v / D - 1 / (T + EASE_ON))
// - that much, kept to all the way, has him there EASE_ON late, so never quite
// stopped by then - from when it is EASE_FROM (ft/s2) or more on. (Running to
// all but a stop inside a second, coming up after a made basket: NBA 10 in 100,
// ours 34 before, 13 now; ahead of the ball off a board or a steal 21, 60 and
// 32. 81 SportVU games. Tools: /mnt/project-files/threads/offense-ease-in/.)
const EASE_FROM = 3.5;
const EASE_ON = 0.5;
export const easesIn = (at: number, D: number, T: number): number =>
	at <= 0 ? 0 : at * (at / Math.max(0.5, D) - 1 / (T + EASE_ON));
// The man with the ball does not cut across to where he takes it: the way he
// takes it is the play - out to his lane, up it, round a man. Back onto it as
// soon as he gets there going this much (ft/s) quicker than it goes.
const CARRY_ON = 4;
// HIS OWN RUN across to it - not after the ball, not on the director's
// moves: with his own body (possession/body.ts, his speed and quickness),
// as hard as the pace across to it asks of him (see movement.ts effortFor),
// the push built up and let go as a body does. Turned back the way he came,
// he slows and comes round over a second or so, as NBA men do. (NBA
// tracking, 21 games, the 3 s after each shot: men going one way at 6 ft/s
// and more who then went the other, of a shot, 0.19 under 6 ft/s for 0.8 s
// or less, 0.33 for 0.9 to 1.5 s; ours, at CHASE_ACC every way - stopped
// dead and off again - 0.27 and 0.20.)
const ON_IT = [0.2, 0.8] as const;
const CHASE_MOST = 8000;
// (Longer, looked at again every CHASE_ON, as long as what is left of the way
// is more than he can be eased over on the run - no longer than CHASE_LATEST
// more, ms. A man 43 ft off it as the time ran out was at 36 ft/s all the way
// up the floor.)
const CHASE_ON = 250;
const CHASE_LATEST = 6000;
// (How much of the way a man is off where the director has him he still is a
// second or so on, as a defender getting back reads him: gettingBack.ts.)
const LATER_OFF = 0.4;
// THE BRAKES: never going at a spot on ahead of him faster than he can slow,
// by the time he is there, to the pace the director has him at then - pulled
// up as hard as ONTO_BRAKE of CHASE_ACC asks, harder (to CHASE_ACC) if that
// is not enough. A man run after his spot from far off, at 17 ft/s, no
// longer ran 4 ft on past where the director stops him and back - under the
// basket, behind the glass. Looked this far on (ms): long enough to pull up
// from his top speed.
const BRAKE_AHEAD = 1500;

// HOW SOON EACH MAN PLAYS THE SHOT. Not all ten off after where the director
// has them the instant it leaves the shooter's hand: each a beat of his own
// later, till then going on as he was. (NBA tracking, 6 games, 5,400 men at
// a shot, the shooter aside: 38% already speeding up or turning hard as it
// goes - going on with what they were doing - and of the rest, the first
// time each did (over 6 ft/s2 for a tenth), at 0, 5%, 10% ... 100% of them
// (s): half after 0.6 s, one in seven not within 2.4. Our men all went at
// once: 69% of them that hard the tenth it went up, 40% now.)
const REACT_S = [
	0.05, 0.1, 0.1, 0.2, 0.2, 0.3, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 1.0, 1.2, 1.4,
	1.6, 1.9, 2.4, 2.6, 2.8, 3.0,
];
// (Going on as he was: what he was speeding up or turning by as it went up,
// let go over this long (ms) - a cut finished, not one made - and over to
// where the director has him no harder than this (ft/s, a second), under
// the 6 that counts as off after it.)
const REACT_EASE = 250;
const REACT_PUSH = 5;
// (And his pace his own till then: over toward it by turning, not pulled up
// short by it - the director has most of them stood as the shot goes up -
// nor set off after it. NBA, 6 games, half-court shots: of the men not off
// after it yet, their pace changed by -2.0 / -0.6 / 0.65 / 1.9 / 3.0 ft/s a
// second, p10 to p90, speeding up a little if anything; ours were pulled up
// at 5, and stood at the release 26% to the NBA's 17%. Slowing and speeding
// up no more than these, ft/s a second.)
const REACT_SLOW = 2;
const REACT_GAIN = 3;
// THE LINES: his run pulled up inside them by so far (feet) - no further out
// than the director's own way for him goes there, if that is over one (up a
// step off the floor after a layup, out to throw it in).
const LINE_IN = 0.5;
// (Over one, carried on past the end of his drive: back in at this pace, ft/s,
// at the least, pushed to it so hard.)
const BACK_IN = 8;
const BACK_IN_KV = 5;
const OUT_BEFORE = 14;
// (Not out there by when he was to throw it in - his hips this far over the
// line, ft - he goes on out: the rest of his way as much later, this many steps
// at the most, and made up a step in so many once he has.)
const OUT_THERE = 1.9;
const OUT_SPOT = 2.4;
const overBy = (P: Pt): number =>
	Math.max(-P.x, P.x - COURT_W, -P.y, P.y - COURT_H);
const isOut = (P: Pt): boolean => overBy(P) >= OUT_THERE;
const outThere = (P: Pt): Pt | undefined => {
	const ways = [-P.x, P.x - COURT_W, -P.y, P.y - COURT_H];
	const over = overBy(P);
	const by = OUT_SPOT - over;
	return isOut(P)
		? undefined
		: [
				{ x: -by, y: 0 },
				{ x: by, y: 0 },
				{ x: 0, y: -by },
				{ x: 0, y: by },
			][ways.indexOf(over)]!;
};
// (His way out there by the throw at each of `throwsIn`, from so long before.)
const outForThrows = (
	path: Pt[],
	throwsIn: readonly (readonly [number, number])[],
	since = 0,
): void => {
	for (const [from, k] of throwsIn) {
		const out = path[k] && outThere(path[k]);
		for (let j = Math.max(from, since); out && j <= k; j++) {
			path[j] = { x: path[j]!.x + out.x, y: path[j]!.y + out.y };
		}
	}
};
const OUT_LATE = 16;
const OUT_MADE_UP = 4;
// (Never so late he is not there for his part in it: going after it this
// long (ms) before he has the ball - a rebound, a pass - or is to be doing
// something where the director has him (a box-out, say), and sooner by as
// long as it takes him to get there going no faster than CUT_EASE.)
const REACT_SPARE = 600;
const reactAfter = (pid: number, R: number): number => {
	const u = hash01(pid * 61 + 17, Math.round(R)) * (REACT_S.length - 1);
	const i = Math.min(REACT_S.length - 2, Math.floor(u));
	return (REACT_S[i]! + (REACT_S[i + 1]! - REACT_S[i]!) * (u - i)) * 1000;
};
const SETTLE_FT = 250;
const SETTLE_MOST = 3000;
// (Eased onto it on the run, longer if that would have him faster on the way
// than he runs flat out - or than this much, ft/s, over the director's own pace: two
// feet made up in half a second by a man going 19 had him at 26.)
const SETTLE_ADD = 2;
const quickA: Pt = { x: 0, y: 0 };
const quickB: Pt = { x: 0, y: 0 };
const tooQuickOn = (
	tr: Track,
	from: number,
	left: Pt,
	ms: number,
	flatOut: number,
): boolean => {
	const k = 1000 / STEP;
	runSpotTo(tr, from, quickA);
	let w = 1;
	for (let t = STEP; t < ms + STEP; t += STEP) {
		runSpotTo(tr, from + t, quickB);
		const vx = (quickB.x - quickA.x) * k;
		const vy = (quickB.y - quickA.y) * k;
		const w1 = 1 - ease(Math.min(1, t / ms));
		const by = (w1 - w) * k;
		if (
			Math.hypot(vx + left.x * by, vy + left.y * by) >
			Math.max(flatOut, Math.hypot(vx, vy) + SETTLE_ADD)
		) {
			return true;
		}
		quickA.x = quickB.x;
		quickA.y = quickB.y;
		w = w1;
	}
	return false;
};
// (Whether that has him over a line on the way, the director's own way in from
// it all through: well ahead of where he has him, say, eased back onto it on
// past the end of it. He waits for it where it is to come by.)
const overLineOn = (tr: Track, B: number, off: Pt, ms: number): boolean => {
	for (let t = B + 100; t < B + ms; t += 100) {
		const p = runSpotOf(tr, t);
		if (!onCourt(p)) {
			return false;
		}
		const u = (t - B) / ms;
		const k = 1 - u * u * (3 - 2 * u);
		if (!onCourt({ x: p.x + off.x * k, y: p.y + off.y * k })) {
			return true;
		}
	}
	return false;
};
// (Whether the ball in the air there is a pass put on the floor on its way to
// a man, its k-th stretch the way down to it.)
const bouncedOn = (ball: readonly BallSeg[], k: number): boolean => {
	const s = ball[k];
	const n = ball[k + 1];
	return (
		s?.kind === "fly" &&
		!("pid" in s.to) &&
		s.to.z < 1 &&
		n?.kind === "fly" &&
		n.t0 === s.t1 &&
		"pid" in n.to
	);
};
// The pass the i'th of the ball's pieces begins, straight or off the floor: who
// throws it to whom, and from when to when it is on its way.
const passAt = (
	ball: readonly BallSeg[],
	i: number,
): { from: number; to: number; t0: number; t1: number } | undefined => {
	const s = ball[i];
	if (!isPassed(ball, i) || s?.kind !== "fly" || !("pid" in s.from)) {
		return undefined;
	}
	const last = "pid" in s.to ? s : ball[i + 1];
	return last?.kind === "fly" && "pid" in last.to
		? { from: s.from.pid, to: last.to.pid, t0: s.t0, t1: last.t1 }
		: undefined;
};
// How much sooner than the director has it (ms, at the most) the pass the i'th
// of the ball's pieces begins can be let go: once it has been in both his hands
// AIR_AFTER - or up over his head with it, OVER_UP - and he is done with what he
// was at before it.
const soonerLet = (tl: CourtTimeline, i: number): number => {
	const s = tl.ball[i];
	const held = tl.ball[i - 1];
	if (
		s?.kind !== "fly" ||
		!("pid" in s.from) ||
		held?.kind !== "hold" ||
		held.style !== "hold" ||
		held.pid !== s.from.pid
	) {
		return 0;
	}
	const acts = tl.tracks.get(held.pid)?.acts ?? [];
	const thrown = acts.findLast((a) => a.t0 < s.t0 && a.anim.startsWith("pass"));
	let least =
		held.t0 + (thrown?.anim === "passOverhead" ? OVER_UP : AIR_AFTER) - s.t0;
	for (const a of acts) {
		if (thrown && a !== thrown && a.t0 <= thrown.t0 && a.anim !== "hold") {
			least = Math.max(least, a.t1 - thrown.t0);
		}
	}
	return thrown ? Math.max(0, -least) : 0;
};
// (Whether he goes right through the spot that run of his begins at. Round a
// hard corner he goes inside it - drawn round it, see evaluate.ts - so his
// way laid afresh from there, or up to there, would leave the run on the
// other side of it a foot off.)
const THROUGH = 0.05;
const throughKnot = (tr: Track, m: Move): boolean => {
	const p = runSpotOf(tr, m.t0);
	return Math.hypot(p.x - m.from.x, p.y - m.from.y) <= THROUGH;
};
// When the director has a man off for the other end, from the shot (at `from`)
// on: his first move that has him this far (feet) nearer it this long (ms)
// after he starts it.
const OFF_FT = 12;
const OFF_BY = 1800;
const OFF_LATEST = 10_000;
const offForOtherEnd = (
	tr: Track,
	from: number,
	rim: Pt,
	at: (t: number) => Pt,
): number => {
	const away = rim.x > COURT_W / 2 ? -1 : 1;
	for (const m of tr.moves) {
		if (m.t0 > from + OFF_LATEST) {
			break;
		}
		if (m.t1 <= from || (m.to.x - m.from.x) * away <= 0) {
			continue;
		}
		const t = Math.max(m.t0, from);
		const x = at(t).x;
		if ((at(t + OFF_BY).x - x) * away >= OFF_FT) {
			return t;
		}
	}
	return Infinity;
};
// A MAN AHEAD OF WHERE THE DIRECTOR HAS HIM as he sets off up the floor (the
// floor had him farther up it as it was won) runs from there: his run as the
// director has it, from as far on in it as he is (up to LEAD_MOST ms) - not
// slowed till it has caught him up. What he is ahead by is given back easing
// in to where he is next stood on it (slower than LEAD_STOOD, ft/s), there as
// it has him there (see easesIn) - or on the way to the next thing he has to
// do, no quicker than LEAD_GIVE of the time to it.
const LEAD_MOST = 2500;
const LEAD_STOOD = 4;
const LEAD_GIVE = 0.3;
const LEAD_LAST = 7000;
const LEAD_FROM = 1500;
// How far ahead (ms), a step at a time from `from` on (see above), of a man
// at `P` then - none at all: undefined.
export const leadsOf = (
	from: number,
	P: Pt,
	away: number,
	next: number,
	at: (t: number) => Pt,
): number[] | undefined => {
	let lead = 0;
	while (lead < LEAD_MOST && (at(from + lead).x - P.x) * away < 0) {
		lead += STEP;
	}
	const leads: number[] = [];
	if (lead > 0) {
		// (His run as the director has it, STEP by STEP: how far along it he is,
		// and by when he is next stood on it.)
		const n = Math.ceil((LEAD_LAST + LEAD_MOST) / STEP) + 1;
		const len = [0];
		const stood = Array.from({ length: n }, () => n - 1);
		let was = at(from);
		for (let i = 1; i < n; i++) {
			const q = at(from + i * STEP);
			len.push(len[i - 1]! + Math.hypot(q.x - was.x, q.y - was.y));
			was = q;
		}
		for (let i = n - 2; i >= 0; i--) {
			stood[i] =
				len[i + 1]! - len[i]! < (LEAD_STOOD * STEP) / 1000 ? i : stood[i + 1]!;
		}
		let eased: number | undefined;
		// (As far along it as he is, in STEPs.)
		let i = lead / STEP;
		for (let j = 0; j * STEP < LEAD_LAST && lead > 0; j++) {
			lead = Math.min(
				(i - j) * STEP,
				Math.max(0, next - from - j * STEP) * LEAD_GIVE,
			);
			if (lead <= 0) {
				break;
			}
			leads.push(lead);
			i = j + lead / STEP;
			const a = Math.min(n - 2, Math.floor(i));
			const pace = Math.max(1e-6, len[a + 1]! - len[a]!);
			const end = stood[a]!;
			if (end === a) {
				eased = undefined;
				continue;
			}
			const D = len[end]! - len[a]! - (i - a) * pace;
			const v = Math.min(eased ?? Infinity, (pace * 1000) / STEP);
			const slow = end < n - 1 ? easesIn(v, D, ((end - j) * STEP) / 1000) : 0;
			if (eased !== undefined || slow > EASE_FROM) {
				eased = Math.max(0, v - (slow * STEP) / 1000);
				// (On along it as far as that takes him.)
				let on = Math.min(D, (eased * STEP) / 1000);
				let b = a;
				let f = i - a;
				while (b < end) {
					const left = (1 - f) * (len[b + 1]! - len[b]!);
					if (left > on) {
						f += on / (len[b + 1]! - len[b]!);
						break;
					}
					on -= left;
					b += 1;
					f = 0;
				}
				i = b + f;
			} else {
				i += 1;
			}
		}
	}
	return leads.length > 0 ? leads : undefined;
};
// (In on a turnover: moved over at the least this long (ms), and eased back
// over this long.)
const HELD_LEAST = 600;
const HELD_EASE = 900;
const SETTLE = 300;
// (No quicker back than this, ms a foot: CUT_EASE at the middle of it.)
const SETTLE_RUN = 1500 / 13.9;
// THE BOARD (see board.ts): only a rebound come down with this soon after
// the release (ms). He can be off after it this long after the release at
// the soonest (NBA men: half of them off within 0.1 s - see REACT_S), on
// as he was going for this long (s) in close, before he goes; the men up
// and reaching for it where the director had it come down for him are
// theirs no longer till this long after (ms). The nearest of theirs within
// this far of where he goes up (ft) goes at it with him - over this long
// (ms), to this far off it (ft) - and up a beat after him (ms), this long.
const BOARD_MOST = 3500;
const BOARD_READ = 150;
const BOARD_AFTER = 300;
// The man who gets it, on the glass with the rest till he goes for it: off for
// it once he would need this much of flat out to be there for it (one still
// on his way out from the shot was 26 ft from it a second before he had it,
// and back at 33 ft/s).
const BOARD_NEEDS = 0.8;
const BOARD_RIVAL = 6;
const BOARD_RIVAL_MS = 900;
const BOARD_BESIDE = 2.6;
const REACH_LEAD = 220;
// (His hands up to it, not up for it: this long before and after, ms.)
const HANDS_MS = 240;
// The rest of them right under it, either side, in at it as the first hand
// gets there: this near (ft), this many at the most. NBA men within 4 ft of it
// then: 1.8, two or more 58% of the time. (Up off the floor, few: boardJumps.ts.)
const WITH_NEAR = 4.5;
const WITH_MOST = 2;
// A loose ball (see THE BOARD): every man within this far of where it hits
// the floor (ft) breaks for it as it comes down (this long before, ms), in
// to this much of the way, no nearer than this (ft).
const BOARD_LOOSE = 15;
const BOARD_LOOSE_READ = 300;
const BOARD_LOOSE_IN = 0.45;
const BOARD_LOOSE_NEAR = 3.5;
const REACH_AFTER = 260;
// (Going after it, all ten at once: no nearer each other than this, center
// to center (feet) - up against each other, as the director keeps them -
// unless the director has the two nearer still then (a box-out, say). The
// shooter, up in his shot, holds his ground this long (ms).)
const CHASE_APART = 1.45;
// (And two of theirs under a shot, as they make room for each other - no
// farther off than this, feet, made up over so long, seconds: glassRoom.ts.)
const THEIRS_APART = 3.5;
const THEIRS_OVER = 1.2;
// (Moved aside no faster than this for it (ft/s), the rest the next step: one
// whose time after his own was up, seen where the director has him from then
// on, had a man running past moved 1.3 ft in a twentieth of a second.)
const CHASE_ASIDE = 8;
const CHASE_UP = 700;
// (Into another man's arms once he is this near where he is to have hold of him,
// feet - or this much of it is gone, a share.)
const EMBRACE_NEAR = 0.8;
const EMBRACE_LATE = 0.45;
// (The shooter moved off his own way after it: this much of that made up a
// second.)
const OWN_BACK = 4;
// (And the man who went out at him on his: no harder than this, ft/s2.)
const FLY_ACC = 30;
const EVERY = 0.05;
const STEP = EVERY * 1000;
// ALONG HIS WAY LIKE A BODY. A shot up, he looks on ahead along his way and
// eases into every start, turn and stop of it before he is there, his push
// built up and let go from what it was, never put on all at once. Sprung
// along after the spot he was to be at this moment, every man off the ball
// was off at the same instant: .2 s after a shot left the hand 36% of the
// defense was pushing over 12 ft/s2, all three away from the ball at once 17%
// of the time (NBA 4.4 and .6%: SportVU 2015-16, 27 games, 3,249 shots).
// FOLLOW_W: how quick he answers it (a second): the push itself is what
// changes, critically damped. At 3.5 he was as sudden as before, at 2 he was
// late to the glass.
// FOLLOW_AHEAD: how much each spot ahead counts, an EVERY apart - what that
// answer puts between him and a way, taken back out, so that he is on it and
// not behind it.
const FOLLOW_W = 2.6;
// (With something of his to do there this soon, EVERYs, he goes by the clock
// instead. How hard he goes about it is by how fast that has him going, from
// here to where his way is this many on.)
const FOLLOW_MEET = 20;
const FOLLOW_ASKS = 20;
// (And by how hard he has to push to be going the way his way goes this many
// on, from how he is going now. A man running in who is to be off back the
// other way ends that second about where he was: by that alone hardly any
// effort, and ours were half a foot and half a foot a second behind their way
// back a second and a half after the shot. By how he goes and not by where he
// is: a man a few inches off his way eases back on to it, and by that he
// lunged - men on the other side pushed off hard twice as often.)
const FOLLOW_TURNS = 10;
// (How long before it leaves the hand he goes by it, STEPs: the shooter's men, and
// theirs. NBA men are off by then, as they see it coming: of ten of the shooter's
// going 4 ft/s and more out of there or across as it goes up, six are on their way
// back up the floor. By where each was as it left the hand only, ours were four -
// the rest still running out to a spot by the sideline, and pulled up there.)
const GLASS_SOON = [16, 6] as const;
const FOLLOW_AHEAD: number[] = (() => {
	const w = FOLLOW_W;
	const out: number[] = [];
	let p = 0;
	let v = 0;
	let a = 1;
	const h = EVERY / 10;
	for (let i = 0; i * EVERY < 9 / w; i++) {
		let sum = 0;
		for (let n = 0; n < 10; n++) {
			a += (-w * w * w * p - 2 * w * w * v - 2 * w * a) * h;
			v += a * h;
			p += v * h;
			sum += p;
		}
		out.push(sum);
	}
	const all = out.reduce((q, x) => q + x, 0);
	return out.map((x) => x / all);
})();
const follow = (path: Pt[], j: number, P: Pt, V: Pt, A: Pt, dt: number): Pt => {
	const w = FOLLOW_W;
	const last = path.length - 1;
	let x = 0;
	let y = 0;
	for (let i = 0; i < FOLLOW_AHEAD.length; i++) {
		const q = path[Math.min(last, j + i)]!;
		x += FOLLOW_AHEAD[i]! * q.x;
		y += FOLLOW_AHEAD[i]! * q.y;
	}
	const w2 = 2 * w * w;
	const w3 = w * w * w;
	const k = 1 + 2 * w * dt;
	const a = {
		x: (A.x + (w3 * (x - P.x) - w2 * V.x) * dt) / k,
		y: (A.y + (w3 * (y - P.y) - w2 * V.y) * dt) / k,
	};
	const al = Math.hypot(a.x, a.y);
	return al > CHASE_ACC
		? { x: (a.x * CHASE_ACC) / al, y: (a.y * CHASE_ACC) / al }
		: a;
};
// (Along `way` from `from` for so many STEPs, as a body goes along it: where he is
// each, and how he goes by the last.)
const leadIn = (
	way: (t: number) => Pt,
	from: number,
	steps: number,
	p: Pt,
	v: Pt,
	a: Pt,
): { at: Pt[]; v: Pt; push: Pt } => {
	const dt = STEP / 1000;
	const path = Array.from({ length: steps + FOLLOW_AHEAD.length }, (_, i) =>
		way(from + i * STEP),
	);
	const at = [p];
	let going = v;
	let push = a;
	for (let i = 0; i < steps; i++) {
		push = follow(path, i, at[i]!, going, push, dt);
		going = { x: going.x + push.x * dt, y: going.y + push.y * dt };
		at.push({ x: at[i]!.x + going.x * dt, y: at[i]!.y + going.y * dt });
	}
	return { at, v: going, push };
};
// (Laid down as runs no straighter than he went, feet: the floor's men
// curve, the way real men do - see toMoves.)
const CURVED = 0.03;
// A pass let go this long (ms) after his arm goes, and the arm through this
// long after; a catch in his hands this long either side of it.
const WIND = 120;
// An NBA pass is in the air 0.2 s at the least (under 10 ft: p1 and p5,
// SportVU, 57,434 passes) and goes no faster than 48 ft a second (p95 47.5,
// p99 53.6); the engine flicks short ones across in a tenth. Never let go
// sooner than this after the ball last came to him or went down (ms).
const AIR_LEAST = PASS_AIR_LEAST;
const PASS_TOP = 48;
// (A pass's way looked along this often, ms: see wayNear.)
const OVER_STEP = 20;
// OVER THE TOP, OVER HIM. A ball thrown up over a man goes over the top of
// his head - not into his face - clear of his hair by OVER_ROOM (see
// learned/overTop.ts): let go from up over the passer's head (see
// overheadHeights), it is in the air long enough to rise that high by the
// time it gets to him, as the ball does, under gravity (see overAir).
// (AIR_AFTER is the least from when it last came to him to when it goes: the
// quickest touch pass is still caught first.)
const AIR_AFTER = 150;
// Up over his head with it - from his hands where he caught it, or picked
// it up off his dribble - before he lets it go over the top: as long as
// taking it up for a lob (ms). Let go sooner, it goes from his chest,
// into the face of the man in front of him.
const OVER_UP = LOB_WIND;
const FOLLOW = 180;
const CATCH = [90, 110] as const;
// A PASS OFF HIS DRIBBLE: from his last bounce to the ball leaving his
// hands, as NBA handlers' went (SportVU, 17 games, 3,400 passes off the
// dribble in the half court), by how fast he went over the last half second
// before it - at these paces (feet a second), its length (s) at 2.5%, 5%,
// 10% ... 95%, 97.5%. Stood, he picks it up and holds it a while, a second
// at the middle; on the move it goes on the next step or so, 0.6 s. So he
// picks it up that long before, less the ball's way up to his hands off the
// bounce (DOWN of a bounce down, the rest up: see evaluate.ts).
const OFF_PACE = [1.8, 4.4, 8, 12.7];
const OFF_Q = [
	[
		0.36, 0.44, 0.48, 0.56, 0.64, 0.68, 0.76, 0.84, 0.88, 0.96, 1.02, 1.12,
		1.16, 1.24, 1.32, 1.44, 1.56, 1.68, 1.92, 2.4, 2.76,
	],
	[
		0.28, 0.34, 0.4, 0.48, 0.52, 0.56, 0.6, 0.64, 0.68, 0.72, 0.76, 0.8, 0.84,
		0.88, 0.96, 1.03, 1.12, 1.24, 1.4, 1.76, 2.09,
	],
	[
		0.28, 0.32, 0.36, 0.4, 0.44, 0.48, 0.52, 0.52, 0.56, 0.6, 0.64, 0.65, 0.68,
		0.72, 0.76, 0.8, 0.88, 0.92, 1.04, 1.31, 1.52,
	],
	[
		0.24, 0.28, 0.36, 0.4, 0.44, 0.48, 0.48, 0.52, 0.56, 0.56, 0.6, 0.64, 0.64,
		0.68, 0.72, 0.76, 0.8, 0.88, 0.96, 1.12, 1.28,
	],
];
// (Picked up no later than WIND before it - his arm goes with it in both
// hands - and with no more floor than this under him from then (feet): his
// two steps.)
const OFF_STEPS = 5;
// How long before the pass (ms) he picks it up, going `pace` with the
// nearest of theirs `room` off: `u` of the way through NBA handlers'.
const offDribble = (pace: number, room: number, u: number): number => {
	const row = (k: number) => {
		const q = OFF_Q[k]!;
		const f = Math.min(1, Math.max(0, u)) * (q.length - 1);
		const i = Math.min(q.length - 2, Math.floor(f));
		return q[i]! + (q[i + 1]! - q[i]!) * (f - i);
	};
	let k = 0;
	while (k < OFF_PACE.length - 2 && pace > OFF_PACE[k + 1]!) {
		k += 1;
	}
	const w = Math.min(
		1,
		Math.max(0, (pace - OFF_PACE[k]!) / (OFF_PACE[k + 1]! - OFF_PACE[k]!)),
	);
	const off = (row(k) + (row(k + 1) - row(k)) * w) * 1000;
	return off - (1 - DOWN) * (1000 / dribbleBeat(room, pace));
};

const ease = (u: number) => u * u * (3 - 2 * u);

// What his legs are doing, in the court's words, from the floor's and how
// fast he goes.
const animOf = (floor: string, v: number, off: boolean): AnimName => {
	// (Walking it or going at it, the court's gait from his pace - see
	// evaluate.ts runAnim: a dribble all the same, so he stays squared up
	// to his man as a man walking it does - see plannedYaw.)
	if (floor === "dribble") {
		return "dribble";
	}
	if (!off && (floor === "guard" || floor === "slide")) {
		return v < 1 ? "guard" : "shuffle";
	}
	// (Helping, sagging off: up on his feet, ready - see moves/stage.ts -
	// and moving, up on his feet too, at his pace: across the way he faces,
	// side steps; going back, walking backward (see evaluate.ts stepsOf,
	// shownSteps). Not down in a defender's slide, his arms out wide.)
	if (!off && floor === "help" && v < 1) {
		return "help";
	}
	return v < 4.5 ? "walk" : v < 9 ? "jog" : v < 15 ? "run" : "sprint";
};

// IN FOR THE BOARD (see THE BOARD): the man the game gives the offensive
// board to stood out on the floor as it went up, where NBA ones mostly are
// not: the game picks him by his ratings, not by who is near, and where he is
// was drawn as if nobody knew. NBA ones (SportVU 2015-16, 81 games, 505 own
// boards) were 20 ft from the rim at the median two seconds before it went
// up and 12 as it did, a quarter of them within 7 and a quarter past 22; ours
// 23 at both. Off the ball, nothing to do with it for a beat before the
// shot, he goes in as a crasher does - his man with him - to where an NBA one
// as far out as he is among his like was. Only the floor's frames before the
// shot: nothing the game decides moves.
// (Ours this far from the rim (ft) at the release, NBA ones this far, at the
// same shares of each; no more than this; over up to this long before it
// (ms), no less than this, from this long after he last had it or set a
// screen; no faster than this on top of how he was going (ft/s), nor up
// within this of another man (ft) - his man, within this of him as it
// begins, with him.)
type Creep = {
	at: readonly number[];
	to: readonly number[];
	longer?: readonly number[];
	most: number;
	ms: number;
	pace: number;
};
const CREEP: Creep = {
	at: [0, 8.4, 15.5, 23.5, 28.4, 32.9, 42],
	to: [0, 4.6, 7.1, 9.7, 15, 20.5, 33],
	longer: [0, 5.8, 10.5, 20, 24.8, 28.2, 38],
	most: 12,
	ms: 2000,
	pace: 7,
};
// (One he has so soon after it is on the rim (s) went to a man already near
// it; one up for grabs so much longer, off hands and the floor, to a man out
// there as often as not: 10 ft from the rim at the median as it goes up, had
// within 1.4 s, and 20, had after 2.2. That is `to` and `longer`.)
const HAD = [1.2, 2.3] as const;
const CREEP_LEAST = 600;
const CREEP_AFTER = 300;
// (Not for less than this, ft.)
const CREEP_FEET = 0.75;
// (One who goes straight back up with it was in there already: 117 of them.)
const CREEP_UP: Creep = {
	...CREEP,
	to: [0, 3.5, 5.2, 8.2, 13, 22.8, 32],
	longer: undefined,
	most: 18,
	ms: 2400,
	pace: 9,
};
const CREEP_APART = 2.4;
// (He, or the man who has him, no quicker than this for it, ft/s, over so many
// frames: the man on one 24 feet in went with him as far, from 12 feet nearer -
// through the lane at 31 ft/s and ten feet past the baseline.)
const CREEP_TOP = 22;
const CREEP_OVER = 6;
const CREEP_HIS = 8;
const CREEP_ROUND = [0, 0.35, -0.35, 0.7, -0.7, 1.1, -1.1, 1.5, -1.5];
// And the man of theirs who gets it, off his man on the same spot: the
// defensive rebounder stood a fifth nearer the rim at the release than the
// others with a man as far out (NBA tracking, 1,058 defensive boards off
// shots of 8 ft and more, 21 games: his man 14-20 ft out, he 9.5 ft from it
// to their 12.1; 20-24, 11.4 to 14.2; farther, 14.7 to 17.2 - as much of the
// way at the quarters too), a twelfth with a man in close. Ours were where
// anybody was: 14+ ft out 42% of the time to the NBA's 23%. (That much of
// his way in, his man this far out - ft - and in between, between.)
const SAG_IN = [0.09, 0.19] as const;
const SAG_MAN = [12, 16] as const;
const SAG_LEAST = 0.4;
// (Up to his pace over the first half of it, and still going at it as the ball
// leaves the shooter's hand: on in for the board, not stopped there.)
const goingIn = (u: number): number => (u < 0.5 ? u * u : u - 0.25) / 0.75;
const creepTo = ({ at, to, longer }: Creep, d: number, had: number): number => {
	const [k, w] = between(at, d);
	const near = to[k]! + (to[k + 1]! - to[k]!) * w;
	const by = longer
		? Math.min(1, Math.max(0, (had - HAD[0]) / (HAD[1] - HAD[0])))
		: 0;
	return longer && by > 0
		? near + (longer[k]! + (longer[k + 1]! - longer[k]!) * w - near) * by
		: near;
};
const creepIn = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	times: number[],
): void => {
	const R = win.release;
	if (win.lose || win.made) {
		return;
	}
	const bb = boardBall(tl.ball, win.team, R, win.shooter);
	const trR = bb ? tl.tracks.get(bb.r) : undefined;
	if (!bb || !trR || bb.top - R > BOARD_MOST) {
		return;
	}
	const theirs = trR.team !== win.team;
	const last = inWin.length - 1;
	const k = inWin[last]!.p.findIndex((q) => q[0] === bb.r);
	if (k < 0 || times[last]! < R - 1) {
		return;
	}
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const P = { x: inWin[last]!.p[k]![1], y: inWin[last]!.p[k]![2] };
	const dR = Math.hypot(P.x - rim.x, P.y - rim.y);
	const creep = !theirs && backUpOf(tl, trR, bb.top) ? CREEP_UP : CREEP;
	// (Whose man he is on, as it goes up: the nearest of them, and not the
	// man who shoots it, him he is out on.)
	let manOut = 0;
	if (theirs) {
		let near = Infinity;
		let on = -1;
		for (const q of inWin[last]!.p) {
			const d = Math.hypot(q[1] - P.x, q[2] - P.y);
			if (tl.tracks.get(q[0])?.team === win.team && d < near) {
				near = d;
				on = q[0];
				manOut = Math.hypot(q[1] - rim.x, q[2] - rim.y);
			}
		}
		if (on === win.shooter && near < GLASS_ON) {
			return;
		}
	}
	// (From when: a beat after he last had it, or last set a screen.)
	let t0 = Math.max(times[0]!, R - creep.ms);
	for (let j = 0; j <= last; j++) {
		const f = inWin[j]!;
		if (f.b[3] === bb.r || f.p[k]![4] === "screen") {
			t0 = Math.max(t0, times[j]! + CREEP_AFTER);
		}
	}
	const span = R - t0;
	if (span < CREEP_LEAST) {
		return;
	}
	const j0 = times.findIndex((t) => t >= t0);
	const least = theirs ? SAG_LEAST : CREEP_FEET;
	// His man: the nearest of theirs as it begins, not the man on the ball.
	const holder0 = inWin[j0]!.b[3];
	const hk = inWin[j0]!.p.findIndex((q) => q[0] === holder0);
	let his = -1;
	let hisD = theirs ? 0 : CREEP_HIS;
	inWin[j0]!.p.forEach((q, j) => {
		if (j === k || tl.tracks.get(q[0])?.team === win.team) {
			return;
		}
		const m = inWin[j0]!.p[k]!;
		const d = Math.hypot(q[1] - m[1], q[2] - m[2]);
		if (d < hisD) {
			hisD = d;
			his = j;
		}
	});
	if (his >= 0 && hk >= 0) {
		const h = inWin[j0]!.p[hk]!;
		const q = inWin[j0]!.p[his]!;
		let onBall = Infinity;
		inWin[j0]!.p.forEach((o, j) => {
			if (tl.tracks.get(o[0])?.team !== win.team) {
				onBall = Math.min(onBall, Math.hypot(o[1] - h[1], o[2] - h[2]));
			}
		});
		if (Math.hypot(q[1] - h[1], q[2] - h[2]) <= onBall + 1e-6) {
			his = -1;
		}
	}
	const S = theirs
		? dR *
			(SAG_IN[0] +
				(SAG_IN[1] - SAG_IN[0]) *
					Math.min(
						1,
						Math.max(0, (manOut - SAG_MAN[0]) / (SAG_MAN[1] - SAG_MAN[0])),
					))
		: Math.min(
				creep.most,
				dR - creepTo(creep, dR, (bb.top - bb.A) / 1000),
				(creep.pace * span) / 1000,
			);
	// (Straight in, or round to one side of the lane or the other.)
	let u = { x: 0, y: 0 };
	const toward = (S: number, round: number) => {
		const c = Math.cos(round);
		const s = Math.sin(round);
		const x = (P.x - rim.x) / dR;
		const y = (P.y - rim.y) / dR;
		const r = dR - S;
		const to = {
			x: rim.x + (x * c - y * s) * r - P.x,
			y: rim.y + (x * s + y * c) * r - P.y,
		};
		u = { x: to.x / S, y: to.y / S };
	};
	// (As far in as keeps him off every other man the whole way - a fifth
	// less each try.)
	const moved = (j: number, by: number) =>
		j < j0
			? 0
			: by * (theirs ? ease : goingIn)(Math.min(1, (times[j]! - t0) / span));
	const clear = (by: number) => {
		for (let j = j0; j <= last; j++) {
			const f = inWin[j]!;
			const m = moved(j, by);
			const me = { x: f.p[k]![1] + u.x * m, y: f.p[k]![2] + u.y * m };
			// (Both of them on the floor, and neither sent quicker than he runs.)
			for (const i of his >= 0 ? [k, his] : [k]) {
				const q = f.p[i]!;
				const x = q[1] + u.x * m;
				const y = q[2] + u.y * m;
				if (!(x > 1 && x < COURT_W - 1 && y > 1 && y < COURT_H - 1)) {
					return false;
				}
				const b = Math.max(j0, j - CREEP_OVER);
				const w = inWin[b]!.p[i]!;
				const on = m - moved(b, by);
				const long = (times[j]! - times[b]!) / 1000;
				const dx = q[1] - w[1];
				const dy = q[2] - w[2];
				if (
					Math.hypot(dx + u.x * on, dy + u.y * on) >
					Math.max(CREEP_TOP * long, Math.hypot(dx, dy)) + 1e-6
				) {
					return false;
				}
			}
			for (let q = 0; q < f.p.length; q++) {
				if (q === k) {
					continue;
				}
				const o = f.p[q]!;
				const om = q === his ? m : 0;
				const d = Math.hypot(o[1] + u.x * om - me.x, o[2] + u.y * om - me.y);
				const was = Math.hypot(o[1] - f.p[k]![1], o[2] - f.p[k]![2]);
				if (d < Math.min(CREEP_APART, was)) {
					return false;
				}
				if (q !== his && his >= 0) {
					const h = f.p[his]!;
					const hx = h[1] + u.x * m;
					const hy = h[2] + u.y * m;
					const dh = Math.hypot(o[1] - hx, o[2] - hy);
					const wasH = Math.hypot(o[1] - h[1], o[2] - h[2]);
					if (dh < Math.min(CREEP_APART, wasH)) {
						return false;
					}
				}
			}
		}
		return true;
	};
	let by = S;
	const ways = theirs ? [0] : CREEP_ROUND;
	for (; by >= least; by *= 0.8) {
		const way = ways.find((round) => {
			toward(by, round);
			return clear(by);
		});
		if (way !== undefined) {
			break;
		}
	}
	if (by < least) {
		return;
	}
	for (let j = j0; j <= last; j++) {
		const m = moved(j, by);
		for (const q of his >= 0 ? [k, his] : [k]) {
			const row = inWin[j]!.p[q]!;
			row[1] += u.x * m;
			row[2] += u.y * m;
		}
	}
};

// (What comes with the shot begins no sooner than this before it, ms: the
// gather, a dunk's last strides. With a turnover, the thief's poke or
// catch.)
const SHOT_ACT = 1200;
// (The man with it going back out from the rim - more than this far round
// from it, radians - at this pace and on (ft/s): turned and run.)
const AWAY = (100 * Math.PI) / 180;
const RUN_BACK = 8;
const LOSE_ACT = 300;
// THE MAN A SCREEN IS SET ON, AND THE HIT. Of the other side, the man a
// screener comes nearest in the frames he is set (from j0 to j1): where he
// is as they meet, when (the frames' own time), how near, how fast he was
// coming at him over the HIT_LOOK ms before, and where the screener is.
// Coming by it - middles within HIT_GAP ft, closing at HIT_CLOSE ft/s or more
// - he gets over it: turned side on to the screener to go by him thin, the
// near arm up over him, his eyes on the man he is chasing (poses.ts getOver),
// from HIT_LEAD ms before they meet to HIT_ON after.
const HIT_GAP = 2.6;
const HIT_CLOSE = 1.5;
const HIT_LOOK = 400;
const HIT_LEAD = 280;
const HIT_ON = 420;
// (His man: the one of the screener's side nearest him HIS_MAN ms before, not
// the screener - looked at where he is LOOKS_ON ms after they meet.)
const HIS_MAN = 700;
const LOOKS_ON = 350;
type ScreenHit = {
	pid: number;
	t: number;
	x: number;
	y: number;
	d: number;
	close: number;
	at: Pt;
	// Where the man he is chasing goes, if there is one.
	after?: Pt;
};
const screenMet = (
	tl: CourtTimeline,
	team: Side,
	frames: TapeFrame[],
	k: number,
	j0: number,
	j1: number,
): ScreenHit | undefined => {
	let best: ScreenHit | undefined;
	const near = (j: number, m: number) => {
		const a = frames[j]!.p[k]!;
		const b = frames[j]!.p[m]!;
		return Math.hypot(a[1] - b[1], a[2] - b[2]);
	};
	for (let j = j0; j <= j1; j++) {
		const ps = frames[j]!.p;
		for (let m = 0; m < ps.length; m++) {
			const pid = ps[m]![0];
			if (m === k || tl.tracks.get(pid)?.team === team) {
				continue;
			}
			const d = near(j, m);
			if (!best || d < best.d) {
				const t = frames[j]!.t;
				let i = j;
				while (i > 0 && t - frames[i - 1]!.t <= HIT_LOOK) {
					i--;
				}
				const dt = (t - frames[i]!.t) / 1000;
				best = {
					pid,
					t,
					x: ps[m]![1],
					y: ps[m]![2],
					d,
					close: dt > 0 ? (near(i, m) - d) / dt : 0,
					at: { x: ps[k]![1], y: ps[k]![2] },
				};
			}
		}
	}
	if (best) {
		const met = best;
		const at = (t: number) =>
			(frames.find((f) => f.t >= t) ?? frames.at(-1)!).p;
		const was = at(met.t - HIS_MAN);
		const him = was.find((q) => q[0] === met.pid)!;
		let man: number | undefined;
		let least = Infinity;
		for (let m = 0; m < was.length; m++) {
			const q = was[m]!;
			const d = Math.hypot(q[1] - him[1], q[2] - him[2]);
			if (m !== k && tl.tracks.get(q[0])?.team === team && d < least) {
				least = d;
				man = m;
			}
		}
		if (man !== undefined) {
			const q = at(met.t + LOOKS_ON)[man]!;
			met.after = { x: q[1], y: q[2] };
		}
	}
	return best;
};
// The least of a screen held worth his planting himself for it, in ms.
const SET_LEAST = 200;
// Still on his way to it faster than this (ft/s), he runs yet: he gathers
// himself for it as he slows, SET_BEFORE ms before they meet at the latest.
const SET_PACE = 7;
const SET_BEFORE = 250;
// The first of the frames he is set for a screen in, from j0, the two meeting
// at `t`.
const setFrom = (frames: TapeFrame[], k: number, j0: number, t: number) => {
	let j = j0;
	while (j > 0 && j + 1 < frames.length && frames[j + 1]!.t <= t - SET_BEFORE) {
		const a = frames[j - 1]!;
		const b = frames[j + 1]!;
		const pace =
			(Math.hypot(b.p[k]![1] - a.p[k]![1], b.p[k]![2] - a.p[k]![2]) * 1000) /
			(b.t - a.t);
		if (pace <= SET_PACE) {
			break;
		}
		j++;
	}
	return j;
};

// The screen a passer goes on to set once it has left his hands (`left`, by
// the floor's frames): his arms are the pass's till it is thrown and followed
// through (`thrown`), and he plants himself for the screen after that. The
// pass can go later than the floor had it, or his arms be up before it, and
// neither is done out of a screener's stance.
const setAfter = (sets: Act[], tr: Track, left: number, thrown: Act): void => {
	for (const set of sets) {
		if (set.t0 < left - 1 || set.t0 >= thrown.t1 || !tr.acts.includes(set)) {
			continue;
		}
		set.t0 = thrown.t1;
		if (set.t1 - set.t0 < SET_LEAST) {
			tr.acts.splice(tr.acts.indexOf(set), 1);
		}
	}
};

const takeHits = (tl: CourtTimeline, hits: ScreenHit[]): void => {
	for (const h of hits) {
		const tr = tl.tracks.get(h.pid);
		if (!tr || h.d > HIT_GAP || h.close < HIT_CLOSE) {
			continue;
		}
		const t0 = h.t - HIT_LEAD;
		const t1 = h.t + HIT_ON;
		if (!tr.acts.some((x) => x.t1 > t0 && x.t0 < t1)) {
			const to = h.after ?? h.at;
			// (The screener on his left, his left arm.)
			const left =
				(to.x - h.x) * (h.at.y - h.y) - (to.y - h.y) * (h.at.x - h.x) < 0;
			tr.acts.push({
				t0,
				t1,
				anim: "getOver",
				look: { ...to },
				...(left ? { mirror: true } : {}),
				...byFilm(tl, "getOver"),
			});
		}
	}
};

const before = (
	list: { t0: number; t1: number; jump?: [number, number, number] }[],
	A: number,
	B: number,
	lead = SHOT_ACT,
	// (Whatever is under way then, on to its end.)
	whole = false,
) =>
	list.flatMap((a) => {
		// (Over before the window, not begun till it is over, or on past its
		// end - the shot, a hand up at it: kept. Begun before it: cut back
		// to its start - but a jump he is already down from, kept whole: the
		// landing from up for a board as the window starts on it, not the
		// jump played again faster to fit.)
		if (
			a.t1 <= A ||
			a.t0 >= B ||
			(a.t0 >= Math.max(A, B - lead) && a.t1 > B + 1) ||
			(a.jump && a.t0 < A && a.t0 + a.jump[1] * (a.t1 - a.t0) <= A + 1) ||
			(whole && a.t0 < A && a.t1 <= A + GOES_ON)
		) {
			return [a];
		}
		if (a.t0 < A && A - a.t0 >= 100) {
			return [{ ...a, t1: A }];
		}
		return [];
	});

// (So long after he has it, at the most, ms.)
const GOES_ON = 1500;

// HIS OWN MOVE INTO HIS SHOT (see the director's Act.own): the step-back,
// the side-step, the hesitation the director had him get it off with - gone
// with the rest of his window - played again on the floor's way into his
// spot. Dribbled on into where he plants, a step past it, and hopped back
// (or across) to where the floor lets it go from, his man left there; or
// eased up on his dribble short of it - the hesitation, his eyes at the rim
// - and on into his pull-up (none of it, off his dribble already up into
// it, in his spot). As the floor has him coming into it - and left out
// where it would take him faster than a drive, or not off his dribble.
// (The move begun no sooner than this before he lets it go, ms; on his way
// into it one of these long - see ownMove - on his dribble all of it: a way
// in laid off where the floor has him stood with it in his hands would walk
// him there with the ball, his pivot foot and all.)
const OWN_LEAD = 2000;
// The finishes picked again off the floor's way in (see spliceFloor), and
// no faster than this (feet a second, a tenth at a time over the last 0.7 s)
// he all but stopped on the way.
const REPICKED = new Set<AnimName>([
	"layup",
	"fingerRoll",
	"powerLayup",
	"scoop",
]);
const FINISH_STOPPED = 3;
const OWN_IN = [400, 550, 700, 850, 1000, 1150, 1300, 1450, 1600];
// No faster than this on his way into it (feet a second) - this, if it can
// be.
const OWN_FAST = 17;
const OWN_EASY = 12;
// Hopped this far (feet), as the director had him - and his man no nearer
// him than this as he plants (eased off him into it, and on back to where
// the floor has him as it goes up: up at him late).
const OWN_HOP: [number, number] = [1.8, 3.2];
const OWN_ROOM = 2.4;
// And left there by the hop: no nearer him than this as he lets it go
// (feet) - closing out on him from there.
const OWN_LEFT = 4;
// Nobody of theirs nearer him than this on his new way (feet, center to
// center - or the floor's, nearer), moved aside over this long either side
// of it (ms).
const OWN_APART = 2;
const OWN_APART_MS = 250;
// Of those that come through, a step-back kept this often from where he
// lets it go (the rest his pull-up as the floor has it): as often as the
// league's - of its jumpers off the dribble, 2015-16 (SportVU, 636 games),
// 8.8% from mid-range and 5.4% from three were step-backs. Through to the
// floor: 7% and 13.5% (nine games).
// (In a game that doesn't say which are: one that does has them as often as the
// league to begin with, and every one of them shown.)
const OWN_KEEP: Partial<Record<Kind, number>> = { mid: 1, three: 0.4 };
// The hesitation this far short of his spot (feet) - a burst on to it after,
// if there is this long for it (ms) - his feet still all but stopped under
// him through it (feet a second, as he comes into it).
const OWN_ON = 2.5;
const OWN_BURST = 300;
const OWN_EASED = 2;

// A STEP-BACK ON AN NBA MAN'S WAY (learned/shotRuns.ts): his feet take him in,
// plant and go back all on that way; the hop is where they do - off the floor from
// when that man planted, no sooner or later than this before he lets it go (ms),
// down as his shot begins; up through so much of it (shares), as high as that long
// in the air has a man.
const HOP_FROM = [-1050, -800] as const;
const HOP_JUMP = [0.25, 0.85] as const;
const HOP_G = 32.2;

type OwnMove = {
	act: Act;
	// In his hands for the shot from then.
	gather: number;
	// His feet through the hop: backing off, or across.
	hop?: { t0: number; t1: number; anim: "back" | "shuffle" };
	face: 1 | -1;
};

const steppedMove = (
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
	plant: number,
	shot: Act,
): OwnMove => {
	const t0 = win.release + Math.min(HOP_FROM[1], Math.max(HOP_FROM[0], plant));
	const t1 = Math.max(t0 + 250, shot.t0);
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	const I = floorAt(inWin, k, at, t0);
	const P = floorAt(inWin, k, at, t1);
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const d = Math.hypot(rim.x - P.x, rim.y - P.y) || 1;
	const back = ((I.x - P.x) * (rim.x - P.x) + (I.y - P.y) * (rim.y - P.y)) / d;
	const across = back < 0.5 * Math.hypot(I.x - P.x, I.y - P.y);
	const face: 1 | -1 = rim.x > COURT_W / 2 ? 1 : -1;
	const air = ((t1 - t0) * (HOP_JUMP[1] - HOP_JUMP[0])) / 1000;
	return {
		act: {
			anim: "stepBack",
			t0,
			t1,
			jump: [...HOP_JUMP, (HOP_G * air ** 2) / 8],
			look: rim,
			own: true,
		},
		gather: t0,
		hop: { t0, t1, anim: across ? "shuffle" : "back" },
		face,
	};
};

const ownMove = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	A: number,
	// (Stepped back on an NBA man's way, planted then, ms from the release.)
	planted: number | undefined,
): OwnMove | undefined => {
	const R = win.release;
	const tr = tl.tracks.get(win.shooter);
	if (win.lose || !tr || inWin.length < 2) {
		return undefined;
	}
	if (planted !== undefined) {
		const shot = tr.acts.find((a) => a.t0 < R && a.t1 > R);
		return shot && steppedMove(win, inWin, (f) => A + f.t, planted, shot);
	}
	const act = tr.acts.findLast(
		(a) => a.own && a.t0 >= R - OWN_LEAD && a.t1 <= R - 150,
	);
	const shot = tr.acts.find((a) => a.t0 < R && a.t1 > R);
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	if (!act || !shot || k < 0) {
		return undefined;
	}
	const times = inWin.map((f) => A + f.t);
	const posOf = (j: number, t: number): Pt => {
		let a = 0;
		while (a + 1 < times.length && times[a + 1]! <= t) {
			a += 1;
		}
		const b = Math.min(times.length - 1, a + 1);
		const u =
			b > a
				? Math.max(0, Math.min(1, (t - times[a]!) / (times[b]! - times[a]!)))
				: 0;
		const pa = inWin[a]!.p[j]!;
		const pb = inWin[b]!.p[j]!;
		return { x: pa[1] + (pb[1] - pa[1]) * u, y: pa[2] + (pb[2] - pa[2]) * u };
	};
	// (The ball his from when he sets off into it on, on his dribble all the
	// way into it.)
	const his = (W0: number) =>
		inWin.every((f, j) => {
			const t = times[j]!;
			return (
				t < W0 - 100 ||
				(f.b[3] === win.shooter && (t > act.t0 || f.p[k]![4] === "dribble"))
			);
		});
	const P = posOf(k, R);
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const face: 1 | -1 = rim.x > COURT_W / 2 ? 1 : -1;
	const toRim = (() => {
		const d = Math.hypot(rim.x - P.x, rim.y - P.y) || 1;
		return { x: (rim.x - P.x) / d, y: (rim.y - P.y) / d };
	})();
	const curve = (p0: Pt, v0: Pt, p1: Pt, v1: Pt, secs: number, u: number) => {
		const u2 = u * u;
		const u3 = u2 * u;
		const a = 2 * u3 - 3 * u2 + 1;
		const b = u3 - 2 * u2 + u;
		const c = -2 * u3 + 3 * u2;
		const d = u3 - u2;
		return {
			x: a * p0.x + b * secs * v0.x + c * p1.x + d * secs * v1.x,
			y: a * p0.y + b * secs * v0.y + c * p1.y + d * secs * v1.y,
		};
	};
	const team = tr.team;
	const manAt = (Q: Pt, t: number): { j: number; at: Pt } | undefined => {
		let best: { j: number; at: Pt } | undefined;
		let near = 8;
		inWin[0]!.p.forEach((q, j) => {
			if (tl.tracks.get(q[0])?.team === team || j === k) {
				return;
			}
			const D = posOf(j, t);
			const d = Math.hypot(D.x - Q.x, D.y - Q.y);
			if (d < near) {
				near = d;
				best = { j, at: D };
			}
		});
		return best;
	};
	const still = { x: 0, y: 0 };
	// Where he plants, and his way on from there to his spot.
	let plant: Pt;
	let into: Pt;
	let after: (t: number) => Pt;
	let gather: number;
	let hop: OwnMove["hop"];
	if (act.anim === "stepBack") {
		if (
			win.said !== undefined
				? win.said !== "stepBack"
				: hash01(win.shooter * 31 + 7, Math.round(R)) >=
					(OWN_KEEP[win.kind] ?? 1)
		) {
			return undefined;
		}
		// The director's hop, back or across: as long - off his man the
		// floor has on him, or across along the arc the way he went.
		const was = runSpotOf(tr, act.t0);
		const now = runSpotOf(tr, act.t1);
		const v = { x: was.x - now.x, y: was.y - now.y };
		const len = Math.hypot(v.x, v.y);
		if (len < 0.5) {
			return undefined;
		}
		const L = Math.max(OWN_HOP[0], Math.min(OWN_HOP[1], len));
		const across = Math.abs(v.x * toRim.x + v.y * toRim.y) < 0.5 * len;
		let u = toRim;
		if (across) {
			const sg = toRim.x * v.y - toRim.y * v.x >= 0 ? 1 : -1;
			u = { x: -toRim.y * sg, y: toRim.x * sg };
		} else {
			const m = manAt(P, act.t0);
			if (m) {
				const d = Math.hypot(m.at.x - P.x, m.at.y - P.y);
				const w = { x: (m.at.x - P.x) / d, y: (m.at.y - P.y) / d };
				if (d > 0.5 && w.x * toRim.x + w.y * toRim.y > 0.3) {
					u = w;
				}
			}
		}
		const I = { x: P.x + u.x * L, y: P.y + u.y * L };
		plant = I;
		into = still;
		gather = act.t0;
		hop = { t0: act.t0, t1: act.t1, anim: across ? "shuffle" : "back" };
		after = (t) => {
			if (t >= act.t1) {
				return P;
			}
			const e = ease((t - act.t0) / (act.t1 - act.t0));
			return { x: I.x + (P.x - I.x) * e, y: I.y + (P.y - I.y) * e };
		};
	} else {
		// The hesitation: short of his spot on the way he comes, a burst on
		// to it after - or, no time for one, in it already.
		const G = shot.t0;
		const burst = G - act.t1 >= OWN_BURST;
		const F = posOf(k, act.t0 - OWN_IN[0]!);
		const dF = Math.hypot(P.x - F.x, P.y - F.y);
		const a = dF > 1 ? { x: (P.x - F.x) / dF, y: (P.y - F.y) / dF } : toRim;
		const H = burst ? { x: P.x - a.x * OWN_ON, y: P.y - a.y * OWN_ON } : P;
		const creep = burst ? 0.4 : 0;
		const H1 = { x: H.x + a.x * creep, y: H.y + a.y * creep };
		const slow = burst ? { x: a.x * OWN_EASED, y: a.y * OWN_EASED } : still;
		plant = H;
		into = slow;
		gather = burst ? G : Math.min(G, act.t1 + 60);
		after = (t) => {
			if (t < act.t1) {
				const e = (t - act.t0) / (act.t1 - act.t0);
				return { x: H.x + (H1.x - H.x) * e, y: H.y + (H1.y - H.y) * e };
			}
			return burst && t < G
				? curve(
						H1,
						slow,
						P,
						still,
						(G - act.t1) / 1000,
						(t - act.t1) / (G - act.t1),
					)
				: P;
		};
	}
	if (
		plant.x < 1 ||
		plant.x > COURT_W - 1 ||
		plant.y < 1 ||
		plant.y > COURT_H - 1
	) {
		return undefined;
	}
	// On his way into it from where the floor has him: the least lead-in
	// that has him no faster than an easy drive - or, none of them, the
	// one that has him slowest, if no faster than a hard one.
	let path: ((t: number) => Pt) | undefined;
	let W0 = act.t0;
	let slowest = Infinity;
	for (const lead of OWN_IN) {
		const w0 = act.t0 - lead;
		if (w0 < A + 200 || !his(w0)) {
			continue;
		}
		const F0 = posOf(k, w0);
		const F1 = posOf(k, w0 - 100);
		const V0 = { x: (F0.x - F1.x) / 0.1, y: (F0.y - F1.y) / 0.1 };
		const go = (t: number) =>
			t <= act.t0
				? curve(F0, V0, plant, into, lead / 1000, (t - w0) / lead)
				: after(t);
		let top = 0;
		for (let t = w0; t < R; t += 50) {
			const a = go(t);
			const b = go(t + 50);
			top = Math.max(top, Math.hypot(b.x - a.x, b.y - a.y) / 0.05);
		}
		if (top <= OWN_FAST && top < slowest) {
			slowest = top;
			path = go;
			W0 = w0;
		}
		if (top <= OWN_EASY) {
			break;
		}
	}
	if (!path) {
		return undefined;
	}
	// His man, off him as he plants, and back on him as it goes up.
	const man = manAt(plant, act.t0);
	const off = (() => {
		if (!man) {
			return undefined;
		}
		const d = Math.hypot(man.at.x - plant.x, man.at.y - plant.y);
		if (d >= OWN_ROOM) {
			return undefined;
		}
		const w =
			d > 0.1
				? { x: (man.at.x - plant.x) / d, y: (man.at.y - plant.y) / d }
				: toRim;
		return { j: man.j, x: w.x * (OWN_ROOM - d), y: w.y * (OWN_ROOM - d) };
	})();
	// (Off a hop back, his man left a step behind it.)
	const left = (() => {
		if (!hop) {
			return undefined;
		}
		const m = manAt(P, R);
		if (!m) {
			return undefined;
		}
		const d = Math.hypot(m.at.x - P.x, m.at.y - P.y);
		if (d >= OWN_LEFT) {
			return undefined;
		}
		const w =
			d > 0.1 ? { x: (m.at.x - P.x) / d, y: (m.at.y - P.y) / d } : toRim;
		return { j: m.j, x: w.x * (OWN_LEFT - d), y: w.y * (OWN_LEFT - d) };
	})();
	const js = inWin.flatMap((_, j) =>
		times[j]! >= W0 && times[j]! <= R ? [j] : [],
	);
	const ps = js.map((j) => {
		const f = inWin[j]!;
		const t = times[j]!;
		const p = f.p.map((q) => [...q] as typeof q);
		const Q = path(t);
		p[k]![1] = Q.x;
		p[k]![2] = Q.y;
		if (off) {
			const w =
				t <= act.t0
					? ease((t - W0) / (act.t0 - W0))
					: 1 - ease(Math.min(1, (t - act.t0) / (R - act.t0)));
			p[off.j]![1] += off.x * w;
			p[off.j]![2] += off.y * w;
		}
		if (left && hop && t > hop.t0) {
			const w = ease(Math.min(1, (t - hop.t0) / (hop.t1 - hop.t0)));
			p[left.j]![1] += left.x * w;
			p[left.j]![2] += left.y * w;
		}
		return p;
	});
	// Nobody of theirs run into on his new way: kept off him as far as
	// OWN_APART - or as far as the floor had him, if nearer - moved aside
	// smoothly, and back.
	inWin[0]!.p.forEach((q, i) => {
		if (i === k || tl.tracks.get(q[0])?.team === team) {
			return;
		}
		const push = js.map((j, n) => {
			const Q = ps[n]![k]!;
			const D = ps[n]![i]!;
			const F = inWin[j]!.p[k]!;
			const d = Math.hypot(D[1] - Q[1], D[2] - Q[2]);
			const want = Math.min(OWN_APART, Math.hypot(D[1] - F[1], D[2] - F[2]));
			if (d >= want) {
				return { x: 0, y: 0, m: 0 };
			}
			const u =
				d > 0.05 ? { x: (D[1] - Q[1]) / d, y: (D[2] - Q[2]) / d } : toRim;
			return { x: u.x * (want - d), y: u.y * (want - d), m: want - d };
		});
		if (push.every((v) => v.m === 0)) {
			return;
		}
		// (The most he needs near each moment, eased in and out over it.)
		const span = Math.max(
			1,
			Math.round(OWN_APART_MS / Math.max(1, times[1]! - times[0]!)),
		);
		const most = push.map((_, n) => {
			let best = push[n]!;
			for (
				let m = Math.max(0, n - span);
				m <= Math.min(push.length - 1, n + span);
				m++
			) {
				if (push[m]!.m > best.m) {
					best = push[m]!;
				}
			}
			return best;
		});
		most.forEach((_, n) => {
			let x = 0;
			let y = 0;
			let w = 0;
			for (
				let m = Math.max(0, n - span);
				m <= Math.min(push.length - 1, n + span);
				m++
			) {
				const c = 1 - Math.abs(m - n) / (span + 1);
				x += most[m]!.x * c;
				y += most[m]!.y * c;
				w += c;
			}
			// (None at either end: on from, and back to, where the floor has
			// him.)
			const edge = Math.min(1, n / span, (most.length - 1 - n) / span);
			ps[n]![i]![1] += (x / w) * edge;
			ps[n]![i]![2] += (y / w) * edge;
		});
	});
	js.forEach((j, n) => {
		inWin[j] = { ...inWin[j]!, p: ps[n]! };
	});
	// (Squared up to the rim through his hop, as the director's turn had
	// him - see yawAt: gone with the rest of his window.)
	return {
		act: act.anim === "stepBack" && !act.look ? { ...act, look: rim } : act,
		gather,
		hop,
		face,
	};
};

// HIS SHOT GOES UP FROM WHERE IT IS STAGED. The floor (or the learned
// engine) brings the shooter in to within a stride of where the director
// has his shot go up (see SPOT_OFF) - carried on a little past it, or
// short of it; his shot itself (the jumper's drift, the layup's steps up
// the glass, the dunk's take-off in front of the rim, the ball in his hands
// through it) is the director's, built about that spot. So what is left of
// the gap is taken off on his way in, over the last INTO_SPOT of it: on
// the spot as it goes - not slammed from under the rim, through the glass,
// or chased across onto it in the air after.
// (Further off it than he makes up in that at INTO_PACE more than he was
// going (feet a second, at the quickest of it), for longer: run on out to the
// corner and his dunk to come from the middle, he was brought back 15 feet in
// it at 32 feet a second. And one in at a sprint has less than that to add:
// no more on it than INTO_MOST, over longer still. Off to beat the clock from
// his own end at 20 ft/s, he was at 32 for it.)
const INTO_SPOT = 900;
const INTO_PACE = 7;
const INTO_MOST = 25;
const INTO_LEAST = 2;
const intoSpotFor = (gap: number, pace: number): number =>
	Math.max(
		INTO_SPOT,
		(1500 * gap) / Math.max(INTO_LEAST, Math.min(INTO_PACE, INTO_MOST - pace)),
	);
// (And his pace is not one pace: going his fastest just as most of it is added
// - a sprint down the floor, slowing for the rim - he was at 32 ft/s all the
// same. So for as much longer, INTO_STEP at a time, as it takes till what comes
// of it, `moved`, goes no faster than INTO_MOST anywhere, or than he did.)
const INTO_STEP = 150;
const intoLasts = (
	inWin: readonly TapeFrame[],
	k: number,
	at: (f: TapeFrame) => number,
	till: number,
	lasts: number,
	moved: (q: Pt, t: number, lasts: number) => Pt,
): number => {
	const first = at(inWin[0]!);
	const ts = inWin.map(at);
	const was = inWin.map((f): Pt => ({ x: f.p[k]![1], y: f.p[k]![2] }));
	const top = (way: readonly Pt[], from: number): number => {
		let most = 0;
		for (let j = 1; j < way.length && ts[j]! <= till; j++) {
			if (ts[j]! > from && ts[j]! > ts[j - 1]!) {
				const a = way[j - 1]!;
				const b = way[j]!;
				most = Math.max(
					most,
					(1000 * Math.hypot(b.x - a.x, b.y - a.y)) / (ts[j]! - ts[j - 1]!),
				);
			}
		}
		return most;
	};
	let W = lasts;
	while (till - W > first) {
		const from = till - W;
		const way = was.map((q, j) =>
			ts[j]! > from && ts[j]! <= till ? moved(q, ts[j]!, W) : q,
		);
		if (top(way, from) <= Math.max(INTO_MOST, top(was, from))) {
			break;
		}
		W += INTO_STEP;
	}
	return Math.min(W, till - first);
};
const intoHisSpot = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
): void => {
	if (win.lose) {
		return;
	}
	// (A jumper: as he leaves the floor for it.)
	const jumper = jumperAt(tl.tracks.get(win.shooter)?.acts ?? [], win.release);
	const R = jumper ? Math.min(win.release, leavesFloor(jumper)) : win.release;
	const last = inWin.findLast((f) => at(f) <= R + 1);
	const next = inWin.find((f) => at(f) > R);
	const k = last?.p.findIndex((q) => q[0] === win.shooter) ?? -1;
	if (!last || k < 0) {
		return;
	}
	// (Where the floor has him on the tick.)
	const a = last.p[k]!;
	const b = next?.p[k];
	const u = b
		? Math.min(1, (R - at(last)) / Math.max(1, at(next!) - at(last)))
		: 0;
	const gx = win.at.x - (a[1] + ((b?.[1] ?? a[1]) - a[1]) * u);
	const gy = win.at.y - (a[2] + ((b?.[2] ?? a[2]) - a[2]) * u);
	if (Math.hypot(gx, gy) < 0.05) {
		return;
	}
	const was = floorAt(inWin, k, at, R - INTO_SPOT);
	const pace = Math.hypot(a[1] - was.x, a[2] - was.y) / (INTO_SPOT / 1000);
	const on = (t: number, lasts: number): number =>
		t >= R ? 1 : ease((t - (R - lasts)) / Math.max(1, lasts));
	const lasts = intoLasts(
		inWin,
		k,
		at,
		R,
		intoSpotFor(Math.hypot(gx, gy), pace),
		(q, t, W) => ({ x: q.x + gx * on(t, W), y: q.y + gy * on(t, W) }),
	);
	for (const f of inWin) {
		const t = at(f);
		if (t <= R - lasts) {
			continue;
		}
		const w = on(t, lasts);
		f.p = f.p.map((q, j) =>
			j === k ? [q[0], q[1] + gx * w, q[2] + gy * w, q[3], q[4], q[5]] : q,
		);
	}
};

// Where the floor has the k'th man at t: between its frames, straight.
const floorAt = (
	inWin: readonly TapeFrame[],
	k: number,
	at: (f: TapeFrame) => number,
	t: number,
): Pt => {
	let j = 0;
	while (j + 1 < inWin.length && at(inWin[j + 1]!) <= t) {
		j++;
	}
	const a = inWin[j]!.p[k]!;
	const b = inWin[Math.min(inWin.length - 1, j + 1)]!.p[k]!;
	const ta = at(inWin[j]!);
	const tb = at(inWin[Math.min(inWin.length - 1, j + 1)]!);
	const u = tb > ta ? Math.max(0, Math.min(1, (t - ta) / (tb - ta))) : 0;
	return { x: a[1] + (b[1] - a[1]) * u, y: a[2] + (b[2] - a[2]) * u };
};

// HIS DUNK GOES UP ON THE SIDE OF THE RIM HE COMES AT IT FROM. The director
// built the dunk about the side its own run in had him come at it from (see
// dunkSide.ts); the floor brings him in its own way - from round the other
// side of the rim, maybe, or in along the baseline. So the director's dunk
// - where he takes off, goes up and comes down, his hands on the iron, what
// he looks at - is turned round the rim onto the side the floor has him
// coming from: where it has him COME_IN before he leaves the floor (see
// dunkSideFrom). And turned the other way round too (his other hand) where
// that has him go up from round the side of it with his inside hand (see
// SLAM_OWN_SIDE): his outside hand to it. Not run on across the front of
// the rim onto the director's spot (see intoHisSpot), and dunked there side
// on, the rim off his shoulder. Where he comes from is eased on into that
// over TURN_IN before he goes up, and where he lands back out of it over
// TURN_OUT.
//
// MET AT THE RIM - blocked, fouled, a man dunked on - it is turned all the
// same, and whoever goes up at it with it: all of them about the rim as the
// director set them about each other. (Left as it was, one dunk in
// three, he came in from one side and dunked it along a line from the other:
// round the rim to where that line had him take off, at 30-35 ft/s.)
const COME_IN = 400;
const TURN_IN = 600;
const TURN_OUT = 800;
const TURN_STEP = 100;
// (Turned less than this, it is left as it is.)
const SIDE_SAME = (5 * Math.PI) / 180;
const ontoHisSide = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
): void => {
	if (win.lose || inWin.length < 2) {
		return;
	}
	const R = win.release;
	const tr = tl.tracks.get(win.shooter);
	const i = tr
		? tr.acts.findIndex(
				(a) =>
					a.t0 < R && a.t1 > R && !a.flash && !a.quiet && a.rim !== undefined,
			)
		: -1;
	const act = i >= 0 ? tr!.acts[i]! : undefined;
	const air = act ? airOf(act) : undefined;
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	if (!tr || !act?.rim || !air || k < 0) {
		return;
	}
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const out = rim.x < COURT_W / 2 ? 1 : -1;
	const up = air[0];
	const was = sideOf(rim.x, act.rim.at);
	const to = dunkSideFrom(
		rim.x,
		floorAt(inWin, k, at, Math.max(at(inWin[0]!), up - COME_IN)),
	);
	// (Round the side of it, his outside hand: the one on the baseline's
	// side of him - his left, the far sideline's side of the right rim.)
	const left = act.mirror === true;
	const flip = Math.abs(to) > SLAM_OWN_SIDE && Math.sin(to) * out > 0 !== left;
	const turn = flip ? to + was : to - was;
	if (!flip && Math.abs(turn) < SIDE_SAME) {
		return;
	}
	const c = Math.cos(turn);
	const sn = Math.sin(turn);
	const M = (p: Pt): Pt => {
		const u = (p.x - rim.x) * out;
		const w = flip ? rim.y - p.y : p.y - rim.y;
		return {
			x: rim.x + (u * c - w * sn) * out,
			y: rim.y + u * sn + w * c,
		};
	};
	// (Where the director has him as he goes up and once he is done, at `done`.)
	const turnRuns = (o: Track, done: number): void => {
		const T0 = runSpotOf(o, up);
		const L0 = runSpotOf(o, done);
		const T1 = M(T0);
		const L1 = M(L0);
		const at1 = (p: Pt, t: number): Pt => {
			if (t <= up - TURN_IN || t >= done + TURN_OUT) {
				return p;
			}
			if (t >= up && t <= done) {
				return M(p);
			}
			const w =
				t < up
					? ease((t - (up - TURN_IN)) / TURN_IN)
					: 1 - ease((t - done) / TURN_OUT);
			const D =
				t < up
					? { x: T1.x - T0.x, y: T1.y - T0.y }
					: { x: L1.x - L0.x, y: L1.y - L0.y };
			return { x: p.x + D.x * w, y: p.y + D.y * w };
		};
		// (Stood where he is through any of it, over with it all the same: a
		// step at a time - or he was a foot or two off it as he next set off,
		// and there in a frame.)
		const moves: Move[] = [];
		const stood = (p: Pt, t0: number, t1: number) => {
			const end = Math.min(t1, done + TURN_OUT);
			let t = Math.max(t0, up - TURN_IN);
			while (t < end - 1) {
				const next = Math.min(end, t + TURN_STEP);
				const from = at1(p, t);
				const to = at1(p, next);
				if (Math.hypot(to.x - from.x, to.y - from.y) > 1e-3) {
					moves.push({ t0: t, t1: next, from, to, anim: "walk" });
				}
				t = next;
			}
		};
		let at = o.start;
		let was = -Infinity;
		for (const m of o.moves) {
			stood(at, was, m.t0);
			moves.push(
				m.t1 <= up - TURN_IN || m.t0 >= done + TURN_OUT
					? m
					: { ...m, from: at1(m.from, m.t0), to: at1(m.to, m.t1) },
			);
			at = m.to;
			was = m.t1;
		}
		stood(at, was, Infinity);
		o.moves = moves;
	};
	turnRuns(tr, act.t1);
	for (const o of tl.tracks.values()) {
		const n =
			o.team === tr.team
				? -1
				: o.acts.findIndex(
						(b) => b.anim === "block" && b.t1 > act.t0 && b.t0 < act.t1,
					);
		if (n < 0) {
			continue;
		}
		// (The other way round, up with his other hand - and the ball off it.)
		const { mirror: was, ...b } = o.acts[n]!;
		turnRuns(o, b.t1);
		o.acts[n] = {
			...b,
			...(b.look ? { look: M(b.look) } : {}),
			...((was === true) !== flip ? { mirror: true as const } : {}),
		};
		if (flip) {
			const other = <E extends BallEnd>(e: E): E =>
				"pid" in e && e.pid === o.pid && (e.hand === "near" || e.hand === "far")
					? { ...e, hand: e.hand === "near" ? "far" : "near" }
					: e;
			tl.ball = tl.ball.map((s) =>
				s.kind === "fly" && s.t0 >= act.t0 && s.t0 <= act.t1
					? { ...s, from: other(s.from), to: other(s.to) }
					: s,
			);
		}
	}
	const h = act.rim.at;
	const { mirror: _, ...plain } = act;
	const turned: Act = {
		...(flip ? plain : act),
		rim: { ...act.rim, at: { ...M(h), z: h.z } },
		...(act.look ? { look: M(act.look) } : {}),
		...(act.turnFrom
			? { turnFrom: { ...act.turnFrom, look: M(act.turnFrom.look) } }
			: {}),
		...(flip && !left ? { mirror: true as const } : {}),
	};
	tr.acts[i] = turned;
	win.at = M(win.at);
};

// UP AT THE RIM OFF HIS RUN, HE FLIES ON AS HE LEFT THE FLOOR. A finish at
// the rim - a dunk, a layup, a floater - goes up off the run in to it, and once his
// feet leave the floor nothing he does speeds him up or slows him: from his
// take-off (the act's jump) to the moment it leaves his hands, on the spot
// the director has it go up from, he goes in a straight line at one pace -
// not on along the floor's run as if still on his feet, sped up and pulled
// up in mid-air. That pace is what his last strides leave him, his plant
// taking off the rest: NBA men going up at the rim (85 dunks, 292 layups, 21
// SportVU games) were in the air at FLY_KEEPS of the pace they had a fifth of
// a second before going up, and FLY_ON over - a man coming hard still coming
// hard, one walking in hardly moving - the middle half of them within FLY_OFF
// of it. So he goes up where his run carries him to it: further out coming
// fast, in close off a walk. Too near it as he goes up, or too far, he makes
// up half of that off the floor, in a harder plant or a softer one, no more
// than they did; the rest his run in is eased onto that take-off for, its spot
// and its pace, over the last of it (INTO_SPOT): the floor's own run, only that
// much out - slowed sooner, not stopped dead in his last stride, where the
// floor had him come in too hot for the spot. (All of it made up in the plant,
// the floor bringing men in near more often than not, most went up at as
// little of their pace as any NBA man: 4.5 ft/s under the rim, NBA 6.6.)
const FLY_KEEPS = 0.65;
const FLY_ON = 0.9;
const FLY_OFF = 1.5;
// (His pace read this long before he goes up, over this long - ms.)
const RUN_IN = 200;
const RUN_IN_OVER = 200;
// (And his plant into it, the last RUN_IN: his pace going from what it was
// to what he keeps, evenly.)
// (Up for a dunk, he flies in along its line - `way`, a unit vector: see
// dunkSide.ts - not straight from where his run has him onto the spot,
// across the front of the rim; what carries him onto it, how far in along
// that line it is from him.)
export const flightOf = (
	run: Pt,
	pace: number,
	spot: Pt,
	air: number,
	way?: Pt,
	pullsUp = false,
): { at: Pt; v: Pt } => {
	const dx = spot.x - run.x;
	const dy = spot.y - run.y;
	const D = way ? Math.max(0, dx * way.x + dy * way.y) : Math.hypot(dx, dy);
	const plant = RUN_IN / 1000;
	// (Just what carries him onto it: covered in the plant and the air.)
	const fits = (D - (pace * plant) / 2) / (plant / 2 + air);
	// (Up for a floater, pulled up short of the big man: no more than most
	// keep.)
	const keeps = FLY_KEEPS * pace + FLY_ON;
	const keep =
		keeps +
		Math.max(-FLY_OFF, Math.min(pullsUp ? 0 : FLY_OFF, (fits - keeps) / 2));
	const v = way
		? { x: way.x * keep, y: way.y * keep }
		: D > 1e-3
			? { x: (dx / D) * keep, y: (dy / D) * keep }
			: { x: 0, y: 0 };
	return { at: { x: spot.x - v.x * air, y: spot.y - v.y * air }, v };
};
// (When he goes up for it, and comes down from it - or nothing, if it has
// no jump.)
const airOf = (a: Act): [number, number] | undefined => {
	const span = a.t1 - a.t0;
	if (a.zKeys) {
		const up = a.zKeys.findIndex(([, z]) => z > 0);
		let down = -1;
		for (let i = a.zKeys.length - 1; i > 0; i--) {
			if (a.zKeys[i - 1]![1] > 0) {
				down = i;
				break;
			}
		}
		return up > 0 && down > up
			? [a.t0 + a.zKeys[up - 1]![0] * span, a.t0 + a.zKeys[down]![0] * span]
			: undefined;
	}
	return a.jump
		? [a.t0 + a.jump[0] * span, a.t0 + a.jump[1] * span]
		: undefined;
};
// ON THROUGH HIS DUNK AS HE FLEW IN TO IT. The director laid it out for the pace
// and the spot its own run in had him take off with; the floor has him come in
// its own way. How long the rim holds him, how he comes down off it and where is
// worked out again from that (see dunkThrough.ts): what carried him up carries
// him on, under the rim and down. (Till this it was the director's all the same,
// and he was after it from the slam on as a man on his feet is: braked in the
// air under the rim, 6.5 ft/s to 2.8 in a tenth of a second, and the ball came
// down through the net onto him. 105 NBA dunks: 6.7 to 6.5.)
type Flight = { down: number; at: (t: number) => Pt };
// (And thrown down the way he is going then, not the way the director had him:
// out of the net on along it, off the side of him he is not on.)
const throwAgain = (
	tl: CourtTimeline,
	team: Side,
	pid: number,
	R: number,
	S: Pt,
	way: Pt,
	pace: number,
	rim: Pt,
): void => {
	const i = tl.ball.findIndex(
		(s) =>
			s.kind === "fly" &&
			"pid" in s.from &&
			s.from.pid === pid &&
			Math.abs(s.t0 - R) < 2,
	);
	const fly = tl.ball[i];
	const path = tl.ball[i + 1];
	if (fly?.kind !== "fly" || "pid" in fly.to || path?.kind !== "path") {
		return;
	}
	const slam = slamDown(team, pid, fly.t0, fly.to, rim, S, way, pace);
	if (!slam.play.made) {
		return;
	}
	const pts = outOfNet(slam.play.pts, slam.swing);
	tl.ball[i + 1] = {
		...path,
		...ballInPlay(slam.play, path.t0),
		pts,
		t1: path.t1,
		v0: slam.v,
	};
	// (Off the floor from where it comes down.)
	const next = tl.ball[i + 2];
	if (next?.kind === "bounce" && Math.abs(next.t0 - path.t1) < 1) {
		const [x, y, z] = pts.slice(-3) as [number, number, number];
		tl.ball[i + 2] = { ...next, from: { x, y, z } };
	}
};
// (How high a dunk has him, as he does it; and the heights of it with him up so high.)
const leapFor = (act: Act, pid: number): number => {
	const anim = ownWay(act.anim, pid, act.t0);
	const hung = (act.rim?.grip.length ?? 0) > 0;
	return slamLeap(
		anim,
		dunkKeysOf(anim, act.oneFoot === true, hung, act.thrownUp),
	);
};
const risesTo = (
	keys: NonNullable<Act["zKeys"]>,
	leap: number,
): NonNullable<Act["zKeys"]> => {
	const by = leap / Math.max(1e-3, ...keys.map(([, z]) => z));
	return keys.map(([p, z]) => [p, z * by]);
};
const onThrough = (
	tl: CourtTimeline,
	team: Side,
	pid: number,
	act: Act,
	R: number,
	S: Pt,
	v: Pt,
	rim: Pt,
): Flight | undefined => {
	const how = act.rim?.how;
	const pace = Math.hypot(v.x, v.y);
	if (!act.rim || !how) {
		return undefined;
	}
	const hands = act.rim.at;
	const reach = Math.hypot(hands.x - rim.x, hands.y - rim.y) || 1;
	const way =
		pace > 1e-3
			? { x: v.x / pace, y: v.y / pace }
			: { x: (rim.x - hands.x) / reach, y: (rim.y - hands.y) / reach };
	throwAgain(tl, team, pid, R, S, way, pace, rim);
	const top = (act.t0 + how.top - R) / 1000;
	const go = dunkThrough(
		how,
		{
			anim: ownWay(act.anim, pid, act.t0),
			left: act.mirror === true,
			oneFoot: act.oneFoot === true,
			lob: act.thrownUp === true,
		},
		act.t0,
		{ x: S.x + v.x * top, y: S.y + v.y * top },
		way,
		pace,
		rim,
		hands,
	);
	act.t1 = act.t0 + go.ms;
	act.zKeys = go.zKeys;
	act.clock = go.clock;
	act.rim = {
		at: hands,
		grip: go.grip,
		...(go.one ? { one: true as const } : {}),
		how,
	};
	const from = go.path[0]!.t;
	return {
		down: airOf(act)?.[1] ?? act.t1,
		at: (t) =>
			t <= from
				? { x: S.x + (v.x * (t - R)) / 1000, y: S.y + (v.y * (t - R)) / 1000 }
				: dunkWayAt(go.path, t),
	};
};
// (The shot he goes up for off his run, if it is one: a finish at the rim, a
// floater.)
export const offHisRun = (
	tl: CourtTimeline,
	win: ShotWindow,
): Act | undefined =>
	tl.tracks
		.get(win.shooter)
		?.acts.find(
			(a) =>
				a.t0 < win.release &&
				a.t1 > win.release &&
				!a.flash &&
				!a.quiet &&
				(a.rim !== undefined || LAYUPS.has(a.anim) || a.anim === "floater"),
		);
// (When his feet leave the floor.)
const leavesAt = (a: Act): number => airOf(a)?.[0] ?? a.t0;
const intoHisFlight = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
): Flight | undefined => {
	if (win.lose || inWin.length < 2) {
		return;
	}
	const R = win.release;
	const act = offHisRun(tl, win);
	const air = act ? airOf(act) : undefined;
	const first = at(inWin[0]!);
	if (
		!air ||
		air[0] > R - STEP ||
		air[1] <= R ||
		air[0] - RUN_IN - RUN_IN_OVER < first
	) {
		return;
	}
	const up = air[0];
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	if (k < 0) {
		return;
	}
	const spot = (t: number): Pt => floorAt(inWin, k, at, t);
	const S = spot(R);
	const run = spot(up - RUN_IN);
	const run0 = spot(up - RUN_IN - RUN_IN_OVER);
	const pace =
		Math.hypot(run.x - run0.x, run.y - run0.y) / (RUN_IN_OVER / 1000);
	// (A dunk: in along its line, at the rim - see ontoHisSide.)
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const hands = act?.rim?.at;
	const reach = hands ? Math.hypot(hands.x - rim.x, hands.y - rim.y) : 0;
	const fly = flightOf(
		run,
		pace,
		S,
		(R - up) / 1000,
		hands && reach > 1e-3
			? { x: (rim.x - hands.x) / reach, y: (rim.y - hands.y) / reach }
			: undefined,
		act?.anim === "floater",
	);
	// (The floor's own take-off: where, how fast - and what is off.)
	const F = spot(up);
	const F0 = spot(up - STEP);
	// (A dunk off one foot or both, by how fast the floor really has him come
	// in to it: see dunkUp.ts.)
	if (act?.rim && act.zKeys) {
		if (act.caught === undefined && goesOffOne(win.shooter, act.t0, pace)) {
			act.oneFoot = true;
		} else {
			delete act.oneFoot;
		}
	}
	const dp = { x: fly.at.x - F.x, y: fly.at.y - F.y };
	const dv = {
		x: fly.v.x - (F.x - F0.x) / (STEP / 1000),
		y: fly.v.y - (F.y - F0.y) / (STEP / 1000),
	};
	// (Eased on: his spot and his pace there by the take-off.)
	const onto = (q: Pt, t: number, W: number): Pt => {
		const s = (t - (up - W)) / W;
		const h01 = s * s * (3 - 2 * s);
		const h11 = s * s * (s - 1) * (W / 1000);
		return {
			x: q.x + dp.x * h01 + dv.x * h11,
			y: q.y + dp.y * h01 + dv.y * h11,
		};
	};
	const W = intoLasts(
		inWin,
		k,
		at,
		up,
		intoSpotFor(Math.hypot(dp.x, dp.y), pace),
		onto,
	);
	const from = up - W;
	for (const f of inWin) {
		const t = at(f);
		if (t <= from) {
			continue;
		}
		const q = f.p[k]!;
		const { x, y } =
			t >= up
				? {
						x: S.x + (fly.v.x * (t - R)) / 1000,
						y: S.y + (fly.v.y * (t - R)) / 1000,
					}
				: onto({ x: q[1], y: q[2] }, t, W);
		f.p = f.p.map((p, j) => (j === k ? [p[0], x, y, p[3], p[4], p[5]] : p));
	}
	return act && onThrough(tl, win.team, win.shooter, act, R, S, fly.v, rim);
};

// UP FOR A LOB HE LAYS IN (see LAID in learned/lobs.ts). A layup off a mate's
// late pass, as often as NBA ones are: up for it sooner and higher than for
// one he takes in himself, his hands up over his head to meet it there - so
// it is settled here, before his way in and his flight are laid out for it,
// and the pass is thrown as a lob where the ball is laid (see THE
// ALLEY-OOP). When he lets it go then, and (`undo`) his layup as it was.
const upForALob = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
): { go: number; undo: () => void } | undefined => {
	if (win.lose || win.cut) {
		return undefined;
	}
	const R = win.release;
	const tr = tl.tracks.get(win.shooter);
	const act = tr?.acts.find(
		(a) => a.t0 < R && a.t1 > R && REPICKED.has(a.anim) && a.jump !== undefined,
	);
	if (!tr || !act) {
		return undefined;
	}
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	// (In his hands since when, off whose pass, and that man's since when.)
	let i = inWin.length - 1;
	while (
		i >= 0 &&
		inWin[i]!.b[3] === win.shooter &&
		inWin[i]!.p[k]?.[4] !== "dribble"
	) {
		i--;
	}
	const got = i + 1;
	while (i >= 0 && inWin[i]!.b[3] < 0) {
		i--;
	}
	const by = i >= 0 ? inWin[i]!.b[3] : -1;
	const thrown = i + 1;
	while (i >= 0 && inWin[i]!.b[3] === by) {
		i--;
	}
	const kp = inWin[0]!.p.findIndex((q) => q[0] === by);
	if (
		k < 0 ||
		kp < 0 ||
		got >= inWin.length ||
		thrown >= got ||
		by === win.shooter ||
		tl.tracks.get(by)?.team !== tr.team ||
		R - at(inWin[got]!) > LOB_CHANCE_MS
	) {
		return undefined;
	}
	// (His shot, and the play at the rim it goes into.)
	const j = tl.ball.findIndex(
		(s) =>
			s.kind === "fly" &&
			Math.abs(s.t0 - R) < 1 &&
			"pid" in s.from &&
			s.from.pid === win.shooter,
	);
	const shot = tl.ball[j];
	const play = tl.ball[j + 1];
	if (shot?.kind !== "fly") {
		return undefined;
	}
	const go = laidGo(
		R,
		play?.kind === "path"
			? { t: play.t0, z: play.pts[2]!, vz: play.v0.z }
			: undefined,
	);
	const up = laidOff(win.shooter, by, R, go);
	if (
		!up ||
		// (Had it long enough to get it up over his head.)
		lobUpAt(
			up.lobbed,
			floorAt(inWin, k, at, up.lobbed),
			(t) => floorAt(inWin, kp, at, t),
			at(inWin[thrown]!),
		) -
			at(inWin[i + 1]!) <
			LOB_HELD
	) {
		return undefined;
	}
	const { t0, t1, jump, clock } = act;
	const inOrder = () => tr.acts.sort((a, b) => a.t0 - b.t0);
	Object.assign(act, up);
	// (His way up for it is as long as the picture's: none of the clock that
	// had his strides into a layup of his own.)
	delete act.clock;
	inOrder();
	// (Spinning as long as it is in the air.)
	const was = shot.t0;
	const roll0 = play?.kind === "path" ? play.roll0 : 0;
	shot.t0 = go;
	if (play?.kind === "path") {
		play.roll0 = (-Math.PI * 2 * BACKSPIN * (play.t0 - go)) / 1000;
	}
	const undo = () => {
		Object.assign(act, { t0, t1, jump, ...(clock ? { clock } : {}) });
		shot.t0 = was;
		if (play?.kind === "path") {
			play.roll0 = roll0;
		}
		delete act.lobbed;
		delete act.reach;
		inOrder();
	};
	return { go, undo };
};

// UP INTO HIS JUMPER OFF HIS RUN, HE BRAKES OVER HIS LAST STEPS AND FLIES
// ON. The floor brings a jump shooter in as fast as it has him coming, on
// to the spot he goes up from (see intoHisSpot) - at a run through his
// 1-2 and his dip and up off the floor, slowed only in mid-air (11 ft/s
// through his dip, 9.5 at take-off, 5 as it left his hands), his feet
// running on under him. NBA shooters (SportVU, 1,828 jumpers 10 ft and out
// over 21 games) brake evenly over the last BRAKE_OVER before they leave
// the floor - their last steps and their dip, whatever their pace: in at 13
// ft/s, 12.6 0.6 s before it leaves their hands, 8.0 at 0.3 s, 3.7 at 0.2 -
// and go up with what is left: by how fast they came into it (the half
// second before), the middle half of them still going this fast (ft/s) in
// the air - KEEP_LEAST to KEEP_MOST at KEEP_PACE, from 0.1 s before the
// release to 0.1 after - a man in at 11 ft/s up at 2 to 4, one stood
// drifting 1 or 2. So from BRAKE_OVER before his take-off he slows evenly to
// what he keeps - just what carries him onto the spot, as near as NBA men
// kept theirs, braking no harder than BRAKE_MOST (ft/s a second: the
// hardest twentieth of NBA men coming in at 11 ft/s and more, through their
// dip) - and flies on at it, in a straight line off the spot;
// his run in eased onto the start of that, its spot and its pace, over the
// last INTO_SPOT before it. (Not a hop into it - a step-back, a side-step:
// see ownMove. From SHOT_RUN_OUT and farther out all of it is one NBA
// shooter's instead: see HIS LAST STEPS.)
const PACE_OVER = 500;
const BRAKE_OVER = 600;
const KEEP_PACE = [1, 2.3, 3.7, 5.2, 6.6, 8.3, 9.8, 11.2, 13, 15];
const KEEP_LEAST = [0.9, 0.9, 0.9, 1.1, 1.1, 1.2, 1.3, 1.7, 1.8, 2.2];
const KEEP_MOST = [2.1, 2.2, 2.5, 2.5, 2.9, 3.3, 3.4, 4.1, 4, 6.2];
const BRAKE_MOST = 21;
// (The value at x of a line through (xs, ys), flat past its ends.)
const onLine = (xs: readonly number[], ys: readonly number[], x: number) => {
	if (x <= xs[0]!) {
		return ys[0]!;
	}
	for (let i = 1; i < xs.length; i++) {
		if (x <= xs[i]!) {
			const u = (x - xs[i - 1]!) / (xs[i]! - xs[i - 1]!);
			return ys[i - 1]! + (ys[i]! - ys[i - 1]!) * u;
		}
	}
	return ys.at(-1)!;
};
// How fast (ft/s) a jump shooter who came in at `pace` flies on in the air,
// covering `D` (feet) as he brakes (`brake`, s) - and how fast he is going as
// he starts to.
export const jumpFlightOf = (
	pace: number,
	D: number,
	brake: number,
): { keep: number; from: number } => {
	const fits = (2 * D) / brake - pace;
	const keep = Math.max(
		onLine(KEEP_PACE, KEEP_LEAST, pace),
		Math.min(fits, onLine(KEEP_PACE, KEEP_MOST, pace)),
	);
	const into = (2 * D) / brake - keep;
	return {
		keep,
		from: Math.max(0, Math.min(keep + BRAKE_MOST * brake, into)),
	};
};
// HIS LAST STEPS, HIS FLIGHT AND WHERE HE LANDS ARE ONE NBA MAN'S
// (learned/shotRuns.ts): the way the engine had him on to his shot - or, not
// on one, the way a man where he is, going as he is ON_HIS_WAY before it,
// went on - onto the spot he shoots it from, where his feet leave the floor.
// (Put there as it left his hand instead, one drifting back off it went up
// inside the three-point line for a three: 7% of them had a foot on it.) Off
// that where he is then, and how he is going, which goes over the next
// ONTO_WAY (longer, further off it: at INTO_PACE more than that man goes); and
// in the air at one pace the one way, as that man was from here to there.
const ON_HIS_WAY = 1200;
const ONTO_WAY = 600;
// (The pace he is off that man's as he starts lasts him about so long, s.)
const WAY_COAST = 0.2;
// (And no quicker on it than this, ft/s, or than the floor has him go in that
// time. One the engine only put him on near the end of it, he may have been
// ten feet from ON_HIS_WAY before his shot: over to it in ONTO_WAY he went at
// 32 to 45 ft/s, one game in three. Then the way of another man, who was where
// he is; and with none, his own, pulled up for his shot: intoHisJump.)
const WAY_MOST = 20;
// (His way from `ts` till he is down, ms, up off S at `up`, letting it go at
// `R`. At `ts` he is at p0 going v0, ft/s, and will have had the ball for
// `had` s; the floor has him go `quickest` ft/s at the most from there.)
export const wayInto = (
	win: Pick<ShotWindow, "team" | "shooter" | "hisRun" | "said">,
	S: Pt,
	R: number,
	up: number,
	down: number,
	ts: number,
	p0: Pt,
	v0: Pt,
	had: number,
	quickest: number,
): { way: (t: number) => Pt; run: number } | undefined => {
	const F = shotFrame(
		S,
		{ x: rimX(win.team), y: COURT_H / 2 },
		{ x: COURT_W / 2, y: COURT_H / 2 },
	);
	const most = Math.max(WAY_MOST, quickest);
	const fits = (way: (t: number) => Pt): boolean => {
		let was = way(ts);
		for (let t = ts + STEP; t <= up; t += STEP) {
			const now = way(t);
			if (Math.hypot(now.x - was.x, now.y - was.y) > (most * STEP) / 1000) {
				return false;
			}
			was = now;
		}
		return true;
	};
	if (win.hisRun !== undefined) {
		const way = wayOn(win.hisRun, F, S, R, up, down, ts, p0, v0);
		if (fits(way)) {
			return { way, run: win.hisRun };
		}
	}
	const run = pickShotRun(
		F,
		p0,
		v0,
		ts - R,
		had,
		hash01(win.shooter * 61 + 37, Math.round(R)),
		undefined,
		win.said === "stepBack",
	);
	if (run < 0) {
		return undefined;
	}
	const way = wayOn(run, F, S, R, up, down, ts, p0, v0);
	return fits(way) ? { way, run } : undefined;
};
// (That way on one of them, `run`.)
const wayOn = (
	run: number,
	F: ShotFrame,
	S: Pt,
	R: number,
	up: number,
	down: number,
	ts: number,
	p0: Pt,
	v0: Pt,
): ((t: number) => Pt) => {
	const went = (t: number): Pt =>
		onFloor(F, shotRunAt(run, t - R, { x: 0, y: 0 }));
	// (That man's way is from where he was as it left his hand: all of it over
	// to where he left the floor at S.)
	const a = went(up);
	const his = (t: number): Pt => {
		const q = went(t);
		return { x: q.x + S.x - a.x, y: q.y + S.y - a.y };
	};
	const till = Math.min(down, R + SHOT_RUN_TILL);
	const b = went(till);
	const vx = (b.x - a.x) / (till - up);
	const vy = (b.y - a.y) / (till - up);
	const h0 = his(ts);
	const h1 = his(ts + 50);
	const h2 = his(ts - 50);
	const dvx = v0.x - (h1.x - h2.x) / 0.1;
	const dvy = v0.y - (h1.y - h2.y) / 0.1;
	const over = Math.min(
		up - ts,
		Math.max(
			ONTO_WAY,
			(1500 * Math.hypot(p0.x - h0.x, p0.y - h0.y)) / INTO_PACE,
		),
	);
	return (t) => {
		if (t >= up) {
			return { x: S.x + vx * (t - up), y: S.y + vy * (t - up) };
		}
		const at = his(t);
		const w = 1 - ease(Math.min(1, (t - ts) / over));
		const c = WAY_COAST * (1 - Math.exp(-(t - ts) / 1000 / WAY_COAST)) * w;
		return {
			x: at.x + (p0.x - h0.x) * w + dvx * c,
			y: at.y + (p0.y - h0.y) * w + dvy * c,
		};
	};
};
// (As fast as a man goes flat out, ft/s.)
const FLAT_OUT = 28;
// (Back: he stepped back into it, planted then - ms from the release.)
const intoHisJump = (
	tl: CourtTimeline,
	win: ShotWindow,
	inWin: TapeFrame[],
	at: (f: TapeFrame) => number,
): number | undefined => {
	if (win.lose || inWin.length < 2) {
		return undefined;
	}
	const steps = win.said === "stepBack";
	const R = win.release;
	const tr = tl.tracks.get(win.shooter);
	const act = tr && jumperAt(tr.acts, R);
	if (!tr || !act?.jump) {
		return undefined;
	}
	const up = leavesFloor(act);
	const d0 = up - BRAKE_OVER;
	const first = at(inWin[0]!);
	const k = inWin[0]!.p.findIndex((q) => q[0] === win.shooter);
	if (
		k < 0 ||
		up >= R ||
		d0 - PACE_OVER < first ||
		(!steps && tr.acts.some((a) => a.own && a.t1 > d0 - PACE_OVER && a.t0 < R))
	) {
		return undefined;
	}
	const spot = (t: number): Pt => floorAt(inWin, k, at, t);
	const S = spot(up);
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	if (
		Math.hypot(S.x - rim.x, S.y - rim.y) >=
		(steps ? STEP_BACK_OUT : SHOT_RUN_OUT)
	) {
		const ts = Math.max(first + 100, R - ON_HIS_WAY);
		const p0 = spot(ts);
		const p1 = spot(ts - 100);
		// (His since: the holds of his it goes from, one after another.)
		let had = R;
		for (let j = tl.ball.length - 1; j >= 0; j--) {
			const b = tl.ball[j]!;
			if (b.t0 < R - 1 && b.kind === "hold") {
				if (b.pid !== win.shooter) {
					break;
				}
				had = b.t0;
			} else if (b.t0 < R - 1) {
				break;
			}
		}
		let quickest = 0;
		for (let t = ts; t < up; t += STEP) {
			const a = spot(t);
			const b = spot(t + STEP);
			quickest = Math.max(
				quickest,
				(Math.hypot(b.x - a.x, b.y - a.y) * 1000) / STEP,
			);
		}
		const into = wayInto(
			win,
			S,
			R,
			up,
			act.t0 + act.jump[1] * (act.t1 - act.t0),
			ts,
			p0,
			{ x: (p0.x - p1.x) / 0.1, y: (p0.y - p1.y) / 0.1 },
			(R - had) / 1000,
			quickest,
		);
		if (into) {
			for (const f of inWin) {
				const t = at(f);
				if (t > ts) {
					const q = into.way(t);
					f.p = f.p.map((p, j) =>
						j === k ? [p[0], q.x, q.y, p[3], p[4], p[5]] : p,
					);
				}
			}
			return steppedBack(into.run);
		}
	}
	// (No way of theirs fits: the director's own hop back - see ownMove.)
	if (steps) {
		return undefined;
	}
	const P0 = spot(d0);
	const Pin = spot(d0 - PACE_OVER);
	const pace = Math.hypot(P0.x - Pin.x, P0.y - Pin.y) / (PACE_OVER / 1000);
	const D = Math.hypot(S.x - P0.x, S.y - P0.y);
	if (D < 0.1) {
		return undefined;
	}
	const ux = (S.x - P0.x) / D;
	const uy = (S.y - P0.y) / D;
	const brake = BRAKE_OVER / 1000;
	const fly = jumpFlightOf(pace, D, brake);
	// (Where and how fast he starts to brake; and where the floor has him
	// then.)
	const back = ((fly.from + fly.keep) / 2) * brake;
	const Pd = { x: S.x - ux * back, y: S.y - uy * back };
	const Pe = spot(d0 - STEP);
	const dp = { x: Pd.x - P0.x, y: Pd.y - P0.y };
	const dv = {
		x: fly.from * ux - (P0.x - Pe.x) / (STEP / 1000),
		y: fly.from * uy - (P0.y - Pe.y) / (STEP / 1000),
	};
	const from = Math.max(first, d0 - intoSpotFor(Math.hypot(dp.x, dp.y), pace));
	const W = d0 - from;
	const was: Pt[] = inWin.map((f) => ({ x: f.p[k]![1], y: f.p[k]![2] }));
	const to = inWin.map((f, n): Pt => {
		const t = at(f);
		const q = was[n]!;
		if (t <= from) {
			return q;
		}
		let x: number;
		let y: number;
		if (t >= up) {
			x = S.x + (fly.keep * ux * (t - up)) / 1000;
			y = S.y + (fly.keep * uy * (t - up)) / 1000;
		} else if (t >= d0) {
			const s = (t - d0) / 1000;
			const d = fly.from * s + ((fly.keep - fly.from) * s * s) / (2 * brake);
			x = Pd.x + ux * d;
			y = Pd.y + uy * d;
		} else {
			const s = (t - from) / W;
			const h01 = s * s * (3 - 2 * s);
			const h11 = s * s * (s - 1) * (W / 1000);
			x = q.x + dp.x * h01 + dv.x * h11;
			y = q.y + dp.y * h01 + dv.y * h11;
		}
		return { x, y };
	});
	// (Too little time to be there and pull up, off to beat the clock from far
	// out: only as much of that as leaves him no quicker than a man goes flat
	// out, the rest of his run still on him as he lets it go.)
	const goes = (much: number): number => {
		let most = 0;
		for (let n = 1; n < to.length; n++) {
			const a = was[n - 1]!;
			const b = was[n]!;
			const c = to[n - 1]!;
			const d = to[n]!;
			most = Math.max(
				most,
				(Math.hypot(
					(b.x - a.x) * (1 - much) + (d.x - c.x) * much,
					(b.y - a.y) * (1 - much) + (d.y - c.y) * much,
				) *
					1000) /
					Math.max(1, at(inWin[n]!) - at(inWin[n - 1]!)),
			);
		}
		return most;
	};
	const most = Math.max(FLAT_OUT, goes(0));
	let much = 1;
	if (goes(1) > most) {
		let lo = 0;
		for (let n = 0; n < 6; n++) {
			const mid = (lo + much) / 2;
			if (goes(mid) <= most) {
				lo = mid;
			} else {
				much = mid;
			}
		}
		much = lo;
	}
	for (const [n, f] of inWin.entries()) {
		const a = was[n]!;
		const b = to[n]!;
		const x = a.x + (b.x - a.x) * much;
		const y = a.y + (b.y - a.y) * much;
		f.p = f.p.map((p, j) => (j === k ? [p[0], x, y, p[3], p[4], p[5]] : p));
	}
	return undefined;
};

// (THE BRAKES, see BRAKE_AHEAD: the push a, with no more of it on at the
// spot on his way that most needs him slowing for it than pulls him up in
// time - the director's path every STEP from R, j where he is matched on
// it now. Not past the next thing he does on it, `till`: behind time for that,
// where it takes him back by here after is no spot to slow for.)
export const braked = (
	path: readonly Pt[],
	j: number,
	p: Pt,
	v: Pt,
	a: Pt,
	dt: number,
	till = Infinity,
): Pt => {
	let need = 0;
	let ux = 0;
	let uy = 0;
	const last = Math.min(path.length - 2, j + BRAKE_AHEAD / STEP, till);
	for (let w = Math.max(0, j + 1); w <= last; w++) {
		const q = path[w]!;
		const dx = q.x - p.x;
		const dy = q.y - p.y;
		const d = Math.hypot(dx, dy);
		if (d < 1e-6) {
			continue;
		}
		const closing = (v.x * dx + v.y * dy) / d;
		if (closing <= 0) {
			continue;
		}
		// (The director's pace on at it there, the way he is coming.)
		const q1 = path[w + 1]!;
		const there = Math.max(0, ((q1.x - q.x) * dx + (q1.y - q.y) * dy) / d / dt);
		if (closing <= there) {
			continue;
		}
		const n = (closing * closing - there * there) / (2 * d);
		if (n > need) {
			need = n;
			ux = dx / d;
			uy = dy / d;
		}
	}
	if (need <= ONTO_BRAKE * CHASE_ACC) {
		return a;
	}
	const want = -Math.min(CHASE_ACC, need);
	const along = a.x * ux + a.y * uy;
	if (along <= want) {
		return a;
	}
	// (Slowing first: what is left of the most he can push, across.)
	const ax = a.x - along * ux;
	const ay = a.y - along * uy;
	const side = Math.hypot(ax, ay);
	const room = Math.sqrt(Math.max(0, CHASE_ACC * CHASE_ACC - want * want));
	const k = side > room ? room / side : 1;
	return { x: ax * k + want * ux, y: ay * k + want * uy };
};

// (And the push a, with enough of it the other way that he is pulled up by a
// line he is running at: see LINE_IN.)
export const shortOfLine = (
	path: readonly Pt[],
	j: number,
	p: Pt,
	v: Pt,
	a: Pt,
): Pt => {
	const last = Math.min(path.length - 1, j + BRAKE_AHEAD / STEP);
	const by = (q: "x" | "y", size: number): number => {
		// (Over it already, carried past the end of his drive: straight back in,
		// unless that is where he is going - not on along outside it.)
		const out = Math.max(-p[q], p[q] - size);
		if (out > 0) {
			const back = p[q] < 0 ? 1 : -1;
			for (let w = Math.max(0, j); w <= last; w++) {
				if (Math.max(-path[w]![q], path[w]![q] - size) > 0) {
					return a[q];
				}
			}
			const push = Math.min(CHASE_ACC, BACK_IN_KV * (BACK_IN - v[q] * back));
			return back * Math.max(a[q] * back, push);
		}
		// (How far he is from it, and how fast he comes at it.)
		const way = v[q] < 0 ? -1 : 1;
		const off = (at: number) => (way < 0 ? at : size - at);
		const fast = v[q] * way;
		const most = ONTO_BRAKE * CHASE_ACC;
		if (fast * fast <= 2 * most * (off(p[q]) - LINE_IN)) {
			return a[q];
		}
		let line = LINE_IN;
		for (let w = Math.max(0, j); w <= last; w++) {
			line = Math.min(line, off(path[w]![q]));
		}
		const left = off(p[q]) - line;
		const need = left > 0 ? (fast * fast) / (2 * left) : Infinity;
		return need <= most
			? a[q]
			: way * Math.min(a[q] * way, -Math.min(CHASE_ACC, need));
	};
	return { x: by("x", COURT_W), y: by("y", COURT_H) };
};

// THE LANE, on his run after the shot: three seconds in there with the ball his
// side's again - or, defending, nobody within his reach - and he has to be gone
// (rules.ts), whatever spot he is after. The push a, or the one that has him out
// of it by the nearest line: `inFor`, how long he has been in it (ms), `to` where
// he is going, `rx` the rim's.
const OUT_AT = 10;
const OUT_KV = 8;
const outInTime = (
	rx: number,
	inFor: number,
	p: Pt,
	v: Pt,
	to: Pt,
	a: Pt,
): Pt => {
	const base = rx > COURT_W / 2 ? COURT_W : 0;
	const deep = Math.abs(p.x - base);
	if (toLeaveLane(deep, p.y) <= mayBeIn(COUNT - inFor / 100)) {
		return a;
	}
	const [x, y] = outOfLane(deep, p.y, Math.abs(to.x - base), to.y);
	const dx = (base ? base - x : x) - p.x;
	const dy = y - p.y;
	const d = Math.max(1e-6, Math.hypot(dx, dy));
	const ax = OUT_KV * ((dx / d) * OUT_AT - v.x);
	const ay = OUT_KV * ((dy / d) * OUT_AT - v.y);
	const k = Math.min(1, CHASE_ACC / Math.max(1e-6, Math.hypot(ax, ay)));
	return { x: ax * k, y: ay * k };
};
// (The side that has it as the ball's piece j goes: none, up in a shot or loose.)
const sideWith = (
	tl: Pick<CourtTimeline, "ball" | "tracks">,
	j: number,
): Side | undefined => {
	const s = tl.ball[j];
	const n = tl.ball[j + 1];
	const pid =
		s?.kind === "hold"
			? s.pid
			: isPassed(tl.ball, j) && s?.kind === "fly" && "pid" in s.from
				? s.from.pid
				: s?.kind === "fly" && n?.kind === "hold" && isPassed(tl.ball, j - 1)
					? n.pid
					: undefined;
	return pid === undefined ? undefined : tl.tracks.get(pid)?.team;
};

// Up for it with a ball `peak` ft over his hands at the top of his jump, at t
// (ms).
const upFor = (t: number, peak: number) => {
	const h = Math.min(BOARD_UP_MS - 40, Math.sqrt((2 * peak) / GRAVITY) * 1000);
	return {
		t0: t - BOARD_UP_MS,
		t1: t - BOARD_UP_MS + BOARD_JUMP_MS,
		jump: [
			(BOARD_UP_MS - h) / BOARD_JUMP_MS,
			(BOARD_UP_MS + h) / BOARD_JUMP_MS,
			peak,
		] as [number, number, number],
	};
};
// (A fingertip to it at the top of his jump: on the hand it is on the side of,
// his face to the rim.)
const tippedBy = ({ pid, at, t, spot, peak }: BoardTip, rim: Pt): Act => {
	const half = Math.sqrt((2 * peak) / GRAVITY) * 1000;
	const across =
		(rim.x - spot.x) * (at.y - spot.y) - (rim.y - spot.y) * (at.x - spot.x);
	const left =
		Math.abs(across) > 0.3 ? across < 0 : hash01(pid, Math.round(t)) < 0.4;
	return handUp(t - half, t + half, peak, left, { at, t });
};
// The same, up there with it out of his hands again: they stay up to it till
// he has it at `till` (ms), and he rips it down then, or is off up for it
// again (`off`, ms).
const UP_HANDS = 0.45;
const upTill = (t: number, peak: number, till: number, off?: number) => {
	const { t0, jump } = upFor(t, peak);
	const t1 = off ?? till + BOARD_JUMP_MS * (1 - UP_HANDS);
	const long = t1 - t0;
	const k = BOARD_JUMP_MS / long;
	return {
		t0,
		t1,
		jump: [jump[0] * k, jump[1] * k, peak] as [number, number, number],
		clock: [
			[0, 0],
			[BOARD_UP_MS / long, BOARD_UP_MS / BOARD_JUMP_MS],
			...(off === undefined ? [[(till - t0) / long, UP_HANDS]] : []),
			[1, off === undefined ? 1 : UP_HANDS],
		] as [number, number][],
	};
};
// UP AGAIN: a man off the floor already as his arms are to go up for `act` -
// his own shot, a hand up at it - comes down from that first. It is over by
// half way from his landing to when he leaves the floor again, at the latest,
// and he gathers for the next only then, up off the floor on the tick he was
// to be. (All else he was at then, a box-out, he is out of: not how he got up
// there, or his shot went up with his hands at his sides.) His acts with it.
export const upAgain = (acts: Act[], act: Act): Act[] => {
	const rest = acts.filter((a) => a.t1 <= act.t0 || a.t0 >= act.t1);
	const was = acts.find(
		(a) => a.t0 < act.t0 && a.t1 > act.t0 && airOf(a) !== undefined,
	);
	if (!was) {
		return [...rest, act];
	}
	const down = airOf(was)![1];
	const up = airOf(act)?.[0] ?? down;
	// (A jumper goes by a clock of its own - see jumpShot.ts - cut short or
	// brought on with the rest of it.)
	const jumper = (a: Act) => a.anim === "shoot" || a.anim === "fade";
	const cut =
		was.jump &&
		!was.zKeys &&
		!was.rim &&
		!was.tap &&
		(!was.clock || jumper(was));
	const over = cut ? Math.min(was.t1, (down + up) / 2) : was.t1;
	if (!act.jump || (act.clock && !jumper(act)) || over >= up) {
		// (No time to: he stays with what he is at.)
		return [...rest, was];
	}
	const long = act.t1 - over;
	const k = (act.t1 - act.t0) / long;
	const off = (up - over) / long;
	const next: Act = {
		...act,
		t0: over,
		jump: [off, 1 - (1 - act.jump[1]) * k, act.jump[2]],
		clock: [
			[0, 0],
			[off, act.clock ? atClock(act.clock, act.jump[0]) : act.jump[0]],
			...(act.clock ?? [])
				.filter(([u]) => u > act.jump![0] && u < 1)
				.map(([u, p]): [number, number] => [1 - (1 - u) * k, p]),
			[1, 1],
		],
	};
	if (over >= was.t1) {
		return [...rest, was, next];
	}
	// (The move as it was, as far as he gets in it.)
	const got = (over - was.t0) / (was.t1 - was.t0);
	return [
		...rest,
		{
			...was,
			t1: over,
			jump: [was.jump![0] / got, was.jump![1] / got, was.jump![2]],
			clock: [
				[0, 0],
				...(was.clock ?? [])
					.filter(([u]) => u > 0 && u < got)
					.map(([u, p]): [number, number] => [u / got, p]),
				[1, was.clock ? atClock(was.clock, got) : got],
			],
		},
		next,
	];
};
// A man at it with THE BOARD's man: where to and by when (ms), from when if
// not the usual, and what he does there.
type BoardGoer = {
	pid: number;
	to: Pt;
	key: number;
	from?: number;
	act?: Act;
};
// (From this far out, ft, a shot is a jumper: the man on him goes out at it and on
// past him, see flyBy.ts.)
const JUMPER_FROM = 10;
// (The ways to the glass he may as well have taken: his draws, the nearest in
// first.)
const BOARD_DRAWS: number[] = Array.from(
	{ length: GLASS_TRIES },
	(_, i) => (i + 0.5) / GLASS_TRIES,
);

// When the director has the man down with a board at `land` off with it, or
// off without it (ms): his first run after that at more than WITH_PACE (ft/s)
// - or this long after, none by then.
const WITH_PACE = 2;
const WITH_LATEST = 3000;
// (Off with it so much sooner a try, ms, till he is out of the lane in time.)
const OFF_SOONER = 250;
const NOT_GOING: Pt = { x: 0, y: 0 };
const offWithIt = (tr: Track, land: number): number => {
	for (const m of tr.moves) {
		if (
			m.t1 > land + STEP &&
			Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) * 1000 >
				WITH_PACE * (m.t1 - m.t0)
		) {
			return Math.min(land + WITH_LATEST, Math.max(land, m.t0));
		}
	}
	return land + WITH_LATEST;
};
// (What he is off the director's way then, given back over this long, ms: so
// long at the least, and so long a foot of it, up to so long.)
const ONTO = 1500;
const ONTO_FT = 300;
const ONTO_MOST = 4000;
// Off with it off the dribble he is on the move already, where the director
// has him set off from a stop: that far on in that run, then (ms), had over
// so long and given back over so long after - all of it before he gives it
// up, or is there.
const ON_RUN = 500;
const ON_RUN_IN = 700;
const ON_RUN_BACK = 3500;
// (Never any farther on in it than keeps him to this pace, ft/s, getting
// there: NBA ones off with it, 9 in 10 topped out under 20.)
const ON_RUN_FAST = 19;
// (How far on in it he is at t, off at `off` with it and rid of it at `rid`.)
const onItBy = (t: number, off: number, rid: number): number =>
	Math.min(
		ON_RUN *
			(t < off + ON_RUN_IN
				? ease(Math.max(0, t - off) / ON_RUN_IN)
				: 1 - ease(Math.min(1, (t - off - ON_RUN_IN) / ON_RUN_BACK))),
		Math.max(0, rid - t) * LEAD_GIVE,
	);
// When he gives it up, off the dribble he is down with it into (ms): never,
// not off one.
const ridOf = (ball: readonly BallSeg[], pid: number, top: number): number => {
	let on = false;
	for (const [i, s] of ball.entries()) {
		if ((ball[i + 1]?.t0 ?? Infinity) <= top) {
			continue;
		}
		if (s.kind !== "hold" || s.pid !== pid) {
			return on ? s.t0 : -Infinity;
		}
		on ||= s.style !== undefined && s.style !== "hold";
	}
	return -Infinity;
};

// Till when it is in his hands, not on the floor yet, from `top`: down on both
// feet with it he has his pivot foot to stay on, and only then a way to go.
const inHandsTill = (
	ball: readonly BallSeg[],
	pid: number,
	top: number,
): number => {
	for (const [i, s] of ball.entries()) {
		if (
			(ball[i + 1]?.t0 ?? Infinity) > top &&
			!(
				s.kind === "hold" &&
				s.pid === pid &&
				(s.style === undefined || s.style === "hold")
			)
		) {
			return s.t0;
		}
	}
	return Infinity;
};

// STRAIGHT BACK UP WITH IT: when the man who has a board at `top` leaves the
// floor to put it back, and where the director has him do it, if that is
// what comes next, no later than this after he has it (ms) - not dribbled
// out first, a man of theirs in for another. (The director's own: the floor
// plays nothing up to one.)
const BACK_UP_BY = 2500;
const PUT_BACK = /^(fg|miss|blk)(PutBack|TipIn)/;
const backUpOf = (
	tl: CourtTimeline,
	tr: Track,
	top: number,
): { t: number; at: Pt; how: BackUp; act?: Act } | undefined => {
	const next = tl.ball.find(
		(s) => s.t0 > top && !(s.kind === "hold" && s.pid === tr.pid),
	);
	if (
		next?.kind !== "fly" ||
		!("pid" in next.from) ||
		next.from.pid !== tr.pid ||
		next.t0 > top + BACK_UP_BY
	) {
		return undefined;
	}
	// (Tipped: gone again off the jump he went up for it with.)
	const tip = tr.acts.find(
		(a) => a.anim === "tipShot" && a.t0 < top && a.t1 > next.t0,
	);
	if (tip) {
		return { t: next.t0, at: runSpotOf(tr, next.t0), how: "tip", act: tip };
	}
	if (
		!tl.beats.some(
			(b) =>
				PUT_BACK.test(b.type) &&
				b.actionStart > top &&
				Math.abs(b.actionStart - next.t0) < 1000,
		)
	) {
		return undefined;
	}
	const act = tr.acts.find(
		(a) => (a.jump || a.rim) && a.t0 > top && a.t0 <= next.t0 && a.t1 > next.t0,
	);
	const t = Math.min(next.t0, (act && airOf(act)?.[0]) ?? next.t0);
	return { t, at: runSpotOf(tr, t), how: "gather" };
};
// KNOCKED AWAY OFF HIM: when the ball the man who has a board at `top` has is
// put out of his hands onto the floor - poked away, off his own foot - and where
// the director has him then, if that is what comes next, as soon as that.
const lostOff = (
	tl: CourtTimeline,
	tr: Track,
	top: number,
): { t: number; at: Pt } | undefined => {
	const i = tl.ball.findIndex(
		(s) => s.t0 > top && !(s.kind === "hold" && s.pid === tr.pid),
	);
	const next = tl.ball[i];
	return next?.kind === "fly" &&
		"pid" in next.from &&
		next.from.pid === tr.pid &&
		!("pid" in next.to) &&
		next.t0 <= top + BACK_UP_BY &&
		tl.ball[i + 1]?.kind === "bounce"
		? { t: next.t0, at: runSpotOf(tr, next.t0) }
		: undefined;
};
// (How far off that he may come down with it: a step as he comes down and
// one as he goes up, and at this pace in between, down this long after he
// has it - ft, ft/s, ms.)
const BACK_UP_STEPS = 2.5;
const TIP_STEP = 0.5;
const BACK_UP_PACE = 9;
const BACK_UP_DOWN = 350;
const BACK_UP_LEAST = 250;
const backUpFar = (t: number, top: number): number =>
	BACK_UP_STEPS + (Math.max(0, t - top - BACK_UP_DOWN) / 1000) * BACK_UP_PACE;

// THE BOARD's man after one off the floor: from p, going v (ft/s) at t0, on
// as he was going a beat, easing off it, and from `go` at an even run to
// `spot`, there by `by`.
const runTo = (
	p: Pt,
	v: Pt,
	t0: number,
	go: number,
	by: number,
	spot: Pt,
): ((t: number) => Pt) => {
	return (t) => {
		const s = BOARD_COAST * (1 - Math.exp(-(t - t0) / 1000 / BOARD_COAST));
		const q = { x: p.x + v.x * s, y: p.y + v.y * s };
		const w = evenRun(
			Math.max(0, Math.min(1, (t - go) / Math.max(1, by - go))),
		);
		return { x: q.x + (spot.x - q.x) * w, y: q.y + (spot.y - q.y) * w };
	};
};

// Who has the ball next, once it has been shot at R.
const gotBy = (tl: CourtTimeline, R: number): number | undefined => {
	const next = tl.ball.find((b) => b.kind === "hold" && b.t0 > R);
	return next?.kind === "hold" ? next.pid : undefined;
};

// The ball taken out and thrown in by `team` off a basket that went through at
// t, before `next`, the clock running: who by and who to, and when. (A man
// brought on, or a whistle, before it is: none of it.)
const takenOut = (
	tl: CourtTimeline,
	team: Side,
	t: number,
	next: number,
): { by: number; to: number; thrown: number; caught: number } | undefined => {
	for (let i = Math.max(0, lastT0(tl.ball, t)); i < tl.ball.length; i++) {
		if (tl.ball[i]!.t0 > Math.min(next, t + TAKEN_OUT)) {
			break;
		}
		const s = tl.ball[i]!.t0 > t ? passAt(tl.ball, i) : undefined;
		if (!s) {
			continue;
		}
		const by = tl.tracks.get(s.from);
		const at = by && runSpotOf(by, s.t0);
		return by?.team === team &&
			tl.tracks.get(s.to)?.team === team &&
			at !== undefined &&
			(at.x < 0 || at.x > COURT_W) &&
			!tl.fx.some((f) => f.kind === "whistle" && f.t > t && f.t < s.t1)
			? { by: s.from, to: s.to, thrown: s.t0, caught: s.t1 }
			: undefined;
	}
	return undefined;
};
const TAKEN_OUT = 6000;

// WHO TAKES IT OUT: the nearest of them to it, where the floor has them - not
// where the director had them, who could have him clear across the lane from it
// by then. All he has with it from the basket till it has left his hands goes
// over from `by` to `man`: the ball, what he does with it, which way he
// faces. (Where he goes with it: see `cast` in spliceFloor.)
const castOver = (
	tl: CourtTimeline,
	by: Track,
	man: Track,
	t0: number,
	t1: number,
) => {
	const his = (e: BallEnd): BallEnd =>
		"pid" in e && e.pid === by.pid ? { ...e, pid: man.pid } : e;
	for (let i = Math.max(0, lastT0(tl.ball, t0)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.t0 > t1) {
			break;
		}
		if (s.kind === "hold" && s.pid === by.pid && s.t0 > t0) {
			tl.ball[i] = { ...s, pid: man.pid };
		} else if (s.kind === "fly") {
			tl.ball[i] = {
				...s,
				from: s.t0 > t0 ? his(s.from) : s.from,
				to: his(s.to),
			};
		}
	}
	const does = by.acts.filter((a) => a.t0 > t0 && a.t0 <= t1);
	const from = does[0]?.t0 ?? t0;
	const till = Math.max(t1, ...does.map((a) => a.t1));
	by.acts = by.acts.filter((a) => !does.includes(a));
	man.acts = [
		...man.acts.filter((a) => a.t1 <= from || a.t0 >= till),
		...does,
	].sort((a, b) => a.t0 - b.t0);
	man.arms = man.arms.filter((a) => a.t1 <= from || a.t0 >= till);
	const turned = by.faces.filter(([t]) => t > t0 && t <= t1);
	by.faces = by.faces.filter(([t]) => t <= t0 || t > t1);
	man.faces = [...man.faces.filter(([t]) => t <= t0 || t > t1), ...turned].sort(
		(a, b) => a[0] - b[0],
	);
};
// (Only if he is nearer than the director's man by this, ft. Till this long
// after he lets it go, ms: the end of his throw.)
const CAST_NEARER = 1.5;
const CAST_AFTER = 60;
// (He sees it is going in, and is on his way in to get it this long before it
// goes through, ms: NBA men are 6.9 ft from the rim a second before, 3.7 as it
// does.)
const TAKES_FROM = 700;
// (With it, not thrown in yet: on as the director has him by so long after, ms.)
const TAKES_ON = 3000;
// (He is so far behind where he is told to be as he sets off with it, ms: told
// that much sooner, he is over the line by when he throws it in.)
const OUT_BY = 450;
// (There for it no farther off it than this, ft - or, on his way, than he makes
// up by then at this much of flat out. Looked at again so often at the most.)
const TAKES_NEAR = 0.4;
const TAKES_FLAT = 0.9;
const LOOKS_MOST = 12;
// (No time left to go out with it: thrown with it in his hands so much less than he
// would have it else, ms.)
const HURRIES = 200;

// Who of theirs, `team`, has the ball as it goes over half court, won at t: as
// the director has it. Never over it - fouled, or lost, on the way - the last of
// them to have it: they were all off up the floor with him till then.
const overHalf = (
	tl: CourtTimeline,
	team: Side,
	t: number,
): number | undefined => {
	const rim = rimX(team);
	let last: number | undefined;
	for (let i = Math.max(0, lastT0(tl.ball, t)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		const tr = s.kind === "hold" ? tl.tracks.get(s.pid) : undefined;
		if (s.kind !== "hold" || !tr) {
			continue;
		}
		if (tr.team !== team) {
			if (s.t0 > t) {
				return last;
			}
			continue;
		}
		last = s.pid;
		const till = tl.ball[i + 1]?.t0 ?? s.t0;
		if (Math.abs(runSpotOf(tr, till).x - rim) < Math.abs(COURT_W / 2 - rim)) {
			return s.pid;
		}
	}
	return last;
};

// How much more of the way to the glass he goes, for a share more of his pace
// while the ball is loose: that much of the time it is, he is on that way -
// the rest is where he was off to anyway.
const GLASS_GOES = 1.8;

// Each trip: the side on defense in it from when, whom each of them has, how
// quick a trip it is off a ball won live, and each one's place among NBA men
// getting back (see Director.turns).
export type Turn = {
	t: number;
	def: Side;
	men: ReadonlyMap<number, number>;
	// (As the game says, not as they pick them up here: see matchUp.)
	said?: boolean;
	quick?: number;
	back?: ReadonlyMap<number, number>;
	// (Who has it thrown ahead to him on his way in to his shot, and when.)
	ahead?: { pid: number; t: number };
};
// (The ball this far from the rim it is brought to, ft, on the way there no
// less than so long, ms, and by so long after the floor plays: see placeOf.
// And from there on he makes up no more than this, ft/s, to what is his next.)
const COMES_AT = 38;
const COMES_LEAST = 800;
const COMES_PAST = 1500;
const COMES_LATEST = 9000;
// (As long as it mostly takes an NBA team off a board, ms.)
const COMES_MOSTLY = 3700;
const COMES_BACK = 2900;
const PLACE_MAKES_UP = 14;
// (The floor not playing it: what is his next is the ball.)
const PLACE_BACK = 8;
// (Off up his lane from a stand, a man is this far behind it all the way, ms -
// see follow: so much later than his lane has them there they all are, and the
// ball with them.)
const LANE_BEHIND = 250;
// (He is there with it no quicker than this, ft/s, from a stand.)
const COMES_RUN = 14.5;
// (How each is going then: over so many steps.)
const GOING_OVER = 4;
// (How long it is before he has seen the ball is theirs, ms.)
const BACK_READ = 250;
// OFF A BASKET each of the three with no part in taking it out goes on from the
// way he is on by then (see glassGoes.ts), not stood till somebody has it. The
// man who throws it in goes as he steps into the throw (MADE_THREW before it is
// gone, at MADE_PUSH ft/s half a second later), the man it is to on his way up
// again as it comes to him (MADE_HAS).
// It is up there as late as this, ms, and he is out in his lane by this much
// of the way up it.
const MADE_THREW = 150;
const MADE_HAS = 350;
const MADE_PUSH = 7;
// (And off a board, or gone on with it as it comes to him, each goes at it as
// NBA men do, however fast he is going already: half a second later he has made
// up OFF_SOON of what he is short of a full run, ft/s. They went from 3.5 ft/s
// up it to 8.4, 12 and 14 in half seconds; ours, off slowly at a pace to be at
// his place as the ball came, took .4 s longer.)
const OFF_RUN = 16.5;
const OFF_SOON = 0.41;
const pushFrom = (v: number): number => {
	const going = Math.max(0, v);
	return going + OFF_SOON * Math.max(0, OFF_RUN - going);
};
const MADE_LATEST = 12_000;
// (Still going so, ms, as the floor takes them on from there: begun back to
// where the director has him, that is how it would have him going.)
const MADE_ON = 300;
const MADE_EARLY = 0.65;
// (A steal's begins as it is won: this long before, ms, at the most.)
const TURN_EARLY = 100;

export const spliceFloor = (
	tl: CourtTimeline,
	win: ShotWindow,
	frames: TapeFrame[],
	// (How much of a rating a man has, 0-1 - see ratings.ts levelOf.)
	levels?: (pid: number, key: RatingKey) => number | undefined,
	// How the game's line on a miss has it miss (see liveGameWording's
	// finishOf), if it says.
	finish?: Finish,
	// How hard he goes at a job off the ball, of what most would - see
	// ../legs.ts.
	legs?: (pid: number, job: Job) => number,
	// The trips to the line (see laneSet.ts).
	laneSets: readonly LaneSet[] = [],
	// The trip the other way it leads to, if it does: whom each of the five
	// has, and when the floor plays next (ms).
	after?: {
		turn: Turn;
		next: number;
		// (The five getting back go on till here: past `next`, where what the
		// floor plays then is so short that it may not get to play it.)
		back: number;
		// (Theirs still, the ball, as it does.)
		plays: boolean;
		// (The shot it plays up to then: whose, when, and from where.)
		shot?: { by: number; t: number; at: Pt };
		ratings: (pid: number) => CourtRatings | undefined;
	},
	// ON FROM THE SHOT, the learned engine's: the ways of all ten till somebody
	// has it, if it plays on from there (see learned/inGame.ts learnedAfter).
	onFrom?: (on: OnFromShot) => ((k: number, t: number) => Pt) | undefined,
): number | undefined => {
	const A = win.ta;
	const R = win.release;
	const live = liveBall(tl);
	// (The picture's next cut after the shot: nothing of the floor's on past
	// it - see cutBy.)
	const cutNext = cutAfter(tl, R);
	const at = (f: TapeFrame) => A + f.t;
	// (A pass jumped is caught on the tick: the frame it is in his hands
	// in, too.)
	const inWin = frames.filter(
		(f) => at(f) <= R + 1 + (win.lose?.thief !== undefined ? STEP : 0),
	);
	if (inWin.length < 2 || at(inWin.at(-1)!) < R - STEP) {
		return undefined;
	}
	ontoHisSide(tl, win, inWin, at);
	intoHisSpot(tl, win, inWin, at);
	const laid = upForALob(tl, win, inWin, at);
	const flight = intoHisFlight(tl, win, inWin, at);
	const planted = intoHisJump(tl, win, inWin, at);
	const pids = inWin[0]!.p.map((q) => q[0]);
	const times = inWin.map(at);
	creepIn(tl, win, inWin, times);
	const own = ownMove(tl, win, inWin, A, planted);
	// (Kept as the game takes it: where the director had him then, for the
	// ball dropped from his hands then - see below.)
	const keepTr =
		win.lose?.how === "keep" ? tl.tracks.get(win.shooter) : undefined;
	const keptWas = keepTr ? floorSpotOf(keepTr, R) : undefined;
	// (And the man in on it - the ball poked loose to him, scooped up where
	// the floor has him.)
	const onPid = win.lose?.how === "keep" ? win.lose.on?.pid : undefined;
	// (Held off the ball: the man he has hold of too.)
	const toPid = win.lose?.how === "keep" ? win.lose.on?.to : undefined;
	const onTr = onPid === undefined ? undefined : tl.tracks.get(onPid);
	const onWas = onTr ? floorSpotOf(onTr, R) : undefined;
	// (The frame at or last before t.)
	const frameAt = (t: number) => {
		let lo = 0;
		let hi = times.length - 1;
		while (lo < hi) {
			const mid = (lo + hi + 1) >> 1;
			if (times[mid]! <= t) {
				lo = mid;
			} else {
				hi = mid - 1;
			}
		}
		return lo;
	};
	// (Where the floor has him, a man's frames between two - written to
	// floorX, floorY: nothing made, for the samples a step at a time.)
	let floorX = 0;
	let floorY = 0;
	const floorTo = (k: number, t: number): void => {
		const a = frameAt(t);
		const b = Math.min(inWin.length - 1, a + 1);
		const u =
			b > a
				? Math.max(0, Math.min(1, (t - times[a]!) / (times[b]! - times[a]!)))
				: 0;
		const pa = inWin[a]!.p[k]!;
		const pb = inWin[b]!.p[k]!;
		floorX = pa[1] + (pb[1] - pa[1]) * u;
		floorY = pa[2] + (pb[2] - pa[2]) * u;
	};
	const floorOf = (k: number, t: number): Pt => {
		floorTo(k, t);
		return { x: floorX, y: floorY };
	};
	// HIS FINISH AT THE RIM, as he comes in on the floor (see finishes.ts):
	// the director picked it off its own way in - picked again off the
	// floor's (his pace, where he picked it up, whether he stopped). (Not a
	// reverse made or unmade: that is where the director takes him. Nor a
	// shot blocked or fouled: the director's, with the man on him.)
	if (!win.lose && !win.cut) {
		const k = pids.indexOf(win.shooter);
		const shot = tl.tracks
			.get(win.shooter)
			?.acts.find((a) => a.t0 < R && a.t1 > R && REPICKED.has(a.anim));
		if (k >= 0 && shot) {
			const rim = { x: rimX(win.team), y: COURT_H / 2 };
			const P = floorOf(k, R);
			const half = floorOf(k, Math.max(A, R - 500));
			let slowest = Infinity;
			for (let t = Math.max(A, R - 700); t + 100 <= R; t += 100) {
				const a = floorOf(k, t);
				const b = floorOf(k, t + 100);
				slowest = Math.min(slowest, Math.hypot(b.x - a.x, b.y - a.y) * 10);
			}
			const pace =
				(Math.hypot(P.x - half.x, P.y - half.y) * 1000) /
				Math.max(100, R - Math.max(A, R - 500));
			shot.anim = pickFinish(
				finishOdds(
					{
						pace,
						from: finishFrom(floorOf(k, Math.max(A, R - 1200)), rim),
						stopped: slowest < FINISH_STOPPED,
						hgt: levels?.(win.shooter, "hgt"),
						drb: levels?.(win.shooter, "drb"),
						spd: levels?.(win.shooter, "spd"),
						stre: levels?.(win.shooter, "stre"),
					},
					false,
				),
				hash01(win.shooter, Math.round(shot.t0 / 7)),
			);
		}
	}
	// (Eased aside as the director had him: kept, so where he is drawn is
	// the floor's spot.)
	// (Each looked at written here first: nothing more made for it.)
	const offE: Pt = { x: 0, y: 0 };
	let offX = 0;
	let offY = 0;
	// (And where the director has a man, for a sample: the same.)
	const spotNow: Pt = { x: 0, y: 0 };
	const offTo = (tr: Track, t: number): void => {
		offRunsTo(tr, t, offE);
		offX = offE.x;
		offY = offE.y;
	};
	const offOf = (tr: Track, t: number) => {
		offTo(tr, t);
		return { x: offX, y: offY };
	};
	// (How long before he lets it go at t he picks it up off his dribble,
	// begun at t0 - see offDribble.)
	const pickedUp = (pid: number, t: number, t0: number): number => {
		const k = pids.indexOf(pid);
		const team = tl.tracks.get(pid)?.team;
		if (k < 0) {
			return WIND;
		}
		const P = floorOf(k, t);
		const P0 = floorOf(k, t - 500);
		let room = Infinity;
		pids.forEach((q, j) => {
			if (tl.tracks.get(q)?.team !== team) {
				const Q = floorOf(j, t);
				room = Math.min(room, Math.hypot(Q.x - P.x, Q.y - P.y));
			}
		});
		const want = offDribble(
			Math.hypot(P.x - P0.x, P.y - P0.y) / 0.5,
			room,
			hash01(pid * 53 + 7, Math.round(t)),
		);
		// (Back from the pass, as far as his two steps take him.)
		let lead = WIND;
		let went = 0;
		let was = floorOf(k, t - lead);
		while (lead + STEP <= Math.min(want, t - t0 - WIND)) {
			const Q = floorOf(k, t - lead - STEP);
			went += Math.hypot(Q.x - was.x, Q.y - was.y);
			if (went > OFF_STEPS) {
				break;
			}
			was = Q;
			lead += STEP;
		}
		return lead;
	};
	const styleOf = (pid: number, f: TapeFrame) =>
		f.p.find((q) => q[0] === pid)?.[4] === "dribble" ? "dribble" : "hold";
	// Each man as he is built (his own height - or a man of ordinary
	// height: see solid.ts).
	const builds = new Map<number, ReturnType<typeof bodyOf>>();
	const builtOf = (pid: number) => {
		let b = builds.get(pid);
		if (!b) {
			b = bodyOf(tl.gaits?.get(pid)?.inches);
			builds.set(pid, b);
		}
		return b;
	};
	// How near a defender of `team` comes to a pass's way, from man kf's
	// hands at t0 to man kc's at t1 - straight across the floor, every
	// OVER_STEP ms, not where it is still in either man's reach, let go
	// `side` ft off to his right of it (see offAt) - ft; and how long it is.
	const wayNear = (
		kf: number,
		kc: number,
		team: number,
		t0: number,
		t1: number,
		side = 0,
	): { near: number; len: number } => {
		const P = floorOf(kf, t0);
		const Q = floorOf(kc, t1);
		const len = Math.hypot(Q.x - P.x, Q.y - P.y);
		// (To his right, facing the way it goes.)
		const rx = len > 0 ? -(Q.y - P.y) / len : 0;
		const ry = len > 0 ? (Q.x - P.x) / len : 0;
		let near = Infinity;
		for (let t = t0; t <= t1; t += OVER_STEP) {
			const u = (t - t0) / Math.max(1, t1 - t0);
			const off = side === 0 ? 0 : offAt(side, u * len, len);
			const bx = P.x + (Q.x - P.x) * u + rx * off;
			const by = P.y + (Q.y - P.y) * u + ry * off;
			const A = floorOf(kf, t);
			const C = floorOf(kc, t);
			if (
				Math.hypot(bx - A.x, by - A.y) < OVER_ENDS ||
				Math.hypot(bx - C.x, by - C.y) < OVER_ENDS
			) {
				continue;
			}
			for (let j = 0; j < pids.length; j++) {
				if (tl.tracks.get(pids[j]!)?.team !== team) {
					const D = floorOf(j, t);
					near = Math.min(near, Math.hypot(D.x - bx, D.y - by));
				}
			}
		}
		return { near, len };
	};
	// How long (ms) a pass thrown over the top from man kf's hands at t0 to
	// man kc's at t1 has to be in the air to go up over every defender of
	// `team` under its way, as gravity has it: from as high as the passer's
	// hands let it go up there to as high as the catcher's take it (see
	// overheadHeights). Not where it is still in either man's reach (see
	// OVER_ENDS). `least`, over the top of the head of each near enough its
	// way for the ball to come down on his shoulders; `air`, as far over each
	// near its way as an NBA passer puts it (see overRoom; `high` a roll).
	const overAir = (
		kf: number,
		kc: number,
		team: number,
		t0: number,
		t1: number,
		high: number,
	): { least: number; air: number } => {
		const P = floorOf(kf, t0);
		const Q = floorOf(kc, t1);
		const body = bodyOf();
		// (Let go from as high as his own arms take it, taken as high as the
		// catcher's reach - over each man as tall as he is.)
		const let0 = overheadHeights(builtOf(pids[kf]!)).let;
		const caught = overheadHeights(builtOf(pids[kc]!)).caught;
		const under = body.shoulderW + body.upperR + BALL_R;
		let least = 0;
		let need = 0;
		for (let t = t0 + OVER_STEP; t < t1; t += OVER_STEP) {
			const u = (t - t0) / (t1 - t0);
			const bx = P.x + (Q.x - P.x) * u;
			const by = P.y + (Q.y - P.y) * u;
			const A = floorOf(kf, t);
			const C = floorOf(kc, t);
			if (
				Math.hypot(bx - A.x, by - A.y) < OVER_ENDS ||
				Math.hypot(bx - C.x, by - C.y) < OVER_ENDS
			) {
				continue;
			}
			// (Up there by then: as high as its line from hand to hand, and
			// risen over that GRAVITY T^2 u (1 - u) / 2 in T in the air.)
			const line = let0 + (caught - let0) * u;
			for (let j = 0; j < pids.length; j++) {
				if (tl.tracks.get(pids[j]!)?.team !== team) {
					const D = floorOf(j, t);
					const off = Math.hypot(D.x - bx, D.y - by);
					const room = overRoom(off, high, Math.hypot(bx - P.x, by - P.y));
					if (room === -Infinity) {
						continue;
					}
					const his = builtOf(pids[j]!);
					if (off < under) {
						least = Math.max(
							least,
							overAirFor(
								overheadHeights(his).crown + BALL_R + OVER_ROOM - line,
								u,
							),
						);
					}
					need = Math.max(
						need,
						overAirFor(standingReach(his) + room - line, u),
					);
				}
			}
		}
		return { least, air: Math.max(least, Math.min(OVER_AIR_MOST, need)) };
	};
	// THE WAY EACH PASS GOES (see learned/overTop.ts), by when the ball
	// leaves his hands as the frames have it: up over his head (overAt) or
	// off the floor (bounceAt) - a man near its way, as often as NBA passes
	// that near one went each way - or straight to him. Never into a man:
	// one in its way, it goes up over him.
	const overAt = new Set<number>();
	const bounceAt = new Set<number>();
	// (Over the top: when it leaves his hands - up over his head with it
	// first, OVER_UP from when it came to him at the soonest, and in the air
	// long enough to go over every man near its way (see overAir). Not to
	// be had - no time for both before it gets there: not over the top. In the
	// air `air` ms where that takes it over them all.)
	const overRel = new Map<number, number>();
	// (And how long each is in the air, thrown as hard as NBA passes that far
	// were: see learned/passAir.ts. It gets there when the floor has it
	// there; he lets it go that long before, not when the floor's tenths -
	// the ball counted his till it is out of his reach - have it gone.)
	const airOf = new Map<number, number>();
	const letAt = new Map<number, number>();
	const overRelease = (
		kf: number,
		kc: number,
		team: number,
		t1: number,
		soonest: number,
		air: number,
		high: number,
	): number | undefined => {
		let need = AIR_LEAST;
		let from = t1 - air;
		for (let k = 0; k < 2; k++) {
			const over = overAir(kf, kc, team, from, t1, high);
			need = Math.max(need, over.least);
			// (Thrown higher than it has to be, he still has it for half as
			// long as he would have: an NBA man who throws it right on seldom
			// puts it up there, 1 in 9, the rest 1 in 5.)
			const last = Math.max(soonest, t1 - Math.max(need, air));
			from = Math.max((soonest + last) / 2, Math.min(last, t1 - over.air));
		}
		return t1 - from >= need - 1 ? from : undefined;
	};
	apart(() => {
		{
			const body = bodyOf();
			const wide = body.shoulderW + body.upperR + BALL_R;
			let prev = -1;
			let thrower = -1;
			let out = 0;
			let since = -Infinity;
			let had = -Infinity;
			// (In his hands for good - not on his dribble - from then, at the
			// soonest: on his dribble as he lets it go, picked up off it no
			// sooner than a beat into it, as the ball below has it.)
			let style: "hold" | "dribble" | undefined;
			let styleFrom = -Infinity;
			let inHands = -Infinity;
			for (const f of inWin) {
				const t = at(f);
				const h = f.b[3];
				if (h < 0) {
					if (prev >= 0) {
						thrower = prev;
						out = t;
						had = since;
						inHands = styleFrom + (style === "dribble" ? WIND : 0);
					}
					prev = h;
					continue;
				}
				if (h !== prev) {
					since = t;
					style = f === inWin[0] ? styleOf(h, f) : "hold";
					styleFrom = t;
				} else {
					const s2 = styleOf(h, f);
					if (s2 !== style && t < R - 50) {
						style = s2;
						styleFrom = t;
					}
				}
				prev = h;
				const kf = pids.indexOf(thrower);
				const kc = pids.indexOf(h);
				const team = tl.tracks.get(thrower)?.team;
				thrower = -1;
				if (
					kf < 0 ||
					kc < 0 ||
					kf === kc ||
					team === undefined ||
					tl.tracks.get(h)?.team !== team ||
					(win.lose !== undefined && h === win.lose.thief)
				) {
					continue;
				}
				const roll = passRoll(
					hash01(pids[kf]! * 97 + h, Math.round(out)),
					levels?.(pids[kf]!, "pss"),
				);
				// (Who is near its way: as he throws it straight to him, over the
				// time it is really on its way.)
				const P = floorOf(kf, out);
				const Q = floorOf(kc, t);
				const go = Math.max(
					had,
					t - passAirMs("straight", Math.hypot(Q.x - P.x, Q.y - P.y), roll),
				);
				const way = wayNear(kf, kc, team, go, t);
				const rel = overRelease(
					kf,
					kc,
					team,
					t,
					inHands + OVER_UP,
					passAirMs("over", way.len, roll),
					// (Thrown the softer, the higher.)
					1 - roll,
				);
				const goes = passWay(
					hash01(pids[kf]! * 89 + h, Math.round(out)),
					way.len,
					way.near,
					// (Round a man in front of him, let go from out to his side:
					// which hand, once he is where he ends up - see passHands.ts.)
					passSide(
						(side) =>
							(side === 0 ? way : wayNear(kf, kc, team, go, t, side)).near,
					).near,
					wide,
					t - Math.max(AIR_LEAST, (way.len / BOUNCE_TOP) * 1000) >=
						had + AIR_AFTER,
					rel !== undefined,
				);
				if (goes === "over") {
					overAt.add(out);
					overRel.set(out, rel!);
				} else if (goes === "bounce") {
					bounceAt.add(out);
				}
				const air = passAirMs(goes, way.len, roll, way.near);
				airOf.set(out, air);
				letAt.set(
					out,
					goes === "over"
						? rel!
						: Math.max(Math.min(out, had + AIR_AFTER), t - air),
				);
			}
		}
	});
	// Each pass off his dribble: when he picks it up, and lets it go - as the
	// ball below has them (his dribble begun no later than that, see there).
	// (`plain`: when he picks it up for a pass not up over the top - the
	// ball let go no sooner after that than after any other pick-up: see
	// AIR_AFTER.)
	const pickups: { pid: number; t0: number; t1: number; plain: number }[] = [];
	apart(() => {
		{
			let holder = inWin[0]!.b[3];
			let style: "hold" | "dribble" | undefined;
			let since = -Infinity;
			for (const f of inWin) {
				const t = at(f);
				const h = f.b[3];
				if (h >= 0 && h === holder) {
					const s2 = styleOf(h, f);
					if (s2 !== style && t < R - 50) {
						style = s2;
						since = t;
					}
					continue;
				}
				if (h < 0 && holder >= 0) {
					const go = letAt.get(t) ?? t;
					if (
						style === "dribble" &&
						(go - WIND > since + WIND || overAt.has(t))
					) {
						// (Over the top, up over his head with it: picked up that
						// long before at the least - a beat into his dribble at the
						// soonest, however short it is.)
						const lead = pickedUp(holder, go, since);
						pickups.push({
							pid: holder,
							t0: overAt.has(t)
								? Math.max(
										since + WIND,
										Math.min(go - lead, overRel.get(t)! - OVER_UP),
									)
								: go - lead,
							t1: go,
							plain: go - lead,
						});
					}
					holder = -1;
					continue;
				}
				if (h >= 0 && holder < 0) {
					holder = h;
					style = "hold";
					since = t;
				}
			}
		}
	});
	const heldUp = (pid: number, t: number) =>
		pickups.find((u) => u.pid === pid && t >= u.t0 && t < u.t1);
	// After the shot, all ten go after where the director has each, at
	// once, so none goes after his through another going after his: from
	// the shot, every STEP, each where he is then (run spot, not eased
	// aside), till he is on it.
	type Chaser = {
		tr: Track;
		p: Pt;
		// In the lane this long (ms: see outInTime).
		inFor: number;
		// His body (see HIS OWN RUN), and the push he has down.
		body: Body;
		push: Pt;
		// (To the glass till this step from the shot, and on his own way to
		// it - not handed back - till this: see THE GLASS.)
		hold: number;
		glass: number;
		// (Off up his own side of the floor from then, the ball next his at
		// `ball`: see laneOn.)
		runs: number;
		ball: number;
		// (Off before the ball is had: his way as the director has it, for where
		// he is to be once it is, and the lane he took till then.)
		sooner?: { at: (t: number) => Pt; lane?: Lane };
		// (With the ball over half court: his lane is the ball's.)
		brings: boolean;
		// (When the first pass to him is to come, as the director has it.)
		gets?: number;
		lane: boolean;
		// (His own way asks more than he can run: after it at his own pace, as
		// the rest go after theirs.)
		behind: boolean;
		v: Pt;
		spotAt: (t: number) => Pt;
		// Where the man on him has him going (see glassOf): as spotAt, but off
		// to what the director has him do next no quicker than he runs there.
		manAt: (t: number) => Pt;
		// (His way on the glass alone, a STEP apart, on past when he leaves it.)
		along?: Pt[];
		goes?: (t: number) => Pt;
		movedBy: (t: number) => number;
		end: number;
		// (And, if he can't be eased onto it by then, no later than this.)
		latest: number;
		done: boolean;
		// (Done as he was on it: not the time for it up.)
		on: boolean;
		at: Pt[];
		// Where the director has him (spotAt) every STEP from the shot, on
		// to CUT_AHEAD past the end - and how far along it each is.
		path: Pt[];
		len: number[];
		// The steps (from the shot) he has to be there by: the ball picked
		// up, caught, thrown.
		meets: number[];
		// What he does in another man's arms or by the hand, from the shot on.
		embraces: Act[];
		// (Those of them he throws it in at, and how many steps behind his way
		// he is for not being out there: see OUT_THERE.)
		throwsIn: [number, number][];
		late: number;
		// (And while he has the ball, from which step to which.)
		carries: [number, number][];
		// The step whose spot he is cutting across to (see CUT_ACROSS): set
		// off for it, he gets there - not after a spot that keeps on ahead
		// of him.
		cut?: number;
		// (Easing in to it: see easesIn.)
		eases?: number;
		// Off after it from then (see REACT_S); till then going on as he
		// was, speeding up or turning by this (ft/s, a second) as it went.
		react: number;
		a0: Pt;
		// (THE BOARD's man off after it, from where he is then, going as he is.)
		leave?: (p: Pt, v: Pt, t: number) => void;
		left: boolean;
		// The shooter up in his shot till then: going on through the air
		// exactly as he left the floor.
		air: number;
		// The ball theirs after it: back on defense his own way (see
		// gettingBack.ts).
		back?: Backer;
		// (Where he is after the last of `at`, the director's again: a step
		// each, as they are asked for - see whereAt.)
		after: Pt[];
	};
	// THE GLASS, a shot up (see glassGoes.ts): from the release, each man not
	// in on the ball (the shooter, the man who gets it, a man after it, a
	// man in on a turnover) as NBA men went from where he is, till it is
	// had off the rim - and then eased back onto where the director has him.
	const rim = { x: rimX(win.team), y: COURT_H / 2 };
	const shot =
		win.lose || win.cut
			? undefined
			: tl.ball.find(
					(b) =>
						b.kind === "fly" &&
						b.t0 === R &&
						"pid" in b.from &&
						b.from.pid === win.shooter &&
						!("pid" in b.to),
				);
	let shotA = shot?.kind === "fly" ? shot.t1 : undefined;
	// (Where a man is as the shot goes up, and how fast he is going: run
	// spot, not eased aside.)
	const startOf = (k: number, tr: Track, t = R) => {
		const o0 = offOf(tr, t);
		const f0 = floorOf(k, t);
		const f1 = floorOf(k, t - 100);
		const o1 = offOf(tr, t - 100);
		return {
			p: { x: f0.x - o0.x, y: f0.y - o0.y },
			v: {
				x: (f0.x - o0.x - (f1.x - o1.x)) / 0.1,
				y: (f0.y - o0.y - (f1.y - o1.y)) / 0.1,
			},
		};
	};
	// (Up at the rim: the nine to the glass, see below.)
	const shotFar = Math.hypot(win.at.x - rim.x, win.at.y - rim.y);
	const far = shotA !== undefined && shotFar >= JUMPER_FROM;
	const drawOf = (pid: number): number => hash01(pid * 53 + 29, Math.round(R));
	// (Hung on the rim, or through one the director has all the way: his till he
	// is done with it.)
	const hungTill = Math.max(
		R,
		...(tl.tracks.get(win.shooter)?.acts ?? [])
			.filter((a) => (a.rim || a.zKeys) && a.t0 <= R && a.t1 > R)
			.map((a) => a.t1),
	);
	// THE MAN ON THE SHOOTER, on the way he was coming and on past him: see
	// flyBy.ts. (Who: the one on a run out at him already, and the nearest of
	// theirs to where it went up; and the way of each, once he has one.)
	const flyers = (() => {
		let who: number | undefined;
		let least = FLY_BY_FROM;
		const out = new Set<number>();
		for (const [k, pid] of far ? pids.entries() : []) {
			const tr = tl.tracks.get(pid);
			if (tr && tr.team !== win.team) {
				const { p } = startOf(k, tr);
				const d = Math.hypot(p.x - win.at.x, p.y - win.at.y);
				if (d < FLY_BY_FROM && pid === win.out?.pid) {
					out.add(pid);
				}
				if (d < least) {
					least = d;
					who = pid;
				}
			}
		}
		return who === undefined ? out : out.add(who);
	})();
	const flyWays = new Map<number, (t: number) => Pt>();
	// (From when he goes by the shot: so long before it, see GLASS_SOON - not with it
	// in his hands by then, nor in a screen, nor before the floor has him.)
	const goesFrom = (pid: number, k: number): number => {
		const ours = tl.tracks.get(pid)?.team === win.team;
		let steps = flyers.has(pid) ? 0 : GLASS_SOON[ours ? 0 : 1];
		while (steps > 0 && R - steps * STEP - 200 < times[0]!) {
			steps -= 1;
		}
		for (
			let j = frameAt(R - steps * STEP);
			steps > 0 && j < inWin.length;
			j++
		) {
			if (inWin[j]!.b[3] === pid || inWin[j]!.p[k]![4] === "screen") {
				steps = Math.max(
					0,
					Math.min(steps, Math.floor((R - (times[j + 1] ?? R)) / STEP)),
				);
			}
		}
		return R - steps * STEP;
	};
	// (Who has it after the shot, and when: see glassGoes.ts.)
	const hadBy = ((): GlassShot["had"] => {
		const had = tl.ball.find((b) => b.kind === "hold" && b.t0 > (shotA ?? R));
		return had?.kind === "hold"
			? {
					t: had.t0,
					ours: tl.tracks.get(had.pid)?.team === win.team,
					pid: had.pid,
				}
			: undefined;
	})();
	// (All ten at a time before it goes up, and each one's own man as it does.)
	const tens = new Map<number, GlassMan[]>();
	const tenAt = (t: number): GlassMan[] => {
		let ten = tens.get(t);
		if (!ten) {
			ten = [];
			for (const [k, pid] of pids.entries()) {
				const tr = tl.tracks.get(pid);
				if (tr) {
					ten.push({ pid, ours: tr.team === win.team, ...startOf(k, tr, t) });
				}
			}
			tens.set(t, ten);
		}
		return ten;
	};
	const glassPair =
		shotA === undefined ? new Map<number, number>() : glassPairs(tenAt(R));
	// (Where his own man is going: `man`.)
	const glassOf = (
		pid: number,
		k: number,
		tr: Track,
		A2: number,
		man: ((t: number) => Pt) | undefined,
		u?: number,
	): ((t: number) => Pt) => {
		const { p, v } = startOf(k, tr);
		if (flyers.has(pid)) {
			const shooter = tl.tracks.get(win.shooter);
			const flyWay =
				flyWays.get(pid) ??
				flyBy(
					win.at,
					rim,
					win.made,
					R,
					p,
					v,
					afterIt?.at ?? ((t) => (shooter ? runSpotOf(shooter, t) : win.at)),
					drawOf(pid),
					pid === win.out?.pid ? win.out.run : undefined,
				);
			if (flyWay) {
				flyWays.set(pid, flyWay);
				return flyWay;
			}
		}
		const from = goesFrom(pid, k);
		const ten = tenAt(from);
		const his = ten.find((m) => m.pid === glassPair.get(pid));
		return glassGoes(
			{ rim, at: win.at, from, R, A: A2, made: win.made, had: hadBy },
			ten,
			ten.find((m) => m.pid === pid)!,
			tr.team === win.team
				? 0
				: Math.hypot(p.x - win.at.x, p.y - win.at.y) < GLASS_ON
					? 2
					: 1,
			win.shooter,
			his && {
				at: his,
				goes:
					(his.pid === win.shooter ? afterIt?.at : man) ??
					((t) => {
						const s =
							BOARD_COAST * (1 - Math.exp(-(t - from) / 1000 / BOARD_COAST));
						return { x: his.p.x + his.v.x * s, y: his.p.y + his.v.y * s };
					}),
			},
			u ?? drawOf(pid),
			[
				hash01(pid * 59 + 31, Math.round(R)),
				hash01(pid * 67 + 37, Math.round(R)),
				hash01(pid * 71 + 41, Math.round(R)),
			],
			u === undefined ? levels?.(pid, "reb") : undefined,
			legs?.(pid, "loose"),
		);
	};
	// (Theirs, all of them, with the room they give each other - glassRoom.ts -
	// each on his man where `manAt` has him going; whoever gets it, `r`, on the
	// way he gets it by, at `u`.)
	const theirWays = (
		A2: number,
		manAt: (pid: number) => ((t: number) => Pt) | undefined,
		r?: number,
		u?: number,
		toBall?: (way: (t: number) => Pt) => (t: number) => Pt,
	): Map<number, (t: number) => Pt> => {
		const ways = new Map<number, (t: number) => Pt>();
		const men: number[] = [];
		const held: ((t: number) => Pt)[] = [];
		for (const [k, pid] of order) {
			const tr = tl.tracks.get(pid);
			if (!tr || tr.team === win.team) {
				continue;
			}
			const man = manOf(pid);
			const way = glassOf(
				pid,
				k,
				tr,
				A2,
				man === undefined ? undefined : manAt(man),
				pid === r ? u : undefined,
			);
			ways.set(pid, way);
			if (way === flyWays.get(pid)) {
				held.push(way);
			} else if (pid === r) {
				// (Off to it, once he goes.)
				held.push(toBall?.(way) ?? way);
			} else {
				men.push(pid);
			}
		}
		const room = roomOnGlass(
			men.map((pid) => ways.get(pid)!),
			held,
			R,
		);
		for (const [i, pid] of men.entries()) {
			ways.set(pid, room[i]!);
		}
		return ways;
	};
	// (The shooter's men first, so each of theirs has his to go on: his own
	// man, as they were matched as it went up.)
	const order = [...pids.entries()].sort(
		([, a], [, b]) =>
			Number(tl.tracks.get(b)?.team === win.team) -
			Number(tl.tracks.get(a)?.team === win.team),
	);
	const manOf = (pid: number): number | undefined => {
		const m = glassPair.get(pid);
		return m === win.shooter ? undefined : m;
	};
	// THE SHOOTER, down from it and off as NBA ones went (see afterShot.ts):
	// on through the air as he went up, then a way of his own from where he
	// comes down. (A dunk: on through it as he flew in, see onThrough. One that
	// has no jump to it: the director's.)
	const upOf = (tr: Track | undefined) =>
		tr?.acts.find(
			(a) =>
				(a.rim || a.zKeys ? flight !== undefined : a.jump !== undefined) &&
				a.t0 <= R &&
				a.t1 >= R,
		);
	const downOf = (up: Act | undefined) =>
		up === undefined
			? R
			: up.rim
				? Math.max(R, flight!.down)
				: up.jump
					? Math.max(R, up.t0 + up.jump[1] * (up.t1 - up.t0))
					: R;
	// (Off where he is moved aside to, as `startOf` has him.)
	const flies = ((): Flight | undefined => {
		const k = pids.indexOf(win.shooter);
		const tr = tl.tracks.get(win.shooter);
		if (!flight || !tr || k < 0) {
			return undefined;
		}
		const { p } = startOf(k, tr);
		const was = flight.at(R);
		return {
			down: flight.down,
			at: (t) => {
				const q = flight.at(t);
				return { x: p.x + q.x - was.x, y: p.y + q.y - was.y };
			},
		};
	})();
	// (Till so long after he is down - or, a miss of theirs now, till it is had:
	// from then on he gets back with the rest.)
	const afterIt = (():
		| { down: number; at: (t: number) => Pt; till: number }
		| undefined => {
		const k = pids.indexOf(win.shooter);
		const tr = tl.tracks.get(win.shooter);
		const up = upOf(tr);
		const got = shotA === undefined ? undefined : gotBy(tl, R);
		if (!tr || !up || k < 0) {
			return undefined;
		}
		if (shotA === undefined || got === win.shooter) {
			return undefined;
		}
		const down = downOf(up);
		const start = startOf(k, tr);
		const on =
			flies?.at ??
			((t: number): Pt => ({
				x: start.p.x + (start.v.x * (t - R)) / 1000,
				y: start.p.y + (start.v.y * (t - R)) / 1000,
			}));
		// (As fast as he comes down.)
		let { v } = start;
		if (flies) {
			const a = on(down - STEP);
			const b = on(down);
			v = {
				x: ((b.x - a.x) * 1000) / STEP,
				y: ((b.y - a.y) * 1000) / STEP,
			};
		}
		const own =
			got !== undefined && tl.tracks.get(got)?.team === win.team ? 1 : 2;
		const others = order.flatMap(([j, pid]) => {
			const o = pid === win.shooter ? undefined : tl.tracks.get(pid);
			if (!o) {
				return [];
			}
			const q = startOf(j, o);
			return [
				(t: number): Pt => {
					const s = BOARD_COAST * (1 - Math.exp(-(t - R) / 1000 / BOARD_COAST));
					return { x: q.p.x + q.v.x * s, y: q.p.y + q.v.y * s };
				},
			];
		});
		const way = afterShotWay(
			win.made ? 0 : own,
			on(down),
			v,
			rim,
			down,
			drawOf(win.shooter),
			others,
			shotFar < AFTER_SHOT_FROM,
		);
		return {
			down,
			at: (t) => (t <= down ? on(t) : way(t)),
			till: down + (!win.made && own === 2 ? 0 : AFTER_SHOT_TILL),
		};
	})();
	// ON FROM THE SHOT: the ten's ways from as it leaves his hand till `by` has it
	// at `till`, all of them together and as NBA men went, where the learned engine
	// lays them. (Where they are drawn: not eased aside.)
	let onward: { till: number; way: (k: number, t: number) => Pt } | undefined;
	const layOn = (by: number, spot: Pt, t: number, ball = spot): void => {
		const way = onFrom?.({
			pids,
			at: (k, t2) => {
				if (t2 >= A) {
					return floorOf(k, t2);
				}
				const tr = tl.tracks.get(pids[k]!);
				return tr && floorSpotOf(tr, t2);
			},
			by,
			spot: ball,
			t,
			rim: shotA ?? R + BLOCKED_BY,
		});
		if (!way) {
			return;
		}
		// (He has it where he is to: the last foot of it, over all of his way.)
		const k0 = pids.indexOf(by);
		const end = way(k0, t);
		const ex = spot.x - end.x;
		const ey = spot.y - end.y;
		if (Math.hypot(ex, ey) > OFF_BALL + ((t - R) / 1000) * OFF_BALL_S) {
			return;
		}
		onward = {
			till: t,
			way: (k, t2) => {
				const q = way(k, t2);
				if (k !== k0) {
					return q;
				}
				const w = ease(Math.max(0, Math.min(1, (t2 - R) / (t - R))));
				return { x: q.x + ex * w, y: q.y + ey * w };
			},
		};
	};
	// THE BOARD (see board.ts): a miss come down with in the air, played
	// again off the rim from where the floor has all ten - to the man who
	// gets it, from where he is, not from where the director had him.
	let board:
		| {
				r: number;
				pick: BoardPick;
				go: number;
				// (On the glass with the rest till then.)
				glass: boolean;
				top: number;
				// (When he is up for it: as he has it, but for his own,
				// bobbled.)
				by: number;
				// (Down on the floor with it, and theirs then.)
				land: number;
				foes: Pt[];
				goers: BoardGoer[];
		  }
		| undefined;
	apart(() => {
		if (!win.made && !win.lose && shotA !== undefined) {
			const bb = boardBall(tl.ball, win.team, R, win.shooter);
			const kr = bb ? pids.indexOf(bb.r) : -1;
			const trR = bb ? tl.tracks.get(bb.r) : undefined;
			if (bb && kr >= 0 && trR && bb.top - R <= BOARD_MOST) {
				const A0 = shotA;
				const others: BoardMan[] = [];
				const ways = new Map<number, (t: number) => Pt>();
				let theirs: Map<number, (t: number) => Pt> | undefined;
				for (const [k, pid] of order) {
					const tr = tl.tracks.get(pid);
					if (!tr) {
						continue;
					}
					// (The shooter's are all on their ways by the first of theirs.)
					const at =
						pid === win.shooter
							? (afterIt?.at ?? ((t: number) => runSpotOf(tr, t)))
							: tr.team === win.team
								? glassOf(pid, k, tr, A0, undefined)
								: (theirs ??= theirWays(A0, (m) => ways.get(m), bb.r)).get(
										pid,
									)!;
					ways.set(pid, at);
					if (pid !== bb.r) {
						others.push({ pid, team: tr.team, at });
					}
				}
				const { p } = startOf(kr, trR);
				const waysR = () => {
					const man = manOf(bb.r);
					const his = man === undefined ? undefined : ways.get(man);
					return [
						ways.get(bb.r)!,
						...BOARD_DRAWS.map((u) => glassOf(bb.r, kr, trR, A0, his, u)),
					];
				};
				// (Up at the time - at the shot, say: after it once he is down.)
				let go = R + BOARD_READ;
				for (const a of trR.acts) {
					if (a.jump && a.t0 <= R + 100 && a.t1 > R) {
						go = Math.max(go, a.t0 + a.jump[1] * (a.t1 - a.t0));
					}
				}
				const again = backUpOf(tl, trR, bb.top);
				const lost = lostOff(tl, trR, bb.top);
				const pick = pickBoard({
					side: win.team,
					R,
					from: bb.from,
					flight: bb.flight,
					had: bb.had,
					kind: kindOf(bb.play),
					...(finish ? { finish } : {}),
					style: missStyleOf(win.team, bb.from, bb.play),
					line: bb.A + lineOf(bb.play),
					top: bb.top,
					r: bb.r,
					team: trR.team,
					P: p,
					go,
					inches: tl.gaits?.get(bb.r)?.inches,
					jmp: levels?.(bb.r, "jmp"),
					...(bb.r !== win.shooter ? { ways: waysR() } : {}),
					was: runSpotOf(trR, bb.top),
					...(again
						? {
								up: {
									how: again.how,
									at: again.at,
									far:
										backUpFar(again.t, bb.top) -
										(again.how === "tip" ? BACK_UP_STEPS - TIP_STEP : 0),
								},
							}
						: {}),
					...(lost
						? { lost: { at: lost.at, far: backUpFar(lost.t, bb.top) } }
						: {}),
					others,
					shooter: win.shooter,
					seed: hash01(win.shooter * 61 + 17, Math.round(R)),
					...(bb.fought === undefined
						? {}
						: { fought: foughtAs(bb.r, bb.top, bb.fought) }),
				});
				if (pick) {
					boardOnBall(tl, bb, pick, attacks(win.team), -Math.PI * 2 * BACKSPIN);
					shotA = pick.A;
					if (bb.top < cutNext) {
						layOn(bb.r, pick.spot, bb.top);
					}
					if (onward) {
						const { way } = onward;
						for (const o of others) {
							const k = pids.indexOf(o.pid);
							const { at: was } = o;
							o.at = (t) => (t <= bb.top ? way(k, t) : was(t));
						}
					}
					// Up for it as high as it is, from where he is - or, off the
					// floor, a hand down to it on the hop, or his hands up to it.
					const by = pick.upAt ?? bb.top;
					const was =
						again?.act ??
						trR.acts.find(
							(a) => a.anim === "board" && a.t0 < bb.top && a.t1 > bb.top,
						);
					trR.acts = trR.acts.filter(
						(a) =>
							!(
								(a.anim === "board" ||
									a.anim === "rebound" ||
									a.anim === "tipShot" ||
									a.anim === "catch" ||
									a.anim === "catchHigh" ||
									a.anim === "snatch" ||
									a.anim === "pickup") &&
								a.t0 < bb.top + 100 &&
								a.t1 > by - 100
							),
					);
					const how = pick.how ?? (pick.hop ? "snatch" : "board");
					const loose = pick.tips?.at(-1);
					if (how !== "board") {
						trR.acts.push({
							t0: bb.top - (how === "snatch" ? SNATCH_MS[0] : HANDS_MS),
							t1: bb.top + (how === "snatch" ? SNATCH_MS[1] : HANDS_MS),
							anim: how,
							look: { x: pick.C.x, y: pick.C.y },
						});
					} else {
						const own = pick.upAt !== undefined;
						const act: Act = {
							...(was ?? { anim: "board", t0: 0, t1: 0 }),
							look:
								loose && !own ? { x: loose.at.x, y: loose.at.y } : { ...rim },
						};
						if (own) {
							trR.acts.push({
								...act,
								...upTill(
									by,
									pick.peak,
									bb.top,
									pick.again === undefined ? undefined : bb.top - BOARD_UP_MS,
								),
							});
						}
						if (!own || pick.again !== undefined) {
							trR.acts.push({
								...act,
								...upFor(bb.top, pick.again ?? pick.peak),
							});
						}
					}
					trR.acts.sort((a, b) => a.t0 - b.t0);
					// The director's men up with him and reaching for it where it
					// came down for him: theirs no longer (see the rival, below).
					for (const pid of pids) {
						const tr = tl.tracks.get(pid);
						if (!tr || pid === bb.r) {
							continue;
						}
						tr.acts = tr.acts.filter(
							(a) =>
								!(
									(a.anim === "rebound" || a.anim === "reach") &&
									a.t0 > R &&
									a.t0 < bb.top + BOARD_AFTER
								),
						);
					}
					const goers: BoardGoer[] = [];
					const inIt = (pid: number) => goers.some((g) => g.pid === pid);
					// Whose hand is on it first (see fight.ts): up for it as it comes
					// down to him, a fingertip to it at the top.
					for (const tip of pick.tips ?? []) {
						if (tip.pid !== bb.r && !inIt(tip.pid)) {
							goers.push({
								pid: tip.pid,
								to: tip.spot,
								key: tip.t,
								act: tippedBy(tip, rim),
							});
						}
					}
					// The nearest of theirs to where he takes it at it with him - to a
					// stride off it on his side, up with him or a hand at it, not
					// stood watching - and as the first hand gets to it the men
					// right under it up at it too, his and theirs.
					const beside = (spot: Pt, q: Pt, d: number): Pt => {
						const k2 = Math.max(BOARD_BESIDE, d) / (d || 1);
						return {
							x: spot.x + (q.x - spot.x) * k2,
							y: spot.y + (q.y - spot.y) * k2,
						};
					};
					const under = (spot: Pt, t: number, most: number) =>
						others
							.filter((m) => m.pid !== win.shooter && !inIt(m.pid))
							.map((m) => {
								const q = m.at(t);
								return { m, q, d: Math.hypot(q.x - spot.x, q.y - spot.y) };
							})
							.filter((x) => x.d < most)
							.sort((a, b) => a.d - b.d);
					// (Who of them goes up at it is settled once they are all where they
					// end up: see boardJumps.ts. Here they are only in there with him.)
					const first = pick.tips?.[0] ?? { spot: pick.spot, t: bb.top };
					const up = pick.hop && !pick.tips;
					if (!pick.tips || (!pick.upAt && how !== "catchHigh")) {
						const near = under(pick.spot, bb.top, BOARD_RIVAL).find(
							(x) => x.m.team !== trR.team,
						);
						if (near) {
							goers.push({
								pid: near.m.pid,
								to: beside(pick.spot, near.q, near.d),
								key: bb.top,
								act:
									how === "board"
										? undefined
										: {
												t0: bb.top - REACH_LEAD,
												t1: bb.top + REACH_AFTER,
												anim: "reach",
												look: { x: pick.C.x, y: pick.C.y },
											},
							});
						}
					}
					if (!up) {
						for (const x of under(first.spot, first.t, WITH_NEAR).slice(
							0,
							WITH_MOST,
						)) {
							goers.push({
								pid: x.m.pid,
								to: beside(first.spot, x.q, x.d),
								key: first.t,
							});
						}
					}
					// Down on the floor first: every man near it breaks for it at
					// once - in to a stride or two off it - rather than stood
					// watching it bounce (NBA: 0.7 within 15 ft under 2 ft/s while
					// it is loose; ours were 1.1-2.2).
					if (pick.hop) {
						const F = pick.hop.F;
						for (const m of others) {
							if (inIt(m.pid)) {
								continue;
							}
							const q = m.at(pick.hop.land);
							const d = Math.hypot(q.x - F.x, q.y - F.y);
							if (d >= BOARD_LOOSE || d <= BOARD_LOOSE_NEAR) {
								continue;
							}
							const k2 = Math.max(BOARD_LOOSE_NEAR, d * BOARD_LOOSE_IN) / d;
							goers.push({
								pid: m.pid,
								to: { x: F.x + (q.x - F.x) * k2, y: F.y + (q.y - F.y) * k2 },
								from: Math.max(R, pick.hop.land - BOARD_LOOSE_READ),
								key: bb.top,
							});
						}
					}
					board = {
						r: bb.r,
						pick,
						go: Math.min(pick.go, by - LEAVE_LEAST),
						glass: bb.r !== win.shooter,
						top: bb.top,
						by,
						land: pick.hop
							? bb.top
							: bb.top +
								1000 * Math.sqrt((2 * (pick.again ?? pick.peak)) / GRAVITY),
						foes: others
							.filter((m) => m.team !== trR.team)
							.map((m) => m.at(bb.top)),
						goers,
					};
				}
			}
		}
	});
	// (THE BOARD's man off after it by t: not still on the glass.)
	const goneFor = (t: number) => !board?.glass || t > board.go;
	// (How the one who gets it goes to it, from as he goes.)
	const legsTo = ({ pick, by, go: goes }: NonNullable<typeof board>) => {
		const { spot } = pick;
		const hop = !!pick.hop;
		const ball = ballsWay(pick, by);
		// (Off the floor, on the hop: stopped over it. In the air: up for it
		// on the run.)
		const legFrom = (p: Pt, v: Pt, t0: number, go: number) => {
			const run = runTo(
				p,
				v,
				t0,
				hop ? go : Infinity,
				by - BOARD_STRIDE_MS,
				spot,
			);
			if (hop) {
				return run;
			}
			// (On as he was going till he goes.)
			const on = Math.exp(-(go - t0) / 1000 / BOARD_COAST);
			const up = upTo(
				run(go),
				{ x: v.x * on, y: v.y * on },
				go,
				by,
				spot,
				ball,
			);
			return (t: number) => (t <= go ? run(t) : up.at(t));
		};
		// (Off his way there on the glass.)
		const off = (way: (t: number) => Pt) => {
			const P = way(goes);
			const Q = way(goes - 50);
			const V = { x: (P.x - Q.x) / 0.05, y: (P.y - Q.y) / 0.05 };
			return legFrom(P, V, goes, goes);
		};
		return { legFrom, off };
	};
	const glassTill =
		shotA === undefined
			? undefined
			: win.made
				? shotA + GLASS_LAST
				: Math.max(
						shotA + GLASS_LAST,
						Math.min(
							shotA + GLASS_LATEST,
							tl.ball.find((b) => b.kind === "hold" && b.t0 > shotA!)?.t0 ??
								-Infinity,
						),
					);
	const glassed = new Map<number, number>();
	// (Theirs, once the shooter's men are all on their ways: see theirWays.)
	let theirsNow: Map<number, (t: number) => Pt> | undefined;
	const laned: Lane[] = [];
	// (Who of theirs has it over half court, won live, and when the floor plays
	// it from there.)
	const basket =
		after && after.turn.quick === undefined && win.made && shotA !== undefined
			? takenOut(tl, other(win.team), shotA, after.next)
			: undefined;
	const cast = new Map<number, { as: Track; till: number }>();
	if (basket && after!.plays) {
		const had = tl.ball.find(
			(s) => s.kind === "hold" && s.pid === basket.by && s.t0 > shotA!,
		);
		const by = tl.tracks.get(basket.by)!;
		if (had) {
			const at = runSpotOf(by, had.t0);
			const farOf = (k: number, tr: Track): number => {
				const { p, v } = startOf(k, tr);
				const s =
					BOARD_COAST * (1 - Math.exp(-(shotA! - R) / 1000 / BOARD_COAST));
				return Math.hypot(p.x + v.x * s - at.x, p.y + v.y * s - at.y);
			};
			let man: Track | undefined;
			let least = Infinity;
			for (const [k, pid] of pids.entries()) {
				const tr = tl.tracks.get(pid);
				if (
					tr?.team !== by.team ||
					pid === basket.to ||
					pid === overHalf(tl, by.team, basket.caught)
				) {
					continue;
				}
				const d = farOf(k, tr) + (pid === basket.by ? -CAST_NEARER : 0);
				if (d < least) {
					least = d;
					man = tr;
				}
			}
			if (man && man !== by) {
				const till = basket.thrown + CAST_AFTER;
				castOver(tl, by, man, shotA!, till);
				cast.set(man.pid, { as: by, till });
				cast.set(by.pid, { as: man, till });
				basket.by = man.pid;
			}
		}
	}
	// (And when he has it, where: as soon as he gets to it from where the floor
	// has him, wherever it has bounced to by then - see offTheNet.ts.)
	let takes: (Taking & { from: number; at: Pt; out?: Pt }) | undefined;
	apart(() => {
		const way =
			win.made && shotA !== undefined ? netWayOf(tl.ball, shotA) : undefined;
		const s = way && tl.ball[way.hold];
		const k = s?.kind === "hold" ? pids.indexOf(s.pid) : -1;
		const tr = tl.tracks.get(pids[k] ?? -1);
		if (!way || s?.kind !== "hold" || !tr || tr.team === win.team) {
			return;
		}
		const as = cast.get(tr.pid)?.as ?? tr;
		const cut = cutAfter(tl, R);
		const nextAt = () => tl.ball[way.hold + 1]?.t0 ?? Infinity;
		let next = nextAt();
		if (s.t0 >= Math.min(next, cut)) {
			return;
		}
		const { p, v } = startOf(k, tr);
		// (Not while he is still at something: up at the shot, say.)
		const go = Math.max(
			R,
			shotA! - TAKES_FROM,
			...tr.acts
				.filter((a) => a.t0 < shotA! && a.t1 < s.t0 && !(a.flash || a.quiet))
				.map((a) => a.t1),
		);
		let out = next < Infinity ? runSpotOf(as, next) : undefined;
		const on = BOARD_COAST * (1 - Math.exp(-(go - R) / 1000 / BOARD_COAST));
		const off = Math.exp(-(go - R) / 1000 / BOARD_COAST);
		const takesBy = (by: number, to: Pt | undefined) =>
			takesIt(
				way,
				tr.pid,
				s.t0,
				go,
				{ x: p.x + v.x * on, y: p.y + v.y * on },
				{ x: v.x * off, y: v.y * off },
				by,
				to,
			);
		let got = takesBy(Math.min(next, cut), out);
		// (Thrown in before he can be there and out with it: the throw waits for
		// him, not he put where it is.)
		if (!got && out) {
			const had = takesBy(cut, undefined);
			const waits = had
				? throwWaits(tl, way.hold + 1, outBy(had, out) + STEP - next)
				: 0;
			if (waits > 0) {
				next = nextAt();
				out = runSpotOf(as, next);
				got = takesBy(Math.min(next, cut), out);
				const pass = passAt(tl.ball, way.hold + 1);
				if (basket && pass) {
					basket.thrown = pass.t0;
					basket.caught = pass.t1;
				}
				for (const c of cast.values()) {
					c.till += waits;
				}
			}
			// (Waited as long as it can, and still not out there by then: thrown from
			// where he has got to, as soon as he has it.)
			if (!got) {
				const last = Math.min(next, cut);
				const late = takesBy(last + HURRIES, undefined);
				got = late && { ...late, next: last };
			}
		}
		if (got) {
			const from = reachedAt(tr, way, s.t0);
			takes = { ...got, from, at: runSpotOf(as, from), out };
			layTaken(tl, tr, s.t0, got);
			if (basket && got.t < cutNext) {
				layOn(tr.pid, got.spot, got.t, got.way.at(got.t));
			}
		}
	});
	// (Where he goes with it from there, and by when: as the director has him from
	// where he had it.)
	const takesTill = (): number => Math.min(takes!.next, takes!.t + TAKES_ON);
	const takesTo = (as: Track, t: number, to: Pt): void => {
		const { from, at, spot } = takes!;
		const had = takes!.t;
		const till = takesTill();
		const by = Math.max((had + till) / 2, Math.min(till, takes!.next - OUT_BY));
		const u = Math.max(0, Math.min(1, (t - had) / (by - had)));
		runSpotTo(as, t < had ? Math.min(t, from) : from + (till - from) * u, to);
		const w = 1 - ease(u);
		to.x += (spot.x - at.x) * w;
		to.y += (spot.y - at.y) * w;
	};
	// (Going after it at t, `c`, and not to be there when he was to be: it has
	// bounced on, and he goes for it where he can have it from here.)
	let looks = 0;
	const goesOn = (c: Chaser, t: number): void => {
		const was = takes!;
		const left = (was.t - t) / 1000;
		const off =
			left > 0
				? Math.hypot(c.p.x - was.spot.x, c.p.y - was.spot.y)
				: offHands(c.p, c.v, was.way.at(was.t), was.how.reach);
		if (
			looks >= LOOKS_MOST ||
			off <= TAKES_NEAR + Math.max(0, left) * c.body.run * TAKES_FLAT
		) {
			looks = left > 0 ? looks : LOOKS_MOST;
			return;
		}
		const got = takesIt(
			was.way,
			was.pid,
			was.from,
			t,
			c.p,
			c.v,
			was.next,
			was.out,
		);
		if (!got || got.t <= was.t) {
			return;
		}
		looks += 1;
		takes = { ...was, ...got };
		layTaken(tl, c.tr, was.t, got);
		c.glass = Math.max(c.glass, takesTill());
		const k = Math.round((was.t - R) / STEP);
		const k2 = Math.round((got.t - R) / STEP);
		c.meets = c.meets.map((m) => (m === k ? k2 : m)).sort((x, y) => x - y);
		c.carries = c.carries.map(([x, y]) => [x === k ? k2 : x, y]);
		c.cut = undefined;
		// (Thrown in by him as soon as he had it: still from out there.)
		const now = Math.round((t - R) / STEP);
		c.throwsIn = c.throwsIn.map(([from, j]) => [
			k2 < j ? Math.max(from, Math.round((k2 + j) / 2)) : from,
			j,
		]);
		for (let j = now; j < c.path.length; j++) {
			c.path[j] = c.spotAt(R + j * STEP);
		}
		outForThrows(c.path, c.throwsIn, now);
		for (let j = now; j < c.path.length; j++) {
			const q = c.path[j]!;
			const o = c.path[j - 1];
			c.len[j] =
				(c.len[j - 1] ?? 0) + (o ? Math.hypot(q.x - o.x, q.y - o.y) : 0);
		}
	};
	// (Any other ball nobody has - blocked, knocked down, poked away or a pass
	// picked off: on to where the director has him have it who has it next, moved
	// over as he is.)
	apart(() => {
		const s =
			onward || board || win.made || win.cut?.foul
				? undefined
				: tl.ball.find((b) => b.kind === "hold" && b.t0 > R + 1);
		const tr = s?.kind === "hold" ? tl.tracks.get(s.pid) : undefined;
		const k = tr ? pids.indexOf(tr.pid) : -1;
		if (!s || !tr || k < 0 || s.t0 >= cutNext) {
			return;
		}
		const q = runSpotOf(tr, s.t0);
		const o = offOf(tr, s.t0);
		let at = { x: q.x + o.x, y: q.y + o.y };
		if (win.lose) {
			if (tr.pid !== onPid || !onWas) {
				return;
			}
			const f = floorOf(k, R);
			at = { x: at.x + f.x - onWas.x, y: at.y + f.y - onWas.y };
		}
		layOn(tr.pid, at, s.t0);
	});
	const lanes = basket !== undefined || after?.turn.quick !== undefined;
	const plays = lanes && after!.plays;
	const wonAt = basket ? shotA! : (after?.turn.t ?? Infinity);
	const bringer = lanes
		? overHalf(tl, other(win.team), basket?.caught ?? wonAt)
		: undefined;
	// (The passes his is one end of from then on, till the floor plays (`till`):
	// when he throws it or has it, where the other end of it is, and how long it
	// is in the air.)
	const passesOf = (c: Chaser, till: number): LanePass[] => {
		const out: LanePass[] = [];
		for (let i = Math.max(0, lastT0(tl.ball, R)); i < tl.ball.length; i++) {
			if (tl.ball[i]!.t0 > till) {
				break;
			}
			const s = passAt(tl.ball, i);
			if (!s || s.t1 <= c.runs) {
				continue;
			}
			const thrown = s.from === c.tr.pid;
			const o = chasers.get(thrown ? s.to : s.from);
			if ((thrown || s.to === c.tr.pid) && o?.tr.team === c.tr.team) {
				out.push({
					t: thrown ? s.t0 : s.t1,
					other: o.spotAt(thrown ? s.t1 : s.t0),
					ms: s.t1 - s.t0,
					sooner: soonerLet(tl, i),
				});
			}
		}
		return out;
	};
	// (Where the next part takes over from this one, everybody where the play
	// has him - see stepper.ts's Join - if that is still to come.)
	const joinAt = (tl as { joins?: Joins }).joins?.to?.t ?? Infinity;
	const joinOn = joinAt > R ? joinAt : Infinity;
	// (And when the ball he goes up the floor with is not theirs any more:
	// thrown away before it was over half court, nobody is off to a place up
	// there to wait for it.)
	const lostAt = lanes
		? (tl.poss.find(([t, team]) => t > wonAt && team === win.team)?.[0] ??
			Infinity)
		: Infinity;
	const chasers = new Map<number, Chaser>();
	// THE TRIP THE OTHER WAY, if the ball is theirs next, live or off a basket:
	// each of the five who had it back on defense his own way (gettingBack.ts).
	const whereAt = (c: Chaser, k: number): Pt => {
		const i = Math.max(0, Math.round(k));
		const n = i - c.at.length;
		if (n < 0 || !c.done) {
			return c.at[Math.min(i, c.at.length - 1)]!;
		}
		return (c.after[n] ??= c.spotAt(R + i * STEP));
	};
	const onFloor = new Map<number, OnFloor>();
	const theirs: OnFloor[] = [];
	const trip = ((): Trip | undefined => {
		const first = tl.ball.find((b) => b.kind === "hold" && b.t0 >= R - 1);
		if (
			!after ||
			first?.kind !== "hold" ||
			tl.tracks.get(first.pid)?.team === win.team ||
			!(win.made || after.turn.quick !== undefined) ||
			after.turn.t > R + CHASE_MOST
		) {
			return undefined;
		}
		const segAt = (k: number) =>
			tl.ball[Math.max(0, lastT0(tl.ball, R + k * STEP))]!;
		const spotOf = (e: { pid: number } | Pt, k: number): Pt | undefined => {
			if (!("pid" in e)) {
				return e;
			}
			const c = chasers.get(e.pid);
			return c && whereAt(c, k);
		};
		const over = tl.fx.find(
			(f) => f.kind === "whistle" && f.t > Math.max(R, first.t0),
		);
		// (Or their shot up, or the ball his own team's again: the trip is over,
		// and what he does next is what he does about that. Guarding his man on
		// after it was taken back off them, the play and the four with him long
		// gone the other way, he was 43 ft behind it before he let him go.)
		const lost = tl.ball.find(
			(b, i) =>
				b.t0 > first.t0 &&
				(b.kind === "hold"
					? tl.tracks.get(b.pid)?.team === win.team
					: b.kind === "fly" &&
						"pid" in b.from &&
						tl.tracks.get(b.from.pid)?.team !== win.team &&
						!("pid" in b.to) &&
						!bouncedOn(tl.ball, i)),
		);
		return {
			won: (first.t0 - R) / STEP,
			// (Nor on into what the floor plays next: that has him from there.)
			till:
				(Math.min(over?.t ?? Infinity, lost?.t0 ?? Infinity, after.back) - R) /
				STEP,
			quick: after.turn.quick,
			rim: { x: rimX(other(win.team)), y: COURT_H / 2 },
			theirs,
			manAt: (pid) => onFloor.get(pid),
			later: (pid, k, n) => {
				const c = chasers.get(pid);
				if (!c) {
					return undefined;
				}
				const i = Math.min(k + n, Math.floor((cutNext - 1 - R) / STEP));
				if (c.done) {
					return whereAt(c, i);
				}
				const Q = c.path[Math.min(i, c.path.length - 1)]!;
				const P = c.path[Math.min(k, c.path.length - 1)]!;
				return {
					x: Q.x + (c.p.x - P.x) * LATER_OFF,
					y: Q.y + (c.p.y - P.y) * LATER_OFF,
				};
			},
			holder: (k) => {
				const s = segAt(k);
				return s.kind === "hold" ? s.pid : undefined;
			},
			to: (k) => {
				const s = segAt(k);
				return s.kind === "fly" && "pid" in s.to ? s.to.pid : undefined;
			},
			hands: (k) => {
				const t = R + k * STEP;
				const s = segAt(k);
				if (s.kind === "fly") {
					return { held: 0, air: Math.max(0, s.t1 - t) / 1000 };
				}
				let from = t;
				for (let i = lastT0(tl.ball, t); i >= 0; i--) {
					const b = tl.ball[i]!;
					if (b.kind !== "hold" || s.kind !== "hold" || b.pid !== s.pid) {
						break;
					}
					from = b.t0;
				}
				return { held: (t - from) / 1000, air: 0 };
			},
			shot: after.shot && {
				by: after.shot.by,
				k: (after.shot.t - R) / STEP,
				at: after.shot.at,
			},
			ball: (k) => {
				const s = segAt(k);
				if (s.kind === "hold") {
					return spotOf(s, k);
				}
				if (s.kind === "rest") {
					return s.at;
				}
				if (s.kind !== "fly" && s.kind !== "bounce") {
					return undefined;
				}
				const a = spotOf(s.from, k);
				const b = spotOf(s.to, k);
				const u = Math.min(
					1,
					Math.max(0, (R + k * STEP - s.t0) / Math.max(1, s.t1 - s.t0)),
				);
				return a && b
					? { x: a.x + (b.x - a.x) * u, y: a.y + (b.y - a.y) * u }
					: undefined;
			},
		};
	})();
	const backFor = (
		tr: Track,
		from: number,
		spotAt: (t: number) => Pt,
	): Backer | undefined => {
		const man = after?.turn.men.get(tr.pid);
		if (!trip || !after || man === undefined || tr.team !== win.team) {
			return undefined;
		}
		const r = after.ratings(tr.pid);
		const due: { k: number; at: Pt; v?: Pt }[] = [];
		for (const a of tr.acts) {
			if (
				a.t0 > from &&
				a.t0 < Math.min(after.next, cutNext) &&
				a.anim !== "boxOut" &&
				a.anim !== "fight" &&
				!LOOSE.has(a.anim)
			) {
				due.push({ k: Math.round((a.t0 - R) / STEP), at: spotAt(a.t0) });
			}
		}
		for (const s of tl.ball) {
			const t =
				s.kind === "hold" && s.pid === tr.pid
					? s.t0
					: s.kind === "fly" && "pid" in s.to && s.to.pid === tr.pid
						? s.t1
						: undefined;
			if (t !== undefined && t > from && t < Math.min(after.next, cutNext)) {
				due.push({ k: Math.round((t - R) / STEP), at: spotAt(t) });
			}
		}
		// (And where the next part takes over from this one: there then, going as
		// the play has him going - see stepper.ts's Join.)
		const next = (tl as { joins?: Joins }).joins?.to;
		const there = next?.at.get(tr.pid);
		if (next && there && next.t > from && next.t < cutNext) {
			due.push({
				k: Math.round((next.t - R) / STEP),
				at: { x: there.x, y: there.y },
				v: { x: there.vx, y: there.vy },
			});
		}
		return {
			pid: tr.pid,
			me: {
				...defenderOf(tr.pid, r, ownBodyOf(r)),
				back: after.turn.back?.get(tr.pid) ?? backOf(tr.pid),
			},
			man,
			threat: threatOf(after.ratings(man)),
			from: Math.max(0, Math.ceil((from - R) / STEP)),
			due: due.sort((a, b) => a.k - b.k),
			side: ownSide(tr.pid, after.turn.t),
			how: new Map(),
		};
	};
	apart(() => {
		for (const [k, pid] of order) {
			const tr = tl.tracks.get(pid);
			if (!tr) {
				continue;
			}
			// In on a turnover the ball is kept for - the man who loses it, the
			// man in on it (see Result.lose) - he goes through what the director
			// has for him after it (the fall, the ball scooped up) from where the
			// floor has him, not slid back over to where the director had him as
			// he does it: the director's path moved over to him till that is
			// done, then eased back onto it.
			let heldTill: number | undefined;
			if (pid === keepTr?.pid || pid === onPid || pid === toPid) {
				heldTill = R + HELD_LEAST;
				for (const a of tr.acts) {
					if (a.t0 >= R - 400 && a.t0 <= R + 2500) {
						heldTill = Math.max(heldTill, a.t1);
					}
				}
			}
			const { p, v } = startOf(k, tr);
			const f1 = floorOf(k, R - 100);
			const o1 = offOf(tr, R - 100);
			const gR = runSpotOf(tr, R);
			const moved =
				heldTill === undefined ? undefined : { x: p.x - gR.x, y: p.y - gR.y };
			const movedBy = (t: number) =>
				moved === undefined || heldTill === undefined
					? 0
					: t <= heldTill
						? 1
						: 1 - ease(Math.min(1, (t - heldTill) / HELD_EASE));
			const as = cast.get(pid);
			// (Written to dirX, dirY: nothing made - asked a step at a time.)
			let dirX = 0;
			let dirY = 0;
			const dirP: Pt = { x: 0, y: 0 };
			const dirTo = (t: number): void => {
				const by = as && t > R && t <= as.till ? as.as : tr;
				if (takes?.pid === pid && t > R && t < takesTill()) {
					takesTo(by, t, dirP);
				} else {
					runSpotTo(by, t, dirP);
				}
				const k2 = movedBy(t);
				if (moved && k2 > 0) {
					dirX = dirP.x + moved.x * k2;
					dirY = dirP.y + moved.y * k2;
				} else {
					dirX = dirP.x;
					dirY = dirP.y;
				}
			};
			const dirAt = (t: number): Pt => {
				dirTo(t);
				return { x: dirX, y: dirY };
			};
			// (Every time he has the ball from the shot on, to the step.)
			const touches: number[] = [];
			const throws: number[] = [];
			let gets: number | undefined;
			for (const [i, s] of tl.ball.entries()) {
				if (s.t0 > R + CHASE_MOST + CUT_AHEAD + SETTLE_MOST) {
					break;
				}
				const pass = passAt(tl.ball, i);
				if (pass?.from === pid && pass.t0 > R && pass.t0 < cutNext) {
					throws.push(pass.t0);
				}
				if (pass?.to === pid && pass.t1 > R && pass.t1 < cutNext) {
					gets ??= pass.t1;
				}
				const touch =
					s.kind === "hold"
						? s.pid === pid
							? s.t0
							: undefined
						: s.kind === "fly"
							? "pid" in s.to && s.to.pid === pid
								? s.t1
								: "pid" in s.from && s.from.pid === pid
									? s.t0
									: undefined
							: undefined;
				if (touch !== undefined && touch > R && touch < cutNext) {
					touches.push(touch);
				}
			}
			// To the glass: nothing of his own to do till it is had - nothing
			// with the ball, nothing the director has him doing about it but
			// the box-out and fighting it (see below).
			let spotAt = dirAt;
			let manAt: ((t: number) => Pt) | undefined;
			let glassEnd = -Infinity;
			let holdTill = glassTill;
			// (THE BOARD's man on the way that had him going to it.)
			const rebounder = board?.glass ? board.r : undefined;
			const rebDraw =
				board && board.pick.way > 0
					? BOARD_DRAWS[board.pick.way - 1]
					: undefined;
			const glassWayOf =
				pid === win.shooter
					? afterIt?.at
					: glassTill === undefined || shotA === undefined
						? undefined
						: tr.team === win.team
							? glassOf(
									pid,
									k,
									tr,
									shotA,
									undefined,
									pid === rebounder ? rebDraw : undefined,
								)
							: (theirsNow ??= theirWays(
									shotA,
									(m) => chasers.get(m)?.manAt,
									rebounder,
									rebDraw,
									(way) => {
										const leg = legsTo(board!).off(way);
										return (t) => (t < board!.go ? way(t) : leg(t));
									},
								)).get(pid);
			if (
				glassTill !== undefined &&
				shotA !== undefined &&
				glassWayOf &&
				heldTill === undefined
			) {
				// (On as the table has him after it is had too, as he is eased
				// back onto where the director has him: not pulled up to it.)
				const there = glassWayOf;
				// (Off for the other end, on his own run, from as he sets off for
				// it: not kept on the glass till somebody has it, nor eased across
				// after that to where he is to have got to.)
				// (The shooter: his own way for as long as it goes on, see afterIt. So
				// the man who went out at him, till he has turned round.)
				const flying = glassWayOf === flyWays.get(pid);
				const last =
					pid === win.shooter && afterIt
						? Math.max(glassTill, afterIt.till)
						: flying
							? Math.max(glassTill, R + FLY_BY_TILL)
							: glassTill;
				// (On it till it is had: their way has them turn and go when NBA men
				// did, and as fast. Let go of as they did, the ones leaving soonest
				// went on slower than that - the director's way up the floor is for a
				// ball that is theirs already.)
				const off = Math.max(
					last,
					Math.max(R, offForOtherEnd(tr, shotA, rim, dirAt)),
				);
				let till = Math.min(last, off);
				// (The next thing the director has him doing - the ball his, or
				// something about it: on the glass if there is time after it to be
				// there for that, back there no slower than he has to be.)
				let next = Infinity;
				for (const t of touches) {
					next = Math.min(next, t - REACT_SPARE);
				}
				for (const a of tr.acts) {
					if (
						a.t0 > R &&
						a.t0 < cutNext &&
						a.anim !== "boxOut" &&
						a.anim !== "fight" &&
						// (His hand up at this shot goes with the way he is on.)
						!(flying && a.anim.startsWith("contest"))
					) {
						next = Math.min(next, a.t0);
					}
				}
				// (Off it no sooner than he has to be, to be there for that at a run: one
				// a pass was coming to a second after it was had was where the director had
				// him from the shot on. Not THE BOARD's man, his way there is below.)
				const farAt = (t: number, from: Pt): number => {
					dirTo(t);
					return Math.hypot(from.x - dirX, from.y - dirY);
				};
				const goes =
					off <= till + SETTLE_MOST && next >= Math.max(off, till + 1);
				let busy = false;
				if (!goes && next < Infinity) {
					const late = (t: number) =>
						next - t <
						Math.max(SETTLE, farAt(Math.max(next, t), there(t)) * SETTLE_RUN);
					while (till > R && pid !== board?.r && late(till)) {
						till = Math.max(R, till - STEP);
					}
					busy = late(till);
				}
				const G = there(till);
				const ms = Math.max(
					1,
					Math.min(
						SETTLE_MOST,
						(goes ? off : next) - till,
						Math.max(SETTLE, farAt(till, G) * SETTLE_FT),
					),
				);
				// (For the man on him, off to where the director has him no quicker
				// than he runs. spotAt is there as soon as he is let go, 20 ft up
				// the floor, and he after it: his man, sent to a spot beside that,
				// left him under the rim as the ball got to it: near the rim as it did,
				// within 2.5 ft of him 28% of the time, not the 41% NBA men are
				// from where they were.)
				const offFrom = busy ? R : till;
				const offOver = Math.max(1, farAt(till, G)) * SETTLE_RUN;
				manAt = (t: number): Pt => {
					const q = there(t);
					if (t <= offFrom) {
						return q;
					}
					dirTo(t);
					const w = ease(Math.min(1, (t - offFrom) / offOver));
					return { x: q.x + (dirX - q.x) * w, y: q.y + (dirY - q.y) * w };
				};
				if (busy) {
					// (Busy with it: as the director has him.)
				} else {
					const settled = till + ms;
					glassEnd = settled;
					holdTill = till;
					glassed.set(pid, settled);
					noStepsAside(tr, R, settled);
					const leads =
						off <= till + SETTLE_MOST
							? leadsOf(
									till,
									G,
									rim.x > COURT_W / 2 ? -1 : 1,
									Math.min(next, cutNext),
									dirAt,
								)
							: undefined;
					if (leads) {
						glassEnd = Math.max(glassEnd, till + leads.length * STEP);
					}
					spotAt = (t: number): Pt => {
						const q = there(t);
						if (t <= till) {
							return q;
						}
						dirTo(t + (leads?.[Math.floor((t - till) / STEP)] ?? 0));
						const w = ease(Math.min(1, (t - till) / ms));
						return { x: q.x + (dirX - q.x) * w, y: q.y + (dirY - q.y) * w };
					};
					// (The director's box-outs his no longer: his own, where he is -
					// see below.)
					tr.acts = tr.acts.filter(
						(a) =>
							!(
								a.t0 > R &&
								a.t0 <= settled &&
								a.t0 < cutNext &&
								(a.anim === "boxOut" || a.anim === "fight")
							),
					);
				}
			}
			// THE BOARD's man: to the glass as the rest go, on his man, till he
			// has to go for it (see board.ts pickBoard; his own shot, on as he was
			// going), then up for it on the run (see board.ts upTo), held to that
			// exactly (see the chase, below) - and once he is down with it, eased
			// back onto where the director has him.
			apart(() => {
				let leave: Chaser["leave"];
				if (board && pid === board.r) {
					let { go } = board;
					const hop = !!board.pick.hop;
					const { legFrom } = legsTo(board);
					const way = board.glass ? glassWayOf : undefined;
					let leg = way ? legsTo(board).off(way) : legFrom(p, v, R, go);
					// Down with it he goes on as he was going, and a way of his own (see
					// offGlass.ts) - till the director has him off with it, up the floor:
					// onto that way then, from where he has got to and as he is going.
					const { top, land, foes } = board;
					// (Put straight back up, or knocked away off him: back on it at once,
					// and all the way by the time he goes up or it goes.)
					const up = backUpOf(tl, tr, top) ?? lostOff(tl, tr, top);
					let off = up
						? land
						: Math.max(
								offWithIt(tr, land),
								Math.min(inHandsTill(tl.ball, pid, top), land + WITH_LATEST),
							);
					const rid = Math.min(ridOf(tl.ball, pid, top + STEP), cutNext);
					const wayDown = () => {
						const P = leg(top);
						const Q = leg(top - STEP);
						const k = 1000 / STEP;
						const got = offGlass(
							P,
							hop ? NOT_GOING : { x: (P.x - Q.x) * k, y: (P.y - Q.y) * k },
							top,
							land,
							foes,
							rim,
							[1, 2, 3, 4].map((n) =>
								hash01(pid * 53 + n * 7, Math.round(top)),
							) as [number, number, number, number],
						);
						const G = got.at(off);
						const G0 = got.at(off - STEP);
						dirTo(off);
						const D = { x: dirX, y: dirY };
						dirTo(off + STEP);
						const ms = up
							? Math.max(BACK_UP_LEAST, up.t - off)
							: Math.min(
									ONTO_MOST,
									Math.max(ONTO, Math.hypot(G.x - D.x, G.y - D.y) * ONTO_FT),
								);
						const onto = ontoWay(
							{ x: G.x - D.x, y: G.y - D.y },
							{
								x: (G.x - G0.x - (dirX - D.x)) * k,
								y: (G.y - G0.y - (dirY - D.y)) * k,
							},
							off,
							ms,
						);
						// (How far on in the director's run he is, a step at a time.)
						const ons: number[] = [0];
						let was = G;
						for (
							let t = off + STEP;
							rid > off && t < off + ON_RUN_IN + ON_RUN_BACK;
							t += STEP
						) {
							const q = onto(t);
							const on = ons.at(-1)!;
							const most = onItBy(t, off, rid);
							let to = Math.min(on, most);
							for (const u of most > on ? [1, 0.6, 0.3, 0] : [0]) {
								to = Math.min(most, on + (most - on) * u);
								dirTo(t + to);
								if (
									Math.hypot(dirX + q.x - was.x, dirY + q.y - was.y) * k <=
									ON_RUN_FAST
								) {
									break;
								}
							}
							was = { x: dirX + q.x, y: dirY + q.y };
							ons.push(to);
						}
						const on = (t: number): number => {
							const j = Math.max(0, (t - off) / STEP);
							const a = ons[Math.floor(j)] ?? 0;
							return a + ((ons[Math.floor(j) + 1] ?? 0) - a) * (j % 1);
						};
						return { at: got.at, ms, onto, on };
					};
					let after = wayDown();
					const withIt = (t: number): Pt => {
						if (t <= off) {
							return after.at(t);
						}
						dirTo(t + after.on(t));
						const q = after.onto(t);
						return { x: dirX + q.x, y: dirY + q.y };
					};
					// (Under his own basket with it he has three seconds (rules.ts): off
					// with it by when that way has him out of there in time.)
					const base = rim.x > COURT_W / 2 ? COURT_W : 0;
					const offInTime = () => {
						while (!up && rimX(tr.team) === rim.x && off > land) {
							let t = top;
							while (t <= top + COUNT * 100) {
								const q = withIt(t);
								if (toLeaveLane(Math.abs(q.x - base), q.y) === 0) {
									return;
								}
								t += STEP;
							}
							off = Math.max(land, off - OFF_SOONER);
							after = wayDown();
						}
					};
					offInTime();
					spotAt = (t: number): Pt => {
						// (The moment he goes, on his leg already: it starts where he has
						// got to, which his way before it may be well off.)
						if (way && t < go) {
							return way(t);
						}
						if (t <= top) {
							return leg(t);
						}
						return withIt(t);
					};
					if (way) {
						leave = (p2, v2, t) => {
							go = Math.min(go, t);
							leg = legFrom(p2, v2, t, t);
							after = wayDown();
							offInTime();
						};
					}
					// (Longer than that if he is farther off it than reckoned as he goes.)
					glassEnd =
						off +
						Math.max(
							Math.min(ONTO_MOST, after.ms + ONTO / 2),
							rid > off ? ON_RUN_IN + ON_RUN_BACK : 0,
						);
				}
				// (And the nearest of theirs at it with him, see above: back on his
				// way once it is had.)
				const goer = board?.goers.find((g) => g.pid === pid);
				if (board && goer && !onward) {
					const was = spotAt;
					const { to, key } = goer;
					// (Through it going as he goes on the glass, not as the director has
					// him: off up the floor by then, his way there jumps to where that
					// is - and as far off it as that the other way, he was sent 13 ft
					// out past the stand.)
					const own = glassed.has(pid) && glassWayOf ? glassWayOf : was;
					const at0 = own(key);
					const t0 = goer.from ?? Math.max(R, key - BOARD_RIVAL_MS);
					const t1 = Math.max(t0 + 100, key - BOARD_UP_MS);
					const t2 = key + BOARD_AFTER;
					const t3 = t2 + BOARD_RIVAL_MS;
					spotAt = (t: number): Pt => {
						const q = was(t);
						const w =
							t <= t0 || t >= t3
								? 0
								: t < t1
									? ease((t - t0) / Math.max(1, t1 - t0))
									: t <= t2
										? 1
										: 1 - ease((t - t2) / (t3 - t2));
						if (w === 0) {
							return q;
						}
						const o = own === was ? q : own(t);
						return {
							x: q.x + (o.x - at0.x + to.x - q.x) * w,
							y: q.y + (o.y - at0.y + to.y - q.y) * w,
						};
					};
					glassEnd = Math.max(glassEnd, t3);
				}
				// (Off for the other end from wherever he was, no glass to go to: on
				// from where he is in that run too, see leadsOf.)
				let offGoing = Infinity;
				let leadTill = glassEnd;
				if (glassEnd === -Infinity && heldTill === undefined) {
					offGoing = Math.max(R, offForOtherEnd(tr, shotA ?? R, rim, dirAt));
					const leads =
						offGoing < R + LEAD_FROM
							? leadsOf(
									offGoing,
									p,
									rim.x > COURT_W / 2 ? -1 : 1,
									Math.min(touches[0] ?? Infinity, cutNext),
									dirAt,
								)
							: undefined;
					if (leads) {
						const from = offGoing;
						leadTill = from + leads.length * STEP;
						spotAt = (t: number): Pt => {
							const i = Math.max(0, (t - from) / STEP);
							const a = leads[Math.floor(i)] ?? 0;
							const b = leads[Math.floor(i) + 1] ?? 0;
							dirTo(t < from ? t : t + a + (b - a) * (i % 1));
							return { x: dirX, y: dirY };
						};
					}
				}
				// (Theirs now, won live: up his own side of it from then, as soon as
				// he is off the glass or down with it, and has the pass off that way,
				// or has thrown it: that he comes to, where the director times it for
				// - see laneOn.)
				const mine = pid === gotBy(tl, R) || heldTill !== undefined;
				// (With it himself he has his pivot foot to stay on till he puts it on
				// the floor or passes it.)
				const has =
					pid === board?.r
						? board.top
						: mine
							? tl.ball.find(
									(s) => s.kind === "hold" && s.pid === pid && s.t0 >= R,
								)?.t0
							: undefined;
				let runs = basket
					? tr.team === win.team
						? Infinity
						: pid === basket.by
							? basket.thrown - MADE_THREW
							: pid === basket.to
								? basket.caught - MADE_HAS
								: Math.max(
										shotA!,
										glassEnd > -Infinity ? (holdTill ?? R) : R,
										downOf(pid === win.shooter ? upOf(tr) : undefined),
									)
					: after?.turn.quick !== undefined &&
						  tr.team !== win.team &&
						  offForOtherEnd(tr, shotA ?? R, rim, dirAt) < Infinity
						? Math.max(
								R,
								after.turn.t,
								heldTill === undefined ? R : heldTill + HELD_EASE,
								pid === board?.r
									? board.land
									: mine
										? glassEnd
										: glassEnd > -Infinity
											? (holdTill ?? R)
											: R,
								has === undefined
									? R
									: Math.min(inHandsTill(tl.ball, pid, has), has + WITH_LATEST),
							)
						: Infinity;
				for (const t of basket ? [] : throws) {
					if (t > runs && t <= runs + OUTLET_MS) {
						runs = t;
					}
				}
				// (Off back down the floor: from as he is, off the glass if he went to
				// it - and no later than he has seen the ball is theirs.)
				const back = backFor(
					tr,
					Math.max(
						glassEnd > -Infinity
							? Math.max(R, holdTill ?? glassEnd)
							: -Infinity,
						Math.min(
							glassEnd > -Infinity
								? -Infinity
								: Math.max(R, offForOtherEnd(tr, shotA ?? R, rim, dirAt)),
							after ? after.turn.t + BACK_READ : Infinity,
						),
						downOf(pid === win.shooter ? upOf(tr) : undefined),
					),
					spotAt,
				);
				// (None on past the picture's next cut, nor looking ahead past it.)
				const longest = Math.max(
					heldTill === undefined
						? R + CHASE_MOST
						: Math.max(R + CHASE_MOST, heldTill + HELD_EASE + 500),
					leadTill + 500,
					// (Getting back, till the floor next plays: let go before it, all
					// five were off after where the director has them at one moment.)
					back && after && after.back < Infinity ? after.back : -Infinity,
					// (And going up it off a basket, the same: a second and more longer
					// than off a board.)
					basket && plays && tr.team !== win.team
						? Math.min(after!.next + MADE_ON, wonAt + MADE_LATEST)
						: -Infinity,
				);
				// (And where the next part takes over, there by then: see
				// stepper.ts's Join.)
				const over = joinOn;
				const end = Math.min(
					cutNext - 1,
					over < longest + SETTLE_MOST ? over : longest,
				);
				// (Too far off it still by then to be eased onto it at any pace a man
				// goes: after it till he isn't - see CHASE_LATEST.)
				const latest = Math.max(
					end,
					Math.min(
						cutNext - 1,
						over < end + CHASE_LATEST + SETTLE_MOST ? over : end + CHASE_LATEST,
					),
				);
				const path: Pt[] = [];
				const len: number[] = [];
				const pathEnd = Math.min(latest + CUT_AHEAD + STEP, cutNext - 1);
				for (let t = R; t <= pathEnd; t += STEP) {
					const q = spotAt(t);
					const b = path.at(-1);
					len.push(
						(len.at(-1) ?? 0) + (b ? Math.hypot(q.x - b.x, q.y - b.y) : 0),
					);
					path.push(q);
				}
				const meets: number[] = [];
				const throwsIn: [number, number][] = [];
				// (And while he has it - one hold of it however many ways he dribbles
				// it: his own way with it, from the first step to the last. Not to take
				// it out: that he runs with, straight to where he throws it in from,
				// out there and turned round by when he does - OUT_BEFORE, steps.)
				const carries: [number, number][] = [];
				let had = false;
				for (const [i, s] of tl.ball.entries()) {
					if (s.t0 > latest + CUT_AHEAD) {
						break;
					}
					const last = carries.at(-1);
					if (last && had) {
						last[1] = Math.round((s.t0 - R) / STEP);
					}
					const on = had;
					had = s.kind === "hold" && s.pid === pid;
					if (had && on) {
						continue;
					}
					if (had && !live.deadAt(s.t0)) {
						carries.push([Math.round((s.t0 - R) / STEP), Infinity]);
					}
					const touch =
						s.kind === "hold"
							? s.pid === pid
								? s.t0
								: undefined
							: s.kind === "fly"
								? "pid" in s.to && s.to.pid === pid
									? s.t1
									: "pid" in s.from && s.from.pid === pid
										? s.t0
										: undefined
								: undefined;
					if (touch !== undefined && touch > R && touch < cutNext) {
						const k = Math.round((touch - R) / STEP);
						if (
							s.kind === "fly" &&
							touch === s.t0 &&
							isPassed(tl.ball, i) &&
							live.deadAt(touch - 1)
						) {
							// (Or half of the time he has it, if that is less.)
							let had = i;
							while (tl.ball[had - 1]?.kind === "hold") {
								had--;
							}
							const has = (tl.ball[had]!.t0 - R) / STEP;
							const out = Math.max(
								1,
								k - OUT_BEFORE,
								Math.round((has + k) / 2),
							);
							meets.push(out);
							throwsIn.push([out, k]);
						}
						meets.push(k);
					}
				}
				// (Behind on his own legs, the director's way for him may turn back in
				// before it was over the line at all: out there by the throw all the
				// same.)
				outForThrows(path, throwsIn);
				if (over === latest) {
					meets.push(Math.round((over - R) / STEP));
				}
				// (And at a trip to the line, in his spot by when they all are to
				// be, and there till he is let go: never on past it to what he does
				// after the shot - in off the lane to slap the shooter five before
				// it was up.)
				for (const s of laneSets) {
					if (s.men.includes(pid)) {
						for (const t of [s.by, s.until]) {
							if (t > R && t < cutNext) {
								meets.push(Math.round((t - R) / STEP));
							}
						}
					}
				}
				// (And what he does with another man - see EMBRACES: there for it as
				// it starts, as he is for a pass.)
				const embraces = tr.acts.filter(
					(a) =>
						EMBRACES.has(a.anim) &&
						a.t0 > R &&
						a.t0 < Math.min(cutNext, latest + CUT_AHEAD),
				);
				for (const a of embraces) {
					meets.push(Math.round((a.t0 - R) / STEP));
				}
				meets.sort((a, b) => a - b);
				const f2 = floorOf(k, R - 200);
				const o2 = offOf(tr, R - 200);
				const a0 = {
					x: (v.x - (f1.x - o1.x - (f2.x - o2.x)) / 0.1) / 0.1,
					y: (v.y - (f1.y - o1.y - (f2.y - o2.y)) / 0.1) / 0.1,
				};
				// (Each his own beat: not a man in on a turnover - see heldTill -
				// and none so late he is not there for his next part in it. The
				// shooter too, from when he is down: up in his jumper, layup or hook
				// he goes on through the air as he went up - nobody stops in mid-air
				// - and down, on as he landed, not pulled up dead where the director
				// has him come down and stood there till his next run. NBA, half-court
				// shots, the tenths after the release: of the shooters inside 8 ft
				// 5-15% stood, 8 to 20 ft 3-8%, threes 46% falling to 18% by 0.7 s;
				// ours 21-53%, 44-61% and 51-57% till 0.6 s.)
				let react = R;
				const up = pid === win.shooter ? upOf(tr) : undefined;
				const air = downOf(up);
				if ((pid !== win.shooter || up) && heldTill === undefined) {
					const lateBy = (t: number, q: Pt) =>
						t -
						(Math.hypot(q.x - p.x, q.y - p.y) / CUT_EASE) * 1000 -
						REACT_SPARE;
					let by = R + reactAfter(pid, R);
					const m0 = meets[0];
					if (m0 !== undefined) {
						by = Math.min(by, lateBy(R + m0 * STEP, path[m0] ?? gR));
					}
					for (const a of tr.acts) {
						if (a.t0 > R && a.t0 < by + 6000 && a.t0 < cutNext) {
							by = Math.min(by, lateBy(a.t0, spotAt(a.t0)));
						}
					}
					// (Nor any later than he is off for the other end.)
					react = Math.max(air, Math.min(by, offGoing, runs));
				}
				// (To the glass: off as NBA men went, from the shot - the table has
				// how they went on as they were in it, see glassDraws.)
				if (glassEnd > -Infinity) {
					react = R;
				}
				chasers.set(pid, {
					tr,
					p,
					inFor: 0,
					body: bodyAt(levels?.(pid, "spd"), levels?.(pid, "hgt")),
					push: { ...a0 },
					// (Nor in one the floor has him out of before he is off up it.)
					runs: plays && runs >= after!.next ? Infinity : runs,
					...(after && !basket && runs < after.turn.t
						? { sooner: { at: spotAt } }
						: {}),
					lane: false,
					// (Over half court with it: short of it he has it wherever he is.)
					ball: Math.min(
						end,
						...touches.filter(
							(t) =>
								t > runs &&
								Math.abs(spotAt(t).x - rim.x) > Math.abs(COURT_W / 2 - rim.x),
						),
					),
					brings: pid === bringer,
					gets,
					hold:
						glassEnd > -Infinity && holdTill !== undefined
							? Math.round(
									((board?.glass && pid === board.r
										? board.go
										: pid === (takes?.pid ?? basket?.by)
											? Math.min(holdTill, shotA! - TAKES_FROM)
											: holdTill) -
										R) /
										STEP,
								)
							: -1,
					// (Nor where the director has him go with it, not him, till he does:
					// taking it out in another man's place, or from farther on.)
					glass: Math.max(
						leadTill,
						as?.till ?? -Infinity,
						takes?.pid === pid ? takesTill() : -Infinity,
					),
					behind: false,
					leave,
					left: false,
					v,
					spotAt,
					manAt: manAt ?? spotAt,
					along:
						glassWayOf && glassed.has(pid) && holdTill !== undefined
							? Array.from(
									{
										length:
											Math.ceil((holdTill - R) / STEP) + FOLLOW_AHEAD.length,
									},
									(_, i) => glassWayOf(R + i * STEP),
								)
							: undefined,
					goes: glassWayOf,
					movedBy,
					end,
					latest,
					done: false,
					on: false,
					at: [p],
					after: [],
					path,
					len,
					meets,
					embraces,
					throwsIn,
					late: 0,
					carries,
					react,
					a0,
					air,
					...(back &&
					!board?.goers.some(
						(g) =>
							g.pid === pid && back.from < (g.key + BOARD_AFTER - R) / STEP,
					)
						? { back }
						: {}),
				});
			});
		}
	});
	apart(() => {
		{
			const all = [...chasers.entries()];
			// (Where each is drawn, a step: written over the next.)
			const drawn = all.map(([pid, c]) => ({
				pid,
				c,
				x: 0,
				y: 0,
				dx: 0,
				dy: 0,
				w: 0,
				held: false,
			}));
			// (Where each of the five is to be as the one of them who brings it
			// comes to 38 ft from the rim with it, by where they all are and how
			// they are going as it is won: see ../runFives.ts. Asked before it is,
			// by one off already, as they look to be by then; again once it is.)
			let places: { t: number; at: Map<Chaser, Pt> } | undefined;
			let asked: "before" | "won" | undefined;
			// (No farther behind than he can still make up by when the play next
			// has something for him: an NBA five has a man still back under the
			// other rim then one time in thirty - never the one the ball is on its
			// way to in the corner three seconds later. Once the floor plays, that
			// is only the shot it plays up to: the rest of what the director had
			// for him it does its own way, from wherever he is. Held to that too,
			// the man bringing it up came in to the middle to be near a pass of his
			// that was never thrown, one trip in four.)
			const nextOf = (
				c: Chaser,
				t: number,
			): (Pt & { t: number }) | undefined => {
				const m = c.meets.find((q) => R + q * STEP > t);
				const due = m === undefined ? Infinity : R + m * STEP;
				if (plays && due >= after!.next) {
					const { shot } = after!;
					return shot?.by === c.tr.pid ? { ...shot.at, t: shot.t } : undefined;
				}
				return m === undefined ? undefined : { ...c.spotAt(due), t: due };
			};
			const inTimeFrom = (c: Chaser, t: number, P: Pt): Pt => {
				const S = nextOf(c, t);
				if (!S) {
					return P;
				}
				const d = Math.hypot(P.x - S.x, P.y - S.y);
				const may =
					((plays || basket ? PLACE_MAKES_UP : PLACE_BACK) * (S.t - t)) / 1000;
				return d <= may
					? P
					: {
							x: S.x + ((P.x - S.x) * may) / d,
							y: S.y + ((P.y - S.y) * may) / d,
						};
			};
			const placesAt = (k: number): typeof places => {
				const men = all.map(([, o]) => o);
				const b = men.find((o) => o.brings);
				const ours = men.filter((o) => o.tr.team === other(win.team));
				if (!b || ours.length !== 5) {
					return;
				}
				const base = rim.x < COURT_W / 2 ? COURT_W : 0;
				const away = base > 0 ? 1 : -1;
				const to = { x: COURT_W - rim.x, y: rim.y };
				const won = Math.max(R, wonAt);
				const now = R + k * STEP;
				const from = Math.max(now, won);
				let t = from;
				// (Never past the latest: the floor may play nothing more, and the ball
				// not get there at all.)
				const till = Math.min(
					lostAt,
					after!.next + COMES_PAST,
					won + (basket ? MADE_LATEST : COMES_LATEST),
				);
				const far = (q: Pt) => Math.hypot(q.x - to.x, q.y - to.y);
				while (t < till && far(b.spotAt(t)) > COMES_AT) {
					t += STEP;
				}
				// (Never there - fouled on the way, or it is lost: they set off for
				// it all the same.)
				if (!basket && t >= till) {
					t = Math.min(till - STEP, Math.max(from, won) + COMES_MOSTLY);
				}
				// (No sooner than he can have it there, from when he is off with
				// it: the others were past their places as it came.)
				if (b.runs < Infinity) {
					const go = Math.max(from, b.runs);
					const feet = far(whereAt(b, k - 1)) - COMES_AT;
					// (Off for it before it comes to him, he is there that much
					// sooner than off from where the director has him get it, at
					// the pace he has him bring it at.)
					if (b.gets !== undefined && b.gets > go && b.gets < t) {
						const had = far(b.spotAt(b.gets)) - COMES_AT;
						t = Math.min(
							t,
							Math.max(
								b.gets + COMES_LEAST,
								go + (feet / Math.max(1, had)) * (t - b.gets),
							),
						);
					}
					t = Math.max(t, go + (feet / COMES_RUN) * 1000);
				}
				if (t >= till || t <= from + COMES_LEAST) {
					return;
				}
				const inb = basket && men.find((o) => o.tr.pid === basket.by);
				if (basket && (!inb || inb === b)) {
					return;
				}
				const five = [
					b,
					...(inb ? [inb] : []),
					...ours.filter((o) => o !== b && o !== inb),
				];
				// (How fast he comes with it, from where he has it.)
				const had = b.gets !== undefined && b.gets > from ? b.gets : from;
				const pace =
					(far(had > from ? b.spotAt(had) : whereAt(b, k - 1)) - COMES_AT) /
					Math.max(0.5, (t - had) / 1000);
				const run = pickRun(
					basket ? "made" : "live",
					five.map((o) => {
						const q = whereAt(o, k - 1);
						const was = whereAt(o, Math.max(0, k - 1 - GOING_OVER));
						const over = (Math.min(k - 1, GOING_OVER) * STEP) / 1000 || 1;
						const v = { x: (q.x - was.x) / over, y: (q.y - was.y) / over };
						// (On that way till it is won.)
						const on = (from - now) / 1000;
						return {
							depth: Math.abs(base - q.x) - v.x * away * on,
							across: q.y + v.y * on,
							up: v.x * away,
							over: v.y,
						};
					}),
					(i) => hash01(i * 67 + b.tr.pid, Math.round(R)),
					(t + (basket ? 0 : LANE_BEHIND) - won) / 1000,
					pace,
				);
				return {
					t,
					at: new Map(
						five.map((o, i) => [
							o,
							inTimeFrom(o, t, {
								x: Math.abs(base - run[i]!.depth),
								y: run[i]!.across,
							}),
						]),
					),
				};
			};
			const ballOf = (c: Chaser) => (c.ball < c.end ? c.ball : joinOn);
			const placeOf = (c: Chaser, k: number) => {
				// (Thrown ahead to him: where he catches it, then, whoever plays it
				// from there.)
				const { ahead } = after?.turn ?? {};
				if (ahead?.pid === c.tr.pid && ahead.t > R + k * STEP + COMES_LEAST) {
					return { P: c.spotAt(ahead.t), t: ahead.t };
				}
				const when = basket || R + k * STEP > wonAt ? "won" : "before";
				if (asked !== when) {
					asked = when;
					places = placesAt(k);
				}
				const P = places?.at.get(c);
				// (The floor never plays it, and the ball is his too soon after to
				// be back where the director has him for it: not him.)
				return P && (plays || ballOf(c) > places!.t + (basket ? COMES_BACK : 0))
					? { P, t: places!.t }
					: undefined;
			};
			// (On from the shot, no farther than the floor has them from: see
			// withFloor's `back`.)
			const last = onward
				? onward.till + ONWARD_PAST
				: Math.max(...all.map(([, c]) => c.latest));
			const dt = STEP / 1000;
			// (On the way the floor has for him after the shot, from as it goes up -
			// or, hung on the rim with it, from when he lets go: what he is off it
			// by then, and how he is going, worn off as he goes.)
			const onFromOf = (c: Chaser): number =>
				c.tr.pid === win.shooter ? hungTill : R;
			const offIt = new Map<Chaser, { t: number; e: Pt; v: Pt }>();
			const onWard = (pid: number, c: Chaser, t: number): void => {
				const k = pids.indexOf(pid);
				const spot = (s: number): Pt => {
					const q = onward!.way(k, s);
					offTo(c.tr, s);
					return { x: q.x - offX, y: q.y - offY };
				};
				let o = offIt.get(c);
				if (!o) {
					const a = spot(t - STEP);
					const b = spot(t);
					const e = { x: c.p.x - a.x, y: c.p.y - a.y };
					o = {
						t: t - STEP,
						e,
						v: {
							x: c.v.x - (b.x - a.x) / dt + e.x * WORN_OFF,
							y: c.v.y - (b.y - a.y) / dt + e.y * WORN_OFF,
						},
					};
					offIt.set(c, o);
				}
				const s = (t - o.t) / 1000;
				const w = Math.exp(-s * WORN_OFF);
				const q = spot(t);
				q.x += (o.e.x + o.v.x * s) * w;
				q.y += (o.e.y + o.v.y * s) * w;
				const v = { x: (q.x - c.p.x) / dt, y: (q.y - c.p.y) / dt };
				c.push = { x: (v.x - c.v.x) / dt, y: (v.y - c.v.y) / dt };
				c.v = v;
				c.p = q;
			};
			const kp = CHASE_W * CHASE_W;
			const kd = 2 * CHASE_W;
			// (Where a man pulling up is, as pushOf reads him: written afresh
			// each time, never kept.)
			const pushing: Mover = { x: 0, y: 0, vx: 0, vy: 0, ax: 0, ay: 0, yaw: 0 };
			// (Off to the glass before it leaves the hand, see GLASS_SOON: on his way
			// over the last of the floor's frames already.)
			for (const [pid, c] of onward ? [] : all) {
				const k = pids.indexOf(pid);
				const from =
					!c.along || pid === win.shooter || flyWays.has(pid)
						? R
						: goesFrom(pid, k);
				if (!c.along || from >= R) {
					continue;
				}
				const steps = Math.round((R - from) / STEP);
				const was = Array.from(
					{ length: steps + 1 },
					(_, i) => startOf(k, c.tr, from + i * STEP).p,
				);
				const before = startOf(k, c.tr, from - 100).v;
				const { p, v } = startOf(k, c.tr, from);
				const { at, ...by } = leadIn(c.goes!, from, steps, p, v, {
					x: (v.x - before.x) / 0.1,
					y: (v.y - before.y) / 0.1,
				});
				const off = at.map((q, i) => ({
					x: q.x - was[i]!.x,
					y: q.y - was[i]!.y,
				}));
				for (let j = frameAt(from); j < inWin.length; j++) {
					const u = Math.max(0, Math.min(steps, (times[j]! - from) / STEP));
					const i = Math.min(steps - 1, Math.floor(u));
					const row = inWin[j]!.p[k]!;
					row[1] += off[i]!.x + (off[i + 1]!.x - off[i]!.x) * (u - i);
					row[2] += off[i]!.y + (off[i + 1]!.y - off[i]!.y) * (u - i);
				}
				c.p = at.at(-1)!;
				c.v = by.v;
				c.push = by.push;
				c.at[0] = c.p;
			}
			for (const [pid, c] of trip ? all : []) {
				const o: OnFloor = { at: (k) => whereAt(c, k) };
				onFloor.set(pid, o);
				if (c.tr.team !== win.team) {
					theirs.push(o);
				}
			}
			const five = all.flatMap(([, c]) =>
				c.back ? [{ b: c.back, o: c }] : [],
			);
			const backs = five.map(({ b }) => b);
			// (Where everybody is as one of the five decides, written over each
			// time; and, for each of the five, which of them are his teammates and
			// which anybody else at all.)
			const seen = all.map((): Seen => ({ x: 0, y: 0, vx: 0, vy: 0 }));
			const others = new Map(
				five.map(({ o }) => [
					o,
					{
						mates: seen.filter(
							(_, i) => all[i]![1] !== o && all[i]![1].tr.team === o.tr.team,
						),
						all: seen.filter((_, i) => all[i]![1] !== o),
					},
				]),
			);
			let help: ReturnType<typeof helpBack> = {};
			let trade: Trade | undefined;
			let ballAt = Math.max(0, lastT0(tl.ball, R));
			let theirsFrom: Side | undefined;
			// EACH STEP OF IT, a piece at a time (see apart.ts): all in the one
			// loop, the script engine took the whole of it up again and again, each
			// builder, thirty thousand instructions at a go (2027-01-01).
			//
			// (Where the basket of theirs with the ball is, and the ball's own piece
			// then.)
			let laneX = 0;
			let s = tl.ball[ballAt]!;
			// (On his own run across to it, see HIS OWN RUN: this fast.)
			let across: number | undefined;
			// (As hard as he pushes, at the most.)
			let most = CHASE_ACC;
			// (On the director's way already: off it again from here.)
			const offAgain = (c: Chaser, k: number): void => {
				for (let i = c.at.length; i < k; i++) {
					c.at.push(whereAt(c, i));
				}
				const n = c.at.length;
				const a = c.at[n - 1]!;
				const b = c.at[Math.max(0, n - 2)]!;
				c.p = a;
				c.v = { x: (a.x - b.x) / dt, y: (a.y - b.y) / dt };
				c.push = { x: 0, y: 0 };
				c.done = false;
				c.on = false;
			};
			// (Off up the floor, his lane from there: see laneOn.)
			const offUp = (c: Chaser, t: number, k: number): void => {
				if (c.done && t <= c.end) {
					offAgain(c, k);
				}
				const away = rim.x < COURT_W / 2 ? 1 : -1;
				// (Off already as it is won: his lane from there afresh.)
				if (c.sooner?.lane) {
					laned.splice(laned.indexOf(c.sooner.lane), 1);
				}
				const place = placeOf(c, k);
				const next = plays ? after!.next : place ? place.t : Infinity;
				const passes = next < Infinity ? passesOf(c, next) : [];
				const on = laneOn(
					c.sooner?.at ?? c.spotAt,
					c.runs,
					c.done ? c.spotAt(c.runs) : c.p,
					c.v,
					rim.x,
					{
						ahead: c.brings
							? "ball"
							: all.filter(
									([, o]) =>
										o !== c &&
										o.tr.team === c.tr.team &&
										!o.brings &&
										(whereAt(o, k - 1).x - c.p.x) * away > 0,
								).length,
						u: hash01(c.tr.pid * 67 + 13, Math.round(R)),
						...(c.brings
							? {
									brings: {
										way: hash01(c.tr.pid * 71 + 17, Math.round(R)),
										pace: hash01(c.tr.pid * 37 + 19, Math.round(R)),
									},
								}
							: {}),
						ball: plays ? joinOn : place ? ballOf(c) : c.ball,
						next,
						passes,
						place,
						...(basket ? { early: MADE_EARLY } : {}),
						...(basket
							? c.tr.pid === basket.by
								? { push: MADE_PUSH }
								: {}
							: { push: pushFrom(c.v.x * away) }),
					},
					laned,
				);
				// (The first pass to him is still to come, and he would be too far
				// off by then for it to get to him at any pace a man throws it: on
				// as he was for now, and off as soon as he won't be.)
				const first = basket
					? undefined
					: passes.find((q) => q.t === c.gets && q.t > t + PASS_AGAIN);
				const got = first && on.at(first.t);
				if (
					got &&
					Math.hypot(got.x - first.other.x, got.y - first.other.y) >
						(PASS_HARD * (first.ms + first.sooner)) / 1000
				) {
					laned.pop();
					c.runs = t + PASS_AGAIN;
					if (c.sooner) {
						c.sooner = { at: c.sooner.at };
					}
				} else {
					c.spotAt = on.at;
					c.glass = Math.max(c.glass, on.till);
					const soon = c.sooner && !c.sooner.lane;
					c.runs = soon ? after!.turn.t : Infinity;
					c.sooner = soon
						? { at: c.sooner!.at, lane: laned.at(-1) }
						: undefined;
					c.lane = true;
					c.cut = undefined;
					// (Off the glass, if he is on it yet: one off before the board
					// was had was kept on his way there till it was, then began.)
					c.hold = Math.min(c.hold, k - 1);
					for (let j = k - 1; j < c.path.length; j++) {
						const q = on.at(R + j * STEP);
						const b = c.path[j - 1];
						c.path[j] = q;
						c.len[j] =
							(c.len[j - 1] ?? 0) + (b ? Math.hypot(q.x - b.x, q.y - b.y) : 0);
					}
				}
			};
			const inArms = (c: Chaser, t: number): boolean =>
				c.embraces.some((a) => a.t0 <= t && a.t1 > t);
			// (Which of the spots on ahead he goes across to.)
			const acrossTo = (
				c: Chaser,
				j: number,
				meet: number | undefined,
				easy: number,
			): number => {
				let u = -1;
				if (c.cut !== undefined && c.cut > j) {
					u = c.cut;
				} else {
					c.cut = undefined;
					// (Not on past the glass, to the glass.)
					const most = Math.min(
						c.path.length - 1,
						j + CUT_AHEAD / STEP,
						meet ?? Infinity,
						j < c.hold ? c.hold : Infinity,
					);
					let least = Infinity;
					// (The ball his: back onto the way he takes it - see
					// CARRY_ON.)
					const his = c.carries.some(([a, b]) => j >= a && j < b);
					for (let w = j + 1; w <= most; w++) {
						const q = c.path[w]!;
						const d = Math.hypot(q.x - c.p.x, q.y - c.p.y);
						if (his) {
							const b = c.path[w - 1]!;
							const pace = Math.hypot(q.x - b.x, q.y - b.y) / dt;
							if (d <= Math.min(easy, pace + CARRY_ON) * (w - j) * dt) {
								u = w;
								break;
							}
							continue;
						}
						if (d > (easy * (w - j) * STEP) / 1000) {
							continue;
						}
						const run = d + c.len[most]! - c.len[w]!;
						if (run < least - CUT_TIE) {
							least = run;
							u = w;
						}
						// (Off up the floor in his lane: into it as soon as he
						// can be. It bows out to the side: the least running is
						// always straight up the inside of it.)
						if (c.lane) {
							break;
						}
					}
					if (u < 0) {
						u = most;
					} else {
						// (Still there a while: no quicker than CUT_EASE.)
						const q = c.path[u]!;
						const d = Math.hypot(q.x - c.p.x, q.y - c.p.y);
						while (
							u < most &&
							d / ((u - j) * dt) > CUT_EASE &&
							Math.hypot(c.path[u + 1]!.x - q.x, c.path[u + 1]!.y - q.y) <
								CUT_TIE
						) {
							u += 1;
						}
					}
				}
				// (Nor stood there before it is: a spot he gets to going
				// slower than CUT_ON, the play still going through it faster
				// than that, he would be at and waiting on - he goes on
				// along it to where he is onto it at that pace at least.)
				const upTo = Math.min(
					c.path.length - 2,
					j + CUT_AHEAD / STEP,
					meet ?? Infinity,
					j < c.hold ? c.hold : Infinity,
				);
				const was = u;
				while (
					u < upTo &&
					Math.hypot(
						c.path[u + 1]!.x - c.path[u]!.x,
						c.path[u + 1]!.y - c.path[u]!.y,
					) /
						dt >
						CUT_ON &&
					Math.hypot(c.path[u]!.x - c.p.x, c.path[u]!.y - c.p.y) /
						((u - j) * dt) <
						CUT_ON
				) {
					u += 1;
				}
				if (u !== was && c.cut !== undefined) {
					c.cut = u;
				}
				return u;
			};
			// (A long way off it: across to where he meets it, see CUT_ACROSS.)
			const cutsAcross = (
				c: Chaser,
				t: number,
				j: number,
				first: number,
				as: Pt,
			): Pt => {
				let a = as;
				const g = c.path[j]!;
				const gf = c.path[j + 1]!;
				const easy = CUT_ACROSS * c.body.run;
				const meet = first < Infinity ? first : undefined;
				const u = acrossTo(c, j, meet, easy);
				const q = c.path[u]!;
				const T = (u - j) * dt;
				// (Where he has his part to do next, and stands till then: the spot of
				// it, not one on the way.)
				const his = meet !== undefined && c.len[meet]! - c.len[u]! < CUT_TIE;
				if (
					u === c.cut ||
					T * 1000 >= CUT_FROM ||
					(meet !== undefined && u === meet && u - j >= 2)
				) {
					// (Set off for it, once he is off after it at all: there
					// by the time it is - not looking as far on again each
					// step, so always as long off it, and trailing it at a
					// jog, a man running back down the floor six or eight
					// feet behind where his own head has him.)
					c.cut = t > c.react && t > c.air ? u : undefined;
					const D = Math.hypot(q.x - c.p.x, q.y - c.p.y);
					// (Onto it going as it goes there: no quicker than he can
					// pull up from, most of as hard as he can, to the pace the
					// director has him going where he gets onto it - not run
					// on past it, the ball his there, and back.)
					const q1 = c.path[Math.min(u + 1, c.path.length - 1)]!;
					const pace = Math.hypot(q1.x - q.x, q1.y - q.y) / dt;
					// (And no later onto it than where the director has him
					// gets there: going at it as fast as that is, and any
					// way he is further off it than that made up over a
					// second (KEEP_UP) - not an even jog there just as he
					// looks his furthest on, behind his spot all the way
					// to it.)
					const nowOff = Math.hypot(q.x - g.x, q.y - g.y);
					const closing = (nowOff - Math.hypot(q.x - gf.x, q.y - gf.y)) / dt;
					// (For his part in it there: on time, what getting up to it
					// and pulling up at the end of it take made up between.)
					let there = D / T;
					for (let n = 0; his && D > ON_IT[0] && n < 3; n++) {
						const up = Math.hypot(c.v.x, c.v.y);
						const lost =
							Math.max(0, (there - up) / (CUT_KV * there)) +
							Math.max(0, there - pace) ** 2 /
								(2 * CHASE_ACC * ONTO_BRAKE * there);
						there = D / Math.max(T / 2, T - lost);
					}
					const fast = Math.max(
						there,
						closing + Math.min(HURRY, (D - nowOff) / KEEP_UP),
					);
					const k =
						fast > 1e-9
							? Math.min(
									1,
									(his ? c.body.run : easy) / fast,
									Math.sqrt(pace * pace + 2 * CHASE_ACC * ONTO_BRAKE * D) /
										fast,
								)
							: 1;
					const vdx = ((q.x - c.p.x) / Math.max(1e-9, D)) * fast * k;
					const vdy = ((q.y - c.p.y) / Math.max(1e-9, D)) * fast * k;
					a = { x: CUT_KV * (vdx - c.v.x), y: CUT_KV * (vdy - c.v.y) };
					if (!his) {
						across = Math.hypot(vdx, vdy);
						// (Nothing of his to do there: eased in to it.)
						const wx = (q.x - c.p.x) / Math.max(1e-9, D);
						const wy = (q.y - c.p.y) / Math.max(1e-9, D);
						const at = c.v.x * wx + c.v.y * wy;
						const slow = easesIn(at, D, T);
						// (Going towards it, that is: knocked back off it, he would
						// have gone on away from it, all the way to half court.)
						if (
							c.cut !== undefined &&
							at > 0 &&
							(c.eases === u || slow > EASE_FROM)
						) {
							c.eases = u;
							a = {
								x: CUT_KV * (at * wx - c.v.x) - slow * wx,
								y: CUT_KV * (at * wy - c.v.y) - slow * wy,
							};
							across = Math.max(across, at);
						}
					}
				}
				return a;
			};
			const reacts = (c: Chaser, t: number, as: Pt): Pt => {
				let a = as;
				// (Not off after it yet: going on as he was, easing over to it
				// no harder than REACT_PUSH, his pace changed by no more than
				// REACT_SLOW / REACT_GAIN. Up in his shot, just as he left the
				// floor.)
				most = CHASE_ACC;
				if (t <= c.air) {
					a = { x: 0, y: 0 };
				} else if (t <= c.react) {
					const k = Math.max(0, 1 - (t - R) / REACT_EASE);
					most = Math.min(
						CHASE_ACC,
						Math.max(REACT_PUSH, Math.hypot(c.a0.x, c.a0.y) * k),
					);
					const vl = Math.hypot(c.v.x, c.v.y);
					if (vl > 1e-6) {
						const ux = c.v.x / vl;
						const uy = c.v.y / vl;
						const along = a.x * ux + a.y * uy;
						const kept = Math.max(-REACT_SLOW, Math.min(REACT_GAIN, along));
						a = {
							x: a.x + (kept - along) * ux,
							y: a.y + (kept - along) * uy,
						};
					} else {
						const al = Math.hypot(a.x, a.y);
						if (al > REACT_GAIN) {
							a = { x: (a.x * REACT_GAIN) / al, y: (a.y * REACT_GAIN) / al };
						}
					}
					a = {
						x: c.a0.x * k + a.x * (1 - k),
						y: c.a0.y * k + a.y * (1 - k),
					};
				}
				return a;
			};
			const pullsUp = (c: Chaser, t: number, as: Pt): Pt => {
				let a = as;
				if (across !== undefined && t > c.air && t > c.react) {
					// (Pulled up - for a spot on ahead, see THE BRAKES, or onto
					// the spot he is going across to: as hard as that takes. Not
					// eased down at no effort at all, coasting on past it and
					// back.)
					const vl = Math.hypot(c.v.x, c.v.y);
					const slowing =
						vl < 1e-9 ? 0 : -Math.min(0, (a.x * c.v.x + a.y * c.v.y) / vl);
					pushing.x = c.p.x;
					pushing.y = c.p.y;
					pushing.vx = c.v.x;
					pushing.vy = c.v.y;
					pushing.ax = c.push.x;
					pushing.ay = c.push.y;
					a = pushOf(
						pushing,
						a,
						c.body,
						Math.max(effortFor(across, c.body), effortToBrake(slowing, c.body)),
						dt,
					);
				} else {
					const al = Math.hypot(a.x, a.y);
					if (al > most) {
						a = { x: (a.x * most) / al, y: (a.y * most) / al };
					}
				}
				return a;
			};
			const onHisOwn = (
				c: Chaser,
				t: number,
				j: number,
				first: number,
				as: Pt,
			): Pt => {
				let a = as;
				const gf = c.path[j + 1]!;
				// (The shooter on the way he goes from where he came down, as he
				// was going then: along with it, not after it - and moved off it
				// by somebody, back to it over a few steps. And the man who went
				// out at him, on the way he was coming - harder, as a man
				// pulling up out of a run does. And everybody on the glass, along
				// with his way to it: cutting across after a spot that keeps
				// moving, a man of theirs trailed his by 2 to 3 ft, and the one
				// he was boxing out was gone.)
				const flying =
					c.tr.pid === win.shooter && flies && t <= flies.down
						? flies.at
						: undefined;
				const own =
					flying ??
					(j >= c.hold
						? undefined
						: c.tr.pid === win.shooter && t > c.air
							? afterIt?.at
							: ((c.tr.pid !== board?.r && t <= R + FLY_BY_TILL
									? flyWays.get(c.tr.pid)
									: undefined) ??
								(glassed.has(c.tr.pid) ? c.spotAt : undefined)));
				const glassy =
					own !== undefined && own === c.spotAt && glassed.has(c.tr.pid);
				const eased =
					t > c.air &&
					(glassy ||
						(!own &&
							t > c.react &&
							across === undefined &&
							first - j > FOLLOW_MEET));
				if (eased) {
					const way = glassy ? c.along! : c.path;
					// (As hard as the pace asks that has him where it goes a second
					// on, the way a body goes about it.)
					const q = way[Math.min(way.length - 1, j + FOLLOW_ASKS)]!;
					const asks =
						Math.hypot(q.x - c.p.x, q.y - c.p.y) / (FOLLOW_ASKS * dt);
					const n = Math.min(way.length - 1, j + FOLLOW_TURNS);
					const h = way[n]!;
					const h0 = way[Math.max(0, n - 1)]!;
					const turns =
						Math.hypot((h.x - h0.x) / dt - c.v.x, (h.y - h0.y) / dt - c.v.y) /
						(FOLLOW_TURNS * dt);
					pushing.x = c.p.x;
					pushing.y = c.p.y;
					pushing.vx = c.v.x;
					pushing.vy = c.v.y;
					pushing.ax = c.push.x;
					pushing.ay = c.push.y;
					a = pushOf(
						pushing,
						follow(way, j, c.p, c.v, c.push, dt),
						c.body,
						Math.max(effortFor(asks, c.body), effortToBrake(turns, c.body)),
						dt,
					);
					if (glassy) {
						a = shortOfLine(c.path, j, c.p, c.v, a);
					}
				} else if (own) {
					const q = own(t - STEP);
					const q1 = own(t);
					a = {
						x: ((q1.x - q.x) / dt + (q.x - c.p.x) * OWN_BACK - c.v.x) / dt,
						y: ((q1.y - q.y) / dt + (q.y - c.p.y) * OWN_BACK - c.v.y) / dt,
					};
					const al = Math.hypot(a.x, a.y);
					const top = flying
						? Infinity
						: own === flyWays.get(c.tr.pid)
							? FLY_ACC
							: CHASE_ACC;
					if (al > top) {
						a = { x: (a.x * top) / al, y: (a.y * top) / al };
					}
					if (
						!flying &&
						glassed.has(c.tr.pid) &&
						own !== flyWays.get(c.tr.pid)
					) {
						a = shortOfLine(c.path, j, c.p, c.v, a);
					}
				}
				if (t > c.air && !own) {
					// (Not with it himself: that is the play's.)
					if (c.inFor > 0 && !(s.kind === "hold" && s.pid === c.tr.pid)) {
						a = outInTime(laneX, c.inFor, c.p, c.v, gf, a);
					}
					a = shortOfLine(c.path, j, c.p, c.v, a);
				}
				return a;
			};
			const forTheBoard = (c: Chaser, t: number): void => {
				// (Farther from it than he was to be by now: off for it sooner.)
				if (board && c.tr.pid === board.r && !goneFor(t)) {
					const { v1 } = upTo(c.p, c.v, t, board.by, board.pick.spot);
					if (Math.hypot(v1.x, v1.y) > BOARD_NEEDS * c.body.run) {
						board.go = t - STEP;
					}
				}
				// (THE BOARD's man on his way exactly, not chasing it, once he
				// goes for it: off the glass, from where he is then.)
				if (
					board &&
					c.tr.pid === board.r &&
					goneFor(t) &&
					t <= c.glass &&
					!c.behind
				) {
					if (!c.left) {
						c.left = true;
						c.leave?.(c.p, c.v, t);
					}
					const q = c.spotAt(t);
					const v = {
						x: (q.x - c.p.x + c.v.x * dt) / dt,
						y: (q.y - c.p.y + c.v.y * dt) / dt,
					};
					// (Down with it, and off up the floor quicker than he goes flat
					// out: after it as the rest are, from here on. A slow man, his
					// run up it as quick as he is, was eased onto it from 11 ft
					// behind at 27 ft/s.)
					if (t > board.land && Math.hypot(v.x, v.y) > c.body.run) {
						c.behind = true;
					} else {
						c.v = v;
						c.p = q;
					}
				}
			};
			const stepOn = (c: Chaser, t: number, k: number): void => {
				if (c.done) {
					return;
				}
				if (takes?.pid === c.tr.pid && t > shotA!) {
					goesOn(c, t - STEP);
				}
				if (t > c.end) {
					const D = runSpotOf(c.tr, t - STEP);
					const left = { x: c.p.x - D.x, y: c.p.y - D.y };
					if (
						t > c.latest ||
						(!tooQuickOn(c.tr, t - STEP, left, SETTLE_MOST, c.body.run) &&
							!overLineOn(c.tr, t - STEP, left, SETTLE_MOST))
					) {
						c.done = true;
						return;
					}
					c.end = Math.min(c.latest, c.end + CHASE_ON);
				}
				if (trip && c.back && k > c.back.from && k <= trip.till) {
					for (let i = 0; i < all.length; i++) {
						const o = all[i]![1];
						const S = seen[i]!;
						// (Done with this already, and where the director has him.)
						const p = o.done ? whereAt(o, k) : o.p;
						const q = o.done ? whereAt(o, k - 1) : undefined;
						S.x = p.x;
						S.y = p.y;
						S.vx = q ? (p.x - q.x) / dt : o.v.x;
						S.vy = q ? (p.y - q.y) / dt : o.v.y;
					}
					const near = others.get(c)!;
					const n = backStep(
						c.back,
						trip,
						k,
						c.p,
						c.v,
						near.mates,
						near.all,
						help,
						backs,
					);
					if (n) {
						c.push = { x: n.ax, y: n.ay };
						c.v = { x: n.vx, y: n.vy };
						c.p = { x: n.x, y: n.y };
						return;
					}
				}
				// (Where he is is a step back from t: matched against where the
				// director has him then, going on as the director has him going
				// from there - not against the spot a step on, which kept him a
				// step ahead of it all the way and set him back a step, stood,
				// as he was handed back to it.)
				let j = Math.round((t - R) / STEP) - 1 - c.late;
				if (c.throwsIn.some(([, k]) => k === j + 1) && c.late < OUT_LATE) {
					if (!isOut(c.p)) {
						c.late += 1;
						j -= 1;
					}
				} else if (
					c.late > 0 &&
					Math.round(t / STEP) % OUT_MADE_UP === 0 &&
					!c.throwsIn.some(([, k]) => k > j)
				) {
					c.late -= 1;
					j += 1;
				}
				let first = Infinity;
				for (const m of c.meets) {
					if (m > j && m < first) {
						first = m;
					}
				}
				const g = c.path[j]!;
				const gf = c.path[j + 1]!;
				const gvx = (gf.x - g.x) / dt;
				const gvy = (gf.y - g.y) / dt;
				const ex = g.x - c.p.x;
				const ey = g.y - c.p.y;
				const evx = gvx - c.v.x;
				const evy = gvy - c.v.y;
				if (
					t > c.react &&
					t > c.glass &&
					c.late === 0 &&
					c.movedBy(t) === 0 &&
					Math.hypot(ex, ey) < ON_IT[0] &&
					Math.hypot(evx, evy) < ON_IT[1]
				) {
					c.done = true;
					c.on = true;
					return;
				}
				let a = { x: kp * ex + kd * evx, y: kp * ey + kd * evy };
				across = undefined;
				if (inArms(c, t)) {
					// (Where the two of them stand, till they are done: not off to
					// what he does after it.)
					c.cut = undefined;
				} else if (c.movedBy(t) === 0) {
					a = cutsAcross(c, t, j, first, a);
				}
				a = reacts(c, t, a);
				if (t > c.air) {
					a = braked(c.path, j, c.p, c.v, a, dt, first);
				}
				a = pullsUp(c, t, a);
				a = onHisOwn(c, t, j, first, a);
				c.push = a;
				c.v = { x: c.v.x + a.x * dt, y: c.v.y + a.y * dt };
				const vl = Math.hypot(c.v.x, c.v.y);
				const top = c.body.run;
				if (vl > top) {
					c.v = { x: (c.v.x * top) / vl, y: (c.v.y * top) / vl };
				}
				c.p = { x: c.p.x + c.v.x * dt, y: c.p.y + c.v.y * dt };
				forTheBoard(c, t);
			};
			// (Kept off each other: where they are drawn - eased aside and all
			// - a man still going after his spot moved off one in his way; two
			// both going after theirs, half each. One on his already, or the
			// shooter still up, holds his ground.)
			const offEachOther = (t: number): void => {
				const dead = live.deadAt(t);
				for (const P of drawn) {
					const { pid, c } = P;
					const r = c.done ? c.spotAt(t) : c.p;
					offTo(c.tr, t);
					const d = c.spotAt(t);
					P.x = r.x + offX;
					P.y = r.y + offY;
					P.dx = d.x + offX;
					P.dy = d.y + offY;
					P.w =
						c.done ||
						(onward && t <= onward.till && t > onFromOf(c)) ||
						(pid === win.shooter && t < R + CHASE_UP) ||
						(pid === board?.r && goneFor(t) && t <= c.glass && !c.behind)
							? 0
							: 1;
					P.held = inArms(c, t);
				}
				for (let i = 0; i < drawn.length; i++) {
					for (let j = i + 1; j < drawn.length; j++) {
						const P = drawn[i]!;
						const Q = drawn[j]!;
						// (In another man's arms: the rest make way for the two of them.)
						const pw = P.held && !Q.held ? 0 : P.w;
						const qw = Q.held && !P.held ? 0 : Q.w;
						if (pw + qw === 0) {
							continue;
						}
						// (Two of theirs, by when it has left the hand: as far off
						// each other as NBA men - their ways to the glass are that
						// already - and over there in their own time, see THEIRS_OVER.)
						const wanted = Math.hypot(P.dx - Q.dx, P.dy - Q.dy);
						// (As long as there is anything to guard: the play dead, they
						// may stand as near each other as they like.)
						const theirs =
							!dead && P.c.tr.team !== win.team && Q.c.tr.team !== win.team;
						const onWays =
							theirs &&
							t <= (glassTill ?? -Infinity) &&
							glassed.has(P.pid) &&
							glassed.has(Q.pid);
						const room = theirs
							? Math.min(THEIRS_APART, onWays ? wanted : glassRoomFor(wanted))
							: 0;
						const most = Math.min(CHASE_APART, wanted);
						let ux = P.x - Q.x;
						let uy = P.y - Q.y;
						let d = Math.hypot(ux, uy);
						if (d >= Math.max(most, room)) {
							continue;
						}
						if (d < 1e-6) {
							ux = P.dx - Q.dx;
							uy = P.dy - Q.dy;
							d = Math.hypot(ux, uy);
							if (d < 1e-6) {
								ux = 1;
								uy = 0;
								d = 1;
							}
							d = 0;
						}
						const n = Math.hypot(ux, uy);
						const push = Math.min(
							CHASE_ASIDE * dt,
							Math.max(most - d, (room - d) * Math.min(1, dt / THEIRS_OVER)) /
								(pw + qw),
						);
						for (const [M, sg, w] of [
							[P, 1, pw],
							[Q, -1, qw],
						] as const) {
							if (!w) {
								continue;
							}
							const mx = (sg * push * ux) / n;
							const my = (sg * push * uy) / n;
							M.x += mx;
							M.y += my;
							M.c.p = { x: M.c.p.x + mx, y: M.c.p.y + my };
							// (Going off him no faster than that, however many steps of it
							// it takes: each step's on top of the last had a man bumped
							// off at 16 ft/s, a good way across the floor.)
							const out = push / dt;
							const nx = (sg * ux) / n;
							const ny = (sg * uy) / n;
							const more = Math.min(
								out,
								Math.max(0, out - (M.c.v.x * nx + M.c.v.y * ny)),
							);
							M.c.v = { x: M.c.v.x + more * nx, y: M.c.v.y + more * ny };
						}
					}
				}
			};
			for (
				let t = R + STEP;
				t <= last && all.some(([, c]) => !c.done);
				t += STEP
			) {
				const k = Math.round((t - R) / STEP);
				if (trip && k > trip.won) {
					const had = five.map(({ b }) => b.man);
					trade = tradeMen(five, trip, k, trade);
					// (And the man he has now is his in what the floor plays next.)
					if (five.some(({ b }, i) => b.man !== had[i])) {
						after!.turn.men = new Map([
							...after!.turn.men,
							...five.map(({ b }): [number, number] => [b.pid, b.man]),
						]);
					}
					help = helpBack(five, trip, k, help.helper);
				}
				// (Who has been in the lane, and for how long: see outInTime.)
				while (ballAt + 1 < tl.ball.length && tl.ball[ballAt + 1]!.t0 <= t) {
					ballAt += 1;
				}
				const with_ = live.deadAt(t) ? undefined : sideWith(tl, ballAt);
				s = tl.ball[ballAt]!;
				if (with_ !== undefined && with_ !== theirsFrom) {
					theirsFrom = with_;
					for (const [, c] of all) {
						c.inFor = 0;
					}
				}
				laneX = with_ === undefined ? 0 : rimX(with_);
				const base = laneX > COURT_W / 2 ? COURT_W : 0;
				for (const P of drawn) {
					const { c } = P;
					const guards = () =>
						c.tr.team !== with_ &&
						drawn.some(
							(Q) =>
								Q.c.tr.team === with_ &&
								Math.hypot(Q.x - P.x, Q.y - P.y) < ARMS_LENGTH,
						);
					c.inFor =
						with_ === undefined ||
						toLeaveLane(Math.abs(P.x - base), P.y) === 0 ||
						guards()
							? 0
							: c.inFor + STEP;
				}
				for (const [pid, c] of all) {
					if (onward && t <= onward.till && t > onFromOf(c)) {
						if (c.done) {
							offAgain(c, k);
						}
						onWard(pid, c, t);
						continue;
					}
					// (Not before he is out there to throw it in, if he still has
					// to: then the throw waits for him, and so does his run.)
					if (
						t > c.runs &&
						(isOut(c.p) ||
							c.late >= OUT_LATE ||
							!c.throwsIn.some(([, n]) => n > k - 1 - c.late))
					) {
						offUp(c, t, k);
						c.late = 0;
					}
					stepOn(c, t, k);
				}
				offEachOther(t);
				for (const [, c] of all) {
					if (!c.done) {
						c.at.push(c.p);
					}
				}
			}
		}
	});
	// INTO EACH OTHER'S ARMS once the two of them are there, not where the
	// director had them there by: the one there first waits for the other, and
	// what is left of it is theirs.
	apart(() => {
		const men = [...chasers.values()];
		for (const [i, c] of men.entries()) {
			for (const a of c.embraces) {
				const o = men
					.slice(i + 1)
					.find((m) =>
						m.embraces.some((b) => b.t0 === a.t0 && b.anim === a.anim),
					);
				if (!o) {
					continue;
				}
				// (As they are to stand to each other, wherever that is.)
				const near = (t: number): boolean => {
					const k = (t - R) / STEP;
					const d = c.spotAt(t);
					const e = o.spotAt(t);
					// (Eased back onto the director's way by then: there.)
					const p = k < c.at.length ? whereAt(c, k) : d;
					const q = k < o.at.length ? whereAt(o, k) : e;
					return (
						Math.hypot(p.x - q.x - d.x + e.x, p.y - q.y - d.y + e.y) <=
						EMBRACE_NEAR
					);
				};
				const last = a.t0 + (a.t1 - a.t0) * EMBRACE_LATE;
				let t = a.t0;
				while (t < last && !near(t)) {
					t += STEP;
				}
				if (t > a.t0) {
					for (const { tr } of [c, o]) {
						tr.acts = tr.acts.map((b) =>
							b.t0 === a.t0 && b.anim === a.anim ? { ...b, t0: t } : b,
						);
					}
				}
			}
		}
	});
	// THE BALL OUT OF THE NET, his where he really gets to it.
	apart(() => {
		const c = takes && chasers.get(takes.pid);
		if (takes && c) {
			const got = takenAt(takes, (t) => {
				const q = whereAt(c, (t - R) / STEP);
				offTo(c.tr, t);
				return { x: q.x + offX, y: q.y + offY };
			});
			if (got.t !== takes.t) {
				layTaken(tl, c.tr, takes.t, got);
			}
		}
	});
	// THE PASSES ON THE WAY UP, to where the men are, not where the director had
	// them: a man farther off by then is thrown it that much sooner, to be there
	// when he is, as hard as it would have been - not in the same time, at him
	// half as hard again.
	apart(() => {
		for (let i = Math.max(0, lastT0(tl.ball, R)); i < tl.ball.length; i++) {
			const pass = passAt(tl.ball, i);
			if (pass && pass.t1 >= cutNext) {
				break;
			}
			const P = pass && pass.t0 > R ? chasers.get(pass.from) : undefined;
			const Q = pass && chasers.get(pass.to);
			if (!pass || !P || !Q || P.tr.team !== Q.tr.team) {
				continue;
			}
			const apartAt = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
			const at = (c: Chaser, t: number) => whereAt(c, (t - R) / STEP);
			const caught = at(Q, pass.t1);
			const air = (feet: number) => passAirMs("straight", feet, 0.5);
			const more =
				(pass.t1 - pass.t0) *
				(air(apartAt(at(P, pass.t0), caught)) /
					air(apartAt(runSpotOf(P.tr, pass.t0), runSpotOf(Q.tr, pass.t1))) -
					1);
			// (One the next part throws is not thrown before it takes over: he has
			// it in his hands as it does, see the director's joinAfter.)
			const by = Math.min(
				more,
				soonerLet(tl, i),
				pass.t0 > joinAt ? pass.t0 - joinAt - JOIN_HAS : Infinity,
			);
			if (by < SOONER_LEAST) {
				continue;
			}
			const let0 = pass.t0 - by;
			const thrown = P.tr.acts.findLast(
				(a) => a.t0 < pass.t0 && a.anim.startsWith("pass"),
			)!;
			const from = thrown.t0 - by;
			P.tr.acts = P.tr.acts
				.filter((a) => a === thrown || a.t0 < from || a.t0 > thrown.t0)
				.map((a) =>
					a === thrown
						? {
								...a,
								t0: from,
								t1: a.t1 - by,
								...(a.look && a.anim !== "passNoLook" && a.anim !== "passBehind"
									? { look: { x: caught.x, y: caught.y } }
									: {}),
							}
						: a.t0 < from && a.t1 > from && a.t0 < thrown.t0
							? { ...a, t1: from }
							: a,
				);
			const s = tl.ball[i]!;
			const n = tl.ball[i + 1];
			if (s.kind !== "fly") {
				continue;
			}
			const ball = tl.ball.slice();
			if (n?.kind === "fly" && !("pid" in s.to)) {
				// (Off the floor: BOUNCE_AT of the way there.)
				const p = at(P, let0);
				const hit = {
					...s.to,
					x: p.x + (caught.x - p.x) * BOUNCE_AT,
					y: p.y + (caught.y - p.y) * BOUNCE_AT,
				};
				const tHit = let0 + (pass.t1 - let0) * BOUNCE_TIME;
				ball[i] = { ...s, t0: let0, t1: tHit, to: hit };
				ball[i + 1] = { ...n, t0: tHit, from: hit };
			} else {
				ball[i] = { ...s, t0: let0 };
			}
			tl.ball = ball;
		}
	});
	// THE BOX-OUTS on the glass, where the men are, not where the director
	// had them (see boxOutsOf): from as it comes down till it is had - and
	// the shooter's man he is on, to the glass too, fighting him for it.
	apart(() => {
		if (shotA !== undefined && glassTill !== undefined) {
			const where = (pid: number, t: number): Pt => {
				const c = chasers.get(pid)!;
				return c.at[Math.round((t - R) / STEP)] ?? c.spotAt(t);
			};
			// (The man who gets it too, till he goes for it.)
			const boards =
				board?.glass && chasers.get(board.r)!.tr.team !== win.team
					? [board.r]
					: [];
			const theirs = [...glassed.keys()].filter(
				(pid) => chasers.get(pid)!.tr.team !== win.team,
			);
			const downOver = upOf(tl.tracks.get(win.shooter))?.t1 ?? R;
			const { boxes, fights } = boxOutsOf(
				[...theirs, ...boards],
				[...chasers.keys()].filter(
					(pid) => chasers.get(pid)!.tr.team === win.team,
				),
				where,
				rim,
				R + Math.max(0, Math.ceil((shotA - BOX_FROM - R) / STEP)) * STEP,
				R +
					Math.floor(
						(Math.min(win.made ? shotA : glassTill, cutNext - 1) - R) / STEP,
					) *
						STEP,
				STEP,
			);
			const boxAct = (
				pid: number,
				t0: number,
				t1: number,
				anim: "boxOut" | "fight",
			) => {
				const mine = board?.glass && pid === board.r;
				if (!mine && !glassed.has(pid)) {
					return;
				}
				const till = Math.min(t1, mine ? board!.go : glassed.get(pid)!);
				if (till - t0 >= (mine ? BOX_LEAST : 0)) {
					const { tr } = chasers.get(pid)!;
					tr.acts.push({ t0, t1: till, anim, look: { ...rim } });
					tr.acts.sort((x, y) => x.t0 - y.t0);
				}
			};
			for (const b of boxes) {
				boxAct(b.pid, b.t0, b.t1, "boxOut");
			}
			for (const f of fights) {
				// (The shooter once he is down from it, his arms with him - if
				// there is any of it left by then.)
				const own = f.pid === win.shooter;
				const from = own ? Math.max(f.t0, downOver) : f.t0;
				if (!own || f.t1 - from >= BOX_LEAST) {
					boxAct(f.pid, from, f.t1, "fight");
				}
			}
		}
	});
	// THE BOARD's men at it with him: up with him, a hand at it - out of any
	// box-out then.
	for (const { pid, act } of board?.goers ?? []) {
		const tr = act && tl.tracks.get(pid);
		if (tr) {
			tr.acts = upAgain(tr.acts, act).sort((a, b) => a.t0 - b.t0);
		}
	}
	const touched: Track[] = [];
	const hits: ScreenHit[] = [];
	const sets: Act[] = [];
	apart(() => {
		for (const [k, pid] of pids.entries()) {
			const tr = tl.tracks.get(pid);
			if (!tr) {
				continue;
			}
			touched.push(tr);
			// From the director's last knot before the window (to his first after
			// the hand-back, below).
			const old = tr.moves;
			let L = A;
			// (The last such, looked for from the last back: each looked at is
			// his place worked out.)
			for (let i = old.length - 1; i >= 0; i--) {
				const m = old[i]!;
				if (m.t0 <= A - 200 && throughKnot(tr, m)) {
					L = m.t0;
					break;
				}
			}
			// (Not from before the picture's last cut: from his first knot after
			// it - where it puts him.)
			const cutLast = cutBy(tl, A);
			if (cutLast > L) {
				L = A;
				for (const m of old) {
					if (m.t0 >= cutLast && m.t0 <= A && throughKnot(tr, m)) {
						L = m.t0;
						break;
					}
				}
			}
			// (The samples' times: every STEP from L. The first after the shot.)
			const g0 = L + (Math.floor((R - L) / STEP) + 1) * STEP;
			// After the shot: going after where the director has him, all ten
			// at once (above), a sample at a time from g0.
			const chased = chasers.get(pid)!;
			const chase: Pt[] = [];
			for (let t = g0; ; t += STEP) {
				const u = (t - R) / STEP;
				const i = Math.floor(u);
				if (i + 1 >= chased.at.length) {
					break;
				}
				const a = chased.at[i]!;
				const b = chased.at[i + 1]!;
				const f = u - i;
				chase.push({ x: a.x + (b.x - a.x) * f, y: a.y + (b.y - a.y) * f });
			}
			// (On it: handed back. Still off it, the time for it up: eased onto
			// it.)
			const long = !chased.on;
			const cEnd = g0 + (chase.length - 1) * STEP;
			const dEnd = runSpotOf(tr, cEnd);
			const left =
				long && chase.length > 0
					? { x: chase.at(-1)!.x - dEnd.x, y: chase.at(-1)!.y - dEnd.y }
					: { x: 0, y: 0 };
			let settle = Math.min(
				SETTLE_MOST,
				Math.max(SETTLE, Math.hypot(left.x, left.y) * SETTLE_FT),
			);
			while (
				settle < SETTLE_MOST &&
				(left.x !== 0 || left.y !== 0) &&
				tooQuickOn(tr, cEnd, left, settle, chased.body.run)
			) {
				settle = Math.min(SETTLE_MOST, settle * 1.25);
			}
			let B = g0 + chase.length * STEP + (long ? settle : 0);
			let Rt = B;
			for (const [i, m] of old.entries()) {
				if (m.t0 >= B && throughKnot(tr, m)) {
					Rt = m.t0;
					break;
				}
				const n = old[i + 1];
				if (m.t1 >= B && (!n || n.t0 > m.t1 || throughKnot(tr, n))) {
					Rt = m.t1;
					break;
				}
			}
			// (Handed back no later than the picture's next cut: as the director
			// has him from it on, wherever it puts him - not eased there.)
			const cutOff = Rt >= cutNext;
			if (cutOff) {
				B = Math.min(B, cutNext);
				Rt = cutNext;
			}
			// (Each sample where he is, then how fast he goes through it - from
			// the samples either side.)
			const samples: Sample[] = [];
			const sampleAt = (t: number) => {
				let x: number;
				let y: number;
				if (t < A) {
					runSpotTo(tr, t, spotNow);
					x = spotNow.x;
					y = spotNow.y;
				} else if (t <= R) {
					floorTo(k, t);
					offTo(tr, t);
					x = floorX - offX;
					y = floorY - offY;
				} else if (t < B) {
					const j = Math.round((t - g0) / STEP);
					runSpotTo(tr, t, spotNow);
					const over = j - (chase.length - 1);
					if (over > 0) {
						// (Past the chase, still off it: going as the director has him,
						// what is left of the gap eased away.)
						const w = 1 - ease(Math.min(1, (over * STEP) / settle));
						x = spotNow.x + left.x * w;
						y = spotNow.y + left.y * w;
					} else {
						const c = chase[Math.max(0, j)] ?? spotNow;
						x = c.x;
						y = c.y;
					}
				} else {
					runSpotTo(tr, t, spotNow);
					x = spotNow.x;
					y = spotNow.y;
				}
				samples.push({ t, x, y, vx: 0, vy: 0 });
			};
			for (let t = L; cutOff ? t < Rt : t <= Rt - 1; t += STEP) {
				sampleAt(t);
			}
			// (Right up to where the director's next run of his begins, on the beat
			// from L or not: ended on the last beat before it, he stood there that
			// long and was at it in a frame - 2026-12-28.)
			if (!cutOff) {
				sampleAt(Rt);
			}
			const ns = samples.length;
			for (let i = 0; i < ns; i++) {
				const a = samples[Math.max(0, i - 1)]!;
				const b = samples[Math.min(ns - 1, i + 1)]!;
				const dt = (b.t - a.t) / 1000;
				const sm = samples[i]!;
				sm.vx = dt > 0 ? (b.x - a.x) / dt : 0;
				sm.vy = dt > 0 ? (b.y - a.y) / dt : 0;
			}
			const team = tr.team;
			const off = team === win.team;
			const oldAt = (t: number) => {
				let m: Move | undefined;
				for (const x of old) {
					if (x.t0 <= t) {
						m = x;
					} else {
						break;
					}
				}
				return m && t <= m.t1 + STEP ? m : undefined;
			};
			const animAt = (t: number): Pick<Move, "anim" | "face"> | undefined => {
				// (His hop off his own move: backing off, or across, square to the
				// rim - see ownMove.)
				if (
					own?.hop &&
					pid === win.shooter &&
					t >= own.hop.t0 &&
					t < own.hop.t1
				) {
					return { anim: own.hop.anim, face: own.face };
				}
				if (
					onward &&
					t > R &&
					t <= onward.till &&
					(pid !== board?.r || t < board.by - BOARD_UP_MS)
				) {
					const i = Math.min(
						samples.length - 1,
						Math.max(0, Math.round((t - L) / STEP)),
					);
					const q = samples[i]!;
					return { anim: animOf("glass", Math.hypot(q.vx, q.vy), off) };
				}
				// (To the glass: at his pace - the way he faces his own, eyes on
				// it, see evaluate.ts shownSteps.)
				const glTill =
					board?.r === pid
						? board.by - (board.pick.hop ? SNATCH_MS[0] : BOARD_UP_MS)
						: glassed.get(pid);
				if (glTill !== undefined && t > R && t <= glTill) {
					const i = Math.min(
						samples.length - 1,
						Math.max(0, Math.round((t - L) / STEP)),
					);
					const q = samples[i]!;
					return { anim: animOf("glass", Math.hypot(q.vx, q.vy), off) };
				}
				const back = t > R && chased.back?.how.get(Math.round((t - R) / STEP));
				if (back) {
					return { anim: back };
				}
				if (t < A || t > R) {
					const m = oldAt(t);
					return m
						? { anim: m.anim, ...(m.face ? { face: m.face } : {}) }
						: undefined;
				}
				const j = frameAt(t);
				const j1 = Math.min(inWin.length - 1, j + 1);
				const q = inWin[j]!.p[k]!;
				const n = inWin[j1]!.p[k]!;
				const v =
					j1 > j
						? Math.hypot(n[1] - q[1], n[2] - q[2]) /
							((times[j1]! - times[j]!) / 1000)
						: 0;
				// (Picked up off his dribble for a pass: holding it, his two
				// steps.)
				const word = q[4] === "dribble" && heldUp(pid, t) ? "hold" : q[4];
				const anim = animOf(word, v, off);
				// The man with it keeps squared up to the rim he goes at as he
				// walks it, sizes his man up, takes it back out - his eyes on his
				// man and the rim, as an NBA handler's are - not turned to face
				// every step of his dribble; only taking it back out at a run is
				// he turned and run.
				if (off && word === "dribble") {
					const rx = rimX(win.team);
					const hx = n[1] - q[1];
					const hy = n[2] - q[2];
					const tx = rx - q[1];
					const ty = COURT_H / 2 - q[2];
					const away =
						v >= RUN_BACK &&
						hx * tx + hy * ty <
							Math.cos(AWAY) * Math.hypot(hx, hy) * Math.hypot(tx, ty);
					return away ? { anim } : { anim, face: rx > COURT_W / 2 ? 1 : -1 };
				}
				return { anim };
			};
			const fresh = toMoves(samples, animAt, undefined, true, CURVED);
			// (His moves before the window, the fresh ones, his moves after it:
			// one list, no copies on the way to it.)
			const moves: Move[] = [];
			for (const m of old) {
				if (m.t1 <= L + 1e-6) {
					moves.push(m);
				}
			}
			for (const m of fresh) {
				moves.push(m);
			}
			for (const m of old) {
				if (m.t0 >= Rt - 1e-6) {
					moves.push(m);
				}
			}
			tr.moves = moves.sort((a, b) => a.t0 - b.t0);
			// His acts, gestures, looks in the window are the director's no
			// longer - only what comes with the shot (his own shot, a hand up at
			// it, a box-out) carries on.
			// (A turnover's: only what comes with the ball lost - the thief's
			// poke, his catch.)
			const lead = win.lose ? LOSE_ACT : SHOT_ACT;
			tr.acts = before(tr.acts, A, R - 1, lead, win.chained) as Act[];
			if (own && pid === win.shooter) {
				const j = tr.acts.findIndex((x) => x.t0 > own.act.t0);
				tr.acts.splice(j < 0 ? tr.acts.length : j, 0, own.act);
			}
			tr.arms = before(tr.arms, A, R - 1, lead, win.chained) as typeof tr.arms;
			tr.looks = tr.looks.filter(([t]) => t < A || t >= R);
			tr.faces = tr.faces.filter(([t]) => t < A || t >= R);
			// A screen held: planted, square to the man he screens - the man of
			// theirs he comes nearest in it, where he is as they meet.
			let set: number | undefined;
			let setJ = 0;
			for (let j = 0; j < inWin.length; j++) {
				const q = inWin[j]!.p[k]!;
				const t = at(inWin[j]!);
				if (q[4] === "screen" && set === undefined) {
					set = t;
					setJ = j;
				}
				if (
					(q[4] !== "screen" || j === inWin.length - 1) &&
					set !== undefined
				) {
					if (t - set >= SET_LEAST) {
						const met = screenMet(tl, tr.team, inWin, k, setJ, j);
						const act: Act = {
							t0: met ? at(inWin[setFrom(inWin, k, setJ, met.t)]!) : set,
							t1: t,
							anim: "screen",
							...(met ? { look: { x: met.x, y: met.y } } : {}),
							...byFilm(tl, "screen"),
						};
						tr.acts.push(act);
						sets.push(act);
						if (met) {
							hits.push({ ...met, t: A + met.t });
						}
					}
					set = undefined;
				}
			}
		}
	});
	// Each screen a man of theirs has to get over.
	takeHits(tl, hits);
	// The ball: as the floor has it from the window's start till the shot.
	const segs: BallSeg[] = [];
	// (The last pass, caught on his way into his finish - and the throw;
	// `fly` its first leg, of `legs` - two off the floor; `caught` his catch
	// of it, where he had time for one before he went up.)
	let fin:
		| {
				fly: number;
				legs: number;
				act: Act;
				passer: Track | undefined;
				thrown: Act;
				// (When the engine has him let it go.)
				go: number;
				caught?: Act;
		  }
		| undefined;
	let holder = inWin[0]!.b[3];
	let style: "hold" | "dribble" | undefined;
	let flyFrom:
		| { pid: number; t: number; go: number; plain?: number }
		| undefined;
	// (Let go as the window begins - its first pass thrown on its first
	// tick: from the man the director has it with then. Not left in his
	// hands the length of the window, and then up from the shooter's.)
	if (holder < 0) {
		const h0 = holderAt(tl, A);
		if (h0 !== undefined) {
			flyFrom = { pid: h0, t: A, go: A };
		}
	}
	apart(() => {
		for (const f of inWin) {
			const t = at(f);
			const h = f.b[3];
			// (In his hands with no throw to him to go by: his from then.)
			if (h >= 0 && holder < 0 && !flyFrom) {
				segs.push({ kind: "hold", t0: t, pid: h, style: "hold" });
				holder = h;
				style = "hold";
				continue;
			}
			if (h >= 0 && h === holder) {
				const s2 = styleOf(h, f);
				if (s2 !== style && t < R - 50) {
					segs.push({ kind: "hold", t0: t, pid: h, style: s2 });
					style = s2;
				}
				continue;
			}
			if (h < 0 && holder >= 0) {
				// (Let go - off his dribble, picked up as his pass begins: the
				// ball in his hands as they go out with it, not let go from
				// wherever its bounce had got to. See beatOnFloor in stepper.ts:
				// it comes up into them then.)
				const last = segs.at(-1);
				const go = letAt.get(t) ?? t;
				if (
					style === "dribble" &&
					last?.kind === "hold" &&
					last.pid === holder &&
					(go - WIND > last.t0 + WIND || overAt.has(t))
				) {
					segs.push({
						kind: "hold",
						t0: heldUp(holder, go - 1)?.t0 ?? go - WIND,
						pid: holder,
						style: "hold",
					});
				}
				flyFrom = {
					pid: holder,
					t,
					go,
					plain: heldUp(holder, go - WIND)?.plain,
				};
				holder = -1;
				continue;
			}
			if (h >= 0 && holder < 0 && flyFrom) {
				const t1 = t;
				// (In the air as long as an NBA pass that far is, at the least:
				// let go that much sooner, not flicked across in a tenth.)
				const kf = pids.indexOf(flyFrom.pid);
				const kc = pids.indexOf(h);
				let t0 = flyFrom.t;
				if (kf >= 0 && kc >= 0) {
					const P = floorOf(kf, t0);
					const Q = floorOf(kc, t1);
					// (As hard as one that far is thrown - see airOf: the floor's own
					// tenths only for one picked off on its way.)
					const air = airOf.get(flyFrom.t);
					const need =
						air === undefined
							? Math.max(
									AIR_LEAST,
									(Math.hypot(Q.x - P.x, Q.y - P.y) / PASS_TOP) * 1000,
								)
							: AIR_LEAST;
					const lo =
						segs.length > 0
							? Math.max(segs.at(-1)!.t0, flyFrom.plain ?? -Infinity) +
								AIR_AFTER
							: Math.max(A, t0);
					// (Over the top: up over the men under it - let go sooner, for
					// as long as that takes it, where it can be. Looked at again
					// from there: the men have moved.)
					const team = tl.tracks.get(flyFrom.pid)?.team;
					const rel = overRel.get(flyFrom.t);
					if (rel !== undefined && team !== undefined) {
						// (Up over his head with it first, from when it is in his
						// hands - and gone in time to get there.)
						const inHands = segs.at(-1);
						t0 = Math.min(
							t1 - need,
							Math.max(
								rel,
								inHands?.kind === "hold" && inHands.pid === flyFrom.pid
									? inHands.t0 + OVER_UP
									: -Infinity,
							),
						);
					} else {
						t0 = Math.max(
							Math.min(t0, lo),
							air === undefined ? Math.min(t0, t1 - need) : t1 - air,
						);
					}
				}
				// (In his hands, not on his dribble, since then.)
				const inHands = segs.at(-1);
				const had =
					inHands?.kind === "hold" &&
					inHands.pid === flyFrom.pid &&
					inHands.style === "hold"
						? inHands.t0
						: t0;
				// OFF THE FLOOR (bounceAt): down to it BOUNCE_AT of the way
				// across, and up off it into his hands.
				const bounced =
					bounceAt.has(flyFrom.t) && kf >= 0 && kc >= 0
						? (() => {
								const P = floorOf(kf, t0);
								const Q = floorOf(kc, t1);
								return {
									x: P.x + (Q.x - P.x) * BOUNCE_AT,
									y: P.y + (Q.y - P.y) * BOUNCE_AT,
									z: BALL_R,
								};
							})()
						: undefined;
				if (bounced) {
					const tHit = t0 + (t1 - t0) * BOUNCE_TIME;
					segs.push(
						{
							kind: "fly",
							t0,
							t1: tHit,
							from: { pid: flyFrom.pid },
							to: bounced,
						},
						{ kind: "fly", t0: tHit, t1, from: bounced, to: { pid: h } },
					);
				} else {
					segs.push({
						kind: "fly",
						t0,
						t1,
						from: { pid: flyFrom.pid },
						to: { pid: h },
					});
				}
				// (Jumped by the thief: the passer's throw, the director's catch;
				// poked off him: the director's poke alone.)
				const stolen = win.lose !== undefined && h === win.lose.thief;
				const passer =
					stolen && win.lose!.how === "strip"
						? undefined
						: tl.tracks.get(flyFrom.pid);
				const catcher = stolen ? undefined : tl.tracks.get(h);
				const pf = f.p.find((q) => q[0] === flyFrom!.pid);
				const pc = f.p.find((q) => q[0] === h);
				const thrown: Act = {
					t0: t0 - WIND,
					t1: t0 + FOLLOW,
					anim: "pass",
					...(pc ? { look: { x: pc[1], y: pc[2] } } : {}),
				};
				passer?.acts.push(thrown);
				// OVER THE TOP (overAt): let go from up over his head, his arms up
				// with it from as soon as it is in his hands (LOB_WIND at the
				// most) - and taken up high where it comes, as the director's own
				// overhead passes are (see Act.catchAt).
				const over =
					passer !== undefined &&
					catcher !== undefined &&
					overAt.has(flyFrom.t);
				if (over) {
					// (Let go at OVERHEAD_LET of the way through, whenever his
					// arms went up: over and down after it the quicker for a
					// quick one.)
					const up = Math.max(WIND, Math.min(LOB_WIND, t0 - had));
					thrown.anim = "passOverhead";
					thrown.t0 = t0 - up;
					thrown.t1 = t0 + (up * (1 - OVERHEAD_LET)) / OVERHEAD_LET;
					// (Taken up high himself and thrown straight on: kept up there,
					// not down to his chest with it and up again.)
					if (
						passer.acts.some(
							(a) => a.catchAt === "high" && a.t0 < t0 && a.t1 > thrown.t0,
						)
					) {
						thrown.clock = [
							[0, OVERHEAD_UP],
							[OVERHEAD_LET, OVERHEAD_LET],
							[1, 1],
						];
					}
				} else if (bounced) {
					thrown.anim = "passBounce";
				}
				if (passer) {
					setAfter(sets, passer, flyFrom.t, thrown);
				}
				// (Caught on his last strides into his finish - the cut, the
				// dump-off: his hands out for it in the finish, not a catch
				// stood up in the middle of it. See Act.caught.)
				const into =
					h === win.shooter && !win.lose
						? catcher?.acts.find(
								(a) =>
									a.t0 < t1 &&
									a.t1 > R &&
									a.t0 >= R - SHOT_ACT &&
									t1 <= catchedBy(a) + 1,
							)
						: undefined;
				const legs = bounced ? 2 : 1;
				fin = undefined;
				if (into) {
					into.caught = t1;
					fin = {
						fly: segs.length - legs,
						legs,
						act: into,
						passer,
						thrown,
						go: flyFrom.go,
					};
				} else if (catcher) {
					const caught: Act = {
						t0: t1 - CATCH[0],
						t1: t1 + CATCH[1],
						anim: "catch",
						...(pf ? { look: { x: pf[1], y: pf[2] } } : {}),
						...(over
							? { catchAt: "high" as const }
							: bounced
								? { catchAt: "low" as const }
								: {}),
					};
					catcher.acts.push(caught);
					// (Or a step or two before it.)
					const act =
						h === win.shooter && !win.lose && R - t1 <= LOB_CHANCE_MS
							? catcher.acts.find(
									(a) => lobCatchOf(a) !== undefined && a.t0 < R && a.t1 > R,
								)
							: undefined;
					if (act) {
						fin = {
							fly: segs.length - legs,
							legs,
							act,
							passer,
							thrown,
							go: flyFrom.go,
							caught,
						};
					}
				}
				holder = h;
				style = "hold";
				segs.push({ kind: "hold", t0: t1, pid: h, style: "hold" });
				flyFrom = undefined;
			}
		}
	});
	// THE ALLEY-OOP (see learned/lobs.ts): that pass a lob instead, as often
	// as NBA ones are thrown so - meeting him up in his jump.
	let lobbed = false;
	// (Let go when: a layup up for one, later than it was - see laidGo.)
	let gone = R;
	apart(() => {
		if (fin && fin.passer && !win.lose && !win.cut) {
			const { act, passer, thrown, go, caught: hisCatch } = fin;
			const fly = segs[fin.fly]!;
			const Tc = lobCatchOf(act);
			const kp = pids.indexOf(passer.pid);
			const ks = pids.indexOf(win.shooter);
			if (
				fly.kind === "fly" &&
				Tc !== undefined &&
				Tc < (laid?.go ?? R) &&
				Tc > fly.t1 &&
				kp >= 0 &&
				ks >= 0 &&
				// (Not a dribble since.)
				segs
					.slice(fin.fly + fin.legs)
					.every(
						(s) =>
							s.kind === "hold" && s.pid === win.shooter && s.style === "hold",
					)
			) {
				const rim = { x: rimX(win.team), y: COURT_H / 2 };
				const S = floorOf(ks, Tc);
				const T0 = lobUpAt(Tc, S, (t) => floorOf(kp, t), fly.t0);
				const P = floorOf(kp, T0);
				const S0 = floorOf(ks, T0);
				const S1 = floorOf(ks, T0 - LOB_PACE_MS);
				// (His since he last got it, by then: up over his head with it.)
				let j = fin.fly;
				while (j > 0) {
					const s = segs[j - 1]!;
					if (s.kind !== "hold" || s.pid !== passer.pid) {
						break;
					}
					j--;
				}
				const had = j < fin.fly ? segs[j]!.t0 : Infinity;
				// (Off his dribble, he keeps it going till he takes it up for the
				// lob. Holding it, he goes no farther with it than his two steps.)
				const his = segs.slice(j, fin.fly);
				const off = heldUp(passer.pid, go - 1)?.t0;
				if (his.length > 1 && his.at(-1)!.t0 === off) {
					his.pop();
				}
				const on = his.at(-1);
				const steps = floorOf(kp, go);
				if (
					T0 - had >= LOB_HELD &&
					(Math.hypot(P.x - steps.x, P.y - steps.y) <= OFF_STEPS ||
						(on?.kind === "hold" && on.style !== "hold")) &&
					// (A layup's drawn as he goes up for it: see upForALob.)
					(act.lobbed !== undefined ||
						lobDraw(win.shooter, passer.pid, R) <
							lobOdds(
								Math.hypot(S0.x - rim.x, S0.y - rim.y),
								Math.hypot(P.x - rim.x, P.y - rim.y),
								(Math.hypot(S0.x - S1.x, S0.y - S1.y) * 1000) / LOB_PACE_MS,
							))
				) {
					lobbed = true;
					gone = laid?.go ?? R;
					// In his hands, not on his dribble, as his arms go up.
					const arms = T0 - LOB_WIND;
					const up = his.filter((s) => s.t0 < arms);
					if (on?.kind === "hold" && on.style !== "hold") {
						up.push({
							kind: "hold",
							t0: Math.max(on.t0 + 1, arms),
							pid: passer.pid,
							style: "hold",
						});
					}
					// Caught up there: his from then on, nothing of his before.
					let k = fin.fly + fin.legs;
					while (
						k < segs.length &&
						segs[k]!.kind === "hold" &&
						(segs[k] as { pid: number }).pid === win.shooter &&
						(segs[k + 1]?.t0 ?? Infinity) <= Tc
					) {
						k++;
					}
					const caught = segs[k];
					if (caught?.kind === "hold" && caught.pid === win.shooter) {
						caught.t0 = Math.max(caught.t0, Tc);
					}
					fly.t0 = T0;
					fly.t1 = Tc;
					fly.to = { pid: win.shooter };
					segs.splice(j, k - j, ...up, fly);
					thrown.anim = "passOverhead";
					thrown.t0 = T0 - LOB_WIND;
					thrown.t1 = T0 + LOB_FOLLOW;
					thrown.look = { ...rim };
					setAfter(sets, passer, had, thrown);
					delete act.caught;
					// Up for it off one foot or both, by how fast he comes in to it
					// (see dunkUp.ts), and there with his hands up as it comes.
					if (act.rim && act.zKeys) {
						const off = leavesAt(act);
						const a = floorOf(ks, off - RUN_IN - RUN_IN_OVER);
						const b = floorOf(ks, off - RUN_IN);
						const pace =
							Math.hypot(b.x - a.x, b.y - a.y) / (RUN_IN_OVER / 1000);
						if (goesOffOne(win.shooter, act.t0, pace)) {
							act.oneFoot = true;
						} else {
							delete act.oneFoot;
						}
						act.thrownUp = true;
						act.clock = meetsLob(act.clock, (Tc - act.t0) / (act.t1 - act.t0));
						act.anim = lobDunk(act.anim);
					}
					if (act.anim === "dunk1" && lobBoth(win.shooter, R)) {
						act.anim = "dunk";
						// (Both of them down there with it, so both on the rim.)
						if (act.rim) {
							const { at, grip, how } = act.rim;
							act.rim = { at, grip, ...(how ? { how } : {}) };
						}
					}
					// (Up as high as that one of his has to be: his hands over the rim in
					// both are lower than in the one.)
					if (act.zKeys) {
						act.zKeys = risesTo(act.zKeys, leapFor(act, win.shooter));
					}
					if (hisCatch) {
						const { acts } = tl.tracks.get(win.shooter)!;
						acts.splice(acts.indexOf(hisCatch), 1);
					}
				}
			}
		}
	});
	// (Not one the passer could get off, as it turned out: his plain layup, or
	// his plain dunk.)
	if (!lobbed) {
		laid?.undo();
		delete fin?.act.thrownUp;
	}
	// The throw that loses it - a pass picked off, one thrown away - off his
	// dribble: in his hands as the director's throw of it begins (his arms
	// up with it, for one over the top), as the floor's own passes off his
	// dribble are - not let go from wherever its bounce had got to.
	if (win.lose?.how === "keep" && keepTr) {
		const pid = win.shooter;
		const last = segs.at(-1);
		const thrown = tl.ball.some(
			(s) =>
				s.kind === "fly" &&
				Math.abs(s.t0 - R) < 1 &&
				"pid" in s.from &&
				s.from.pid === pid,
		);
		if (
			thrown &&
			last?.kind === "hold" &&
			last.pid === pid &&
			last.style !== "hold"
		) {
			const act = keepTr.acts.find(
				(a) => a.anim.startsWith("pass") && a.t0 < R && a.t1 >= R,
			);
			segs.push({
				kind: "hold",
				t0: Math.max(last.t0 + 1, Math.min(R - WIND, act?.t0 ?? Infinity)),
				pid,
				style: "hold",
			});
		}
	}
	// The shot gathered: the ball in his hands from the director's gather on
	// - his last pick-up of it before the shot, or the pass reaching him -
	// not dribbled on under him to the release (or he goes up into the
	// director's layup or jumper with his hands empty, the ball bouncing
	// below them, and it goes up from the floor).
	apart(() => {
		if (!win.lose) {
			let gather: number | undefined;
			for (const s of tl.ball) {
				const g =
					s.kind === "hold" && s.pid === win.shooter && s.style === "hold"
						? s.t0
						: s.kind === "fly" && "pid" in s.to && s.to.pid === win.shooter
							? s.t1
							: undefined;
				if (
					g !== undefined &&
					g >= R - SHOT_ACT &&
					g < R &&
					(gather === undefined || g > gather)
				) {
					gather = g;
				}
			}
			// (Or, sooner, as his shot itself begins - a dunk's last strides,
			// say: the director's gather may come later than that where its
			// trip went otherwise.)
			for (const a of tl.tracks.get(win.shooter)?.acts ?? []) {
				if (
					a.t0 >= R - SHOT_ACT &&
					a.t0 < R &&
					a.t1 > R &&
					(gather === undefined || hasItFrom(a) < gather)
				) {
					gather = Math.min(R - WIND, hasItFrom(a));
				}
			}
			// (His own move into it: in his hands from its pick-up - see ownMove.)
			if (own) {
				gather = Math.min(gather ?? Infinity, own.gather);
			}
			if (gather !== undefined) {
				const G = gather;
				const dribbled = (s: BallSeg | undefined) =>
					s?.kind === "hold" && s.pid === win.shooter && s.style !== "hold";
				let on: BallSeg | undefined;
				for (const s of segs) {
					if (s.t0 <= G) {
						on = s;
					}
				}
				// (Put down on the floor with less than a bounce to go: he never was.)
				const was = on && segs[segs.indexOf(on) - 1];
				if (
					on &&
					dribbled(on) &&
					G - on.t0 < BOUNCE_LEAST &&
					was?.kind === "hold" &&
					was.pid === win.shooter &&
					was.style === "hold"
				) {
					segs.splice(segs.indexOf(on), 1);
					on = was;
				}
				const kept = segs.filter((s) => !(s.t0 > G && dribbled(s)));
				if (dribbled(on)) {
					kept.push({ kind: "hold", t0: G, pid: win.shooter, style: "hold" });
					kept.sort((a, b) => a.t0 - b.t0);
				}
				segs.splice(0, segs.length, ...kept);
			}
		}
	});
	const keepBefore = tl.ball.filter((s) => s.t0 <= A);
	const keepAfter = tl.ball.filter((s) => s.t0 >= R);
	tl.ball = [
		...keepBefore,
		...segs.filter((s) => s.t0 > A && s.t0 < gone),
		...keepAfter,
	];
	if (segs[0]?.t0 === A) {
		tl.ball.splice(keepBefore.length, 0, segs[0]);
	}
	tl.ball.sort((a, b) => a.t0 - b.t0);
	// Kept till the game takes it: the ball dropped from his hands there and
	// then (a travel's, say) from where the floor has him, not the director.
	apart(() => {
		if (keepTr && keptWas) {
			const f = inWin.at(-1)!.p.find((q) => q[0] === win.shooter);
			const g =
				onPid === undefined
					? undefined
					: inWin.at(-1)!.p.find((q) => q[0] === onPid);
			if (f) {
				const dx = f[1] - keptWas.x;
				const dy = f[2] - keptWas.y;
				// (Poked loose to the man in on it, it goes to where he is: the
				// bounces, and where it lies, moved over with him.)
				const pick = tl.ball.find(
					(s) => s.kind === "hold" && s.t0 > R && s.t0 < R + 2500,
				);
				const toOn =
					!!g && !!onWas && pick?.kind === "hold" && pick.pid === onPid;
				const ex = toOn ? g![1] - onWas!.x : dx;
				const ey = toOn ? g![2] - onWas!.y : dy;
				const goesToo = (s: BallSeg | undefined) =>
					!!s &&
					s.t0 >= R - 1 &&
					s.t0 < (pick?.t0 ?? R + 51) &&
					(toOn || s.t0 <= R + 50);
				let first = true;
				let moved = false;
				tl.ball = tl.ball.map((s, i) => {
					// (Knocked down out of his hands, it comes down where it
					// first bounces from.)
					const down = tl.ball[i + 1];
					if (
						first &&
						s.kind === "fly" &&
						!("pid" in s.to) &&
						down?.kind === "bounce" &&
						goesToo(down)
					) {
						return { ...s, to: { ...s.to, x: s.to.x + dx, y: s.to.y + dy } };
					}
					// (And lies where that bounce took it.)
					const lies = moved && s.kind === "rest";
					moved = false;
					if (!lies && !goesToo(s)) {
						return s;
					}
					if (s.kind === "bounce") {
						moved = true;
						const fx = first ? dx : ex;
						const fy = first ? dy : ey;
						first = false;
						return {
							...s,
							from: { ...s.from, x: s.from.x + fx, y: s.from.y + fy },
							to: { x: s.to.x + ex, y: s.to.y + ey },
						};
					}
					if (s.kind === "rest") {
						return { ...s, at: { ...s.at, x: s.at.x + ex, y: s.at.y + ey } };
					}
					return s;
				});
			}
		}
	});
	// He shows it, and his man goes for it (pumpFakes.ts).
	apart(() => {
		const free = (tr: Track, t0: number, t1: number) =>
			!tr.acts.some((x) => x.t1 > t0 && x.t0 < t1);
		for (const [i, s] of segs.entries()) {
			if (s.kind !== "hold" || s.style !== "hold" || s.t0 >= R) {
				continue;
			}
			const till = Math.min(segs[i + 1]?.t0 ?? R, R);
			const tr = tl.tracks.get(s.pid);
			const k = pids.indexOf(s.pid);
			if (!tr || k < 0 || till - s.t0 < FAKE_ROOM) {
				continue;
			}
			const u = (n: number) => hash01(s.pid * 71 + n, Math.round(s.t0));
			const t0 = s.t0 + fakeWhen(till - s.t0, u(3));
			const P = floorOf(k, t0);
			const rim = { x: rimX(tr.team), y: COURT_H / 2 };
			let near = Infinity;
			let g = -1;
			for (const [m, pid] of pids.entries()) {
				if (tl.tracks.get(pid)?.team === tr.team) {
					continue;
				}
				const Q = floorOf(m, t0);
				const d = Math.hypot(Q.x - P.x, Q.y - P.y);
				if (d < near) {
					near = d;
					g = m;
				}
			}
			if (
				g < 0 ||
				u(7) >=
					fakeOdds(
						(till - s.t0) / 1000,
						Math.hypot(P.x - rim.x, P.y - rim.y),
						near,
					) ||
				!free(tr, t0, t0 + FAKE_MS)
			) {
				continue;
			}
			tr.acts.push({ t0, t1: t0 + FAKE_MS, anim: "shotFake", look: rim });
			const man = tl.tracks.get(pids[g]!);
			if (!man || near > BITE_NEAR) {
				continue;
			}
			const b0 = t0 + BITE_LATE;
			const b1 = b0 + BITE_MS;
			if (
				u(11) < BITE_ODDS &&
				b1 < R &&
				free(man, b0, b1) &&
				straightOn(floorOf(g, b0), floorOf(g, (b0 + b1) / 2), floorOf(g, b1))
			) {
				man.acts.push({
					t0: b0,
					t1: b1,
					anim: "contest",
					look: P,
					jump: BITE_JUMP,
				});
			} else if (!man.arms.some((x) => x.t1 > t0 + 90 && x.t0 < t0 + FAKE_MS)) {
				man.arms.push({ kind: "hand", t0: t0 + 90, t1: t0 + FAKE_MS });
			}
		}
	});
	for (const tr of touched) {
		tr.acts.sort((a, b) => a.t0 - b.t0);
		tr.arms.sort((a, b) => a.t0 - b.t0);
	}
	forgetTurns(touched);
	return onward?.till;
};
// ON FROM THE SHOT (see layOn): how far off where he is to have it the engine may
// have him by then, ft, and so much more for each second he has to get there; and
// how soon what he is off his way as he takes it up is gone, 1/s.
const OFF_BALL = 2;
const OFF_BALL_S = 3;
const WORN_OFF = 5;
// (A shot blocked is where a miss is at the rim so long after it goes up, ms.)
const BLOCKED_BY = 600;
// (So much of their ways past when he has it all the same, ms: what is at it is
// read off both sides of it.)
const ONWARD_PAST = 200;

// THE PASS AHEAD ON THE WAY UP (see hitAhead.ts), thrown or not before the play
// `first` begins: from the men as they come up the floor, all of them laid there
// by now. The ball to the mate, his from there on to where the play takes it up,
// and it takes it up from as soon as it can then - or undefined, none thrown.
// `undo`: as it was, the play not got to after all.
const thrownAhead = (
	tl: CourtTimeline,
	first: ShotWindow,
	seed: number,
	passing: (pid: number) => number | undefined,
): { ta: number; undo: () => void } | undefined => {
	const { team } = first;
	const by = holderAt(tl, first.ta);
	const B = by === undefined ? undefined : tl.tracks.get(by);
	if (!B || B.team !== team || first.release - first.ta < AHEAD_LEFT) {
		return undefined;
	}
	// (Since he got it.)
	let i0 = lastT0(tl.ball, first.ta);
	while (i0 > 0) {
		const s = tl.ball[i0 - 1]!;
		if (s.kind !== "hold" || s.pid !== by) {
			break;
		}
		i0--;
	}
	const got = tl.ball[i0]!.t0;
	const lo = Math.max(
		got + AHEAD_HELD,
		first.ta - AHEAD_LOOKS,
		cutBy(tl, first.ta) + AHEAD_HELD,
	);
	if (cutAfter(tl, first.ta - 1) < first.release) {
		return undefined;
	}
	const rim = { x: rimX(team), y: COURT_H / 2 };
	const up = rim.x > COURT_W / 2 ? 1 : -1;
	const live = liveBall(tl);
	const placed = (tr: Track, t: number): Pt | undefined => {
		const p = floorSpotOf(tr, t);
		return p && { x: (rim.x - p.x) * up, y: p.y - rim.y };
	};
	let to: number | undefined;
	let t0 = 0;
	for (
		let t = first.ta - Math.floor((first.ta - lo) / FRAME_MS) * FRAME_MS;
		t < first.ta;
		t += FRAME_MS
	) {
		const at = placed(B, t);
		if (!at || at.x >= THROW_FROM[1] || at.x < THROW_FROM[0]) {
			continue;
		}
		const ten = tenAt(tl, t);
		if (!ten || live.deadAt(t) || pickedUp(tl, t)) {
			continue;
		}
		const pids = [...ten.keys()];
		const men = pids.map((pid) => {
			const tr = tl.tracks.get(pid)!;
			const now = placed(tr, t)!;
			return {
				at: now,
				was: placed(tr, t - 300) ?? now,
				off: tr.team === team,
			};
		});
		const who = throwsTo(
			men,
			pids.indexOf(by!),
			hash01(by! * 61 + 7, Math.round(t) + seed),
		);
		if (who !== undefined) {
			to = pids[who];
			t0 = t;
			break;
		}
	}
	const Q = to === undefined ? undefined : tl.tracks.get(to);
	if (!Q) {
		return undefined;
	}
	// There to him where he is as it comes, on his way up it; over the top, or
	// straight to him.
	const P = floorSpotOf(B, t0)!;
	const roll = passRoll(hash01(by! * 97 + to!, Math.round(t0)), passing(by!));
	const theirs = [...(tenAt(tl, t0)?.entries() ?? [])].filter(
		([, m]) => m.team !== team,
	);
	const nearAt = (C: Pt, t: number, side: number): number => {
		const d = Math.hypot(C.x - P.x, C.y - P.y);
		let near = Infinity;
		for (const [pid] of theirs) {
			const G = floorSpotOf(tl.tracks.get(pid)!, t);
			if (!G) {
				continue;
			}
			const u = ((G.x - P.x) * (C.x - P.x) + (G.y - P.y) * (C.y - P.y)) / d;
			if (u > OVER_ENDS && u < d - OVER_ENDS) {
				const right =
					((G.y - P.y) * (C.x - P.x) - (G.x - P.x) * (C.y - P.y)) / d;
				near = Math.min(near, Math.abs(right - offAt(side, u, d)));
			}
		}
		return near;
	};
	let t1 = t0 + 700;
	let C = P;
	let over = false;
	for (let k = 0; k < 3; k++) {
		C = floorSpotOf(Q, t1) ?? P;
		const d = Math.hypot(C.x - P.x, C.y - P.y);
		const mid = (t0 + t1) / 2;
		const near = nearAt(C, mid, 0);
		const body = bodyOf();
		over =
			passWay(
				hash01(by! * 89 + to!, Math.round(t0)),
				d,
				near,
				passSide((side) => nearAt(C, mid, side)).near,
				body.shoulderW + body.upperR + BALL_R,
				false,
			) === "over";
		t1 = t0 + passAirMs(over ? "over" : "straight", d, roll, near);
	}
	const wind = over ? LOB_WIND : WIND;
	const free = (tr: Track, a: number, b: number) =>
		!tr.acts.some((x) => x.t0 < b && x.t1 > a);
	if (
		t0 - wind < got + AIR_AFTER ||
		t1 + CATCH[1] > first.release - AHEAD_LEFT ||
		!free(B, t0 - wind, t0) ||
		!free(Q, t0 - wind, t1 + CATCH[1]) ||
		Math.abs(C.y - rim.y) > COURT_H / 2 - 1 ||
		(rim.x - C.x) * up < 2
	) {
		return undefined;
	}
	const was = {
		ball: tl.ball,
		men: [B, Q].map((tr) => ({ tr, moves: tr.moves, acts: tr.acts })),
	};
	const undo = () => {
		tl.ball = was.ball;
		for (const { tr, moves, acts } of was.men) {
			tr.moves = moves;
			tr.acts = acts;
		}
		forgetTurns([B, Q]);
	};
	tl.ball = [
		...tl.ball.filter((s) => s.t0 < t0 - wind),
		{ kind: "hold", t0: t0 - wind, pid: by!, style: "hold" },
		{ kind: "fly", t0, t1, from: { pid: by! }, to: { pid: to! } },
		{ kind: "hold", t0: t1, pid: to!, style: "hold" },
		{ kind: "hold", t0: t1 + AHEAD_DOWN, pid: to!, style: "dribble" },
		...tl.ball.filter((s) => s.t0 >= first.release),
	];
	const till = Math.max(first.ta, t1) + AHEAD_LEFT;
	const thrown: Act = {
		t0: t0 - wind,
		t1: over ? t0 + (wind * (1 - OVERHEAD_LET)) / OVERHEAD_LET : t0 + FOLLOW,
		anim: over ? "passOverhead" : "pass",
		look: C,
	};
	const caught: Act = {
		t0: t1 - CATCH[0],
		t1: t1 + CATCH[1],
		anim: "catch",
		look: P,
		...(over ? { catchAt: "high" as const } : {}),
	};
	const acts = (tr: Track, from: number, act: Act) =>
		[...tr.acts.filter((a) => a.t0 < from || a.t0 >= till), act].sort(
			(a, b) => a.t0 - b.t0,
		);
	B.acts = acts(B, t0 - wind, thrown);
	Q.acts = acts(Q, t0 - wind, caught);
	runsOn(B, t0, till, false);
	runsOn(Q, t1, till, true);
	forgetTurns([B, Q]);
	const ta = firstStart(
		tl,
		live,
		team,
		Math.ceil(t1),
		first.release - LEARNED_LEAST,
		LEARNED_LEAD,
	);
	if (ta === undefined) {
		undo();
		return undefined;
	}
	return { ta, undo };
};
// (Looked for this long before the play begins, ms, once he has had it this long;
// with this long left at the least once he has thrown it; and down on his dribble
// this long after he has it.)
const AHEAD_LOOKS = 5000;
const AHEAD_HELD = 400;
const AHEAD_LEFT = 2500;
const AHEAD_DOWN = 200;

// The way he goes from t to `till` just as he had it, with the ball - or rid of
// it.
const runsOn = (tr: Track, t: number, till: number, ball: boolean): void => {
	const old = tr.moves;
	const i = old.findIndex((m) => m.t1 > t);
	if (i < 0 || old[i]!.t0 >= till) {
		return;
	}
	let j = i;
	while (j + 1 < old.length && old[j + 1]!.t0 < till) {
		j++;
	}
	const [a, b] = [old[i]!.t0, old[j]!.t1];
	const samples: Sample[] = [];
	const sample = (s: number) => {
		const p = runSpotOf(tr, s);
		samples.push({ t: s, x: p.x, y: p.y, vx: 0, vy: 0 });
	};
	for (let s = a; s < b - 1; s += STEP) {
		sample(s);
	}
	// (Right up to where the next of his runs begins, on the beat or not: ended
	// on his last step short of it, he stood that long and was there in a frame.)
	sample(b);
	const n = samples.length;
	for (const [k, q] of samples.entries()) {
		const [q0, q1] = [
			samples[Math.max(0, k - 1)]!,
			samples[Math.min(n - 1, k + 1)]!,
		];
		const dt = (q1.t - q0.t) / 1000;
		q.vx = dt > 0 ? (q1.x - q0.x) / dt : 0;
		q.vy = dt > 0 ? (q1.y - q0.y) / dt : 0;
	}
	const animAt = (s: number): Pick<Move, "anim" | "face"> | undefined => {
		const m = old.findLast((x) => x.t0 <= s && x.t1 + STEP >= s);
		if (s < t) {
			return m && { anim: m.anim, ...(m.face ? { face: m.face } : {}) };
		}
		const q = samples[Math.min(n - 1, Math.round((s - a) / STEP))]!;
		return {
			anim: animOf(ball ? "dribble" : "", Math.hypot(q.vx, q.vy), true),
		};
	};
	tr.moves = [
		...old.slice(0, i),
		...toMoves(samples, animAt, undefined, true, CURVED),
		...old.slice(j + 1),
	];
};

// THE GAME'S SHOTS PLAYED ON THE FLOOR: each the floor can get to the
// engine's word - the shooter there, on the tick - put in. With the learned
// engine's weights (see learned/), its shots by it instead, the whole of each
// half-court possession - and its turnovers and fouls, up to them.
// THE LAST OF A GAME DECIDED (see letUp.ts), from when it is given up to the
// horn: each from where he really is by then and how he is going - off the
// end of what is played before it, or as the director has them - to where the
// director has the horn find him.
const letsUp = (
	tl: CourtTimeline,
	win: ShotWindow,
	letUp: LetUp,
	// (Played from then, so: none of it, nobody could start.)
	from: number | undefined,
	before: TapeFrame[] = [],
	handle: (pid: number) => number | undefined,
) => {
	const { t0, t1, holder, held, to } = letUp;
	const ta = from ?? t0;
	const frames = before.filter((f) => ta + f.t < t0 - 1);
	const last = frames.at(-1);
	const prev = frames.at(-3) ?? frames[0];
	const spotOf = (f: TapeFrame | undefined, pid: number): Pt | undefined => {
		const q = f?.p.find((x) => x[0] === pid);
		return q && { x: q[1], y: q[2] };
	};
	const start = last ? ta + last.t : t0;
	const from0 = Math.max(t0 - 200, shotSince(tl.cuts, t0));
	// (In the order the frames before have them: a man is the same one of the ten
	// in every frame of it, and in another order here each ran to another's spot.)
	const order = last ? last.p.map((q) => q[0]) : to.map((q) => q[0]);
	const men = order.flatMap((pid): Stroller[] => {
		const tr = tl.tracks.get(pid);
		const at = last ? spotOf(last, pid) : tr && floorSpotOf(tr, t0);
		const was = last ? spotOf(prev, pid) : tr && floorSpotOf(tr, from0);
		const secs = last && prev && last !== prev ? (last.t - prev.t) / 1000 : 0.2;
		return tr && at
			? [
					{
						pid,
						team: tr.team,
						at,
						v: was
							? { x: (at.x - was.x) / secs, y: (at.y - was.y) / secs }
							: { x: 0, y: 0 },
					},
				]
			: [];
	});
	if (men.length !== 10) {
		return;
	}
	const greets: Greet[] = [];
	const ways = letUpWays(
		men,
		{ ...letUp, t0: start },
		to,
		letUp.greets,
		greets,
	);
	for (let k = last ? 1 : 0; k < ways[0]!.length; k++) {
		const t = Math.min(t1, start + k * LET_UP_STEP);
		const h = ways[men.findIndex((m) => m.pid === holder)]![k]!;
		frames.push({
			t: t - ta,
			f: k,
			b: [h.x, h.y, 3, holder],
			p: men.map((m, i) => {
				const { x, y } = ways[i]![k]!;
				return [
					m.pid,
					x,
					y,
					0,
					m.pid !== holder ? "stroll" : t < held ? "dribble" : "hold",
					0,
				];
			}),
		});
	}
	spliceFloor(
		tl,
		{ ...win, ta, release: t1, lose: { how: "keep", by: t1 } },
		frames,
	);
	beatsOnFloor(tl, ta, t1, handle);
	for (const g of greets) {
		for (const [i, pid] of g.pids.entries()) {
			const me = g.at[i]!;
			const way = i === 0 ? 1 : -1;
			const acts = tl.tracks.get(pid)!.acts;
			acts.push({
				t0: g.met,
				t1: g.shook,
				anim: g.style,
				look: { x: me.x + way * g.u.x * 8, y: me.y + way * g.u.y * 8 },
			});
			if (g.word) {
				acts.push({ t0: g.shook, t1, anim: "talk", look: g.at[1 - i]! });
			}
			acts.sort((a, b) => a.t0 - b.t0);
		}
	}
};
// A DEAD BALL THROWN IN to where one of the floor's plays begins: played from
// before it is, the man who throws it in with it out there - the ten of them,
// from when (ms), and when the clock starts again as it is caught.
const thrownInTo = (
	tl: CourtTimeline,
	w: ShotWindow,
): { t: number; in: number; pids: number[] } | undefined => {
	let i = lastT0(tl.ball, w.ta);
	while (i >= 0 && tl.ball[i]!.kind === "hold") {
		i--;
	}
	const pass = i < 0 ? undefined : passAt(tl.ball, i);
	const by = pass && tl.tracks.get(pass.from);
	if (
		!pass ||
		!by ||
		w.letUp ||
		by.team !== w.team ||
		w.ta - pass.t1 > THROWN_IN ||
		pass.t0 <= cutBy(tl, w.ta)
	) {
		return undefined;
	}
	const at = floorSpotOf(by, pass.t0);
	if (!at || onCourt(at) || !liveBall(tl).deadAt(pass.t0 - 1)) {
		return undefined;
	}
	let has = pass.t0;
	for (let j = i - 1; j >= 0; j--) {
		const s = tl.ball[j]!;
		if (s.kind !== "hold" || s.pid !== by.pid) {
			break;
		}
		has = s.t0;
	}
	const ten = tenAt(tl, w.ta);
	// (From when he is out there with it, to stay.)
	const least = Math.max(
		has + HAS_IT,
		pass.t1 - BEFORE_IN,
		cutBy(tl, w.ta) + 100,
	);
	let t = Math.max(least, pass.t0);
	while (t - FRAME_MS >= least) {
		const was = floorSpotOf(by, t - FRAME_MS);
		if (!was || onCourt(was)) {
			break;
		}
		t -= FRAME_MS;
	}
	return ten && pass.t1 - t >= BEFORE_LEAST
		? { t, in: pass.t1, pids: [...ten.keys()] }
		: undefined;
};
const THROWN_IN = 200;
const HAS_IT = 300;
const BEFORE_IN = 4000;
const BEFORE_LEAST = 800;
// Whether the floor plays on from the shot into the next of its plays, `then`: it
// is the one he has it for, nothing in between.
const playsOn = (
	tl: CourtTimeline,
	first: ShotWindow,
	then: ShotWindow,
	{ by, t }: OnFromShot,
	short: readonly ShortShot[],
): boolean =>
	!then.letUp &&
	then.team === tl.tracks.get(by)?.team &&
	then.release - t >= LEARNED_LEAST &&
	then.release - t <= TRIP_LEAD &&
	then.ta - t <= PLAYS_ON &&
	cutAfter(tl, t - 1) > then.ta &&
	!tl.fx.some(
		(f) => f.kind === "whistle" && f.t > first.release && f.t < then.ta,
	) &&
	// (Nor put back up again before it.)
	!short.some((s) => s.release > first.release && s.release < then.release);
const PLAYS_ON = 7000;
// (What is over this long before a play begins, ms, it leaves as it is.)
const BACK_TO = 6000;
const NONE: ReadonlySet<string> = new Set();
// (Till when he is at getting it: down with it, his hands through it.)
const busyTill = (tl: CourtTimeline, pid: number, t: number): number => {
	let till = t;
	for (const a of tl.tracks.get(pid)?.acts ?? []) {
		if (a.t0 < t && a.t1 > t) {
			till = Math.max(till, a.jump ? a.t0 + a.jump[1] * (a.t1 - a.t0) : a.t1);
		}
	}
	return Math.min(till, t + BUSY_MOST);
};
const BUSY_MOST = 600;
// (The ten of them, wherever they are: behind the line after a basket, say.)
const menAt = (
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
): Map<number, { team: Side; at: Pt }> | undefined => {
	const out = new Map<number, { team: Side; at: Pt }>();
	for (const pid of pids) {
		const tr = tl.tracks.get(pid);
		const at = tr && floorSpotOf(tr, t);
		if (!at) {
			return undefined;
		}
		out.set(pid, { team: tr.team, at });
	}
	return out;
};
export const withFloor = (
	tl: CourtTimeline & { from?: number },
	events: readonly RawEvent[],
	players: readonly CourtPlayer[],
	seed: number,
	nets?: Engine,
	// (The game's, for how its lines are worded - see finishOf.)
	gid: number | undefined = seed,
	// (How much its league shoots threes: learned/spacing.ts.)
	era?: number,
	// (Whom each defender has, from when each trip begins, in time order.)
	turns: readonly Turn[] = [],
	// (Who lines up on the lane, and when: see spliceFloor.)
	laneSets?: readonly LaneSet[],
): { played: [number, number][]; tried: number } => {
	const played: [number, number][] = [];
	const rated = new Map(players.map((p) => [p.pid, p.ratings]));
	// (As the director has it - the same line, the same game: a missed
	// jumper's or a miss in close's wording is the same either way.)
	const finishAt = (w: ShotWindow): Finish | undefined => {
		const e = w.res === undefined ? undefined : events[w.res];
		return e ? finishOf(e, gid, "male") : undefined;
	};
	// (How good a rebounder each is, for the glass - see glassGoes.ts.)
	const rebOf = (pid: number, key: RatingKey) =>
		key === "reb" || key === "jmp" ? levelOf(rated.get(pid), [key]) : undefined;
	// (Each next to the four of his own on the floor.)
	const legsWith =
		(ten: Map<number, { team: Side }>) =>
		(pid: number, job: Job): number => {
			const team = ten.get(pid)?.team;
			const five = [...ten.keys()].filter((p) => ten.get(p)!.team === team);
			return (
				1 +
				GLASS_GOES *
					legsOf(
						rated.get(pid),
						five.map((p) => rated.get(p)),
						job,
					)
			);
		};
	const lead = nets && isWhole(nets) ? TRIP_LEAD : LEARNED_LEAD;
	const short: ShortShot[] = [];
	const wins = (
		nets
			? [
					...shotWindows(tl, events, lead, true, LEARNED_LEAST, short),
					...lossWindows(tl, events, lead, LEARNED_LEAST, true).filter(
						learnedLoss,
					),
					...foulWindows(tl, events, lead, LEARNED_LEAST),
					...hornWindows(tl, events, lead, LEARNED_LEAST),
				]
			: [...shotWindows(tl, events), ...lossWindows(tl, events)]
	)
		.filter((w) => w.ta >= (tl.from ?? -Infinity))
		.sort((a, b) => a.ta - b.ta);
	// (The next trip the other way, if it begins before the floor next plays.)
	const tripAfter = (w: ShotWindow, n: number) => {
		const then = wins.slice(n + 1).find((x) => x.ta > w.release);
		const next = then?.ta;
		const turn = turns.find((x) => x.t > w.release - TURN_EARLY);
		return turn?.def === w.team &&
			turn.men.size === 5 &&
			turn.t < (next ?? Infinity)
			? {
					turn,
					next: next ?? Infinity,
					back:
						then && then.release - then.ta < SHORT_PLAY
							? then.release
							: (next ?? Infinity),
					plays: then !== undefined && then.team !== w.team,
					...(then
						? { shot: { by: then.shooter, t: then.release, at: then.at } }
						: {}),
					ratings: (pid: number) => rated.get(pid),
				}
			: undefined;
	};
	// (Each of the shots as the director has him come to it, for one the floor
	// does not play: see thereForIt.ts.)
	// (And the man who fouls him on it or blocks it: he is there for it too, and
	// was left 4 to 6 feet off the man he hit.)
	const runsTo = (release: number, ...men: (number | undefined)[]) =>
		men.flatMap((pid) => {
			const run = pid === undefined ? undefined : hisRunTo(tl, pid, release);
			return run ? [{ pid: pid!, release, run }] : [];
		});
	const runs = wins.map((w) =>
		nets && !w.lose && !w.letUp ? runsTo(w.release, w.shooter, w.cut?.on) : [],
	);
	const shortRuns = short
		.filter((s) => s.release > (tl.from ?? -Infinity))
		.sort((a, b) => a.release - b.release)
		.flatMap((s) => runsTo(s.release, s.shooter, s.on));
	const small = nets
		? smallWhistles(tl, events).flatMap(({ pid, release }) =>
				runsTo(release, pid),
			)
		: [];
	const areThere = (
		men: readonly { pid: number; release: number; run: HisRun }[],
	) => {
		for (const { pid, release, run } of men) {
			thereForIt(tl, pid, release, run, played.at(-1)?.[1] ?? -Infinity);
		}
	};
	const shortTill = (till: number) => {
		const n = shortRuns.findIndex((r) => r.release >= till);
		areThere(shortRuns.splice(0, n < 0 ? shortRuns.length : n));
		// (Not one the floor has played up to.)
		const since = played.at(-1)?.[1] ?? -Infinity;
		const k = small.findIndex((r) => r.release >= till);
		areThere(
			small
				.splice(0, k < 0 ? small.length : k)
				.filter((r) => r.release > since + LEAST_RUN),
		);
	};
	const picks = nets ? pickUpsOf(tl) : [];
	// (The next of them, where the floor has it on from the shot before it: from
	// when he has it, and until when he is at that.)
	let chained:
		| { win: ShotWindow; t: number; pids: readonly number[]; busy: number }
		| undefined;
	// (And all of it as it was before the floor went on from that shot: played
	// again from there, not on from it, where the next can't be. `alone`: the one
	// it does not go on from.)
	let back: { n: number; put: () => void } | undefined;
	let alone = -1;
	for (let n = 0; n < wins.length; n++) {
		const found = wins[n]!;
		const on = chained?.win === found ? chained : undefined;
		const before = chained;
		chained = undefined;
		// (Or from before it is thrown in, the ball dead.)
		let thrown =
			nets && isWhole(nets) && !on ? thrownInTo(tl, found) : undefined;
		let first: ShotWindow = on
			? { ...found, ta: on.t, chained: true }
			: thrown
				? { ...found, ta: thrown.t }
				: found;
		if (nets) {
			const was = back;
			const then = wins[n + 1];
			const goesOn = isWhole(nets) && then && !found.cut?.foul && n !== alone;
			if (goesOn) {
				const put = markOf(
					{ tl, turns, picks, shortRuns },
					NONE,
					first.ta - BACK_TO,
				);
				const { length } = played;
				back = {
					n,
					put: () => {
						put();
						played.length = length;
						chained = before;
					},
				};
			}
			thereToPickUp(tl, picks, first.ta, played.at(-1)?.[1] ?? -Infinity);
			shortTill(first.ta);
			// (From where it was found - or, with a window before it laid in
			// since, the ball in the air there now, or his dribble picked up,
			// from as soon after as it is in a man's hands to do with as he
			// likes: not left to the director.)
			const touches = touchesAt(events, tl.beats[first.beat]!.i);
			const from = () => {
				const ahead =
					first.letUp || on || thrown || touches
						? undefined
						: thrownAhead(tl, first, seed, (pid) =>
								levelOf(rated.get(pid), ["pss"]),
							);
				let ta =
					first.letUp?.t0 === first.ta
						? first.ta
						: learnedTa(ahead ? { ...first, ta: ahead.ta } : first);
				let ten =
					on || thrown ? menAt(tl, (on ?? thrown)!.pids, ta) : tenAt(tl, ta);
				let h = holderAt(tl, ta);
				while (
					!on &&
					!thrown &&
					(!ten || h === undefined || pickedUp(tl, ta)) &&
					ta + FRAME_MS <= first.release - LEARNED_LEAST
				) {
					ta += FRAME_MS;
					ten = tenAt(tl, ta);
					h = holderAt(tl, ta);
				}
				const got =
					ten &&
					h !== undefined &&
					!pickedUp(tl, ta) &&
					ta <= first.release - LEARNED_LEAST
						? learnedFrames(
								nets,
								tl,
								players,
								{ ...first, ta },
								ten,
								h,
								// (By the line it leads to: the same in whichever part.)
								seed * 1009 + tl.beats[first.beat]!.i,
								era,
								// (The trip it ends, begun by then if not by the time it is
								// laid from.)
								turns.findLast(
									(x) => x.t <= first.release && x.def !== first.team,
								),
								cameBy(events, tl.beats[first.beat]!.i),
								on ? { busy: on.busy } : thrown && { in: thrown.in },
								touches,
							)
						: undefined;
				return { ahead, ta, ten, got };
			};
			let it = from();
			if (on && !it.got && was?.n === n - 1) {
				was.put();
				alone = n - 1;
				n -= 2;
				continue;
			}
			// (Before it is thrown in it can't be played: from where it was.)
			if (thrown && !it.got) {
				thrown = undefined;
				first = found;
				it = from();
			}
			const { ahead, ta, ten, got } = it;
			// (Whom each of them has, for as long as it plays: see aims.ts.)
			for (const [pid, own] of got?.aims ?? []) {
				const tr = tl.tracks.get(pid);
				if (tr) {
					tr.aims = withAims(tr.aims, own, ta, first.release);
				}
			}
			if (first.letUp) {
				letsUp(
					tl,
					first,
					first.letUp,
					got ? ta : undefined,
					got?.frames,
					(pid) => levelOf(rated.get(pid), ["drb"]),
				);
				played.push([got ? ta : first.letUp.t0, first.letUp.t1]);
			} else if (got) {
				let by: OnFromShot | undefined;
				const till = spliceFloor(
					tl,
					{
						...first,
						ta,
						...(got.out ? { out: got.out } : {}),
						...(got.hisRun === undefined ? {} : { hisRun: got.hisRun }),
					},
					got.frames,
					(pid, key) => levelOf(rated.get(pid), [key]),
					first.cut ? undefined : finishAt(first),
					legsWith(ten!),
					laneSets,
					tripAfter(first, n),
					goesOn
						? (job) => {
								by = job;
								return playsOn(tl, first, then, job, short)
									? learnedAfter(
											nets,
											tl,
											players,
											first,
											job,
											seed * 1009 + tl.beats[first.beat]!.i + 499,
											turns.findLast(
												(x) => x.t <= first.release && x.def !== first.team,
											),
										)
									: undefined;
							}
						: undefined,
				);
				if (till !== undefined && then && by) {
					chained = {
						win: then,
						t: till,
						pids: by.pids,
						busy: busyTill(tl, by.by, till),
					};
				}
				beatsOnFloor(tl, ta, first.release, (pid) =>
					levelOf(rated.get(pid), ["drb"]),
				);
				if (got.post) {
					(tl.posts ??= []).push([first.shooter, first.release]);
				}
				played.push([ta, till ?? first.release]);
			} else {
				ahead?.undo();
				areThere(runs[n]!);
			}
			stagingBeat();
			continue;
		}
		const tryAt = (win: ShotWindow) => {
			const st = startOf(tl, players, win);
			return st
				? {
						win,
						r: resultOf(win),
						s: stage(st, seed * 1009 + win.beat, resultOf(win), EVERY),
					}
				: undefined;
		};
		let got = tryAt(first);
		// (Over sooner than the shot by more than a beat to settle into it:
		// the floor takes it up later - the man with it is not left bouncing
		// it where he stands, waiting.)
		const spare = got ? got.r.t - got.s.soonest - SLACK : 0;
		if (got && spare > 0) {
			for (
				let t = first.ta + Math.floor((spare * 1000) / START_STEP) * START_STEP;
				t <= first.release - LEAST && t > first.ta;
				t += START_STEP
			) {
				if (canStart(tl, liveBall(tl), first.team, t)) {
					got = tryAt({ ...first, ta: t }) ?? got;
					break;
				}
			}
		}
		if (!got) {
			continue;
		}
		const { win, r, s } = got;
		const up = s.w.shotUp;
		if (win.lose) {
			if (!lostRight(r, s.w, s.frames)) {
				continue;
			}
		} else if (
			!up ||
			up.by !== r.shooter ||
			Math.abs(up.t0 - r.t) > 0.1 ||
			Math.hypot(up.from.x - r.at.x, up.from.y - r.at.y) > SPOT_OFF
		) {
			continue;
		}
		spliceFloor(tl, win, s.frames, rebOf, finishAt(win), undefined, laneSets);
		played.push([win.ta, win.release]);
	}
	thereToPickUp(tl, picks, Infinity, played.at(-1)?.[1] ?? -Infinity);
	shortTill(Infinity);
	return { played, tried: wins.length };
};
// A turnover as the game has it: the thief with it on the tick, off a
// pass he got to (not one flown on to him) - or, kept, still in the hands
// of the man who loses it, nobody's shot up first.
const lostRight = (
	r: Result,
	w: {
		shotUp?: { t0: number };
		landed?: { pid: number; t: number; gap: number };
	},
	frames: TapeFrame[],
): boolean => {
	const lose = r.lose!;
	if (w.shotUp && w.shotUp.t0 <= lose.by) {
		return false;
	}
	if (lose.how === "keep") {
		// (In his hands there - and the man in on it there too - where the
		// director takes it on from.)
		const f = frames.findLast((q) => q.t <= lose.by * 1000 + 1);
		const near = (pid: number, at: Pt | undefined, most: number) => {
			const q = f?.p.find((x) => x[0] === pid);
			return !!q && !!at && Math.hypot(q[1] - at.x, q[2] - at.y) <= most;
		};
		// (And as near him as the director has him: in on him, not a
		// stride off.)
		const q = f?.p.find((x) => x[0] === r.shooter);
		const o = lose.on ? f?.p.find((x) => x[0] === lose.on!.pid) : undefined;
		const apart =
			!lose.on ||
			(!!q &&
				!!o &&
				!!r.at &&
				Math.abs(
					Math.hypot(o[1] - q[1], o[2] - q[2]) -
						Math.hypot(lose.on.at.x - r.at.x, lose.on.at.y - r.at.y),
				) <= ON_APART);
		return (
			f?.b[3] === r.shooter &&
			near(r.shooter, r.at, KEEP_OFF) &&
			(!lose.on || near(lose.on.pid, lose.on.at, ON_OFF)) &&
			apart
		);
	}
	const c = w.landed;
	return (
		c !== undefined &&
		c.pid === lose.thief &&
		Math.abs(c.t - lose.by) <= LOSE_OFF &&
		c.gap <= LOSE_GAP
	);
};
const LOSE_OFF = 0.15;
const LOSE_GAP = 2.5;
const KEEP_OFF = 4;
const ON_OFF = 3.5;
const ON_APART = 2;
// (Let go no farther than this from where the game has it, feet. A beat to
// settle into it, s.)
const SPOT_OFF = 2;
const SLACK = 1;
