// THE TEN ON THE FLOOR, STEPPED (see tools/court3d-tape/SIM.md).
//
// The director lays out the game - every line acted out, every man's runs
// and what he does on them. This takes that, and moves every man the way a
// man moves: a step at a time (STEP_MS), no quicker to get going, turn or
// pull up than a man can (see motion.ts), following where the play wants
// him - and exactly where it has him whenever he is doing something there
// (an act: a shot, a pass, a catch, a screen...), so every moment of the
// play is where and when it was. Out come the same tracks the court reads.
//
// This first step only follows the director's own runs: the picture is the
// one it laid out, less what no man could do (a lurch, a corner turned on
// the spot at a run). What each man wants comes next, a part at a time.

import {
	handlerAt,
	leftOdds,
	calledFor,
	moveFor,
	type HandlerAt,
} from "./learned/dribbleMoves.ts";
import { steerAlong } from "./routeSteering.ts";
import { OVER_HALF, PULLS_UP_FROM, pullUpShort } from "./rules.ts";
import { wonBy } from "./runOut.ts";
import type { BallSeg, CourtTimeline, Move, Sep, Track } from "./director.ts";
import {
	beatClock,
	beatsAt,
	beatTime,
	CROSS_RATE,
	crossMs,
	dribbleStart,
	liveDribble,
	otherHand,
	rateOf,
} from "./dribbleClock.ts";
import {
	asideTo,
	DOWN,
	floorSpotOf,
	floorSpotTo,
	forgetTurns,
	runSpotOf,
	SEP_MS,
	whileStill,
} from "./evaluate.ts";
import { bounceSpot, type DribbleMove, type Hand } from "./poses.ts";
import {
	COURT_H,
	COURT_W,
	depthOf,
	inPlay,
	inPlayX,
	inPlayY,
	rimX,
	type Pt,
} from "./geometry.ts";
import { RIM_INSET } from "../courtSpots.ts";
import { alongShape, pushFrom, runShape } from "./motion.ts";
import { stagingBeat, stagingTick } from "./stagingTick.ts";
import { StepRows } from "./stepRows.ts";
import { sameCos } from "./sameMath.ts";
import { PUT_MS, withinShot } from "./withinShot.ts";
import {
	type Attacking,
	type Defending,
	defendTogether,
	type Wanted,
} from "./possession/loop.ts";

export const STEP_MS = 50;

const unitVec = (a: Pt, b: Pt): Pt => {
	const d = Math.hypot(b.x - a.x, b.y - a.y) || 1;
	return { x: (b.x - a.x) / d, y: (b.y - a.y) / d };
};

// A number from 0 to 1 from two others, the same every time (every device
// stepping the same game the same way).
export const hash01 = (a: number, b: number): number => {
	let h = Math.imul(a | 0, 0x9e3779b1) ^ Math.imul(b | 0, 0x85ebca77);
	h = Math.imul(h ^ (h >>> 15), 0x2c1b3c6d);
	h = Math.imul(h ^ (h >>> 12), 0x297a2d39);
	return ((h ^ (h >>> 15)) >>> 0) / 4294967296;
};
// How hard he can pull up or turn (feet a second, a second) - the same
// braking motion.ts has him pulling up with, a touch over.
const BRAKE = 24;
const TURN = 26;
// How far ahead (s) he steers at where the play will have him - the time it
// takes him to pull up, within these - and how much faster (feet a second)
// than the play is going he goes to catch up with it.
const LOOK_LEAST = 0.2;
const LOOK_MOST = 1.2;
const CATCH_UP = 5;
// Doing something where the play has him (an act), he is eased onto it
// over this long before (ms) ...
const ONTO_MS = 500;
// (... the gap to it closed this long (ms) before it starts: on it, going
// as it goes, for the last of it.)
const ONTO_SETTLE = 100;
// (Further off it than that would take, sooner: over as long as it takes
// at this much quicker than he is going (feet a second), up to this long.)
const ONTO_PACE = 2;
const ONTO_MOST = 1200;
// (Pulling up into it no harder than this, feet a second a second.)
const ONTO_BRAKE = 40;
// ... and easing up into it over as long as this before (ms), pulling up
// no harder than this (feet a second, a second).
const ARRIVE_MS = 1500;
const EASE_UP = 14;
// Waiting a beat to react, only with this long (ms) still to spare before
// something of his.
const REACT_ROOM = 1500;
// How long a man takes to react, setting off (ms): from one end to the
// other, his own each time.
const REACT_MS: [number, number] = [60, 320];
// Through the stretches the picture hurries past (see `skip`) - free
// throws, substitutions, timeouts, the ball dead, the walk up the floor -
// he is not stepped: he simply goes after wherever he wants to be (the
// play's spot, and his own way of getting there - round the line, getting
// open, working his man), no harder than a man gets going and no faster
// than he runs - the rest of what stepping weighs left out. From this
// long (ms) into it, once the picture is well up to speed (see fastAt), to
// this long before it plays at its pace again, so by then he is going as
// stepped men go. (Only a stretch left this long, ms, once those are taken
// off it: stepping the rest is no saving.) More than half a game is
// hurried: stepping it was a good part of the time a game takes to get
// ready, on a phone several seconds.
const SKIP_ENTER_MS = 1000;
const SKIP_RESUME_MS = 4000;
const SKIP_LEAST_MS = 1500;
// (Catching up on where he wants to be over about this long, s - getting
// going or pulling up no harder than this, feet a second a second.)
const SKIP_SETTLE = 0.3;
const SKIP_ACCEL = 30;
const REACT_PACE = 8;
// (Seeing it this far (ms) ahead.)
const REACT_SEE = 150;
// (From this long before a shot leaves his hand (ms) to this long after it
// comes down off the rim, no beat to it: see stepTimeline.)
const SHOT_BEFORE = 300;
// (Nor for this long (ms) from when a man wins the ball off the other team, for
// him.)
const WON_MS = 1500;
const SHOT_AFTER = 1500;
// Fastest anybody goes (feet a second).
const TOP = 30;
// Short of where the play has him as something of his starts (feet a
// second): onto it this much faster than it has him going - over a step
// or three, not a hop.
const HELD_CATCH = 10;
// ... and eased onto it before then, got up to over a few steps (ft/s²): no
// lunge at it in one.
const HELD_PUSH = 80;
// How fast (feet a second), the play having him going at `w` and he at `v`.
const catchUpTo = (w: number, v: number) =>
	Math.min(
		TOP,
		Math.max(w, Math.min(w + HELD_CATCH, v + (HELD_PUSH * STEP_MS) / 1000)),
	);
// A path laid down as straight runs where it bends no more than this
// (feet).
const KNOT_TOL = 0.4;
const KNOT_PINNED = 0.02;
// ... each no longer than this (ms), its pace not changing back and forth
// by more than this (feet a second) along it.
const RUN_MOST = 1500;
const PACE_NOISE = 0.25;
// Under this pace (feet a second) he is stood.
const STILL = 0.2;
// (No further apart than this, feet: the same spot.)
const SAME_SPOT = 0.05;
// (The new possession sim's men, stepped a twentieth of a second at a
// time: going no quicker than this (feet a second) the whole while, and
// getting no further than this pace over all of it, no more than this far
// (feet) - an inch here, an inch there - he is stood, his feet let be, not
// a step taken for every inch: laid as one run from still to still, the
// way the court reads a man stood (see rawSpotAt in evaluate.ts).)
// (And for this long at least, ms: a moment's slowing between two runs is
// still him on his way.)
const CREEP = 1;
const CREEP_ALONG = 0.4;
const CREEP_FAR = 1;
const CREEP_MS = 400;
// Seeing nothing ahead, he still sees where he will be stood this long
// (ms) from now - and pulls up for it at this share of all he has.
const STOP_SEE = 500;
const STOP_SHARE = 1;
// (Running at him, that is - going faster than this, feet a second: not
// sliding with his man.)
const STOP_FAST = 8;
// Over a line the play has him inside, drawn back in no faster than this
// (feet a second).
const LINE_PULL = 4;
// Pulling up to stand somewhere: as evenly as this (feet a second, a
// second), and set there within this far of it (feet) going no faster than
// this (feet a second).
const SET_BRAKE = 12;
const SET_AT = 0.04;
const SET_PACE = 0.8;
// A corner in his way: the way in and the way out over this long (ms)
// either side, each at least this far (feet), turned through more than
// this (the cosine between them) - a cut, not a bend: he runs it to the
// corner, plants, and goes, no faster through it than CORNER_PACE (feet a
// second) times how little it turns (see cornersOf).
const CORNER_MS = 300;
const CORNER_LEAST = 1.5;
const CORNER_COS = 0.5;
const CORNER_PACE = 12;
// (At the corner, within this (feet), or this long (ms) after the play
// was there, he is round it.)
const CORNER_AT = 0.6;
const CORNER_LATE = 400;

export type Sample = {
	t: number;
	x: number;
	y: number;
	vx: number;
	vy: number;
};

// (Of the game, what stepping it goes by.)
type Stepped = Pick<
	CourtTimeline,
	"tracks" | "ball" | "poss" | "cuts" | "beats" | "end" | "letUp"
> & { joins?: Joins };

// WHERE ONE PART OF A GAME CHANGES OVER TO THE NEXT WITH THE BALL IN PLAY
// (see parts.ts's A LIVE JOIN): when, on the beat, and where the play has
// each man on the floor then - the same for both parts, laid before either
// has done anything with it. Each is stepped to be there right then: the
// part before on his way over the last JOIN_EASE ms - and, whatever else has
// him a long way off it, in good time (see meetAtJoins) - no further on than
// JOIN_ON past it; the part after from there on - laid as the play has him
// for JOIN_LEAD ms before it, for whatever reads how he was going.
// (`hand`: the one the play has the man dribbling it then dribble it in.)
export type Join = {
	t: number;
	at: ReadonlyMap<number, JoinSpot>;
	hand: Hand | undefined;
	// (Nothing left of the lines before it to be anywhere for from here on,
	// nor the picture cutting: as soon as anybody sets off for it.)
	since: number;
};
// (And how fast he is going, feet a second.)
export type JoinSpot = { x: number; y: number; vx: number; vy: number };
export type Joins = { from?: Join; to?: Join };
export const JOIN_LEAD = 2500;
export const JOIN_ON = 1000;
// Each man stepped from this long (ms) before the first move he has.
export const STEPPED_FROM = 1000;
const JOIN_EASE = 1500;
// When something of his is going on - his acts, the picture's cuts - as
// stretches of time.
export type Spans = {
	// Whether any of them is going on between t0 and t1.
	hit: (t0: number, t1: number) => boolean;
	// When the next one begins, from t on.
	next: (t: number) => number;
	// When the last one before t was over (t, in one).
	last: (t: number) => number;
};
const spansAt = (list: (readonly [number, number])[]): Spans => {
	// (One list of stretches, run together where they meet - each found by
	// halving.)
	const spans: [number, number][] = [];
	for (const [a, b] of [...list].sort((x, y) => x[0] - y[0])) {
		const last = spans.at(-1);
		if (last && a <= last[1]) {
			last[1] = Math.max(last[1], b);
		} else {
			spans.push([a, b]);
		}
	}
	// (The first beginning at t or after.)
	const from = (t: number) => {
		let lo = 0;
		let hi = spans.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (spans[mid]![0] < t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo;
	};
	return {
		hit: (t0, t1) => {
			const k = from(t1) - 1;
			return k >= 0 && spans[k]![1] > t0;
		},
		next: (t) => spans[from(t)]?.[0] ?? Infinity,
		last: (t) => {
			const k = from(t) - 1;
			return k < 0 ? -Infinity : Math.min(t, spans[k]![1]);
		},
	};
};

// The moments the picture cuts (see withinShot.ts) - each in one step, the one
// that begins with it or before it and ends after: he is put where the next
// shot has him once, and goes on from there on his own legs.
const CUT_NOW = 1e-6;
export const cutSpans = (cuts: readonly number[]): Spans =>
	spansAt(cuts.map((c) => [c, c + CUT_NOW] as const));

// Where the play wants a man at t, written into `out` - false where he is
// nowhere on the floor then. (Numbers, not a spot made each time it is
// asked: it is asked of every man many times a step - see follow, and
// follow.ts. A caller after two at once asks each into its own.)
export type WantTo = (t: number, out: Pt) => boolean;
// (A way given as spots, asked as numbers.)
export const wantFrom =
	(f: (t: number) => Pt | undefined): WantTo =>
	(t, out) => {
		const p = f(t);
		if (!p) {
			return false;
		}
		out.x = p.x;
		out.y = p.y;
		return true;
	};

// Where a way turns hard - a cut - between t0 and t1: when the play has
// him at the corner, where it is, and how hard it turns (the cosine).
type Corner = { t: number; at: Pt; cos: number };
// (Where the play has him each step of it, x then y, and whether it has him
// anywhere: one row, grown as it needs to be - nothing made a step.)
let cornerXY = new Float64Array(512);
let cornerOn = new Uint8Array(256);
const cornerSpot: Pt = { x: 0, y: 0 };
const cornersOf = (
	want: WantTo,
	t0: number,
	t1: number,
	// (Put somewhere else as the picture cuts: no turn of his.)
	cut: Spans,
): Corner[] => {
	const k = Math.round(CORNER_MS / STEP_MS);
	const from = t0 - CORNER_MS;
	let n = 0;
	for (let t = from; t <= t1 + CORNER_MS; t += STEP_MS) {
		if (n === cornerOn.length) {
			const xy = new Float64Array(4 * n);
			xy.set(cornerXY);
			cornerXY = xy;
			const on = new Uint8Array(2 * n);
			on.set(cornerOn);
			cornerOn = on;
		}
		if (want(t, cornerSpot)) {
			cornerXY[2 * n] = cornerSpot.x;
			cornerXY[2 * n + 1] = cornerSpot.y;
			cornerOn[n] = 1;
		} else {
			cornerOn[n] = 0;
		}
		n += 1;
	}
	const xy = cornerXY;
	const on = cornerOn;
	const out: Corner[] = [];
	let best: Corner | undefined;
	for (let i = k; i + k < n; i++) {
		const a = i - k;
		const b = i + k;
		let cos = 1;
		if (
			on[a] === 1 &&
			on[i] === 1 &&
			on[b] === 1 &&
			!cut.hit(from + a * STEP_MS, from + b * STEP_MS)
		) {
			const ix = xy[2 * i]! - xy[2 * a]!;
			const iy = xy[2 * i + 1]! - xy[2 * a + 1]!;
			const ox = xy[2 * b]! - xy[2 * i]!;
			const oy = xy[2 * b + 1]! - xy[2 * i + 1]!;
			const li = Math.hypot(ix, iy);
			const lo = Math.hypot(ox, oy);
			if (li >= CORNER_LEAST && lo >= CORNER_LEAST) {
				cos = (ix * ox + iy * oy) / (li * lo);
			}
		}
		if (cos < CORNER_COS) {
			if (!best || cos < best.cos) {
				best = {
					t: from + i * STEP_MS,
					at: { x: xy[2 * i]!, y: xy[2 * i + 1]! },
					cos,
				};
			}
		} else if (best) {
			out.push(best);
			best = undefined;
		}
	}
	if (best) {
		out.push(best);
	}
	return out;
};

// How fast he is to be going across the floor, or along it, at p on a floor
// this long that way: as fast as he wants, c, but at a line no faster than he
// can pull up LINE_ROOM inside it - unless the play has him nearer it than
// that himself, now or a moment from now (to throw it in, coming on).
const LINE_ROOM = 1.2;
const LINE_BRAKE = 0.7;
const insideLines = (
	p: number,
	c: number,
	now: number,
	soon: number,
	size: number,
): number => {
	const most = c > 0 ? Math.max(now, soon) : size - Math.min(now, soon);
	if (most > size - LINE_ROOM) {
		return c;
	}
	const room = (c > 0 ? size - p : p) - LINE_ROOM;
	const v = Math.sqrt(2 * BRAKE * LINE_BRAKE * Math.max(0, room));
	return Math.max(-v, Math.min(v, c));
};

// One man, stepped: where he is every STEP_MS from t0 to t1, following
// `want`: as near on it as he can be whenever `held`, and on it outright
// whenever the picture `cut`s.
// (Where the play has him, each of what a step asks of it in its own: see
// WantTo. One lot for all - one man stepped at a time.)
const fW: Pt = { x: 0, y: 0 };
const fAhead: Pt = { x: 0, y: 0 };
const fL: Pt = { x: 0, y: 0 };
const fL1: Pt = { x: 0, y: 0 };
const fAim: Pt = { x: 0, y: 0 };
const fSoon: Pt = { x: 0, y: 0 };
const fQ: Pt = { x: 0, y: 0 };
const fQ1: Pt = { x: 0, y: 0 };
export const follow = (
	wanted: WantTo,
	t0: number,
	t1: number,
	// Doing something there: on it, eased onto it over the moment before.
	held: Spans,
	// The picture cutting: wherever the play has him, then and there.
	cut: Spans = spansAt([]),
	// How long he takes to react (ms), setting off from standing at t: each
	// man in his own time, not all of them at once.
	lagAt: (t: number) => number = () => 0,
	// How far ahead (s) he can see where the play has him at t: none, for
	// a man reacting to another (he goes where the play has him now - it has
	// him reacting already: see mark in director.ts).
	seeAt: (t: number) => number = () => LOOK_MOST,
	// When there is no beat to it: everybody going for the shot as the play
	// has them going (see stepTimeline).
	sharp: Spans = spansAt([]),
	// Where he was the step before, and how he was going - carried on from
	// there (not put where the play has him to start with).
	before?: Sample,
	// With the ball over half court, or about to be: the baseline he attacks -
	// he pulls up short of the line (rules.ts).
	overAt?: (t: number) => number | undefined,
): Sample[] => {
	const out: Sample[] = [];
	const shot = withinShot(wanted, cut);
	const { want } = shot;
	let p: Pt | undefined = before && { x: before.x, y: before.y };
	let vx = before?.vx ?? 0;
	let vy = before?.vy ?? 0;
	// (When the play set him off from standing, and how long he takes.)
	let off: { t: number; lag: number } | undefined;
	const dt = STEP_MS / 1000;
	// (Where he is wanted next step, kept for the step after.)
	let W = fW;
	let ahead = fAhead;
	let hasAhead = want(t0, ahead);
	// (Being eased onto the play for something of his: when it starts, and
	// over how long.)
	let onto: { due: number; window: number } | undefined;
	// (The cuts in his way, and the next he is coming to.)
	const corners = cornersOf(wanted, t0, t1, cut);
	let ci = 0;
	for (let t = t0; t <= t1; t += STEP_MS) {
		shot.from(t);
		const next = W;
		W = ahead;
		ahead = next;
		// (Just after a cut: not where the last shot left him.)
		const hasW = cut.hit(t - STEP_MS, t) ? want(t, W) : hasAhead;
		hasAhead = want(t + STEP_MS, ahead);
		if (!hasW) {
			p = undefined;
			continue;
		}
		const W1 = hasAhead ? ahead : W;
		const wx = (W1.x - W.x) / dt;
		const wy = (W1.y - W.y) / dt;
		if (p && held.hit(t - STEP_MS, t) && !cut.hit(t - STEP_MS, t)) {
			// (Still short of it as it starts - something of his starting
			// sooner than he could be eased onto it: on to it, no faster than
			// the play has him going and HELD_CATCH more, nor than he can get
			// going to or anybody goes - not put there.)
			const gx = W.x - p.x;
			const gy = W.y - p.y;
			const g = Math.hypot(gx, gy);
			const most = catchUpTo(Math.hypot(wx, wy), Math.hypot(vx, vy)) * dt;
			if (g > most) {
				vx = (gx / g) * (most / dt);
				vy = (gy / g) * (most / dt);
				p = { x: p.x + vx * dt, y: p.y + vy * dt };
				out.push({ t, x: p.x, y: p.y, vx, vy });
				continue;
			}
		}
		// (However far from him the play suddenly wants him, he goes there on
		// his own legs: he is only ever put anywhere as the picture cuts, or
		// as he comes on.)
		if (!p || held.hit(t - STEP_MS, t) || cut.hit(t - STEP_MS, t)) {
			// (Where the play has him, as fast as it has him going.)
			p = { ...W };
			vx = wx;
			vy = wy;
			out.push({ t, x: p.x, y: p.y, vx, vy });
			continue;
		}
		// Where he wants to be going: at where the play will have him a
		// moment from now - as far ahead as it takes him to pull up at the
		// pace he is going, so a turn or a stop coming is one he sees coming
		// - and no faster than a little quicker than the play has him going.
		const v0 = Math.hypot(vx, vy);
		// (Stood, and the play not yet sending him anywhere, he waits for it:
		// no setting off ahead of it.)
		const see = seeAt(t);
		const look =
			see <= 0 || (v0 < 1 && Math.hypot(wx, wy) < 0.5)
				? 0
				: Math.max(LOOK_LEAST, Math.min(LOOK_MOST, see, (v0 / BRAKE) * 0.9));
		let L: Pt = look > 0 && want(t + look * 1000, fL) ? fL : W;
		let L1: Pt =
			look > 0
				? want(t + look * 1000 + STEP_MS, fL1)
					? fL1
					: L
				: hasAhead
					? ahead
					: W;
		let reach = Math.max(look, LOOK_LEAST);
		// A cut coming up in that: not round it - to the corner, and through
		// it no faster than he can turn it.
		while (
			ci < corners.length &&
			(Math.hypot(corners[ci]!.at.x - p.x, corners[ci]!.at.y - p.y) <
				CORNER_AT ||
				t > corners[ci]!.t + CORNER_LATE)
		) {
			ci += 1;
		}
		let plant = TOP;
		const C = corners[ci];
		const turns =
			C !== undefined && look > 0 && C.t < t + look * 1000 && !cut.hit(t, C.t);
		if (turns) {
			L = C.at;
			L1 = C.at;
			reach = Math.max(LOOK_LEAST, (C.t - t) / 1000);
			plant =
				Math.max(2, CORNER_PACE * (0.5 + C.cos)) +
				Math.sqrt(2 * BRAKE * Math.hypot(C.at.x - p.x, C.at.y - p.y));
		}
		const aim =
			look > 0 && !turns && !cut.hit(t, t + look * 1000)
				? steerAlong(want, t, W, L, look, TURN, fAim)
				: L;
		let cx = (aim.x - p.x) / reach + (look > 0 ? 0 : wx);
		let cy = (aim.y - p.y) / reach + (look > 0 ? 0 : wy);
		const lv = Math.hypot(L1.x - L.x, L1.y - L.y) / dt;
		// Where he is going to stand: pulled up into it evenly, and set -
		// not crept up on.
		const stop = lv < STILL && Math.hypot(wx, wy) < 0.5;
		const toStop = Math.hypot(L.x - p.x, L.y - p.y);
		if (stop && toStop > 1e-6) {
			const sv = Math.min(
				Math.hypot(cx, cy) + 1,
				Math.sqrt(2 * SET_BRAKE * toStop),
			);
			cx = ((L.x - p.x) / toStop) * sv;
			cy = ((L.y - p.y) / toStop) * sv;
		}
		{
			const most = Math.min(plant, Math.max(lv, Math.hypot(wx, wy)) + CATCH_UP);
			const cv = Math.hypot(cx, cy);
			if (cv > most) {
				cx *= most / cv;
				cy *= most / cv;
			}
		}
		// Stood, and the play sets him off: a beat to react first - his own
		// - unless something of his is coming up soon that he has to be in
		// time for.
		const due0 = shot.next(held, t);
		// (How fast the play has him going over the moment to come: setting
		// off, it eases him in - the first step of it is not yet going.)
		const soon = want(t + REACT_SEE, fSoon) ? fSoon : W;
		const going = Math.max(
			Math.hypot(wx, wy),
			(Math.hypot(soon.x - W.x, soon.y - W.y) * 1000) / REACT_SEE,
		);
		if (Math.hypot(vx, vy) < 1 && going > 0.5) {
			if (!off) {
				// (Sent off flat out, he goes the quicker: his beat to react
				// shorter the faster the play has him going.)
				// (Stood out of bounds - he has just taken it in, or is coming
				// on: nothing to react to - he goes with the play.)
				const out = p.x < 0 || p.x > COURT_W || p.y < 0 || p.y > COURT_H;
				const lag =
					out || sharp.hit(t, t + 1)
						? 0
						: lagAt(t) * Math.min(1, REACT_PACE / Math.max(going, 2));
				// (Counted from when the play really has him going - seen
				// coming, he is stood still till then all the same.)
				const from = Math.hypot(wx, wy) > 0.5 ? t : t + REACT_SEE;
				off =
					due0 - from > lag + REACT_ROOM
						? { t: from, lag }
						: { t: from, lag: 0 };
			}
		} else if (going < 0.5) {
			off = undefined;
		}
		if (off && t - off.t < off.lag) {
			cx = 0;
			cy = 0;
		}
		// Something of his coming up where the play has him: he sees it
		// coming and is easing up into it in time - no faster, with the room
		// left, than he can comfortably pull up to the pace he does it at.
		let cap = TOP;
		const due = shot.next(held, t);
		if (due - t < ARRIVE_MS) {
			const Q = fQ;
			const Q1 = fQ1;
			if (want(due, Q) && want(due + STEP_MS, Q1)) {
				const qv = Math.hypot(Q1.x - Q.x, Q1.y - Q.y) / dt;
				cap = Math.min(
					cap,
					qv + Math.sqrt(2 * EASE_UP * Math.hypot(Q.x - p.x, Q.y - p.y)),
				);
			}
		}
		// Going where the play has him now, seeing none of it ahead (see
		// seeAt) - but where it stands him a moment from now, he sees that
		// coming: no faster than he can pull up there (a closeout, chopping
		// his feet - not run past it and back).
		if (see <= 0 && v0 > STOP_FAST) {
			const F = fQ;
			const F1 = fQ1;
			if (
				want(t + STOP_SEE, F) &&
				want(t + STOP_SEE + STEP_MS, F1) &&
				Math.hypot(F1.x - F.x, F1.y - F.y) / dt < STILL
			) {
				cap = Math.min(
					cap,
					Math.sqrt(2 * BRAKE * STOP_SHARE * Math.hypot(F.x - p.x, F.y - p.y)),
				);
			}
		}
		const c = Math.hypot(cx, cy);
		if (c > cap) {
			cx *= cap / c;
			cy *= cap / c;
		}
		// The lines of the floor he sees coming too: at one no faster than he
		// can pull up inside it - if the play keeps him inside.
		cx = insideLines(p.x, cx, W.x, L.x, COURT_W);
		cy = insideLines(p.y, cy, W.y, L.y, COURT_H);
		// No quicker than his legs: speeding up as hard as he still can at
		// the pace he is going, pulling up and turning as hard as a man can.
		let ax = (cx - vx) / dt;
		let ay = (cy - vy) / dt;
		const v = Math.hypot(vx, vy);
		const ux = v > 1e-6 ? vx / v : 0;
		const uy = v > 1e-6 ? vy / v : 0;
		let along = v > 1e-6 ? ax * ux + ay * uy : Math.hypot(ax, ay);
		let side = v > 1e-6 ? -ax * uy + ay * ux : 0;
		const fx =
			v > 1e-6 ? ux : Math.hypot(ax, ay) > 1e-9 ? ax / Math.hypot(ax, ay) : 0;
		const fy =
			v > 1e-6 ? uy : Math.hypot(ax, ay) > 1e-9 ? ay / Math.hypot(ax, ay) : 0;
		along = Math.max(-BRAKE, Math.min(pushFrom(v), along));
		side = Math.max(-TURN, Math.min(TURN, side));
		ax = fx * along - fy * side;
		ay = fy * along + fx * side;
		vx += ax * dt;
		vy += ay * dt;
		// Something of his coming up: eased onto where the play has him for
		// it, there as it starts - his pace bent round to what gets him there
		// then, more and more of it as it comes. (As much sooner as he is
		// further off it - no more than ONTO_PACE quicker than he was going
		// - and once begun for it, kept to.)
		// (How far off it he is: where the play has him, against where he
		// would be going on as it goes - the step it takes this step no gap.)
		const gx = W.x - wx * dt - p.x;
		const gy = W.y - wy * dt - p.y;
		if (onto?.due !== due) {
			const window = Math.min(
				ONTO_MOST,
				Math.max(ONTO_MS, (Math.hypot(gx, gy) / ONTO_PACE) * 1000),
			);
			onto = due - t < window ? { due, window } : undefined;
		}
		if (onto) {
			const rem = Math.max(0, due - t - ONTO_SETTLE) / 1000 + dt;
			const u = 1 - Math.max(0, due - t) / onto.window;
			const k = u * u * (3 - 2 * u);
			// (Back onto the play's own way there - going as it goes, pulling
			// up as it does, the gap to it closed by then - not on at
			// whatever pace gets him to the spot and stopped dead as it
			// starts.)
			let tx = wx + (2 * gx) / rem;
			let ty = wy + (2 * gy) / rem;
			// (No quicker than he can pull up from to the pace the play has
			// him going there as it starts: the play pulling up to stand for
			// it, he is not hurried on past its pace to then stop dead.)
			const Q = fQ;
			const Q1 = fQ1;
			if (want(due, Q) && want(due + STEP_MS, Q1)) {
				const qv = Math.hypot(Q1.x - Q.x, Q1.y - Q.y) / dt;
				// (Nor faster than anybody goes, or than he can get going to by
				// then: what is left of it made up as it starts - see
				// HELD_CATCH.)
				const most = Math.min(
					Math.min(TOP, Math.max(qv, Math.hypot(wx, wy), v + HELD_PUSH * dt)),
					Math.sqrt(
						qv * qv + 2 * ONTO_BRAKE * Math.hypot(Q.x - p.x, Q.y - p.y),
					),
				);
				const tv = Math.hypot(tx, ty);
				if (tv > most) {
					tx *= most / tv;
					ty *= most / tv;
				}
			}
			vx += (tx - vx) * k;
			vy += (ty - vy) * k;
		}
		p = { x: p.x + vx * dt, y: p.y + vy * dt };
		// Wanted inside the lines and over one: drawn back in, a step at a
		// time - never put there.
		if (W.x >= 0 && W.x <= COURT_W && W.y >= 0 && W.y <= COURT_H) {
			const ix = Math.min(COURT_W, Math.max(0, p.x));
			const iy = Math.min(COURT_H, Math.max(0, p.y));
			const over = Math.hypot(ix - p.x, iy - p.y);
			if (over > 0) {
				const k = Math.min(1, (LINE_PULL * dt) / over);
				p = { x: p.x + (ix - p.x) * k, y: p.y + (iy - p.y) * k };
			}
		}
		if (
			stop &&
			Math.hypot(L.x - p.x, L.y - p.y) < SET_AT &&
			Math.hypot(vx, vy) < SET_PACE
		) {
			p = { x: L.x, y: L.y };
			vx = 0;
			vy = 0;
		}
		const base = overAt?.(t);
		if (base !== undefined) {
			const q = { x: p.x, vx };
			pullUpShort(q, p.x - vx * dt, out.at(-1)?.vx ?? vx, base, dt);
			p = { x: q.x, y: p.y };
			vx = q.vx;
		}
		out.push({ t, x: p.x, y: p.y, vx, vy });
	}
	return out;
};

// From sample i, on to where he next stands, as one run the way the court
// runs one (see runShape): where it stands him, if the way there is
// straight and the court's run has him within a hair of every step of it
// - otherwise i.
const WHOLE_ALONG = 0.4;
const WHOLE_MOST = 3000;
const wholeRun = (
	s: Sample[],
	i: number,
	pinned: Spans,
	// (For each sample, the next he stands at or is put at - see toMoves.)
	stand: Int32Array,
	putAt: (k: number) => boolean,
): number => {
	const a = s[i]!;
	const e = stand[i]!;
	if (e >= s.length || e - i < 3 || s[e]!.t - a.t > WHOLE_MOST || putAt(e)) {
		return i;
	}
	const b = s[e]!;
	const L = Math.hypot(b.x - a.x, b.y - a.y);
	if (L < 0.05) {
		return i;
	}
	const tol = pinned.hit(a.t, b.t) ? KNOT_PINNED : KNOT_TOL;
	const tolAlong = pinned.hit(a.t, b.t) ? KNOT_PINNED : WHOLE_ALONG;
	const ux = (b.x - a.x) / L;
	const uy = (b.y - a.y) / L;
	// (Straight, first - cheap - then as the court would run it.)
	for (let k = i + 1; k < e; k++) {
		const q = s[k]!;
		if (Math.abs((q.x - a.x) * uy - (q.y - a.y) * ux) > tol) {
			return i;
		}
	}
	const v0 = Math.hypot(a.vx, a.vy);
	const shape = runShape(L, (b.t - a.t) / 1000, v0 < STILL ? 0 : v0, 0);
	for (let k = i + 1; k < e; k++) {
		const q = s[k]!;
		const along = (q.x - a.x) * ux + (q.y - a.y) * uy;
		if (Math.abs(along - alongShape(shape, (q.t - a.t) / 1000)) > tolAlong) {
			return i;
		}
	}
	return e;
};

// The samples as runs: a knot wherever the way bends, or his pace changes,
// more than a hair - each run with his pace at either end of it.
export const toMoves = (
	s: Sample[],
	animAt: (t: number) => Pick<Move, "anim" | "face"> | undefined,
	// (Where the play has him doing something: laid down to the step.)
	pinned: Spans = spansAt([]),
	// (The new possession sim's men: creeping laid as stood - see CREEP.)
	calm = false,
	// (How far off a straight run his steps may bend and it still be one,
	// feet - see KNOT_TOL: the see-and-decide floor's men, whose ways curve,
	// laid as they went.)
	knotTol = KNOT_TOL,
	// (The picture's cuts: put where the next shot has him as it cuts, not
	// on his first step after it.)
	cut?: Spans,
): Move[] => {
	const moves: Move[] = [];
	const pace = (q: Sample) => Math.hypot(q.vx, q.vy);
	// (Put at sample k, not run to it from the one before: back on the floor
	// after a gap, or the picture cut between them.)
	const putAt = (k: number): boolean =>
		s[k]!.t - s[k - 1]!.t > STEP_MS + 1 ||
		cut?.hit(s[k - 1]!.t, s[k]!.t) === true;
	// (Each sample's next stood one, or one put down after a gap.)
	const stand = new Int32Array(s.length);
	for (let k = s.length - 1, next = s.length; k >= 0; k--) {
		stand[k] = next;
		if (pace(s[k]!) < STILL || (k > 0 && putAt(k))) {
			next = k;
		}
	}
	// (Where his last run left him, as it was laid: see settle.)
	let ran = 0;
	let left: Pt = { x: 0, y: 0 };
	const offLast = (q: Sample): number => {
		const last = moves.at(-1);
		if (!last) {
			return Infinity;
		}
		if (ran !== moves.length) {
			ran = moves.length;
			left = last.to;
		}
		return Math.hypot(left.x - q.x, left.y - q.y);
	};
	// (The last hair of his way - a step too short to be a run of its own:
	// his last run goes all the way there. Left out, he stood short of his
	// spot till his next run set off from it, and how short went by the beat
	// he happened to be stepped on: a hair elsewhere in a clip than in the
	// game, on the same spot in both.)
	const settle = (q: Sample) => {
		if (offLast(q) <= SAME_SPOT) {
			const last = moves.at(-1)!;
			const to = { x: q.x, y: q.y };
			if (last.from.x === last.to.x && last.from.y === last.to.y) {
				last.from = to;
			}
			last.to = to;
		}
	};
	// (Stood somewhere else than his last run left him - back on the floor,
	// the picture cut: put there, a run that goes nowhere.)
	// (And put there at a cut wherever it left him - whatever he is relaid to
	// before it, the next shot begins where it has him.)
	const place = (q: Sample) => {
		const at = cut?.next(q.t - STEP_MS) ?? q.t;
		const cutTo = at < q.t && at > (moves.at(-1)?.t0 ?? -Infinity);
		if (cutTo || offLast(q) > SAME_SPOT) {
			const t0 = cutTo ? at : q.t;
			moves.push({
				t0,
				t1: t0 + PUT_MS,
				from: { x: q.x, y: q.y },
				to: { x: q.x, y: q.y },
				anim: animAt(q.t)?.anim ?? "walk",
				v0: 0,
				v1: 0,
			});
		}
	};
	let i = 0;
	let crept = -1;
	while (i < s.length - 1) {
		// (Creeping, an inch at a time: stood - see CREEP.)
		if (calm && pace(s[i]!) < CREEP && !pinned.hit(s[i]!.t, s[i]!.t + 1)) {
			// (On from where he was last seen to creep to: the same stretch,
			// not gone over again from every sample of it.)
			let j = Math.max(i, crept);
			while (
				j + 1 < s.length &&
				pace(s[j + 1]!) < CREEP &&
				!putAt(j + 1) &&
				!pinned.hit(s[j + 1]!.t, s[j + 1]!.t + 1)
			) {
				j += 1;
			}
			crept = j;
			const a = s[i]!;
			const b = s[j]!;
			const L = Math.hypot(b.x - a.x, b.y - a.y);
			if (
				s[j]!.t - s[i]!.t >= CREEP_MS &&
				L > 0.01 &&
				L <= CREEP_FAR &&
				L <= (CREEP_ALONG * (b.t - a.t)) / 1000
			) {
				place(a);
				moves.push({
					t0: a.t,
					t1: b.t,
					from: { x: a.x, y: a.y },
					to: { x: b.x, y: b.y },
					anim: animAt((a.t + b.t) / 2)?.anim ?? "walk",
					v0: 0,
					v1: 0,
				});
				i = j;
				continue;
			}
		}
		// (Stood: no run.)
		if (
			pace(s[i]!) < STILL &&
			Math.hypot(s[i + 1]!.x - s[i]!.x, s[i + 1]!.y - s[i]!.y) < 0.01
		) {
			place(s[i]!);
			settle(s[i + 1]!);
			i += 1;
			continue;
		}
		// As far on as one straight run covers it: the way bending no more
		// than a hair off it, his pace only getting quicker or only slower
		// along it (how the court lays a run out - see runShape), and none
		// too long.
		// (Not across a jump - the picture cutting: he is just there - nor
		// a gap, off the floor between: he is back, there.)
		if (
			putAt(i + 1) ||
			Math.hypot(s[i + 1]!.x - s[i]!.x, s[i + 1]!.y - s[i]!.y) /
				((s[i + 1]!.t - s[i]!.t) / 1000) >
				TOP * 1.2
		) {
			i += 1;
			place(s[i]!);
			continue;
		}
		// Going somewhere and stopping there - a step, a jab, a dash -
		// straight: one run, the way the court runs it (getting going, on,
		// pulling up: see runShape), if that has him where the steps do.
		// (Not the new possession sim's men: their runs go the way their
		// steps had them - see evenShape.)
		const whole = calm ? i : wholeRun(s, i, pinned, stand, putAt);
		if (whole > i) {
			// (Turned on the way to face somebody - a defender sliding in on
			// his man - not run over: cut where the play turns him, so he gets
			// there facing as it has him.)
			const face = animAt(s[i]!.t)?.face;
			let turn = i + 1;
			while (turn < whole && animAt(s[turn]!.t)?.face === face) {
				turn += 1;
			}
			for (const [a, b, last] of turn < whole
				? ([
						[s[i]!, s[turn]!, false],
						[s[turn]!, s[whole]!, true],
					] as const)
				: ([[s[i]!, s[whole]!, true]] as const)) {
				const mid = animAt((a.t + b.t) / 2);
				const v = Math.hypot(b.x - a.x, b.y - a.y) / ((b.t - a.t) / 1000);
				moves.push({
					t0: a.t,
					t1: b.t,
					from: { x: a.x, y: a.y },
					to: { x: b.x, y: b.y },
					anim: mid?.anim ?? (v < 5 ? "walk" : v < 10 ? "jog" : "run"),
					...(mid?.face === undefined ? {} : { face: mid.face }),
					v0: pace(a) < STILL ? 0 : pace(a),
					v1: last || pace(b) < STILL ? 0 : pace(b),
				});
			}
			i = whole;
			continue;
		}
		let j = i + 1;
		let trend = 0;
		while (
			j + 1 < s.length &&
			!putAt(j + 1) &&
			s[j + 1]!.t - s[i]!.t <= RUN_MOST
		) {
			const a = s[i]!;
			const b = s[j + 1]!;
			const L = Math.hypot(b.x - a.x, b.y - a.y);
			let ok =
				pace(b) >= STILL &&
				Math.hypot(b.x - s[j]!.x, b.y - s[j]!.y) / ((b.t - s[j]!.t) / 1000) <=
					TOP * 1.2;
			const tol = pinned.hit(s[i]!.t, b.t) ? KNOT_PINNED : knotTol;
			// (Off the line, or along it ahead of or behind where a pace
			// changing evenly from one end's to the other's would have him.)
			const T = (b.t - a.t) / 1000;
			const v0 = pace(a);
			const v1 = pace(b);
			const mean = ((v0 + v1) / 2) * T;
			for (let k = i + 1; k <= j && ok && L > 1e-6; k++) {
				const q = s[k]!;
				const tau = (q.t - a.t) / 1000;
				const along =
					((q.x - a.x) * (b.x - a.x) + (q.y - a.y) * (b.y - a.y)) / L;
				const model =
					mean > 1e-6
						? (L * (v0 * tau + ((v1 - v0) / T) * tau * tau * 0.5)) / mean
						: L * (tau / T);
				ok =
					Math.abs(
						((q.x - a.x) * (b.y - a.y) - (q.y - a.y) * (b.x - a.x)) / L,
					) < tol && Math.abs(along - model) < tol;
			}
			const dv = pace(b) - pace(s[j]!);
			if (Math.abs(dv) > PACE_NOISE) {
				const sign = Math.sign(dv);
				ok &&= trend === 0 || trend === sign;
				trend = trend || sign;
			}
			if (!ok) {
				break;
			}
			j += 1;
		}
		const a = s[i]!;
		const b = s[j]!;
		if (b.t - a.t > STEP_MS + 1 || Math.hypot(b.x - a.x, b.y - a.y) >= 0.01) {
			const mid = animAt((a.t + b.t) / 2);
			const v = Math.hypot(b.x - a.x, b.y - a.y) / ((b.t - a.t) / 1000);
			moves.push({
				t0: a.t,
				t1: b.t,
				from: { x: a.x, y: a.y },
				to: { x: b.x, y: b.y },
				anim: mid?.anim ?? (v < 5 ? "walk" : v < 10 ? "jog" : "run"),
				...(mid?.face === undefined ? {} : { face: mid.face }),
				// (From standing, or pulled up to stand: said so - the court
				// would otherwise run the pause between two runs into one.)
				v0: pace(a) < STILL ? 0 : pace(a),
				v1: pace(b) < STILL ? 0 : pace(b),
			});
		} else {
			// (Going nowhere yet: there, all the same.)
			place(a);
			settle(b);
		}
		i = j;
	}
	const out = pullUpsIn(moves, pinned);
	// (His own steps: run the way they had him - see evenShape - and down in
	// his stance or up out of it for a good moment at a time.)
	if (calm) {
		for (const m of out) {
			m.steady = true;
		}
		heldStance(out, "low");
		heldStance(out, "up");
	}
	return out;
};

// BOTH THERE RIGHT THEN. Whatever has had a man anywhere else at a join
// (see Join) since he was stepped to it - a step aside off somebody, a spot
// he could not get to in time from where the learned floor left him - he is
// eased over for it, and back after: so long a foot of it (ms), and at the
// least and the most. That, and whatever has him over aside right then,
// laid as his own runs either side of it, a run of his ending there and the
// next beginning, at the pace the play has him going at: so the two parts,
// end to end, are one after the other.
const JOIN_OVER = 450;
const JOIN_OVER_LEAST = 500;
const JOIN_OVER_MOST = 2500;
// (A long way off it, he sets off for it sooner: as much sooner as has him
// there no faster than this (ft/s: NBA, the four seconds after a shot, p90 -
// see floor/inGame.ts CUT_EASE) - or, already going faster than that on the
// way, hardly faster for it. All in the last JOIN_OVER_MOST, whatever was
// left, a man who had gone up the floor with a ball his team then lost was
// back under the other rim at 48 ft/s.)
const JOIN_PACE = 13.9;
const JOIN_SOONER = 250;
const JOIN_SAME = 0.5;
// (His pace there read this long (ms) either side of it.)
export const JOIN_LOOK = 150;
// (`joins`: only that one of them, if not both.)
export const meetAtJoins = (tl: Stepped, joins = tl.joins): void => {
	const { from, to } = joins ?? {};
	for (const J of [from, to]) {
		for (const [pid, want] of J?.at ?? []) {
			const tr = tl.tracks.get(pid);
			const has = tr && floorSpotOf(tr, J!.t);
			if (has) {
				meetAt(tl, tr, J!, want, has, J === from);
			}
		}
	}
};
// When, by `by`, he last threw the ball, or it came to him: there for that
// first, wherever he is off to after it. (Sent on his way before, a man
// throwing it in was still on the floor as he did.)
const doneWithIt = (ball: Stepped["ball"], pid: number, by: number): number => {
	for (let i = ball.length - 1; i >= 0; i--) {
		const s = ball[i]!;
		if (s.t0 > by) {
			continue;
		}
		if (s.kind === "fly") {
			if ("pid" in s.to && s.to.pid === pid && s.t1 <= by) {
				return s.t1;
			}
			if ("pid" in s.from && s.from.pid === pid) {
				return s.t0;
			}
		} else if (s.kind === "hold" && s.pid === pid) {
			const was = ball[i - 1];
			if (!(was?.kind === "hold" && was.pid === pid)) {
				return s.t0;
			}
		}
	}
	return -Infinity;
};
// How long before a join at `at` he sets off for where it has him, `dx`, `dy`
// off where he would be: `short` ms, or as much longer as JOIN_PACE asks.
const soonEnough = (
	tr: Track,
	at: number,
	since: number,
	dx: number,
	dy: number,
	short: number,
): number => {
	const step = 2 * STEP_MS;
	const way: Pt[] = [];
	for (let t = at; t >= Math.min(since, at - short); t -= step) {
		const q = floorSpotOf(tr, t);
		if (!q) {
			break;
		}
		way.push(q);
	}
	const long = (way.length - 1) * step;
	let best = short;
	let least = Infinity;
	for (let ramp = short; ; ramp = Math.min(long, ramp + JOIN_SOONER)) {
		let top = 0;
		let wasX = 0;
		let wasY = 0;
		for (const [i, q] of way.entries()) {
			const u = Math.max(0, 1 - (i * step) / ramp);
			const w = u * u * (3 - 2 * u);
			const x = q.x + dx * w;
			const y = q.y + dy * w;
			if (i > 0) {
				top = Math.max(top, (Math.hypot(x - wasX, y - wasY) * 1000) / step);
			}
			wasX = x;
			wasY = y;
		}
		if (top < least - JOIN_SAME) {
			least = top;
			best = ramp;
		}
		if (top <= JOIN_PACE || ramp >= long) {
			return best;
		}
	}
};
const sepEnd = (s: Sep) => s.t0 + (s.dx.length - 1) * SEP_MS;
// (`after`: the part after's, from `at` on - else the one before's, up to
// it.)
const meetAt = (
	{ ball }: Stepped,
	tr: Track,
	{ t: at, since }: Join,
	want: JoinSpot,
	has: Pt,
	after: boolean,
): void => {
	const dx = want.x - has.x;
	const dy = want.y - has.y;
	const past = floorSpotOf(tr, at + JOIN_LOOK) ?? has;
	const before = floorSpotOf(tr, at - JOIN_LOOK) ?? has;
	const dvx = want.vx - ((past.x - before.x) * 1000) / (2 * JOIN_LOOK);
	const dvy = want.vy - ((past.y - before.y) * 1000) / (2 * JOIN_LOOK);
	const short = Math.min(
		JOIN_OVER_MOST,
		Math.max(JOIN_OVER_LEAST, Math.hypot(dx, dy) * JOIN_OVER),
	);
	const ramp =
		after || short < JOIN_OVER_MOST
			? short
			: soonEnough(
					tr,
					at,
					Math.max(since, doneWithIt(ball, tr.pid, at - short)),
					dx,
					dy,
					short,
				);
	const nudges = tr.nudges ?? [];
	const seps = tr.sep ?? [];
	const nudged = nudges.filter((n) => n.t0 < at && n.t1 > at);
	const kept = seps.filter((s) => s.t0 < at && sepEnd(s) > at);
	// From where to where his runs are laid again: from the first of all that
	// (on to the last of it), and JOIN_ON on past it.
	const beats = (ms: number) => Math.ceil(ms / STEP_MS) * STEP_MS;
	const lo = after
		? at - JOIN_ON
		: at -
			beats(
				Math.max(
					ramp,
					...nudged.map((n) => at - n.t0),
					...kept.map((s) => at - s.t0),
				),
			);
	const hi = after
		? at +
			beats(
				Math.max(
					ramp,
					...nudged.map((n) => n.t1 - at),
					...kept.map((s) => sepEnd(s) - at),
				),
			)
		: at + JOIN_ON;
	const old = tr.moves;
	const spot = (t: number): Pt => {
		const p: Pt = { x: 0, y: 0 };
		asideTo(nudged, kept, t, p);
		const r = runSpotOf(tr, t);
		// (Over, and as much quicker, by then: eased in to both - or out of.)
		const s = (t - at) / 1000;
		let w = 1;
		let wv = s;
		if (after === t > at) {
			const u = Math.max(0, 1 - Math.abs(t - at) / ramp);
			const v = Math.max(0, 1 - Math.abs(t - at) / short);
			w = u * u * (3 - 2 * u);
			wv = v * v * s;
		}
		p.x += r.x + dx * w + dvx * wv;
		p.y += r.y + dy * w + dvy * wv;
		return p;
	};
	const samples: Sample[] = [];
	for (let t = lo; t <= hi; t += STEP_MS) {
		const p = t === at ? want : spot(t);
		samples.push({ t, x: p.x, y: p.y, vx: 0, vy: 0 });
	}
	for (const [k, q] of samples.entries()) {
		const a = samples[Math.max(0, k - 1)]!;
		const b = samples[Math.min(samples.length - 1, k + 1)]!;
		q.vx = q.t === at ? want.vx : ((b.x - a.x) * 1000) / (b.t - a.t);
		q.vy = q.t === at ? want.vy : ((b.y - a.y) * 1000) / (b.t - a.t);
	}
	const animAt = (t: number) => old.find((m) => m.t0 <= t && t < m.t1);
	const k = Math.round((at - lo) / STEP_MS);
	const laid = [samples.slice(0, k + 1), samples.slice(k)].flatMap((list) =>
		toMoves(list, animAt, undefined, true),
	);
	tr.moves = [
		...(after ? [] : cutAt(tr, lo, false)),
		...laid,
		...(after ? cutAt(tr, hi, true) : []),
	];
	tr.nudges = nudges.filter((n) => (after ? n.t0 >= at : n.t1 <= at));
	tr.sep = seps.filter((s) => (after ? s.t0 >= at : sepEnd(s) <= at));
	forgetTurns([tr]);
};
// (His runs up to `at` - or from it on: the one he is on then cut there, at
// the pace he is going at right then.)
const RUN_LOOK = 5;
const cutAt = (tr: Track, at: number, after: boolean): Move[] =>
	tr.moves.flatMap((m) => {
		if (after ? m.t0 >= at : m.t1 <= at) {
			return [m];
		}
		if (after ? m.t1 <= at : m.t0 >= at) {
			return [];
		}
		const p = runSpotOf(tr, at);
		const t0 = Math.max(m.t0, at - RUN_LOOK);
		const t1 = Math.min(m.t1, at + RUN_LOOK);
		const a = runSpotOf(tr, t0);
		const b = runSpotOf(tr, t1);
		const v = (Math.hypot(b.x - a.x, b.y - a.y) * 1000) / (t1 - t0);
		return [
			after ? { ...m, t0: at, from: p, v0: v } : { ...m, t1: at, to: p, v1: v },
		];
	});

// HIS STANCE HELD (the new possession sim's men). Down in his stance for
// less than STANCE_LEAST ms between runs up on his feet, he stays up on his
// feet through it; up out of it for less than UP_LEAST between two spells in
// it, he stays down in it. A man gets down into his stance and back up over
// the best part of a second - his arms out, his feet spread, his trunk over
// them - not for a moment and back, which looks like a man flinching.
const STANCE_LEAST = 700;
const UP_LEAST = 400;
const LOW_STANCE = new Set<string>(["shuffle", "slide"]);
const UP_GAITS = new Set<string>(["walk", "jog", "run", "sprint"]);
const heldStance = (moves: Move[], short: "low" | "up"): void => {
	const kind = (m: Move) =>
		LOW_STANCE.has(m.anim) ? "low" : UP_GAITS.has(m.anim) ? "up" : "other";
	// (Spells of the one or the other, run on one into the next.)
	const spells: { kind: string; a: number; b: number }[] = [];
	for (let k = 0; k < moves.length; k++) {
		const m = moves[k]!;
		const last = spells.at(-1);
		if (
			last &&
			last.kind === kind(m) &&
			m.t0 - moves[last.b]!.t1 <= STEP_MS + 1
		) {
			last.b = k;
		} else {
			spells.push({ kind: kind(m), a: k, b: k });
		}
	}
	const other = short === "low" ? "up" : "low";
	const least = short === "low" ? STANCE_LEAST : UP_LEAST;
	const span = (x: { a: number; b: number }) => moves[x.b]!.t1 - moves[x.a]!.t0;
	for (let k = 1; k + 1 < spells.length; k++) {
		const p = spells[k - 1]!;
		const q = spells[k]!;
		const n = spells[k + 1]!;
		if (
			q.kind !== short ||
			p.kind !== other ||
			n.kind !== other ||
			span(q) >= least ||
			moves[q.a]!.t0 - moves[p.b]!.t1 > STEP_MS + 1 ||
			moves[n.a]!.t0 - moves[q.b]!.t1 > STEP_MS + 1
		) {
			continue;
		}
		// (As he goes either side of it - the longer.)
		const anim = (span(p) >= span(n) ? moves[p.b]! : moves[n.a]!).anim;
		for (let j = q.a; j <= q.b; j++) {
			moves[j]!.anim = anim;
		}
		q.kind = other;
	}
};

// A short run pulling up to all but stand, going on the way the run before
// it went: run together with that one - one run that pulls up at the end of
// it, his strides shortening into the stop over it (not short all at once
// where the second began: see shortSteps in evaluate.ts).
const PULL_UP_TURN = sameCos((25 * Math.PI) / 180);
const PULL_UP_LONGEST = 4;
const pullUpsIn = (moves: Move[], pinned: Spans): Move[] => {
	const out: Move[] = [];
	for (const m of moves) {
		const a = out.at(-1);
		const v0 = m.v0 ?? 0;
		const v1 = m.v1 ?? 0;
		const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
		const La = a ? Math.hypot(a.to.x - a.from.x, a.to.y - a.from.y) : 0;
		if (
			a &&
			a.t1 === m.t0 &&
			L > 0.05 &&
			La > 0.05 &&
			L <= PULL_UP_LONGEST &&
			v0 >= 4 &&
			v1 < v0 * 0.6 &&
			(a.v1 ?? 0) > 0 &&
			a.face === m.face &&
			!pinned.hit(a.t0, m.t1) &&
			((a.to.x - a.from.x) * (m.to.x - m.from.x) +
				(a.to.y - a.from.y) * (m.to.y - m.from.y)) /
				(L * La) >
				PULL_UP_TURN
		) {
			out[out.length - 1] = { ...a, t1: m.t1, to: m.to, v1: m.v1 };
			continue;
		}
		out.push(m);
	}
	return out;
};

// Where a man is, step by step over a stretch of time: as a lookup between
// the steps. Kept as numbers in a row, not a spot (an object) a step: every
// man's whole part at a step every STEP_MS was most of what staging held at
// once (half a million spots a quarter, twice over with each defender's
// `want` - see stepTimeline), and all a phone's memory counts.
//
// A PIECE AT A TIME (PIECE steps each), and only the pieces there is
// anything in: a man on the bench has none for it. And a path only gone
// along once (see pathAsked) keeps only the pieces round where it is asked
// for. (Every man's whole part, twice, bench and all, was 10 MB of what a
// builder held at the most it ever does.)
const PIECE_BITS = 8;
const PIECE = 1 << PIECE_BITS;
type Path = {
	from: number;
	// (Steps laid.)
	n: number;
	// Each step's spot, x then y - NaN where he is nowhere on the floor.
	pieces: (Float64Array | undefined)[];
	// (The steps the picture cuts in the middle of, and when: nobody is ever
	// part way from where one shot left him to where the next has him.)
	cuts: Map<number, number> | undefined;
	// (A piece worked out as it is asked for, if it is not in: see pathAsked.)
	ask: ((piece: number) => Float64Array) | undefined;
	at: (t: number) => Pt | undefined;
	// (The same as numbers: see WantTo.)
	to: WantTo;
};
const pathIn = (
	from: number,
	n: number,
	cuts: Path["cuts"],
	ask: Path["ask"],
): Path => {
	const L: Path = {
		from,
		n,
		cuts,
		pieces: new Array<Float64Array | undefined>(Math.ceil(n / PIECE)).fill(
			undefined,
		),
		ask,
		at: (t) => (pathAt(L, t) ? { x: pathX, y: pathY } : undefined),
		to: (t, out) => {
			if (!pathAt(L, t)) {
				return false;
			}
			out.x = pathX;
			out.y = pathY;
			return true;
		},
	};
	return L;
};
const nowhere = () => new Float64Array(2 * PIECE).fill(Number.NaN);
// (Each step's spot written into `out` by `spotTo`, in order - false: he is
// not on the floor then.)
const pathOf = (
	from: number,
	n: number,
	cuts: Path["cuts"],
	spotTo: (k: number, out: Pt) => boolean,
): Path => {
	const L = pathIn(from, n, cuts, undefined);
	const p: Pt = { x: 0, y: 0 };
	for (let k = 0; k < n; k++) {
		if (spotTo(k, p)) {
			const xy = (L.pieces[k >> PIECE_BITS] ??= nowhere());
			const i = 2 * (k & (PIECE - 1));
			xy[i] = p.x;
			xy[i + 1] = p.y;
		}
	}
	return L;
};
// (The same, each spot the same whenever it is worked out: worked out as he
// gets to it, and only the last few pieces asked for kept.)
const PIECES_KEPT = 4;
const pathAsked = (
	from: number,
	n: number,
	cuts: Path["cuts"],
	spotTo: (k: number, out: Pt) => boolean,
): Path => {
	const p: Pt = { x: 0, y: 0 };
	const kept: number[] = [];
	const L = pathIn(from, n, cuts, (piece) => {
		const old = kept.length === PIECES_KEPT ? kept.shift() : undefined;
		const xy = (old === undefined ? undefined : L.pieces[old]) ?? nowhere();
		if (old !== undefined) {
			L.pieces[old] = undefined;
		}
		const k0 = piece << PIECE_BITS;
		for (let j = 0; j < PIECE; j++) {
			const on = k0 + j < n && spotTo(k0 + j, p);
			xy[2 * j] = on ? p.x : Number.NaN;
			xy[2 * j + 1] = on ? p.y : Number.NaN;
		}
		kept.push(piece);
		L.pieces[piece] = xy;
		return xy;
	});
	return L;
};
// Where he is at step k, written to stepX and stepY - false if he is nowhere
// on the floor then, or it is not one of its steps.
let stepX = 0;
let stepY = 0;
const pathStep = (L: Path, k: number): boolean => {
	if (!(k >= 0 && k < L.n)) {
		return false;
	}
	const piece = k >> PIECE_BITS;
	const xy = L.pieces[piece] ?? L.ask?.(piece);
	if (xy === undefined) {
		return false;
	}
	const i = 2 * (k & (PIECE - 1));
	stepX = xy[i]!;
	stepY = xy[i + 1]!;
	return !Number.isNaN(stepX);
};
// Where a path has him at t, written to pathX and pathY - false if he is
// nowhere on the floor then: nothing made, for whatever asks it of every
// man at every step.
let pathX = 0;
let pathY = 0;
const pathAt = (L: Path, t: number): boolean => {
	const f = (t - L.from) / STEP_MS;
	const k = Math.floor(f);
	const a = pathStep(L, k);
	const ax = stepX;
	const ay = stepY;
	const b = pathStep(L, k + 1);
	// (Coming on or going off between two steps: where he is on the floor,
	// either side.)
	if (!a || !b) {
		if (a) {
			pathX = ax;
			pathY = ay;
			return true;
		}
		if (b) {
			pathX = stepX;
			pathY = stepY;
			return true;
		}
		return false;
	}
	const cut = L.cuts?.get(k);
	const u = cut === undefined ? f - k : t > cut ? 1 : 0;
	pathX = ax + (stepX - ax) * u;
	pathY = ay + (stepY - ay) * u;
	return true;
};
// (How fast he goes from step k to the next, ft/s: undefined where he is
// not on the floor at either.)
const paceAt = (L: Path, k: number): number | undefined => {
	if (!pathStep(L, k)) {
		return undefined;
	}
	const x = stepX;
	const y = stepY;
	return pathStep(L, k + 1)
		? Math.hypot(stepX - x, stepY - y) / (STEP_MS / 1000)
		: undefined;
};
// (How far from the rim he is at step k, on the floor.)
const rimFar = (L: Path, k: number, rim: Pt): number =>
	pathStep(L, k) ? Math.hypot(stepX - rim.x, stepY - rim.y) : Infinity;

// THE MAN WITH THE BALL, WORKING HIS MAN. On his dribble out on the floor
// a while with nothing of his to do, he is never just carried from one
// spot to the next. Stood - waiting on a screen, on the set - he goes
// across his man, jabs a step in at him and back, gives ground a step and
// comes again: each a quick move (PROBE_MOVE, ms) and then set, reading
// him till the next - not one slow sway from one to the next, which is a
// man in slow motion. (No quicker than that: his man has to answer it a
// beat late, and a defender jerked about after him is no better.) Going somewhere, he gets there his own way: crosses
// over from one side of his line to the other, hesitates and goes. Each
// move his own, so he is back where the play wants him for whatever comes
// next. (His man goes with him, a beat late: see stepTimeline.)
const PROBE_LEAST = 1200;
const PROBE_EASE = 400;
const PROBE_MOVE: [number, number] = [480, 640];
// (A move a beat: this long each, ms - the quick move at the start of it,
// set for the rest. Straight on into one from going - or the first - the
// one move over all of it, eased out of what he was doing.)
const PROBE_BEAT: [number, number] = [700, 1100];
// (Each on a bounce of his - but this long, ms, after the last at the least.)
const PROBE_SET = 250;
// (Across his man, in at him and back - feet, his own way of it.)
const PROBE_MOVES: [number, number][] = [
	[1.2, 0],
	[-1.2, 0],
	[0.3, 1.4],
	[-0.3, 1.4],
	[0, -1.2],
	[0.9, 0.7],
	[-0.9, 0.7],
];
// Going (faster than this, feet a second, no faster than ROUTE_FASTEST):
// across his line (feet, to one side or the other - crossing over from
// one to the other, as often as not) and along it (behind it a beat: a
// hesitation; ahead of it: the burst after) - a beat each.
const ROUTE_PACE = 1.5;
const ROUTE_FASTEST = 18;
const ROUTE_BEAT: [number, number] = [550, 900];
const ROUTE_ACROSS: [number, number] = [1, 2.2];
const ROUTE_ALONG = [0, 0, -1.1, 0.6];
const ROUTE_CROSS = 0.65;
// (All of it within this far of the rim, feet.)
const WORK_NEAR = 40;
// THE BALL GOES WITH HIM. Going one way and then the other across his
// line (see probesOf), a man takes the ball across into the hand on the
// side he heads for - a crossover in front, on the next top of his dribble
// as he sets off that way - and has it back in the hand he started in by
// the time he is done (the last of them left out if not), whatever comes
// next of his finding it where it was. (Now and then he just keeps it where
// it is: where the stepping takes him another way after all - see
// crossesWithHim.)
// (Only through a stretch of nothing but his plain dribble, in the one
// hand.)
// (A move that takes him this far across his line, at the least, feet.)
const CUT_ACROSS = 0.8;
// The crossover done this long (ms) before his next piece of the ball, and
// the stretch, at the least.
const CROSS_CLEAR = 150;
const CROSS_MS = 1000 / CROSS_RATE;
// (`gone`: pieces of his dribble it took the place of - see crossOnCuts.)
type Crossed = {
	at: number;
	pieces: BallSeg[];
	was: [BallSeg, Hand][];
	gone: BallSeg[];
};
// A crossover taken back out: the ball as it was without it.
const uncross = (ball: BallSeg[], c: Crossed) => {
	const k = ball.indexOf(c.pieces[0]!);
	if (k >= 0) {
		ball.splice(k, c.pieces.length, ...c.gone);
	}
	for (const [s, hand] of c.was) {
		(s as { hand?: Hand }).hand = hand;
	}
};
// (`move`: how he takes it across - in front of him unless said; `late`: on
// the last beat that is done in time, not the first.)
type Cut = {
	t0: number;
	t1: number;
	to: Hand;
	move?: DribbleMove;
	late?: boolean;
	// (Keeping it away from a man: see ballAway.)
	away?: true;
};
const crossOnCuts = (
	tl: Stepped,
	pid: number,
	a: number,
	b: number,
	cuts: Cut[],
	kept?: Crossed[][],
	// (Whichever hand it ends in will do: picked up into both after it.)
	endFree = false,
) => {
	const ball = tl.ball;
	const indexAt = (t: number): number => {
		let lo = 0;
		let hi = ball.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (ball[mid]!.t0 <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo - 1;
	};
	const plain = (s: BallSeg | undefined) =>
		liveDribble(s) && s.pid === pid && s.style === "dribble";
	const first = indexAt(a);
	if (first < 0) {
		return;
	}
	// (His dribble all the one hand through it, too: not taken across to
	// the other already somewhere in it.)
	const h0 = (ball[first] as { hand?: Hand }).hand ?? "R";
	for (let k = first; k < ball.length && ball[k]!.t0 < b; k++) {
		const s = ball[k];
		if (!plain(s) || ((s as { hand?: Hand }).hand ?? "R") !== h0) {
			return;
		}
	}
	let h = h0;
	const done: Crossed[] = [];
	// Across from `h`, the first top of his dribble from t on - done by
	// `until`, and clear of the next piece of the ball. (A beat's time to
	// find it in, at the least - his beat, slow or quick, so one always
	// falls in it: on to a beat after t; or, on the last, from two beats
	// before `until`. And a bounce in the hand he took it to first, after
	// the last.)
	const cross = (
		t: number,
		latest: number,
		until: number,
		move: DribbleMove = "front",
		late = false,
		away = false,
	): Crossed | undefined => {
		const after = (done.at(-1)?.pieces[1]!.t0 ?? a - 1) + 1;
		const g = 1000 / rateOf(ball[indexAt(Math.max(t, after))]);
		if (late) {
			t = Math.max(after, Math.min(t, until - 2 * g - CROSS_CLEAR));
		} else {
			latest = Math.max(latest, t + g);
			t = Math.max(t, after);
		}
		const j = indexAt(t);
		if (!plain(ball[j])) {
			return undefined;
		}
		const clock = beatClock(ball, dribbleStart(ball, j));
		let n = Math.ceil(clock.beatsAt(t) - 1e-6);
		// (The last beat that has it over and done in time, if later.)
		while (
			late &&
			clock.timeAt(n + 2) <= until &&
			clock.timeAt(n + 1) <= latest
		) {
			n += 1;
		}
		const T = clock.timeAt(n);
		if (T > latest) {
			return undefined;
		}
		const jj = indexAt(T - 1);
		const seg = ball[jj];
		if (seg?.kind !== "hold" || !plain(seg)) {
			return undefined;
		}
		// (A bounce of his dribble's beat - so it comes up on the beat it
		// was always going to, whatever was timed to it after.)
		const end = clock.timeAt(n + 1);
		// (Pieces of his dribble from then till it is back up - another
		// beat, from the next top: from `end`, then - gone into it, the
		// last of their rates on after it.)
		let rate = seg.rate;
		let k = jj + 1;
		for (; plain(ball[k]) && ball[k]!.t0 <= end; k++) {
			rate = (ball[k] as { rate?: number }).rate;
		}
		const next = ball[k];
		if (end > until || (next && !plain(next) && next.t0 < end + CROSS_CLEAR)) {
			return undefined;
		}
		const to: Hand = h === "R" ? "L" : "R";
		// (Low and quick across, as the director's are, and a bounce on into
		// the beat again - unless his beat is too quick for two: the one
		// bounce across, then. Or across in the one bounce, whole: NBA
		// handlers' crossovers are no quicker than the rest of their dribble
		// - SportVU's bounces either side of a switch of sides 0.68 s apart
		// at the middle, all of them 0.64.)
		const quick = end - T >= 2 * CROSS_MS;
		const pieces: BallSeg[] = [
			{
				kind: "hold",
				t0: T,
				pid,
				style: "cross",
				hand: h,
				move,
				rate: 1000 / (quick ? CROSS_MS : end - T),
				...(away ? { away: true as const } : {}),
			},
			...(quick
				? [
						{
							kind: "hold" as const,
							t0: T + CROSS_MS,
							pid,
							style: "dribble" as const,
							hand: to,
							rate: 1000 / (end - T - CROSS_MS),
						},
					]
				: []),
			{
				kind: "hold",
				t0: end,
				pid,
				style: "dribble",
				hand: to,
				...(rate !== undefined ? { rate } : {}),
			},
		];
		const gone = ball.splice(jj + 1, k - jj - 1, ...pieces);
		// (The rest of his dribble through the stretch in that hand now.)
		const was: [BallSeg, Hand][] = [];
		for (
			let k = jj + 1 + pieces.length;
			k < ball.length && ball[k]!.t0 < b;
			k++
		) {
			const s = ball[k]!;
			if (s.kind === "hold") {
				was.push([s, s.hand ?? "R"]);
				s.hand = to;
			}
		}
		return { at: T, pieces, was, gone };
	};
	for (const cut of cuts) {
		if (cut.to === h) {
			continue;
		}
		// (As he sets off that way: by halfway there.)
		const c = cross(
			cut.t0,
			(cut.t0 + cut.t1) / 2,
			b - CROSS_CLEAR,
			cut.move,
			cut.late,
			cut.away,
		);
		if (c) {
			done.push(c);
			h = cut.to;
		}
	}
	// A pickup accepts either hand. A continuing dribble has a planned
	// starting hand, even when the caller allows a one-way move. Leaving
	// it in the other hand would force an extra switch on the last bounce.
	const next = ball[indexAt(b - 1) + 1];
	const wrongHand =
		next?.kind === "hold" &&
		next.pid === pid &&
		next.style !== "hold" &&
		(next.hand ?? "R") !== h;
	if (h !== h0 && (!endFree || wrongHand)) {
		// (Not back in the hand he started in: not taken across the last
		// time.)
		uncross(ball, done.pop()!);
	}
	if (kept && done.length > 0) {
		kept.push(done);
	}
};

// THE BALL AWAY FROM HIM. A man of theirs close in front of the man with
// the ball, on the side he has it - in reach of it - and he takes it over
// into the other hand, on the beat before: between his legs, all but stood
// with the man tight on him; across in front of him otherwise. And back
// into the hand he started in by the time he is done with it (see
// crossOnCuts) - or, picked up into both hands and passed on after, up from
// the one he has it in. Not backing his man down in the post, nor with a
// hand of his up meanwhile (that is the one he has free).
const AWAY_NEAR = 4.5;
// (Tighter than this, feet, and all but stood, feet a second: through his
// legs - on the move, across in front of him, as he goes.)
const AWAY_TIGHT = 3;
const AWAY_SLOW = 1.5;
// How far to one side of him (feet), and for how long (ms); on a beat from
// this long before (ms) to this long after (ms) it starts - a beat's time
// or more, so one always falls in it.
const AWAY_SIDE = 0.4;
const AWAY_MS = 300;
const AWAY_LEAD: [number, number] = [500, 200];
// (Not till it has been his this long, ms: the ball in his hands first.)
const AWAY_SETTLE = 350;
// The way back: from this long before what comes next (ms), on the last
// beat that is done in time.
const AWAY_BACK: [number, number] = [1000, 0];
// (Picked up into both hands after it, none: over by this long before.)
const AWAY_FREE = 300;
// WHO IS ON HIM, moment by moment, as he dribbles: the nearest of them
// anywhere (`man`), the nearest in reach in front of him or beside him
// (`near`), and which hand the ball wants to be in away from them (`to`).
// A man square in front of him takes up his room but sends it to neither
// hand; one off to a side does, however far the man in front is - and with
// men to both sides, it goes to the side with more room round the bounce
// (where his bounce hits the floor at his pace - see bounceSpot), or stays
// where it is. (Read into PRESSURE, nothing made: asked every 100 ms of
// every dribble as the game is staged.)
const THEM_AT: Pt = { x: 0, y: 0 };
const PRESSURE: { man: number; near: number; to: Hand | undefined } = {
	man: Infinity,
	near: Infinity,
	to: undefined,
};
const pressureAt = (
	them: Track[],
	t: number,
	at: Pt,
	fx: number,
	fy: number,
	pace: number,
): typeof PRESSURE => {
	let man = Infinity;
	let near = Infinity;
	let left = Infinity;
	let right = Infinity;
	for (const o of them) {
		if (!floorSpotTo(o, t, THEM_AT)) {
			continue;
		}
		const dx = THEM_AT.x - at.x;
		const dy = THEM_AT.y - at.y;
		const d = Math.hypot(dx, dy);
		man = Math.min(man, d);
		if (d >= AWAY_NEAR || dx * fx + dy * fy < -0.3 * d) {
			continue;
		}
		near = Math.min(near, d);
		const lat = dx * fy - dy * fx;
		if (Math.abs(lat) <= AWAY_SIDE) {
			continue;
		}
		// (How far he is from the bounce on his side, as the dribble has it.)
		const [ahead, out] = bounceSpot(pace, d);
		const gap = Math.hypot(dx * fx + dy * fy - ahead, Math.abs(lat) - out);
		if (lat > 0) {
			left = Math.min(left, gap);
		} else {
			right = Math.min(right, gap);
		}
	}
	PRESSURE.man = man;
	PRESSURE.near = near;
	PRESSURE.to =
		left + AWAY_SIDE < right ? "R" : right + AWAY_SIDE < left ? "L" : undefined;
	return PRESSURE;
};

const ballAway = (tl: Stepped) => {
	const ball = tl.ball;
	const plain = (s: BallSeg | undefined, pid: number, hand: Hand) =>
		s?.kind === "hold" &&
		s.pid === pid &&
		s.style === "dribble" &&
		!s.still &&
		(s.hand ?? "R") === hand;
	// (The ball's next move, from k on, a pass of his to a man of his.)
	const passed = (k: number, pid: number) => {
		const n = ball[k];
		return (
			n?.kind === "fly" &&
			"pid" in n.from &&
			n.from.pid === pid &&
			"pid" in n.to &&
			n.to.pid !== pid
		);
	};
	// Each stretch of nothing but one man's plain dribble in the one hand,
	// and something of the ball's after it.
	const stretches: { pid: number; a: number; b: number; free: boolean }[] = [];
	for (let k = 0; k < ball.length;) {
		const s = ball[k]!;
		if (!liveDribble(s) || s.style !== "dribble" || s.still) {
			k += 1;
			continue;
		}
		const hand = s.hand ?? "R";
		let j = k + 1;
		while (j < ball.length && plain(ball[j], s.pid, hand)) {
			j += 1;
		}
		if (j < ball.length) {
			const n = ball[j]!;
			stretches.push({
				pid: s.pid,
				a: s.t0,
				b: n.t0,
				// (Picked up into both hands next and passed on: from either.)
				free:
					n.kind === "hold" &&
					n.pid === s.pid &&
					n.style === "hold" &&
					// (And thrown on to a man of his: the shot, the layup, goes up
					// from the hand it was always to go up from.)
					passed(j + 1, s.pid),
			});
		}
		k = j;
	}
	for (const { pid, a, b, free } of stretches) {
		const tr = tl.tracks.get(pid);
		// (Room to take it over, and - unless it is picked up after -
		// back.)
		const back = free ? AWAY_FREE : AWAY_BACK[0];
		if (!tr || b - a < AWAY_MS + back) {
			continue;
		}
		const rim = { x: rimX(tr.team), y: 25 };
		const them = [...tl.tracks.values()].filter(
			(o) => o.pid >= 0 && o.team !== tr.team,
		);
		const k0 = ball.findIndex((x) => x.t0 === a && x.kind === "hold");
		const h0 = ((ball[k0] as { hand?: Hand } | undefined)?.hand ?? "R") as Hand;
		// Which hand the ball wants to be in, moment by moment.
		const wants: { t: number; to: Hand | undefined; d: number; sp: number }[] =
			[];
		for (let t = a + 200; t < b - back; t += 100) {
			const H = floorSpotOf(tr, t);
			const H1 = floorSpotOf(tr, t + 150);
			const m = tr.moves.findLast((x) => x.t0 <= t);
			if (
				!H ||
				!H1 ||
				(m && t < m.t1 && (m.anim === "post" || m.anim === "back"))
			) {
				wants.push({ t, to: undefined, d: Infinity, sp: 0 });
				continue;
			}
			// The way he faces: the way he is going, going; else the rim.
			const vx = (H1.x - H.x) / 0.15;
			const vy = (H1.y - H.y) / 0.15;
			const sp = Math.hypot(vx, vy);
			const L = Math.hypot(rim.x - H.x, rim.y - H.y) || 1;
			const fx = sp > 3 ? vx / sp : (rim.x - H.x) / L;
			const fy = sp > 3 ? vy / sp : (rim.y - H.y) / L;
			const { near, to } = pressureAt(them, t, H, fx, fy, sp);
			wants.push({ t, to, d: near, sp });
		}
		const cuts: Cut[] = [];
		for (let i = 0; i < wants.length;) {
			const w = wants[i]!;
			let j = i + 1;
			let tight = w.d;
			let fast = w.sp;
			while (j < wants.length && wants[j]!.to === w.to) {
				tight = Math.min(tight, wants[j]!.d);
				fast = Math.max(fast, wants[j]!.sp);
				j += 1;
			}
			const end = wants[j - 1]!.t + 100;
			if (
				w.to !== undefined &&
				end - w.t >= AWAY_MS &&
				!tr.arms.some((g) => g.t1 > w.t - 300 && g.t0 < end + 300)
			) {
				// (Halfway from t0 to t1, at the latest: see crossOnCuts.)
				const t0 = Math.max(a + AWAY_SETTLE, w.t - AWAY_LEAD[0]);
				cuts.push({
					t0,
					t1: 2 * (w.t + AWAY_LEAD[1]) - t0,
					to: w.to,
					away: true,
					move: tight < AWAY_TIGHT && fast < AWAY_SLOW ? "legs" : "front",
				});
			}
			i = j;
		}
		if (cuts.length === 0) {
			continue;
		}
		if (!free) {
			cuts.push({
				t0: b - AWAY_BACK[0],
				t1: b - AWAY_BACK[1],
				to: h0,
				late: true,
				away: true,
			});
		}
		crossOnCuts(tl, pid, a, b, cuts, undefined, free);
	}
};

// HOW QUICK HIS DRIBBLE IS, bounces a second, as NBA handlers' went (SportVU,
// 17 games, 7,000 bounces in the half court, fitted to the time from one
// bounce to the next): the more room he has, the slower - each foot out to
// the nearest man of theirs, up to BEAT_ROOM_TOP, BEAT_ROOM s more a bounce
// - and the faster he goes, the quicker - BEAT_PACE s less a foot a
// second, up to BEAT_PACE_TOP. Driving with a man on him, a bounce in half
// a second; stood with nobody near, nearer nine tenths. Without his pace
// (his dribble laid before his run is), by the room alone.
const BEAT_S = 0.667;
const BEAT_ROOM = 0.0181;
const BEAT_PACE = -0.0097;
const BEAT_S_ROOM = 0.545;
const BEAT_ROOM_ONLY = 0.0261;
const BEAT_ROOM_TOP = 12;
const BEAT_PACE_TOP = 20;
export const dribbleBeat = (room: number, pace?: number): number => {
	const r = Math.min(room, BEAT_ROOM_TOP);
	return (
		1 /
		(pace === undefined
			? BEAT_S_ROOM + BEAT_ROOM_ONLY * r
			: BEAT_S + BEAT_ROOM * r + BEAT_PACE * Math.min(pace, BEAT_PACE_TOP))
	);
};
// Each man his own beat to it, the same every time: this much either way of
// the whole (NBA handlers' own run about 5% either side of the rest), and a
// fine handler a touch quicker, a poor one a touch slower.
const BEAT_OWN = 0.08;
const BEAT_HANDLE: [number, number] = [-0.03, 0.05];
export const dribbleOwn = (pid: number, handle: number | undefined): number =>
	1 +
	BEAT_OWN * (2 * hash01(pid, 9917) - 1) +
	(handle === undefined
		? 0
		: BEAT_HANDLE[0] + (BEAT_HANDLE[1] - BEAT_HANDLE[0]) * handle);

// HIS RHYTHM, BOUNCE BY BOUNCE. An NBA handler's dribble is no metronome
// (SportVU, 17 games, 6,800 bounces in the half court): each bounce ran
// long or short of the beat above for his room and pace - the log of its
// length over that at 1%, 5%, 10% ... 95%, 99%, RHYTHM_Q - at every pace
// and with his man anywhere, each nearly its own (one to the next
// correlated 0.04 to 0.2): one back to the next 0.12 to 0.16 s apart at
// the middle. So each bounce of his its own length, drawn from those -
// RHYTHM_OF of it, his beat drifting with his room and pace through the
// stretch having the rest. (Theirs, a longer bounce went higher - how high
// is evalBall's.)
const RHYTHM_Q = [
	-0.75, -0.49, -0.35, -0.27, -0.21, -0.17, -0.13, -0.09, -0.06, -0.03, 0, 0.03,
	0.06, 0.1, 0.13, 0.17, 0.21, 0.26, 0.31, 0.4, 0.52,
];
const RHYTHM_OF = 0.95;
const rhythmOf = (u: number): number => {
	const f = Math.min(1, Math.max(0, u)) * (RHYTHM_Q.length - 1);
	const i = Math.min(RHYTHM_Q.length - 2, Math.floor(f));
	return (
		RHYTHM_OF * (RHYTHM_Q[i]! + (RHYTHM_Q[i + 1]! - RHYTHM_Q[i]!) * (f - i))
	);
};
const beatOnFloor = (
	tl: Stepped,
	pid: number,
	a: number,
	b: number,
	own: number,
	end: boolean,
) => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return;
	}
	const them = [...tl.tracks.values()].filter(
		(o) => o.pid >= 0 && o.team !== tr.team,
	);
	const raw: { t: number; r: number }[] = [];
	for (let t = a; t < b; t += 100) {
		const H = floorSpotOf(tr, t);
		const H0 = floorSpotOf(tr, t - 150);
		const H1 = floorSpotOf(tr, t + 150);
		if (!H || !H0 || !H1) {
			continue;
		}
		let room = Infinity;
		for (const o of them) {
			const D = floorSpotOf(o, t);
			if (D) {
				room = Math.min(room, Math.hypot(D.x - H.x, D.y - H.y));
			}
		}
		const pace = Math.hypot(H1.x - H0.x, H1.y - H0.y) / 0.3;
		raw.push({ t, r: dribbleBeat(room, pace) * own });
	}
	if (raw.length === 0) {
		return;
	}
	// (Over a bounce or so either side: not every flicker of his pace.)
	const smooth = raw.map(({ t }) => {
		let sum = 0;
		let n = 0;
		for (const q of raw) {
			if (Math.abs(q.t - t) <= 300) {
				sum += q.r;
				n += 1;
			}
		}
		return { t, r: sum / n };
	});
	const ball = tl.ball;
	const first = ball.findIndex(
		(s) => s.t0 === a && s.kind === "hold" && s.pid === pid,
	);
	if (first < 0) {
		return;
	}
	// (His beat where he is: the nearest of those.)
	const beatAt = (t: number): number => {
		let q = smooth[0]!;
		for (const o of smooth) {
			if (Math.abs(o.t - t) < Math.abs(q.t - t)) {
				q = o;
			}
		}
		return q.r;
	};
	// From the first top of it on (where it starts, unless his dribble ran
	// on into it from before), each bounce its own: how long from the floor
	// to the floor again (ms), the first from the push down to it at that.
	// (As NBA bounces were timed: off the floor and back, not top to top -
	// one bounce's length in a top-to-top would be two of theirs, part each.)
	const start = dribbleStart(ball, first);
	const T0 = beatTime(ball, start, Math.ceil(beatsAt(ball, start, a) - 1e-6));
	if (!(T0 < b)) {
		return;
	}
	const lens: number[] = [];
	// (The time of the floor before the n'th top on, and of that top.)
	const floorAt = (k: number): number =>
		T0 + DOWN * lens[0]! + lens.slice(0, k).reduce((x, y) => x + y, 0);
	const topAt = (n: number): number =>
		n === 0 ? T0 : floorAt(n - 1) + (1 - DOWN) * lens[n - 1]!;
	while (lens.length === 0 || topAt(lens.length) < b) {
		const t = lens.length === 0 ? T0 : floorAt(lens.length);
		lens.push(
			(1000 / beatAt(t)) *
				Math.exp(rhythmOf(hash01(pid * 37 + lens.length, Math.round(a)))),
		);
	}
	// Up into his hands at the end, on a top: the whole of it a touch
	// quicker or slower to have it there - the top just before or just
	// after, whichever takes less - no further off than NBA bounces went.
	let n = lens.length;
	if (end) {
		const scale = (m: number) => (b - T0) / (topAt(m) - T0);
		const m =
			n > 1 && Math.abs(Math.log(scale(n - 1))) < Math.abs(Math.log(scale(n)))
				? n - 1
				: n;
		const f = scale(m);
		if (Math.log(f) >= RHYTHM_Q[0]! && Math.log(f) <= RHYTHM_Q.at(-1)!) {
			n = m;
			lens.length = n;
			for (let i = 0; i < n; i++) {
				lens[i] = lens[i]! * f;
			}
		}
	}
	// His dribble through it as those: the first from its top, each after
	// from the floor.
	const hand = (ball[first] as { hand?: Hand }).hand;
	let k = first + 1;
	while (k < ball.length && ball[k]!.t0 < b) {
		const s = ball[k]!;
		if (s.kind !== "hold" || s.pid !== pid || s.style !== "dribble") {
			break;
		}
		k += 1;
	}
	(ball[first] as { rate?: number }).rate = 1000 / lens[0]!;
	const pieces: BallSeg[] = [];
	for (let i = 1; i < n && floorAt(i) < b; i++) {
		pieces.push({
			kind: "hold",
			t0: floorAt(i),
			pid,
			style: "dribble",
			...(hand ? { hand } : {}),
			rate: 1000 / lens[i]!,
			floor: true,
		});
	}
	ball.splice(first + 1, k - first - 1, ...pieces);
};

// WORKED BY WHERE HIS MAN IS, THE WHOLE DRIBBLE THROUGH. From his first
// bounce to his last - bringing it up, on the learned engine's floor, the
// director's and the stepping's between - the hand the ball comes up into at
// the top of each bounce as NBA handlers had it there (see
// learned/dribbleMoves.ts): on the far side of the man on him, across as he
// heads the other way or his man gets over on it, and back and forth as he
// works one square in front of him - and each move across the one they made:
// in front of him, between his legs, behind his back. (One the same on every
// device.) Once, over all of it as it is in the end: chosen a stretch at a
// time, one bounce in three - over each join, coming up the floor - was
// nobody's to choose, and stayed where it was. Only what else he does with
// it is left as it is: a crossover of the director's, his moves where he
// stands, an act of his (a jab, a stumble). On from the part of
// the game before (`from`): its own from there.
// (His pace over this long either side, ms.)
const WORKED_PACE = 160;
// (And how he goes over a bounce and this long either side of it, ms, in so
// many parts.)
const CUT_PAD = 150;
const CUT_READS = 6;
// (An act of his that starts no sooner than this before it is up, ms - his
// pass, his shot, up out of that very bounce - keeps him from nothing.)
const WORKED_UP = 80;
const WORKED_AT: Pt = { x: 0, y: 0 };
const WORKED_FROM: Pt = { x: 0, y: 0 };
const WORKED_TO: Pt = { x: 0, y: 0 };
export const handsThroughout = (
	tl: Stepped,
	handle: (pid: number) => number | undefined,
	lefty: (pid: number) => boolean,
	from = -Infinity,
) => {
	const ball = tl.ball;
	// (Over a live join - see Join - in the hand the play has it in, from the
	// top of the bounce he is on there: a stretch of his own that begins with
	// it there, whatever hand the one before has it in till then.)
	const at = new Map<BallSeg, Hand>();
	for (const J of [tl.joins?.from, tl.joins?.to]) {
		const k = J ? ball.findLastIndex((s) => s.t0 <= J.t) : -1;
		const s = ball[k];
		if (!J?.hand || s?.kind !== "hold" || s.style === "hold" || s.still) {
			continue;
		}
		const clock = beatClock(ball, dribbleStart(ball, k));
		const top = Math.max(
			s.t0,
			clock.timeAt(Math.floor(clock.beatsAt(J.t) + 1e-6)),
		);
		const whole = s.style === "cross" || top - s.t0 < 1;
		const his: BallSeg = {
			kind: "hold",
			t0: whole ? s.t0 : top,
			pid: s.pid,
			style: "dribble",
			hand: J.hand,
			...(s.rate === undefined ? {} : { rate: s.rate }),
		};
		ball.splice(whole ? k : k + 1, whole ? 1 : 0, his);
		at.set(his, J.hand);
		if (J === tl.joins?.from) {
			from = Math.min(from, his.t0);
		}
	}
	const men = [...tl.tracks.values()].filter((o) => o.pid >= 0);
	const against = ([0, 1] as const).map((team) =>
		men.filter((o) => o.team !== team),
	);
	const spots: Pt[] = [];
	for (const _ of men) {
		spots.push({ x: 0, y: 0 });
	}
	const near: Pt[] = [];
	// (His spot, his pace and the men on him at t - none of it if he is not
	// free to take it across in the bounce coming up to it.)
	const how = (tr: Track, t: number, down: number): HandlerAt | undefined => {
		for (const x of tr.acts) {
			if (x.t0 < t - WORKED_UP && x.t1 > down) {
				return undefined;
			}
		}
		if (
			!floorSpotTo(tr, t, WORKED_AT) ||
			!floorSpotTo(tr, t - WORKED_PACE, WORKED_FROM) ||
			!floorSpotTo(tr, t + WORKED_PACE, WORKED_TO)
		) {
			return undefined;
		}
		near.length = 0;
		for (const o of against[tr.team]!) {
			const spot = spots[near.length]!;
			if (floorSpotTo(o, t, spot)) {
				near.push(spot);
			}
		}
		const s = (2 * WORKED_PACE) / 1000;
		return handlerAt(
			WORKED_AT,
			{
				x: (WORKED_TO.x - WORKED_FROM.x) / s,
				y: (WORKED_TO.y - WORKED_FROM.y) / s,
			},
			{ x: rimX(tr.team), y: 25 },
			near,
		);
	};
	// (What the way he goes over a bounce of his calls for, the ball in his
	// `has` hand: see calledFor.)
	const called = (
		tr: Track,
		t0: number,
		t1: number,
		q: HandlerAt,
		has: Hand,
		able: number,
	) => {
		// (From a little before it to a little after it, in CUT_READS parts: his
		// quickest at the rim, and to that hand, in the first half of it, his
		// quickest back in the other - his left as he faces the rim: see
		// HandlerAt.)
		if (!floorSpotTo(tr, t0, WORKED_AT)) {
			return undefined;
		}
		const x = rimX(tr.team) - WORKED_AT.x;
		const y = 25 - WORKED_AT.y;
		const L = Math.max(1, Math.hypot(x, y));
		const left = has === "L" ? 1 : -1;
		const ms = (t1 - t0 + 2 * CUT_PAD) / CUT_READS;
		const s = ms / 1000;
		const into: [number, number] = [-Infinity, Infinity];
		const across: [number, number] = [-Infinity, Infinity];
		let on = 0;
		for (let n = 0; n <= CUT_READS; n++) {
			if (!floorSpotTo(tr, t0 - CUT_PAD + n * ms, WORKED_TO)) {
				return undefined;
			}
			if (n > 0) {
				const vx = (WORKED_TO.x - WORKED_FROM.x) / s;
				const vy = (WORKED_TO.y - WORKED_FROM.y) / s;
				on = (vx * x + vy * y) / L;
				const over = (left * (vx * y - vy * x)) / L;
				if (2 * n <= CUT_READS) {
					into[0] = Math.max(into[0], on);
					across[0] = Math.max(across[0], over);
				} else {
					into[1] = Math.min(into[1], on);
					across[1] = Math.min(across[1], over);
				}
			}
			WORKED_FROM.x = WORKED_TO.x;
			WORKED_FROM.y = WORKED_TO.y;
		}
		return calledFor(
			{ into, across, on },
			q.far,
			left * q.across,
			able,
			hash01(tr.pid * 31 + 5, Math.round(t1)),
		);
	};
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		if (s.t0 < from || !liveDribble(s) || s.style !== "dribble" || s.still) {
			continue;
		}
		const { pid } = s;
		let j = k + 1;
		for (; j < ball.length; j++) {
			const n = ball[j]!;
			if (
				n.kind !== "hold" ||
				n.pid !== pid ||
				n.style !== "dribble" ||
				n.still ||
				at.has(n)
			) {
				break;
			}
		}
		const tr = tl.tracks.get(pid);
		if (!tr) {
			k = j - 1;
			continue;
		}
		// (In the hand he had it in coming into it, if he did - else whichever
		// he wants it in, up out of both. And after it in the hand what comes
		// next has it in - unless it is picked up into both, or gone.)
		const was = ball[k - 1];
		let hand: Hand | undefined;
		if (was?.kind === "hold" && was.pid === pid && was.style !== "hold") {
			hand = was.hand ?? "R";
			if (
				was.style === "cross" &&
				Math.max(1, Math.round((s.t0 - was.t0) / crossMs(was))) % 2
			) {
				hand = otherHand(hand);
			}
		}
		hand = at.get(s) ?? hand;
		const after = ball[j];
		const his = after?.kind === "hold" && after.pid === pid;
		const must: Hand | undefined =
			his && after.style !== "hold" ? (after.hand ?? "R") : undefined;
		const end = after?.t0 ?? tl.end;
		const last = his && after.style === "hold" ? end + 1 : end - CROSS_CLEAR;
		// Each top of it, and the hand at each.
		const start = dribbleStart(ball, k);
		const clock = beatClock(ball, start);
		const tops: number[] = [];
		for (let n = Math.ceil(clock.beatsAt(s.t0) - 1e-6); ; n++) {
			const T = clock.timeAt(n);
			if (!(T <= last)) {
				break;
			}
			tops.push(T);
		}
		const strong: Hand = lefty(pid) ? "L" : "R";
		const able = handle(pid) ?? 0.5;
		const wants = (t: number, q: HandlerAt, had: Hand | undefined): Hand =>
			hash01(pid * 13 + 7, Math.round(t)) < leftOdds(q, strong, had, able)
				? "L"
				: "R";
		// (None on the bounce the two parts change over in: see Join.)
		let n = at.has(s) ? 2 : 1;
		let first: Hand;
		if (hand === undefined) {
			const t = tops[1] ?? tops[0] ?? s.t0;
			const q = how(tr, t, tops[0] ?? s.t0);
			first = q ? wants(t, q, undefined) : strong;
			n = 2;
		} else {
			first = hand;
		}
		let has = first;
		const cuts: { at: number; to: Hand; move: DribbleMove | "spin" }[] = [];
		let turned = -1;
		for (; n < tops.length; n++) {
			const t = tops[n]!;
			const q = how(tr, t, tops[n - 1]!);
			if (!q) {
				continue;
			}
			// (Not one straight after another.)
			const call =
				turned === n - 1
					? undefined
					: called(tr, tops[n - 1]!, t, q, has, able);
			if (call) {
				turned = n;
			}
			const to: Hand = call ? otherHand(has) : wants(t, q, has);
			if (to !== has) {
				const u = hash01(pid * 29 + 11, Math.round(t));
				cuts.push({
					at: n,
					to,
					move:
						call === "spin"
							? "spin"
							: call === "snatch"
								? "legs"
								: moveFor(q, has, able, u),
				});
				has = to;
			}
		}
		if (must !== undefined && has !== must) {
			// (One fewer, to have it there - or, none, the one it takes: the
			// last he is free for.)
			if (cuts.length > 0) {
				cuts.pop();
			} else if (hand !== undefined) {
				for (let m = tops.length - 1; m >= (at.has(s) ? 2 : 1); m--) {
					const t = tops[m]!;
					const q = how(tr, t, tops[m - 1]!);
					if (q) {
						const u = hash01(pid * 29 + 11, Math.round(t));
						cuts.push({ at: m, to: must, move: moveFor(q, has, able, u) });
						break;
					}
				}
				// (Nor room for one: the one that brought it over just before
				// not made.)
				if (
					cuts.length === 0 &&
					was?.kind === "hold" &&
					was.style === "cross" &&
					(was.hand ?? "R") === must
				) {
					ball[k - 1] = {
						kind: "hold",
						t0: was.t0,
						pid,
						style: "dribble",
						hand: must,
						...(was.rate === undefined ? {} : { rate: was.rate }),
					};
				}
			}
		}
		// His dribble with those in it: each across in the whole of the bounce
		// it takes the place of, as NBA handlers' were - no quicker than the
		// rest of their dribble (SportVU's bounces either side of a switch of
		// sides 0.68 s apart at the middle, all of them 0.64) - up on the beat
		// it was always going to be.
		has = cuts.length === 0 ? (must ?? first) : first;
		const pieces: BallSeg[] = [];
		let i = k;
		for (const { at, to, move } of cuts) {
			const t0 = tops[at - 1]!;
			const t1 = tops[at]!;
			for (; i < j && ball[i]!.t0 < t0 - 1e-6; i++) {
				(ball[i] as { hand?: Hand }).hand = has;
				pieces.push(ball[i]!);
			}
			// (Straight on from the one before: no bounce of his between.)
			if (pieces.at(-1)?.t0 === t0) {
				pieces.pop();
			}
			if (move === "spin") {
				// (Round with it held in the hand he had it in: see spinBy in
				// director.ts.)
				pieces.push({ kind: "hold", t0, pid, style: "hold", hand: has });
				tr.acts.push({
					t0,
					t1,
					anim: "spinMove",
					look: { x: rimX(tr.team), y: 25 },
					...(has === "L" ? { mirror: true as const } : {}),
				});
				tr.acts.sort((x, y) => x.t0 - y.t0);
			} else {
				pieces.push({
					kind: "hold",
					t0,
					pid,
					style: "cross",
					hand: has,
					move,
					rate: 1000 / (t1 - t0),
				});
			}
			// (On at the rate he was going by then - unless picked up into both
			// hands just as it comes up.)
			while (i < j && ball[i]!.t0 <= t1) {
				i++;
			}
			has = to;
			if (t1 < end - 1) {
				const { rate } = ball[i - 1] as { rate?: number };
				pieces.push({
					kind: "hold",
					t0: t1,
					pid,
					style: "dribble",
					hand: has,
					...(rate === undefined ? {} : { rate }),
				});
			}
		}
		for (; i < j; i++) {
			(ball[i] as { hand?: Hand }).hand = has;
			pieces.push(ball[i]!);
		}
		if (cuts.length > 0) {
			ball.splice(k, j - k, ...pieces);
		}
		k += pieces.length - 1;
	}
};

// HIS DRIBBLE ON THE FLOOR (floor/inGame.ts: the half court the learned
// engine plays, A to R). Its men go where NBA men went, and the ball with
// them - on no beat of his. Here each stretch of it on his own. (And in his
// own hand: see handsThroughout, once it is all laid.)
export const beatsOnFloor = (
	tl: Stepped,
	A: number,
	R: number,
	handle: (pid: number) => number | undefined,
) => {
	const ball = tl.ball;
	const stretches: { pid: number; a: number; b: number }[] = [];
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		if (s.t0 < A || s.t0 >= R || !liveDribble(s) || s.style !== "dribble") {
			continue;
		}
		let j = k + 1;
		while (j < ball.length && ball[j]!.t0 < R) {
			const n = ball[j]!;
			if (n.kind !== "hold" || n.pid !== s.pid || n.style !== "dribble") {
				break;
			}
			j += 1;
		}
		// The next window can start with the same handler still dribbling.
		// Its bounce times belong to that window.
		stretches.push({ pid: s.pid, a: s.t0, b: Math.min(R, ball[j]?.t0 ?? R) });
		k = j - 1;
	}
	for (const { pid, a, b } of stretches) {
		beatOnFloor(tl, pid, a, b, dribbleOwn(pid, handle(pid)), b < R);
	}
};

// SIZING HIS MAN UP, AND HESITATING. What a handler does with himself while
// he keeps his dribble in the one hand: all but stood with his man on him,
// he is never just bouncing it - a jab at him, an in-and-out, a rocker step,
// a shake of his shoulders, up as if to rise and shoot - the finer his
// handle the more of it, one into the next; and going at the rim, braked and
// gone again, he comes up out of his stance over the brake, his man up out
// of his with him. Read off the way he really goes, wherever it is from (the
// director's sizings-up are laid only where he has nowhere to go - see
// workHisMan - and on the learned floor he always has).
// (Within this far of the rim; slower than this, feet a second, his man
// between these two off him, feet, and for this long, ms, at the least; his
// pace over so many steps, ms, either side.)
const SIZE_HALF = 35;
const SIZE_SLOW = 3;
const SIZE_MAN: [number, number] = [2.5, 8];
const SIZE_LEAST = 620;
const SIZE_SPAN = 3;
const SIZE_STEP = 40;
// (Each so long, ms, and that much more; then so long again before the next,
// less for a fine handler; and how many he has in him at one go by his
// handle.)
const SIZE_MS: [number, number] = [520, 160];
const SIZE_REST: [number, number] = [200, 450];
const SIZE_MOST: [number, number][] = [
	[0.32, 0],
	[0.55, 1],
	[0.78, 3],
	[Infinity, 4],
];
// (Braked: from this quick at the rim down to that share of it, within so
// long, ms, and as quick again within that long after - a man within so far.)
const HESI_FAST = 7;
const HESI_BRAKE = 0.5;
const HESI_STOP = 600;
const HESI_GO = 900;
const HESI_MAN = 12;
const HESI_MS: [number, number] = [440, 760];
type SizeUp =
	| "dribbleHesi"
	| "dribbleInOutL"
	| "dribbleInOutR"
	| "dribbleJab"
	| "dribbleRocker"
	| "dribbleShake";
// WHAT IT IS FOR. A move sets up the way he goes off it, and he makes it as he
// is about to: up and down again, or rocked back, and straight at the man it
// had up out of his stance; across in front of him and out again, and off by
// the side the ball never left; his shoulders or his foot one way, and off the
// other. So it is told from where he goes next - `left`, how far off to the left of the
// man he has in front of him (a share of one), none where he goes nowhere
// soon: then only what keeps that man guessing - and by `u` which of those
// that do.
// (Going: this quick, feet a second, within so long after it, ms; and off to a
// side from this much over it.)
const SIZE_GOES = 7;
const SIZE_LEADS = 900;
const SIZE_ASIDE = 0.4;
export const sizeUpFor = (
	u: number,
	fine: number,
	hand: Hand,
	left: number | undefined,
): SizeUp => {
	if (left === undefined || Math.abs(left) < SIZE_ASIDE) {
		return u < 0.55 - 0.2 * fine
			? "dribbleHesi"
			: u < 0.8 - 0.1 * fine
				? "dribbleRocker"
				: "dribbleShake";
	}
	const goes: Hand = left > 0 ? "L" : "R";
	return goes === hand
		? u < 0.75
			? hand === "L"
				? "dribbleInOutL"
				: "dribbleInOutR"
			: "dribbleHesi"
		: // (It is his right foot he jabs with.)
			goes === "L" && u < 0.65
			? "dribbleJab"
			: "dribbleShake";
};
export const sizesHimUp = (
	tl: Stepped,
	handle: (pid: number) => number | undefined,
	from = -Infinity,
) => {
	const ball = tl.ball;
	// (None of it over into the part the next one takes over: see Join.)
	// (Nor of a man nobody is on any more: see letUp.ts.)
	const till = Math.min(tl.joins?.to?.t ?? Infinity, tl.letUp?.t0 ?? Infinity);
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		if (!liveDribble(s)) {
			continue;
		}
		const { pid } = s;
		const crosses: [number, number][] = [];
		let j = k;
		for (; j < ball.length; j++) {
			const n = ball[j]!;
			if (n.kind !== "hold" || n.pid !== pid || n.style === "hold") {
				break;
			}
			if (n.style === "cross") {
				crosses.push([n.t0, ball[j + 1]?.t0 ?? tl.end]);
			}
		}
		const first = k;
		k = j - 1;
		const a = Math.max(from, s.t0 + 200);
		const b = Math.min(till, ball[j]?.t0 ?? tl.end) - 200;
		const tr = tl.tracks.get(pid);
		const h = handle(pid) ?? 0.5;
		const most = SIZE_MOST.find(([top]) => h < top)![1];
		if (!tr || most === 0 || b - a < SIZE_LEAST) {
			continue;
		}
		const fine = Math.max(0, Math.min(1, (h - 0.55) / 0.4));
		const rim = { x: rimX(tr.team), y: 25 };
		const them = [...tl.tracks.values()].filter(
			(o) => o.pid >= 0 && o.team !== tr.team,
		);
		// How he goes, a step at a time: his pace, how much of it is at the rim -
		// from where he is SIZE_SPAN steps either side, each spot of his looked
		// up the once - and the man in front of him, looked for only where he is
		// slow enough to work him, or braked (see manOf).
		type At = { t: number; pace: number; rad: number; man?: Pt; far: number };
		const go: At[] = [];
		const steps = Math.floor((b - a) / SIZE_STEP) + 1;
		const xs: number[] = [];
		const ys: number[] = [];
		for (let i = -SIZE_SPAN; i < steps + SIZE_SPAN; i++) {
			const on = floorSpotTo(tr, a + i * SIZE_STEP, WORKED_AT);
			xs.push(on ? WORKED_AT.x : Number.NaN);
			ys.push(on ? WORKED_AT.y : Number.NaN);
		}
		for (let i = 0; i < steps; i++) {
			const t = a + i * SIZE_STEP;
			const rx = rim.x - xs[i + SIZE_SPAN]!;
			const ry = rim.y - ys[i + SIZE_SPAN]!;
			const L = Math.hypot(rx, ry);
			const over = (2 * SIZE_SPAN * SIZE_STEP) / 1000;
			const vx = (xs[i + 2 * SIZE_SPAN]! - xs[i]!) / over;
			const vy = (ys[i + 2 * SIZE_SPAN]! - ys[i]!) / over;
			const pace = Math.hypot(vx, vy);
			go.push(
				L >= 1 && L <= SIZE_HALF && !Number.isNaN(pace)
					? { t, pace, rad: (vx * rx + vy * ry) / L, far: Infinity }
					: { t, pace: Infinity, rad: 0, far: Infinity },
			);
		}
		const manOf = (i: number): At => {
			const at = go[i]!;
			const px = xs[i + SIZE_SPAN]!;
			const py = ys[i + SIZE_SPAN]!;
			for (const o of them) {
				if (!floorSpotTo(o, at.t, WORKED_AT)) {
					continue;
				}
				const { x, y } = WORKED_AT;
				const d = Math.hypot(x - px, y - py);
				if (
					d < at.far &&
					(x - px) * (rim.x - px) + (y - py) * (rim.y - py) > 0
				) {
					at.far = d;
					at.man = { x, y };
				}
			}
			return at;
		};
		for (let i = 0; i < steps; i++) {
			if (go[i]!.pace < SIZE_SLOW) {
				manOf(i);
			}
		}
		// (Clear of all else he does, his hands and feet the move's.)
		const clear = (t0: number, t1: number) =>
			t0 >= a &&
			t1 <= b &&
			!crosses.some(([c0, c1]) => c0 < t1 && c1 > t0 + 1) &&
			!tr.acts.some((x) => x.t0 < t1 + 150 && x.t1 > t0 - 100);
		const put = (t0: number, t1: number, anim: SizeUp, look: Pt) => {
			tr.acts.push({ t0, t1, anim, look: { ...look } });
			tr.acts.sort((x, y) => x.t0 - y.t0);
		};
		for (let i = 0; i < go.length; i++) {
			const q = go[i]!;
			if (!(q.rad >= HESI_FAST) || q.pace === Infinity) {
				continue;
			}
			let m = i + 1;
			while (
				m < go.length &&
				go[m]!.t - q.t <= HESI_STOP &&
				go[m]!.pace > HESI_BRAKE * q.pace
			) {
				m++;
			}
			if (!(go[m] && go[m]!.t - q.t <= HESI_STOP)) {
				continue;
			}
			while (go[m + 1] && go[m + 1]!.pace < go[m]!.pace) {
				m++;
			}
			const low = go[m]!.man ? go[m]! : manOf(m);
			const on = go.find((x) => x.t > low.t && x.rad >= HESI_FAST);
			if (!on || on.t - low.t > HESI_GO || !low.man || low.far > HESI_MAN) {
				continue;
			}
			const ms = Math.min(HESI_MS[1], Math.max(HESI_MS[0], on.t - q.t));
			const t0 = low.t - 0.45 * ms;
			if (clear(t0, t0 + ms)) {
				put(t0, t0 + ms, "dribbleHesi", low.man);
			}
			i = go.indexOf(on) - 1;
		}
		let left = most;
		for (let i = 0; i < go.length && left > 0;) {
			const q = go[i]!;
			const slow = (x: At) =>
				x.pace < SIZE_SLOW && x.far >= SIZE_MAN[0] && x.far <= SIZE_MAN[1];
			const key = Math.round(q.t);
			const ms = SIZE_MS[0] + SIZE_MS[1] * hash01(pid * 7 + 1, key);
			const n = Math.ceil(ms / SIZE_STEP);
			if (
				i + n >= go.length ||
				!go.slice(i, i + n + 1).every(slow) ||
				!clear(q.t, q.t + ms)
			) {
				i++;
				continue;
			}
			const rest = Math.ceil(
				((SIZE_REST[0] + SIZE_REST[1] * hash01(pid * 7 + 4, key)) *
					(1 - 0.5 * fine)) /
					SIZE_STEP,
			);
			// (How long he could be at it, and when he goes: the last there is room
			// for before he does, right before it.)
			let e = i + n;
			while (
				go[e + 1] &&
				slow(go[e + 1]!) &&
				clear(q.t, go[e + 1]!.t) &&
				e - i < 3 * n + 2 * rest
			) {
				e++;
			}
			const goesAt = (from: number): number => {
				let m = from;
				while (go[m] && go[m]!.t - go[from]!.t <= SIZE_LEADS) {
					if (go[m]!.pace >= SIZE_GOES && go[m]!.pace < Infinity) {
						return m;
					}
					m++;
				}
				return -1;
			};
			const at = e - i < 2 * n + rest && goesAt(e) >= 0 ? e - n : i;
			const here = go[at]!;
			const m = goesAt(at + n);
			let off: number | undefined;
			if (m >= 0) {
				const mx = here.man!.x - xs[at + SIZE_SPAN]!;
				const my = here.man!.y - ys[at + SIZE_SPAN]!;
				const vx = xs[m + 2 * SIZE_SPAN]! - xs[m]!;
				const vy = ys[m + 2 * SIZE_SPAN]! - ys[m]!;
				const all = Math.hypot(mx, my) * Math.hypot(vx, vy) || 1;
				// (His left, facing that man: see crossesWithHim.)
				off = (vx * my - vy * mx) / all;
			}
			const on = ball.slice(first, j).findLast((x) => x.t0 <= here.t + 1) as
				| { hand?: Hand }
				| undefined;
			put(
				here.t,
				here.t + ms,
				sizeUpFor(hash01(pid * 7 + 2, key), fine, on?.hand ?? "R", off),
				here.man!,
			);
			left--;
			i = at + n + rest;
		}
	}
};

// ONLY WITH HIM. Stepped, he goes his own way off his line, not always the
// way he set off (round his man, kept off another): a crossover into the
// hand on the side he is not going after all - taken across to the left as
// he goes right - is no crossover. That one, and the one back that goes
// with it, are left out: the ball stays where it was, in the hand it was in
// either side of them. (Going the way he goes, as the stepping has him -
// see crossOnCuts.)
const CROSS_SEE: [number, number] = [150, 450];
const crossesWithHim = (
	tl: Stepped,
	pid: number,
	laid: Path,
	stretches: Crossed[][],
) => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return;
	}
	const against = (c: Crossed): boolean => {
		const T = c.at;
		const A0 = laid.at(T - CROSS_SEE[0]);
		const A1 = laid.at(T + CROSS_SEE[1]);
		const B0 = floorSpotOf(tr, T - CROSS_SEE[0]);
		const B1 = floorSpotOf(tr, T + CROSS_SEE[1]);
		if (!A0 || !A1 || !B0 || !B1) {
			return false;
		}
		const L = Math.hypot(A1.x - A0.x, A1.y - A0.y);
		if (L < 0.5) {
			return false;
		}
		// (His left, going the way he goes - (fy, -fx), as bodyPoint has it:
		// the floor's y runs toward the camera.)
		const lx = (A1.y - A0.y) / L;
		const ly = -(A1.x - A0.x) / L;
		const off0 = (B0.x - A0.x) * lx + (B0.y - A0.y) * ly;
		const off1 = (B1.x - A1.x) * lx + (B1.y - A1.y) * ly;
		const from = (c.pieces[0] as { hand?: Hand }).hand ?? "R";
		// (Out of his right hand into his left: off to his left.)
		return (from === "R") !== off1 > off0;
	};
	// (Nor with a hand up meanwhile - pointing, calling for it: that is the
	// hand he has free, as it was to be, not the one he would have the ball
	// in.)
	const talking = (from: number, to: number) =>
		tr.arms.some((g) => g.t1 > from - 100 && g.t0 < to + 100);
	for (const done of stretches) {
		for (let j = 0; j + 1 < done.length; j += 2) {
			const out = done[j]!;
			const back = done[j + 1]!;
			if (
				!against(out) &&
				!against(back) &&
				!talking(out.at, back.pieces[1]!.t0)
			) {
				continue;
			}
			uncross(tl.ball, back);
			uncross(tl.ball, out);
		}
	}
};

const probesOf = (
	tl: Stepped,
	pid: number,
	laid: Path,
	held: Spans,
	team: 0 | 1,
	// (The crossovers they put in, if any are to be: see handsThroughout.)
	crossed: Crossed[][] | undefined,
	// (Stood, he works his man his own way: the new sim's man with the
	// ball - see possession/handler.ts. Only going, his way along his line
	// here.)
	stoodHis = false,
): Offsets => {
	const rim = { x: rimX(team), y: 25 };
	// When he has it on his dribble - not stood through a move.
	const dribbling: [number, number][] = [];
	tl.ball.forEach((s, k) => {
		if (liveDribble(s) && s.pid === pid && !s.still) {
			dribbling.push([s.t0, tl.ball[k + 1]?.t0 ?? s.t0]);
		}
	});
	const on = spansAt(dribbling);
	// (Each move set off as the ball comes up - on a top of his dribble, the
	// nearest, and not before `least`: so the crossover goes with it, see
	// crossOnCuts.)
	const onBeat = (t: number, least: number): number => {
		const j = tl.ball.findLastIndex((s) => s.t0 <= t);
		const s = tl.ball[j];
		if (s?.kind !== "hold" || s.pid !== pid || s.style !== "dribble") {
			return t;
		}
		const start = dribbleStart(tl.ball, j);
		const n = beatsAt(tl.ball, start, t);
		const T = beatTime(tl.ball, start, Math.round(n));
		return T >= least
			? T
			: beatTime(
					tl.ball,
					start,
					Math.ceil(beatsAt(tl.ball, start, least) - 1e-6),
				);
	};
	// Each stretch of it with nothing of his on: his moves through it.
	const stretches: Keyed[] = [];
	const begin = laid.from;
	// (Where the play has him going at t, feet a second.)
	const goingAt = (t: number): Pt => {
		const P = laid.at(t - 150);
		const Q = laid.at(t + 150);
		return P && Q
			? { x: (Q.x - P.x) / 0.3, y: (Q.y - P.y) / 0.3 }
			: { x: 0, y: 0 };
	};
	let a = -1;
	const close = (b: number) => {
		if (a >= 0 && b - a >= PROBE_LEAST) {
			const keys: [number, Pt][] = [[a, { x: 0, y: 0 }]];
			let t = a + PROBE_EASE;
			let n = 0;
			let side = hash01(pid * 5 + 1, Math.round(a)) < 0.5 ? -1 : 1;
			// (Whether the last key was a move of his stood at his man: set
			// after one of those before the next - but eased straight on into
			// the first, or into one from going, crossing over as he pulls
			// up: see cuts below.)
			let stood = false;
			for (;;) {
				t = onBeat(
					t,
					keys.length === 1 ? a + PROBE_EASE : keys.at(-1)![0] + PROBE_SET,
				);
				if (t >= b - PROBE_EASE - 500) {
					break;
				}
				const r = hash01(pid * 31 + n, Math.round(t / 50));
				const pick = hash01(pid * 7 + n, Math.round(a));
				const v = goingAt(t);
				const pace = Math.hypot(v.x, v.y);
				if (pace < ROUTE_PACE && stoodHis) {
					// (On his line, left to him.)
					if (keys.at(-1)![1].x !== 0 || keys.at(-1)![1].y !== 0) {
						keys.push([t, { x: 0, y: 0 }]);
					}
					t += PROBE_BEAT[0] + (PROBE_BEAT[1] - PROBE_BEAT[0]) * r;
					stood = false;
				} else if (pace < ROUTE_PACE) {
					// Stood: at his man - set where the last move left him till
					// now, then quick into the next.
					const u = unitVec(laid.at(t) ?? rim, rim);
					const [across, inAt] =
						PROBE_MOVES[Math.floor(pick * PROBE_MOVES.length)]!;
					const o = {
						x: -u.y * across + u.x * inAt,
						y: u.x * across + u.y * inAt,
					};
					// (A beat each, as ever - the move quick at the start of it,
					// the rest of it set.)
					const move = PROBE_MOVE[0] + (PROBE_MOVE[1] - PROBE_MOVE[0]) * r;
					if (!stood || t + move > b - PROBE_EASE - 300) {
						keys.push([t, o]);
					} else {
						const [was, at] = keys.at(-1)!;
						if (t - was > 1) {
							keys.push([t, at]);
						}
						keys.push([t + move, o]);
					}
					t += PROBE_BEAT[0] + (PROBE_BEAT[1] - PROBE_BEAT[0]) * r;
					stood = true;
				} else {
					// Going: his own way along his line.
					const u = { x: v.x / pace, y: v.y / pace };
					if (hash01(pid * 11 + n, Math.round(a)) < ROUTE_CROSS) {
						side = -side;
					}
					const across =
						side *
						(ROUTE_ACROSS[0] + (ROUTE_ACROSS[1] - ROUTE_ACROSS[0]) * pick);
					const along = ROUTE_ALONG[Math.floor(r * ROUTE_ALONG.length)]!;
					keys.push([
						t,
						{
							x: -u.y * across + u.x * along,
							y: u.x * across + u.y * along,
						},
					]);
					t += ROUTE_BEAT[0] + (ROUTE_BEAT[1] - ROUTE_BEAT[0]) * r;
					stood = false;
				}
				n += 1;
			}
			keys.push([b, { x: 0, y: 0 }]);
			if (keys.length > 2) {
				stretches.push({ a, b, keys });
				if (!crossed) {
					a = -1;
					return;
				}
				// Each move from one key to the next that takes him a good way
				// across his line, going: which way, and from when to when.
				const cuts: Cut[] = [];
				for (let k = 1; k < keys.length; k++) {
					const [t0, A] = keys[k - 1]!;
					const [t1, B] = keys[k]!;
					const v = goingAt(t0 + 100);
					const pace = Math.hypot(v.x, v.y);
					if (pace < ROUTE_PACE) {
						continue;
					}
					// (His left, going the way he goes - see bodyPoint.)
					const d = ((B.x - A.x) * v.y - (B.y - A.y) * v.x) / pace;
					if (Math.abs(d) >= CUT_ACROSS) {
						cuts.push({ t0, t1, to: d > 0 ? "L" : "R" });
					}
				}
				crossOnCuts(tl, pid, a, b, cuts, crossed);
			}
		}
		a = -1;
	};
	for (let k = 0; k + 1 < laid.n; k++) {
		const t = begin + k * STEP_MS;
		const pace = paceAt(laid, k);
		const ok =
			pace !== undefined &&
			pace < ROUTE_FASTEST &&
			on.hit(t, t + STEP_MS) &&
			!held.hit(t - 300, t + STEP_MS + 300) &&
			rimFar(laid, k, rim) < WORK_NEAR;
		if (ok && a < 0) {
			a = t;
		} else if (!ok) {
			close(t);
		}
	}
	close(begin + laid.n * STEP_MS);
	return keyed(stretches);
};

// THE BALL GOES WITH HIM, HIS OWN WAY. The new sim's man with the ball
// working his man himself (possession/handler.ts): going across one way and
// then the other, he takes it across into the hand on the side he heads
// for (see crossOnCuts).
// (Across at this pace at least, feet a second, for this long at least,
// ms: heading that way.)
const HAND_ACROSS = 3;
const HAND_SETTLE = 150;
// (By this long after he sets off that way, ms: halfway, see crossOnCuts.)
const HAND_BY = 700;
const handsWithHim = (
	tl: Stepped,
	pid: number,
	samples: readonly Sample[],
	stretches: readonly (readonly [number, number])[],
	team: 0 | 1,
) => {
	const rim = { x: rimX(team), y: 25 };
	for (const [a, b] of stretches) {
		const cuts: Cut[] = [];
		let side: Hand | undefined;
		let next: Hand | undefined;
		let since = a;
		let lo = 0;
		let hi = samples.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (samples[mid]!.t < a) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		for (let i = lo; i < samples.length && samples[i]!.t <= b; i++) {
			const q = samples[i]!;
			// (His left, square to the rim - (fy, -fx), see bodyPoint.)
			const L = Math.hypot(rim.x - q.x, rim.y - q.y) || 1;
			const fx = (rim.x - q.x) / L;
			const fy = (rim.y - q.y) / L;
			const left = q.vx * fy - q.vy * fx;
			const want: Hand | undefined =
				left > HAND_ACROSS ? "L" : left < -HAND_ACROSS ? "R" : undefined;
			if (want !== next) {
				next = want;
				since = q.t;
			}
			if (next !== undefined && next !== side && q.t - since >= HAND_SETTLE) {
				cuts.push({ t0: since, t1: since + HAND_BY, to: next });
				side = next;
			}
		}
		if (cuts.length === 0) {
			continue;
		}
		// (Picked up after it, or gone from his hands: whichever hand.)
		let k = tl.ball.length - 1;
		while (k >= 0 && tl.ball[k]!.t0 > b + STEP_MS) {
			k -= 1;
		}
		const after = tl.ball[k];
		const free =
			!after ||
			after.kind !== "hold" ||
			after.pid !== pid ||
			after.style === "hold";
		crossOnCuts(tl, pid, a, b + STEP_MS, cuts, undefined, free);
	}
};

// BRINGING IT UP. Out past where he works his man (WORK_NEAR), on his way
// up the floor with it, a man doesn't carry it all the way in the one hand:
// every few seconds he takes it across to the other (see crossOnCuts) -
// and back, by the time he gets where he is going.
const SWITCH_EVERY: [number, number] = [2200, 4200];
// (On his way at this pace at least, feet a second; for this long at least,
// ms.)
const SWITCH_PACE = 3;
const SWITCH_LEAST = 2600;
const switchesOf = (
	tl: Stepped,
	pid: number,
	laid: Path,
	held: Spans,
	team: 0 | 1,
) => {
	const rim = { x: rimX(team), y: 25 };
	const dribbling: [number, number][] = [];
	tl.ball.forEach((s, k) => {
		if (liveDribble(s) && s.pid === pid && s.style === "dribble") {
			dribbling.push([s.t0, tl.ball[k + 1]?.t0 ?? s.t0]);
		}
	});
	const on = spansAt(dribbling);
	const stretches: [number, number][] = [];
	let a = -1;
	for (let k = 0; k + 1 < laid.n; k++) {
		const t = laid.from + k * STEP_MS;
		const pace = paceAt(laid, k);
		const ok =
			pace !== undefined &&
			pace >= SWITCH_PACE &&
			on.hit(t, t + STEP_MS) &&
			!held.hit(t - 300, t + STEP_MS + 300) &&
			rimFar(laid, k, rim) >= WORK_NEAR;
		if (ok && a < 0) {
			a = t;
		} else if (!ok && a >= 0) {
			if (t - a >= SWITCH_LEAST) {
				stretches.push([a, t]);
			}
			a = -1;
		}
	}
	for (const [a0, b0] of stretches) {
		const cuts: Cut[] = [];
		let at = a0 + 500 + 700 * hash01(pid * 3 + 1, Math.round(a0));
		let to: Hand =
			((tl.ball.findLast((s) => s.t0 <= a0) as { hand?: Hand } | undefined)
				?.hand ?? "R") === "R"
				? "L"
				: "R";
		for (let n = 0; at < b0 - 600; n++) {
			cuts.push({ t0: at, t1: at + 700, to });
			to = to === "R" ? "L" : "R";
			at +=
				SWITCH_EVERY[0] +
				(SWITCH_EVERY[1] - SWITCH_EVERY[0]) *
					hash01(pid * 7 + n, Math.round(a0));
		}
		crossOnCuts(tl, pid, a0, b0, cuts);
	}
};

// Moves a man makes off where the play has him, stretch by stretch: from
// each key (when, how far off it) to the next, eased.
type Keyed = { a: number; b: number; keys: [number, Pt][] };
// (And when he is making any, as stretches of time.)
type Offsets = ((t: number) => Pt) & { spans: (readonly [number, number])[] };
const keyed = (stretches: Keyed[]): Offsets => {
	const none = { x: 0, y: 0 };
	const at = (t: number): Pt => {
		let lo = 0;
		let hi = stretches.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (stretches[mid]!.a <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		const st = stretches[lo - 1];
		if (!st || !(t < st.b)) {
			return none;
		}
		// (The first key after t: looked for in a loop, nothing made.)
		let k = -1;
		for (let j = 0; j < st.keys.length; j++) {
			if (st.keys[j]![0] > t) {
				k = j;
				break;
			}
		}
		if (k < 1) {
			return none;
		}
		const [t0, A] = st.keys[k - 1]!;
		const [t1, B] = st.keys[k]!;
		const u = t1 > t0 ? (t - t0) / (t1 - t0) : 1;
		const e = u * u * (3 - 2 * u);
		return { x: A.x + (B.x - A.x) * e, y: A.y + (B.y - A.y) * e };
	};
	return Object.assign(at, {
		spans: stretches.map((x) => [x.a, x.b] as const),
	});
};

// How far behind the three-point line (feet) at the end a team attacks -
// and the spot this far behind it, straight out from the rim (straight
// out from the middle of the floor, in the corners).
const CORNER_DEEP = 14;
const beyondArc = (team: 0 | 1, p: Pt): number => {
	const depth = depthOf(team, p);
	return depth < CORNER_DEEP
		? Math.abs(p.y - 25) - 22
		: Math.hypot(depth - RIM_INSET, p.y - 25) - 23.75;
};
const ontoArc = (team: 0 | 1, p: Pt, behind: number): Pt => {
	const depth = depthOf(team, p);
	if (depth < CORNER_DEEP) {
		return { x: p.x, y: 25 + Math.sign(p.y - 25 || 1) * (22 + behind) };
	}
	const rim = { x: rimX(team), y: 25 };
	const u = unitVec(rim, p);
	return {
		x: rim.x + u.x * (23.75 + behind),
		y: rim.y + u.y * (23.75 + behind),
	};
};

// OFF THE BALL, ROUND THE ARC. Going from one spot behind the line to
// another, a man off the ball goes round the line, not straight across
// inside it: kept ARC_BEHIND behind it wherever his way would cut in (on
// it, more or less, once laid down as runs: see KNOT_TOL).
const ARC_BEHIND = 1;
const ARC_LEAST = 6;
// (Cutting in deeper than this (feet) anywhere along it, it is a cut -
// through the lane, along the baseline - not a way round: left be. A man
// coming on ran from halfway along his own sideline to the far corner, the
// middle of it only just inside the line and the rest of it across the lane:
// held out on the line, he was ten feet on round it in a step as he passed
// the rim.)
const ARC_DEEPEST = 4;
const ARC_LOOKS = 8;
const arcsOf = (
	tr: { moves: Move[]; team: 0 | 1; pid: number },
	tl: Stepped,
	laid: Path,
	held: Spans,
	offenseAt: (t: number) => 0 | 1,
): Offsets => {
	const team = tr.team;
	const isRound = (m: Move): boolean => {
		for (let k = 1; k < ARC_LOOKS; k++) {
			const u = k / ARC_LOOKS;
			const b = beyondArc(team, {
				x: m.from.x + (m.to.x - m.from.x) * u,
				y: m.from.y + (m.to.y - m.from.y) * u,
			});
			if (b <= -ARC_DEEPEST || (2 * k === ARC_LOOKS && b >= ARC_BEHIND)) {
				return false;
			}
		}
		return true;
	};
	// (His own holds of the ball: not with it.)
	const mine = spansAt(
		tl.ball.flatMap((s, k) =>
			s.kind === "hold" && s.pid === tr.pid
				? [[s.t0, tl.ball[k + 1]?.t0 ?? s.t0] as const]
				: [],
		),
	);
	// The runs from behind the line to behind it again, cutting in.
	const runs = tr.moves.filter(
		(m) =>
			Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) >= ARC_LEAST &&
			beyondArc(team, m.from) > -0.3 &&
			beyondArc(team, m.to) > -0.3 &&
			isRound(m) &&
			offenseAt((m.t0 + m.t1) / 2) === team,
	);
	const none = { x: 0, y: 0 };
	const at = (t: number): Pt => {
		let lo = 0;
		let hi = runs.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (runs[mid]!.t0 <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		const m = runs[lo - 1];
		if (!m || t >= m.t1) {
			return none;
		}
		const P = laid.at(t);
		if (!P || beyondArc(team, P) >= ARC_BEHIND || mine.hit(t, t + 1)) {
			return none;
		}
		// (Nothing of his on, or about to be.)
		const near = Math.min(t - held.last(t), held.next(t) - t);
		const w = Math.min(1, Math.max(0, near / 300));
		const Q = ontoArc(team, P, ARC_BEHIND);
		return { x: (Q.x - P.x) * w, y: (Q.y - P.y) * w };
	};
	return Object.assign(at, {
		spans: runs.map((m) => [m.t0, m.t1] as const),
	});
};

// A DRIVE GOES ROUND, NOT ON A RAIL. Driving it - a dribble run of his of
// any length, at a drive's pace - a man does not go dead straight from
// where he sets off to where he is going, like a thing on a rail: he bends
// round his man, out wide of him and back in - BEND_SHARE of its length out
// at the middle of it, no more than BEND_MOST - away from the man of theirs
// in his way, or, nobody in it, his own way each time. Where he sets off
// from and where he gets to stay where the play has them; his man goes
// with him (see stepTimeline).
const BEND_LEAST = 8;
const BEND_PACE = 8;
const BEND_SHARE = 0.12;
const BEND_MOST = 2.6;
// (A man of theirs this near his way early on (feet): bent away from him.)
const BEND_NEAR = 9;
const bendsOf = (
	tr: { moves: Move[]; team: 0 | 1; pid: number },
	tl: Stepped,
	laid: Path,
	held: Spans,
	// The nearest man of theirs where the play has him at t, if any.
	foeAt: (t: number, P: Pt) => Pt | undefined,
): Offsets => {
	// (Only with it on his dribble.)
	const mine = spansAt(
		tl.ball.flatMap((s, k) =>
			s.kind === "hold" && s.pid === tr.pid && s.style !== "hold"
				? [[s.t0, tl.ball[k + 1]?.t0 ?? s.t0] as const]
				: [],
		),
	);
	type Leg = {
		t0: number;
		t1: number;
		from: Pt;
		ux: number;
		uy: number;
		L: number;
		// Out to his left (less than nothing: his right), at its middle.
		out: number;
	};
	const legs: Leg[] = [];
	for (const m of tr.moves) {
		const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
		const secs = (m.t1 - m.t0) / 1000;
		if (
			m.anim !== "dribble" ||
			L < BEND_LEAST ||
			secs <= 0 ||
			L / secs < BEND_PACE ||
			// (On his dribble from the start, and most of the way: gathering
			// it up at the end of it, for a layup, say, still a drive.)
			!mine.hit(m.t0, m.t0 + 1) ||
			!mine.hit(m.t0 + (m.t1 - m.t0) * 0.6, m.t0 + (m.t1 - m.t0) * 0.6 + 1)
		) {
			continue;
		}
		const ux = (m.to.x - m.from.x) / L;
		const uy = (m.to.y - m.from.y) / L;
		const far = Math.min(BEND_MOST, BEND_SHARE * L);
		const early = m.t0 + (m.t1 - m.t0) * 0.35;
		const P = laid.at(early) ?? m.from;
		const Q = foeAt(early, P);
		let side =
			Q && Math.hypot(Q.x - P.x, Q.y - P.y) < BEND_NEAR
				? ux * (Q.y - P.y) - uy * (Q.x - P.x) > 0
					? -1
					: 1
				: hash01(tr.pid * 13 + 7, Math.round(m.t0)) < 0.5
					? -1
					: 1;
		// (Not out over a line: the other way round, or straight.)
		const mid = { x: (m.from.x + m.to.x) / 2, y: (m.from.y + m.to.y) / 2 };
		const onFloor = (s: number) => {
			const B = { x: mid.x - uy * far * s, y: mid.y + ux * far * s };
			const I = inPlay(B);
			return I.x === B.x && I.y === B.y;
		};
		if (!onFloor(side)) {
			side = -side;
		}
		if (!onFloor(side)) {
			continue;
		}
		legs.push({ t0: m.t0, t1: m.t1, from: m.from, ux, uy, L, out: far * side });
	}
	legs.sort((a, b) => a.t0 - b.t0);
	const none = { x: 0, y: 0 };
	const at = (t: number): Pt => {
		let lo = 0;
		let hi = legs.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (legs[mid]!.t0 <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		const g = legs[lo - 1];
		if (!g || t >= g.t1) {
			return none;
		}
		const P = laid.at(t);
		if (!P) {
			return none;
		}
		// (How far along it the play has him, and out at that: none at
		// either end, most at the middle, eased in and out.)
		const u = Math.min(
			1,
			Math.max(0, ((P.x - g.from.x) * g.ux + (P.y - g.from.y) * g.uy) / g.L),
		);
		const s = Math.sin(Math.PI * u);
		// (Nothing of his on, or about to be.)
		const near = Math.min(t - held.last(t), held.next(t) - t);
		const k = g.out * s * s * Math.min(1, Math.max(0, near / 300));
		return { x: -g.uy * k, y: g.ux * k };
	};
	return Object.assign(at, {
		spans: legs.map((g) => [g.t0, g.t1] as const),
	});
};

// OFF THE BALL, GETTING OPEN. Stood a while off the ball with nothing of
// his coming, a man does not wait where the play put him like a cone: now
// and then he relocates a step - along the arc, a step in, a step out -
// a quick step, a player's (OPEN_MOVE, ms), not a slow glide across - and
// sets his feet there a while (long enough to spot up, to call for it:
// see offBall in evaluate.ts). Back where the play wants him as he next
// goes. (His man goes with him, a beat late: see stepTimeline.)
const OPEN_LEAST = 3000;
const OPEN_FIRST: [number, number] = [600, 1800];
const OPEN_MOVE: [number, number] = [400, 560];
const OPEN_HOLD: [number, number] = [1700, 3000];
const OPEN_NEAR = 30;
const OPEN_OUT = 500;
// (Along the arc, in toward the rim - feet.)
const OPEN_SPOTS: [number, number][] = [
	[1.6, 0],
	[-1.6, 0],
	[0.8, 1],
	[-0.8, 1],
	[0.9, -0.8],
	[-0.9, -0.8],
	[0, 1.3],
];
const openingsOf = (
	tl: Stepped,
	pid: number,
	laid: Path,
	held: Spans,
	team: 0 | 1,
	offenseAt: (t: number) => 0 | 1,
	// (When the ball is in play: in a man's hands on the floor, not at a
	// free throw.)
	live: Spans,
): Offsets => {
	const rim = { x: rimX(team), y: 25 };
	const beyond = (p: Pt) => beyondArc(team, p);
	const mine = spansAt(
		tl.ball.flatMap((s, k) =>
			s.kind === "hold" && s.pid === pid
				? [[s.t0, tl.ball[k + 1]?.t0 ?? s.t0] as const]
				: [],
		),
	);
	const stretches: Keyed[] = [];
	let a = -1;
	const close = (b: number) => {
		if (a < 0) {
			return;
		}
		// (Not till he is back from the last.)
		a = Math.max(a, stretches.at(-1)?.b ?? -Infinity);
		if (b - a >= OPEN_LEAST) {
			const keys: [number, Pt][] = [[a, { x: 0, y: 0 }]];
			let at = { x: 0, y: 0 };
			let n = 0;
			let t =
				a +
				OPEN_FIRST[0] +
				(OPEN_FIRST[1] - OPEN_FIRST[0]) * hash01(pid * 3 + 7, Math.round(a));
			for (;;) {
				const r = hash01(pid * 29 + n, Math.round(t / 50));
				const move = OPEN_MOVE[0] + (OPEN_MOVE[1] - OPEN_MOVE[0]) * r;
				if (t + move > b - 300) {
					break;
				}
				const P = laid.at(t) ?? rim;
				const u = unitVec(P, rim);
				const [across, inAt] =
					OPEN_SPOTS[
						Math.floor(hash01(pid * 19 + n, Math.round(a)) * OPEN_SPOTS.length)
					]!;
				let o = {
					x: -u.y * across + u.x * inAt,
					y: u.x * across + u.y * inAt,
				};
				const Q = { x: P.x + o.x, y: P.y + o.y };
				const kept = inPlay(Q);
				// (On the floor, and behind the line if he was.)
				if (
					Math.hypot(kept.x - Q.x, kept.y - Q.y) > 0.01 ||
					(beyond(P) > 0.3 && beyond(Q) < 0.5)
				) {
					o = { x: 0, y: 0 };
				}
				keys.push([t, at], [t + move, o]);
				at = o;
				t +=
					move +
					OPEN_HOLD[0] +
					(OPEN_HOLD[1] - OPEN_HOLD[0]) * hash01(pid * 23 + n, Math.round(a));
				n += 1;
			}
			keys.push([b, at], [b + OPEN_OUT, { x: 0, y: 0 }]);
			if (keys.length > 3) {
				stretches.push({ a, b: b + OPEN_OUT, keys });
			}
		}
		a = -1;
	};
	const begin = laid.from;
	for (let k = 0; k + 1 < laid.n; k++) {
		const t = begin + k * STEP_MS;
		const pace = paceAt(laid, k);
		const ok =
			pace !== undefined &&
			pace < 0.7 &&
			offenseAt(t) === team &&
			live.hit(t, t + STEP_MS) &&
			!mine.hit(t - 300, t + STEP_MS + 300) &&
			!held.hit(t - 600, t + STEP_MS + 600) &&
			rimFar(laid, k, rim) < OPEN_NEAR;
		if (ok && a < 0) {
			a = t;
		} else if (!ok) {
			close(t);
		}
	}
	close(begin + laid.n * STEP_MS);
	return keyed(stretches);
};

// OFF THE BALL, WITH THE DRIVE. The man with the ball putting it on the
// floor hard at the rim, the men spotted up round the arc do not stand and
// watch him go: each slides along the line, away from where he is taking it
// - to the open spot his kick-out would find, the corner man lifting if the
// drive comes down his baseline - a quick few steps a beat after he goes,
// and set there till the play next moves him. (His man goes with him only
// as far as he is still up on him - sunk in to help on the drive, he is
// left: see stepTimeline. And not a man the ball is coming to, nor anyone
// with something of his own on: see held.)
// A drive: the ball handler going at least this fast (feet a second), this
// share of it at the rim, from no farther out than this (feet), for at
// least this long (ms).
const DRIVE_PACE = 9;
const DRIVE_AT = 0.6;
const DRIVE_FROM = 30;
const DRIVE_LEAST = 300;
// The men drifting with it: this far out from the rim at least (feet),
// stood (no faster than this, feet a second); this far along the line
// (feet), a beat after the drive sets off (ms), at a few quick steps' pace
// (feet a second); no nearer a teammate than this (feet); and set there
// till the play moves him, at the most this long after the drive (ms),
// then back onto where the play has him over this long (ms).
const DRIFT_FROM = 16;
const DRIFT_STOOD = 3;
const DRIFT_FT: [number, number] = [2.5, 3.5];
const DRIFT_REACT: [number, number] = [180, 350];
const DRIFT_PACE = 11;
const DRIFT_ROOM = 6;
const DRIFT_HOLD = 2200;
const DRIFT_BACK = 700;
type Drive = { team: 0 | 1; holder: number; a: number; b: number; end: Pt };
const drivesIn = (
	tl: Stepped,
	laid: Map<number, Path>,
	live: Spans,
): Drive[] => {
	const out: Drive[] = [];
	tl.ball.forEach((s, k) => {
		if (s.kind !== "hold" || s.style === "hold") {
			return;
		}
		const L = laid.get(s.pid);
		const team = tl.tracks.get(s.pid)?.team;
		if (!L || team === undefined) {
			return;
		}
		const rim = { x: rimX(team), y: 25 };
		const end = tl.ball[k + 1]?.t0 ?? s.t0;
		let a = -1;
		let last = -1;
		const close = () => {
			const P = last >= 0 ? L.at(last) : undefined;
			if (a >= 0 && P && last - a >= DRIVE_LEAST) {
				out.push({ team, holder: s.pid, a, b: last, end: P });
			}
			a = -1;
		};
		for (let t = s.t0; t < end; t += 2 * STEP_MS) {
			const P = L.at(t);
			const Q = L.at(t + 150);
			let on = false;
			if (P && Q && live.hit(t, t + 1)) {
				const v = Math.hypot(Q.x - P.x, Q.y - P.y) / 0.15;
				const r0 = Math.hypot(P.x - rim.x, P.y - rim.y);
				const r1 = Math.hypot(Q.x - rim.x, Q.y - rim.y);
				on =
					v >= DRIVE_PACE &&
					(r0 - r1) / 0.15 >= DRIVE_AT * v &&
					r0 <= DRIVE_FROM;
			}
			if (on) {
				if (a < 0) {
					a = t;
				}
				last = t;
			} else {
				close();
			}
		}
		close();
	});
	return out.sort((x, y) => x.a - y.a);
};
const driftsOf = (
	tl: Stepped,
	pid: number,
	laid: Path,
	held: Spans,
	team: 0 | 1,
	drives: Drive[],
	all: Map<number, Path>,
	// (Already making a move of his own then: left to that.)
	busy: Spans,
): Offsets => {
	const rim = { x: rimX(team), y: 25 };
	const beyond = (p: Pt) => beyondArc(team, p);
	const mates = [...tl.tracks.values()]
		.filter((o) => o.team === team && o.pid !== pid && o.pid >= 0)
		.map((o) => all.get(o.pid))
		.filter((x): x is Path => x !== undefined);
	const stretches: Keyed[] = [];
	for (const d of drives) {
		if (d.team !== team || d.holder === pid) {
			continue;
		}
		const a =
			d.a +
			DRIFT_REACT[0] +
			(DRIFT_REACT[1] - DRIFT_REACT[0]) * hash01(pid * 41 + 3, Math.round(d.a));
		const Q = laid.at(a);
		const Q1 = laid.at(a + 200);
		if (
			!Q ||
			!Q1 ||
			a < (stretches.at(-1)?.b ?? -Infinity) ||
			Math.hypot(Q.x - rim.x, Q.y - rim.y) < DRIFT_FROM ||
			Math.hypot(Q1.x - Q.x, Q1.y - Q.y) / 0.2 > DRIFT_STOOD ||
			held.hit(d.a - 300, d.b + 600) ||
			busy.hit(d.a - 300, d.b + 600)
		) {
			continue;
		}
		const u = unitVec(rim, Q);
		const along = { x: -u.y, y: u.x };
		const L =
			DRIFT_FT[0] +
			(DRIFT_FT[1] - DRIFT_FT[0]) * hash01(pid * 43 + 1, Math.round(d.a));
		let best: Pt | undefined;
		let far = -Infinity;
		for (const side of [1, -1]) {
			let T = { x: Q.x + along.x * L * side, y: Q.y + along.y * L * side };
			// (Out behind the line, he stays behind it.)
			if (beyond(Q) > 0.3 && beyond(T) < 0.5) {
				T = ontoArc(team, T, Math.max(0.5, Math.min(1.5, beyond(Q))));
			}
			T = inPlay(T);
			if (Math.hypot(T.x - Q.x, T.y - Q.y) < L * 0.6) {
				continue;
			}
			// (Into nobody's spot.)
			if (
				mates.some((m) => {
					const M = m.at(a);
					return (
						M !== undefined && Math.hypot(M.x - T.x, M.y - T.y) < DRIFT_ROOM
					);
				})
			) {
				continue;
			}
			const away = Math.hypot(T.x - d.end.x, T.y - d.end.y);
			if (away > far) {
				far = away;
				best = T;
			}
		}
		if (!best || far <= Math.hypot(Q.x - d.end.x, Q.y - d.end.y)) {
			continue;
		}
		const o = { x: best.x - Q.x, y: best.y - Q.y };
		const go = 200 + (Math.hypot(o.x, o.y) / DRIFT_PACE) * 1000;
		// Set there till the play next moves him - or something of his comes
		// up - and no longer than DRIFT_HOLD.
		let e = d.b + DRIFT_HOLD;
		for (let t = d.b; t < e; t += 2 * STEP_MS) {
			const P = laid.at(t);
			const P1 = laid.at(t + 150);
			if (
				!P ||
				!P1 ||
				Math.hypot(P1.x - P.x, P1.y - P.y) / 0.15 > DRIFT_STOOD
			) {
				e = t;
				break;
			}
		}
		e = Math.min(e, held.next(d.b) - DRIFT_BACK - 200);
		if (e < a + go + 200) {
			continue;
		}
		stretches.push({
			a,
			b: e + DRIFT_BACK,
			keys: [
				[a, { x: 0, y: 0 }],
				[a + go, o],
				[e, o],
				[e + DRIFT_BACK, { x: 0, y: 0 }],
			],
		});
	}
	return keyed(stretches);
};

// HIS MAN WITH HIM. A defender up on a man goes where that man really goes
// - not only where the play laid him out - a beat behind him: the man
// he guards the nearest of the other side to where the play has him, all
// of it the nearer they are (a step back from it in help, none of it off
// him).
const GUARD_FULL = 7;
const GUARD_NONE = 12;
const GUARD_TIE = 1;
// The help: a man of theirs off the man with the ball goes this share of
// what that man does of his own - all of it within HELP_NEAR of him (feet),
// none of it past HELP_FAR.
const HELP_SHARE = 0.35;
const HELP_NEAR = 10;
const HELP_FAR = 22;
// (Nobody's way of his own to go with.)
const NO_WAY: Readonly<Pt> = { x: 0, y: 0 };
// (His own beat, ms - on top of the moment his legs take to answer it.)
const GUARD_LAG: [number, number] = [90, 200];
// On defense a man goes where the play has him now, seeing nothing of it
// ahead: the play has him reacting to his man already (see mark in
// director.ts) - here he doesn't get ahead of that. What his man does of
// his own here (see probesOf, openingsOf) he answers his own beat late
// (GUARD_LAG). Into anything he has to be there for on time (his acts, the
// picture's cuts, the ball changing hands) he sees it coming again and
// leaves his man's moves be - all of it this long (ms) off one.
const REACT_RAMP = 600;

// The lines that stop the game, everybody off to the bench.
const STOPS = /^(timeout|endOfPeriod|period|overtime|gameOver)$/;

// The whole game stepped: every man's tracks re-laid as he would really
// move them. (In place.)
export const stepTimeline = <T extends Stepped>(
	tl: T,
	// The stretches the picture hurries past (see SKIP_RESUME_MS).
	skip: readonly (readonly [number, number])[] = [],
	// How each man is moved after where he is wanted, at real speed: today's
	// way (follow), or another's (see possession/follow.ts).
	followFor?: (pid: number) => typeof follow | undefined,
	// The new sim's defense (see possession/defense.ts): each defender
	// guarding his man himself.
	defending?: Defending,
	// And its offense (possession/offense.ts): each man off the ball working
	// his spot himself - in place of the steps aside below that get him open
	// and drift him with a drive.
	attacking?: Attacking,
	// Whether which hand he has it in is chosen after, all of it at once (see
	// handsThroughout): none of it here, then.
	handsAfter = false,
): T => {
	// (The moment of each - see withinShot.ts: a step that ends after it is his
	// first in the next shot.)
	const cut = cutSpans(tl.cuts);
	// (Those of them long enough, each cut short of where it plays at its
	// pace again - in order, none overlapping.)
	const skips: [number, number][] = [];
	for (const [a0, b0] of [...skip].sort((x, y) => x[0] - y[0])) {
		const a = a0 + SKIP_ENTER_MS;
		const b = b0 - SKIP_RESUME_MS;
		const prev = skips.at(-1);
		if (prev && a <= prev[1]) {
			prev[1] = Math.max(prev[1], b);
		} else if (b - a >= SKIP_LEAST_MS) {
			skips.push([a, b]);
		}
	}
	const skipAt = (t: number): readonly [number, number] | undefined => {
		let lo = 0;
		let hi = skips.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (skips[mid]![0] <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		const w = skips[lo - 1];
		return w && t < w[1] ? w : undefined;
	};
	const men = [...tl.tracks.values()].filter(
		(tr) => tr.pid >= 0 && tr.moves.length > 0,
	);
	// (Joined live to the part before, or the next: see Join.)
	const first = tl.joins?.from;
	const over = tl.joins?.to;
	const joins = [first, over].filter((x) => x !== undefined);
	// When each man is stepped from, and till.
	const beginOf = (tr: (typeof men)[number]): number => {
		const from = Math.max(0, tr.moves[0]!.t0 - STEPPED_FROM);
		return first
			? first.t
			: over
				? // (On the beat of the join.)
					Math.floor(from / STEP_MS) * STEP_MS
				: from;
	};
	const endOf = (tr: (typeof men)[number]): number => {
		const end = tr.moves.at(-1)!.t1 + 1000;
		return Math.min(
			first ? Math.max(end, first.t + 1000) : end,
			over ? over.t + JOIN_ON : Infinity,
		);
	};
	// Where the play has each man, step by step.
	const laid = new Map<number, Path>();
	const helds = new Map<number, Spans>();
	// (Nobody moved while they are all read: see whileStill.)
	whileStill(() => {
		for (const tr of men) {
			const from = first ? first.t - JOIN_LEAD : beginOf(tr);
			const until = endOf(tr) + LOOK_MOST * 1000;
			// (At a join, where it has him for it - eased over to it and back, if
			// anything since has had him somewhere else.)
			const eased = joins.flatMap((J) => {
				const want = J.at.get(tr.pid);
				const has = want && floorSpotOf(tr, J.t);
				return has && (has.x !== want.x || has.y !== want.y)
					? [{ t: J.t, dx: want.x - has.x, dy: want.y - has.y }]
					: [];
			});
			let n = 0;
			for (let t = from; t <= until; t += STEP_MS) {
				n += 1;
			}
			const cutIn = new Map<number, number>();
			for (const c of tl.cuts) {
				if (c >= from && c < until) {
					cutIn.set(Math.floor((c - from) / STEP_MS), c);
				}
			}
			// (Each step's time gone on to as it always was, a step added at a
			// time.)
			let t = from;
			laid.set(
				tr.pid,
				pathOf(from, n, cutIn.size > 0 ? cutIn : undefined, (k, out) => {
					// (Right as the picture cuts: once it has.)
					const was = cutIn.get(k - 1);
					const on = floorSpotTo(
						tr,
						was === undefined ? t : Math.max(t, was + PUT_MS),
						out,
					);
					for (const e of eased) {
						const u = 1 - Math.abs(t - e.t) / JOIN_EASE;
						if (on && u > 0) {
							const w = u * u * (3 - 2 * u);
							out.x += e.dx * w;
							out.y += e.dy * w;
						}
					}
					t += STEP_MS;
					stagingTick();
					return on;
				}),
			);
		}
	});
	// The ball up for a jump: each where the play has him till it is tipped, and
	// nobody sees before then who has it and where that takes him (into the
	// circle for it is a violation).
	const tips = tl.beats.flatMap((b) =>
		b.type === "jumpBall" ? [b.actionStart] : [],
	);
	const tillTipped = tips.map((tip): [number, number] => [tip - STEP_MS, tip]);
	const tossed = (t: number) =>
		tips.some((tip) => t < tip && t > tip - LOOK_MOST * 1000 - STEP_MS);
	// (The moment he goes off the floor: there for it, as for one of his
	// acts, where whatever takes him from there has him.)
	const offFloor = (tr: (typeof men)[number]): [number, number][] =>
		tr.shown.flatMap(([at, on], k) =>
			!on && k > 0 && tr.shown[k - 1]![1]
				? [[at - STEP_MS, at] as [number, number]]
				: [],
		);
	// (His steps, none taken yet - but those the play has him come into a
	// part joined live with.)
	const rowsOf = (tr: (typeof men)[number]): StepRows => {
		const rows = new StepRows();
		if (first) {
			const L = laid.get(tr.pid)!;
			for (let t = first.t - JOIN_LEAD; t < first.t; t += STEP_MS) {
				const a = L.at(t);
				const b = L.at(t + STEP_MS);
				if (a) {
					rows.push({
						t,
						x: a.x,
						y: a.y,
						vx: b ? ((b.x - a.x) * 1000) / STEP_MS : 0,
						vy: b ? ((b.y - a.y) * 1000) / STEP_MS : 0,
					});
				}
			}
		}
		return rows;
	};
	for (const tr of men) {
		// (His acts - the moment he goes off the floor, and a jump ball tipped.)
		helds.set(
			tr.pid,
			spansAt([
				...tr.acts.map((x) => [x.t0, x.t1] as const),
				...offFloor(tr),
				...tillTipped,
			]),
		);
	}
	// Who has the ball, from when.
	const offenseAt = (t: number): 0 | 1 => {
		let lo = 0;
		let hi = tl.poss.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (tl.poss[mid]![0] <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo > 0 ? tl.poss[lo - 1]![1] : 1;
	};
	// A shot up, till it is rebounded: every man going for it - to the glass,
	// boxing out - when the play has him go, no beat to it (who goes when is
	// the play's: see crash and boxOut in director.ts).
	// (The new sim's: not a pass bounced to a man - out of the passer's hands
	// down to the floor, and up off it into the other's. A pass is played by
	// every man as he plays it, the play's men as the play has them.)
	const shots = tl.ball.flatMap((s, i) => {
		if (s.kind !== "fly" || !("pid" in s.from) || "pid" in s.to) {
			return [];
		}
		const next = tl.ball[i + 1];
		const bounced =
			defending !== undefined &&
			s.to.z < 1 &&
			next?.kind === "fly" &&
			next.t0 === s.t1 &&
			"pid" in next.to;
		return bounced ? [] : [[s.t0 - SHOT_BEFORE, s.t1 + SHOT_AFTER] as const];
	});
	const sharp = spansAt(shots);
	// The ball won off the other team: whoever has it now is off with it as the
	// play has him off - as soon as NBA men are, all told (see runOut.ts) - no
	// beat to it on top. It is his to go with, nobody else's move he waits on.
	const teams = new Map(men.map((tr) => [tr.pid, tr.team]));
	const wonIt = wonBy(tl.ball, (pid) => teams.get(pid));
	// Each man stepped after what he wants, over his stretches on the floor
	// - those of them from `lo` till `hi` (ms), on into `samples`.
	// When each has the ball over half court in the play - from a second before he
	// has it, if he keeps it there - and the baseline he attacks (rules.ts).
	const overHalf = new Map<number, { base: number; spans: Spans }>();
	for (const tr of men) {
		const base = rimX(tr.team) < COURT_W / 2 ? 0 : COURT_W;
		const over = (P: Pt) =>
			Math.abs(P.x - base) <= OVER_HALF && P.y >= 0 && P.y <= COURT_H;
		const spans: [number, number][] = [];
		let has: number | undefined;
		tl.ball.forEach((s, i) => {
			if (s.kind !== "hold" || s.pid !== tr.pid) {
				has = undefined;
				return;
			}
			has ??= s.t0;
			const after = tl.ball[i + 1];
			if (after?.kind === "hold" && after.pid === tr.pid) {
				return;
			}
			const a = has;
			const b = after?.t0 ?? tl.end;
			const his = tr.moves.filter((m) => m.t0 < b && m.t1 > a);
			const at = tr.moves.findLast((m) => m.t0 <= a);
			const u = at ? Math.min(1, (a - at.t0) / Math.max(1, at.t1 - at.t0)) : 0;
			if (
				at &&
				over({
					x: at.from.x + (at.to.x - at.from.x) * u,
					y: at.from.y + (at.to.y - at.from.y) * u,
				}) &&
				his.every((m) => over(m.to))
			) {
				spans.push([a - PULLS_UP_FROM, b]);
			}
		});
		if (spans.length > 0) {
			overHalf.set(tr.pid, { base, spans: spansAt(spans) });
		}
	}
	const keepsOver = (pid: number, t: number): number | undefined => {
		const his = overHalf.get(pid);
		return his?.spans.hit(t, t + 1) ? his.base : undefined;
	};
	const stepInto = (
		tr: (typeof men)[number],
		want: WantTo,
		seeAt: ((t: number) => number) | undefined,
		samples: StepRows,
		lo = -Infinity,
		hi = Infinity,
		// (What of his pins him to the play, if not all his acts.)
		heldBy?: Spans,
	) => {
		const held = heldBy ?? helds.get(tr.pid)!;
		// (Nor in the post: backing in on his man, he goes when he goes -
		// and his man, on his back, gives ground as he comes.)
		const post: (readonly [number, number])[] = [];
		for (const m of tr.moves) {
			if (m.anim === "post" || m.anim === "back") {
				post.push([m.t0 - STEP_MS, m.t1] as const);
			}
		}
		const won = (wonIt.get(tr.pid) ?? []).map((t) => [t, t + WON_MS] as const);
		const his =
			post.length + won.length > 0
				? spansAt([...shots, ...post, ...won])
				: sharp;
		const overAt = overHalf.has(tr.pid)
			? (t: number) => keepsOver(tr.pid, t)
			: undefined;
		const begin = beginOf(tr);
		const end = endOf(tr);
		tr.shown.forEach(([at, on], k) => {
			const whole = Math.max(begin, at);
			// (From `lo` on, on the stretch's own beat - a beat of it given as
			// `lo` that beat, not the next one for a rounding.)
			const from =
				lo > whole
					? whole + Math.ceil((lo - whole) / STEP_MS - 1e-6) * STEP_MS
					: whole;
			const until = Math.min(end, tr.shown[k + 1]?.[0] ?? end, hi);
			if (!on || !(until > from)) {
				return;
			}
			const stepped = (a: number, b: number) => {
				// (Coming out of a stretch hurried past: on from where that
				// left him.)
				const before = samples.last;
				for (const q of (followFor?.(tr.pid) ?? follow)(
					want,
					a,
					b,
					held,
					cut,
					(t) =>
						REACT_MS[0] +
						(REACT_MS[1] - REACT_MS[0]) *
							hash01(tr.pid * 17 + 3, Math.round(t / 100)),
					seeAt,
					his,
					before && a - before.t <= STEP_MS + 1 ? before : undefined,
					overAt,
				)) {
					samples.push(q);
					stagingTick();
				}
			};
			// (Hurried past: after where he wants to be, no harder than a man
			// gets going, pulls up or turns, no faster than he goes - on from
			// where he was stepped to, going as he was going.)
			const putOn = (a: number, b: number) => {
				// (Something of his about to start: there for it, stood, a beat
				// before - as stepping has him, not arriving as it starts. And
				// just over: still there a beat after, not off as it ends.)
				const shot = withinShot(want, cut);
				const target = (t: number, out: Pt): boolean => {
					const due = shot.next(held, t);
					const was = held.last(t);
					return (
						(due > t && due - t <= 2 * STEP_MS
							? shot.want(due, out)
							: was < t && t - was <= 2 * STEP_MS && !cut.hit(was, t)
								? shot.want(was, out)
								: false) || shot.want(t, out)
					);
				};
				const dt = STEP_MS / 1000;
				const last = samples.last;
				const going = last && a - last.t <= STEP_MS + 1;
				let p: Pt | undefined = going ? { x: last.x, y: last.y } : undefined;
				let vx = going ? last.vx : 0;
				let vy = going ? last.vy : 0;
				// (Where he wants to be this step and the next, each in its own.)
				let W: Pt = { x: 0, y: 0 };
				let T: Pt = { x: 0, y: 0 };
				let hasT = target(a, T);
				for (let t = a; t <= b; t += STEP_MS) {
					shot.from(t);
					const next = W;
					W = T;
					T = next;
					const hasW = cut.hit(t - STEP_MS, t) ? target(t, W) : hasT;
					hasT = target(t + STEP_MS, T);
					if (!hasW) {
						p = undefined;
						continue;
					}
					// (How fast where he wants to be goes.)
					const wx = hasT ? (T.x - W.x) / dt : 0;
					const wy = hasT ? (T.y - W.y) / dt : 0;
					const short = p ? Math.hypot(W.x - p.x, W.y - p.y) : 0;
					const most = catchUpTo(Math.hypot(wx, wy), Math.hypot(vx, vy));
					if (
						p &&
						short > most * dt &&
						held.hit(t - STEP_MS, t) &&
						!cut.hit(t - STEP_MS, t)
					) {
						// (Still short of it as it starts: on to it, as stepping
						// has him go - see follow.)
						vx = ((W.x - p.x) / short) * most;
						vy = ((W.y - p.y) / short) * most;
						p = { x: p.x + vx * dt, y: p.y + vy * dt };
					} else if (
						!p ||
						held.hit(t - STEP_MS, t) ||
						cut.hit(t - STEP_MS, t)
					) {
						// (Doing something, or the picture cutting: there, as
						// stepping puts him.)
						p = { x: W.x, y: W.y };
						vx = wx;
						vy = wy;
					} else {
						// (Something of his coming: there for it by then, however
						// hard that takes - not put there as it starts.)
						const due = shot.next(held, t) - t;
						const settle =
							due < ONTO_MS ? Math.max(dt, due / 1000 - dt) : SKIP_SETTLE;
						let gx = wx + (W.x - p.x) / settle;
						let gy = wy + (W.y - p.y) / settle;
						const g = Math.hypot(gx, gy);
						const top =
							due < ONTO_MS
								? Math.min(
										TOP,
										Math.max(
											Math.hypot(wx, wy),
											Math.hypot(vx, vy) + HELD_PUSH * dt,
										),
									)
								: TOP;
						if (g > top) {
							gx *= top / g;
							gy *= top / g;
						}
						const ax = gx - vx;
						const ay = gy - vy;
						const A = Math.hypot(ax, ay);
						const k =
							due >= ONTO_MS && A > SKIP_ACCEL * dt ? (SKIP_ACCEL * dt) / A : 1;
						vx += ax * k;
						vy += ay * k;
						p = { x: p.x + vx * dt, y: p.y + vy * dt };
					}
					samples.push({ t, x: p.x, y: p.y, vx, vy });
					stagingTick();
				}
			};
			// (His steps on the stretch's own beat, from its start - up to
			// `hi`, not on it: that one is the next stretch's.)
			const last = until === hi ? until - 1e-6 : until - 1;
			let t = from;
			while (t <= last) {
				const w = skipAt(t);
				if (w) {
					const b = Math.min(
						last,
						from + Math.ceil((w[1] - from) / STEP_MS) * STEP_MS - STEP_MS,
					);
					putOn(t, b);
					t = b + STEP_MS;
					continue;
				}
				// (Up to the next stretch hurried past, on the beat.)
				let lo = 0;
				let hi = skips.length;
				while (lo < hi) {
					const mid = (lo + hi) >> 1;
					if (skips[mid]![0] <= t) {
						lo = mid + 1;
					} else {
						hi = mid;
					}
				}
				const next = skips[lo];
				const b =
					next && next[0] <= last
						? from + Math.ceil((next[0] - from) / STEP_MS) * STEP_MS - STEP_MS
						: last;
				stepped(t, Math.max(t, b));
				t = Math.max(t, b) + STEP_MS;
			}
			stagingBeat();
		});
		return samples;
	};
	const step = (
		tr: (typeof men)[number],
		want: WantTo,
		seeAt?: (t: number) => number,
	) => stepInto(tr, want, seeAt, rowsOf(tr));
	// When the game is stopped: from a timeout or a period's end till the
	// first line played after it.
	const stops = spansAt(
		tl.beats.flatMap((b, k) => {
			if (!STOPS.test(b.type)) {
				return [];
			}
			const on = tl.beats
				.slice(k + 1)
				.find((n) => !STOPS.test(n.type) && n.type !== "sub");
			return [[b.actionStart, on?.preStart ?? Infinity] as const];
		}),
	);
	// When the ball is in play: in a man's hands on the floor (not taking
	// it in from out of bounds), not at a free throw.
	const ft = spansAt(
		tl.beats.flatMap((b, k) =>
			b.type === "ft" || b.type === "missFt"
				? [[b.preStart, tl.beats[k + 1]?.preStart ?? tl.end] as const]
				: [],
		),
	);
	// (Nor with the game stopped, a timeout called or the horn gone: whoever
	// has the ball then only carries it off. His five and theirs are on their
	// way to the bench, nobody guarding anybody - a defender still on the man
	// he picked up as the last trip began had all of the floor to make up by
	// the time his huddle had him in it.)
	const live = spansAt(
		tl.ball.flatMap((s, k) => {
			if (s.kind !== "hold") {
				return [];
			}
			const next = tl.ball[k + 1]?.t0 ?? s.t0;
			const end = Math.min(next, stops.next(s.t0));
			const P = laid.get(s.pid)?.at(s.t0);
			return end > s.t0 &&
				!stops.hit(s.t0, s.t0 + 1) &&
				P &&
				P.x > 0 &&
				P.x < COURT_W &&
				P.y > 0 &&
				P.y < COURT_H &&
				!ft.hit(s.t0, next)
				? [[s.t0, end] as const]
				: [];
		}),
	);
	// Each with the ball working his own way (see probesOf), and each off
	// it getting open (openingsOf).
	const probes = new Map<number, (t: number) => Pt>();
	// (When each man off the ball is stepping to a spot of his own - getting
	// open, drifting with a drive - his eyes on the ball: see animAt.)
	const spotting = new Map<number, Spans>();
	// (When anybody on each side is making any.)
	const making: [(readonly [number, number])[], (readonly [number, number])[]] =
		[[], []];
	const drives = drivesIn(tl, laid, live);
	// (The crossovers each man's moves off his line put in: see
	// crossesWithHim.)
	const crossedBy = new Map<number, Crossed[][]>();
	for (const tr of men) {
		const L = laid.get(tr.pid)!;
		const held = helds.get(tr.pid)!;
		if (!handsAfter) {
			switchesOf(tl, tr.pid, L, held, tr.team);
		}
		const probe = probesOf(
			tl,
			tr.pid,
			L,
			held,
			tr.team,
			handsAfter
				? undefined
				: (crossedBy.get(tr.pid) ?? crossedBy.set(tr.pid, []).get(tr.pid)!),
			attacking !== undefined,
		);
		const open = attacking
			? keyed([])
			: openingsOf(tl, tr.pid, L, held, tr.team, offenseAt, live);
		const arc = arcsOf(tr, tl, L, held, offenseAt);
		const bend = bendsOf(tr, tl, L, held, (t, P) => {
			let best: Pt | undefined;
			let bd = Infinity;
			for (const o of men) {
				if (o.team === tr.team) {
					continue;
				}
				const Q = laid.get(o.pid)?.at(t);
				const d = Q ? Math.hypot(Q.x - P.x, Q.y - P.y) : Infinity;
				if (d < bd) {
					bd = d;
					best = Q;
				}
			}
			return best;
		});
		const drift = attacking
			? keyed([])
			: driftsOf(
					tl,
					tr.pid,
					L,
					held,
					tr.team,
					drives,
					laid,
					spansAt([...probe.spans, ...open.spans, ...arc.spans]),
				);
		spotting.set(tr.pid, spansAt([...open.spans, ...drift.spans]));
		probes.set(tr.pid, (t) => {
			const a = probe(t);
			const b = open(t);
			const c = arc(t);
			const d = drift(t);
			const e = bend(t);
			return {
				x: a.x + b.x + c.x + d.x + e.x,
				y: a.y + b.y + c.y + d.y + e.y,
			};
		});
		making[tr.team].push(
			...probe.spans,
			...open.spans,
			...arc.spans,
			...drift.spans,
			...bend.spans,
		);
	}
	const busy = [spansAt(making[0]), spansAt(making[1])] as const;
	// Who has the ball at t, if anybody does.
	const holderAt = (t: number): number | undefined => {
		let lo = 0;
		let hi = tl.ball.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (tl.ball[mid]!.t0 <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		const seg = tl.ball[lo - 1];
		return seg?.kind === "hold" ? seg.pid : undefined;
	};
	// Each man's stepped way as runs the court reads (in place of the play's).
	// (On the floor of the place, out by the benches, wherever: see
	// LINE_PULL for the lines themselves.)
	const onThePlace = (steps: StepRows): Sample[] => {
		const samples = steps.list();
		for (const q of samples) {
			q.x = Math.min(COURT_W + 3.9, Math.max(-3.9, q.x));
			q.y = Math.min(COURT_H + 3.9, Math.max(-8.4, q.y));
		}
		return samples;
	};
	const finish = (
		tr: (typeof men)[number],
		steps: StepRows,
		own?: (t: number) => Pick<Move, "anim" | "face"> | undefined,
	) => {
		const samples = onThePlace(steps);
		const old = tr.moves;
		const animAt = (t: number) => {
			// (What he was doing, as he decided it himself: see defendTogether.)
			const mine = own?.(t);
			if (mine) {
				return mine;
			}
			let lo = 0;
			let hi = old.length;
			while (lo < hi) {
				const mid = (lo + hi) >> 1;
				if (old[mid]!.t0 <= t) {
					lo = mid + 1;
				} else {
					hi = mid;
				}
			}
			const m = old[lo - 1];
			if (m && t <= m.t1 + STEP_MS) {
				return m;
			}
			// (Stood where the play has him, stepping to a spot of his own,
			// eyes on the ball: drifting - side-stepping or dropping back as
			// it goes, see stepsOf in evaluate.ts - not walking off forward
			// whichever way he faces.)
			return spotting.get(tr.pid)?.hit(t, t + 1)
				? { anim: "drift" as const }
				: undefined;
		};
		// (Off the floor, where it had him: the runs it laid there stay - one
		// he was on as he went out of sight, from there.)
		const off = old.flatMap((m) => {
			const mid = (m.t0 + m.t1) / 2;
			if (floorSpotOf(tr, mid)) {
				return [];
			}
			const gone = tr.shown.find(([t, on]) => !on && t > m.t0 && t <= mid)?.[0];
			return gone === undefined || !floorSpotOf(tr, m.t0)
				? [m]
				: [{ ...m, t0: gone, from: runSpotOf(tr, gone) }];
		});
		// (A run of his ends, and the next begins, right at a join.)
		const stretches: Sample[][] = [];
		let k = 0;
		for (const J of joins) {
			const at = samples.findIndex((q, i) => i >= k && q.t >= J.t - 1);
			if (at > k && Math.abs(samples[at]!.t - J.t) <= 1) {
				stretches.push(samples.slice(k, at + 1));
				k = at;
			}
		}
		stretches.push(samples.slice(k));
		tr.moves = [
			...stretches.flatMap((list) =>
				toMoves(
					list,
					animAt,
					helds.get(tr.pid)!,
					own !== undefined,
					undefined,
					cut,
				),
			),
			...off,
		].sort((a, b) => a.t0 - b.t0);
	};
	// (With the new sim's defense: what each man wants, all stepped together
	// after.)
	const wanted = new Map<number, Wanted>();
	// And on defense, each with his man as his man really goes, a beat
	// behind him.
	for (const tr of men) {
		const L = laid.get(tr.pid)!;
		const probe = probes.get(tr.pid)!;
		const lag =
			GUARD_LAG[0] + (GUARD_LAG[1] - GUARD_LAG[0]) * hash01(tr.pid * 13 + 5, 1);
		const onTime = spansAt([
			...tr.acts.map((x) => [x.t0, x.t1] as const),
			...tl.cuts.map((c) => [c, c + PUT_MS] as const),
			...tl.poss.map(([at]) => [at, at] as const),
			...tr.shown.map(([at]) => [at, at] as const),
		]);
		// (How much of his beat behind he is, at t.)
		const behind = (t: number) =>
			offenseAt(t) === tr.team
				? 0
				: Math.max(
						0,
						Math.min(
							1,
							(t - onTime.last(t)) / REACT_RAMP,
							(onTime.next(t) - t) / REACT_RAMP,
						),
					);
		// (Written into `out`, as numbers - see WantTo.)
		const wantNow = (t: number, out: Pt): boolean => {
			if (offenseAt(t) === tr.team) {
				if (!pathAt(L, t)) {
					return false;
				}
				const px = pathX;
				const py = pathY;
				const o = probe(t);
				if (o.x === 0 && o.y === 0) {
					out.x = px;
					out.y = py;
					return true;
				}
				// (Never off the floor for it, if the play has him on it.)
				const qx = px + o.x;
				const qy = py + o.y;
				const inP = inPlayX(px) === px && inPlayY(py) === py;
				out.x = inP ? inPlayX(qx) : qx;
				out.y = inP ? inPlayY(qy) : qy;
				return true;
			}
			const r = behind(t);
			const at = t - lag * r;
			if (!pathAt(L, t)) {
				return false;
			}
			const px = pathX;
			const py = pathY;
			// (Nobody on the other side making a move of his own: nothing
			// to go with.)
			if (r <= 0 || !busy[tr.team === 0 ? 1 : 0].hit(at, at + 1)) {
				out.x = px;
				out.y = py;
				return true;
			}
			let man: number | undefined;
			let d = GUARD_NONE;
			// (And the next nearest: as near as him, or all but, a share of
			// what that one does too - so his man changing from one to the
			// other, what he goes with doesn't jump in a step.)
			let next: number | undefined;
			let d2 = GUARD_NONE;
			for (const o of men) {
				if (o.team === tr.team) {
					continue;
				}
				const g = pathAt(laid.get(o.pid)!, t)
					? Math.hypot(pathX - px, pathY - py)
					: Infinity;
				if (g < d) {
					next = man;
					d2 = d;
					d = g;
					man = o.pid;
				} else if (g < d2) {
					next = o.pid;
					d2 = g;
				}
			}
			const tie =
				next === undefined ? 0 : Math.max(0, 1 - (d2 - d) / GUARD_TIE);
			const mine = man === undefined ? NO_WAY : probes.get(man)!(at);
			const theirs = tie > 0 ? probes.get(next!)!(at) : NO_WAY;
			const wentX = (mine.x + theirs.x * tie) / (1 + tie);
			const wentY = (mine.y + theirs.y * tie) / (1 + tie);
			// (None of it into anything of his own: on time, where the play
			// has him for it.)
			const w =
				r *
				Math.min(1, Math.max(0, (GUARD_NONE - d) / (GUARD_NONE - GUARD_FULL)));
			// And the man with the ball, if his man is somebody else: a share of
			// whatever he does of his own - the help going with the ball.
			let hx = 0;
			let hy = 0;
			const holder = holderAt(at);
			if (holder !== undefined && holder !== man && holder !== tr.pid) {
				const HL = laid.get(holder);
				const ht = tl.tracks.get(holder);
				if (HL && pathAt(HL, t) && ht && ht.team !== tr.team) {
					const wh =
						r *
						HELP_SHARE *
						Math.min(
							1,
							Math.max(
								0,
								(HELP_FAR - Math.hypot(pathX - px, pathY - py)) /
									(HELP_FAR - HELP_NEAR),
							),
						);
					if (wh > 0) {
						const hp = probes.get(holder)!(at);
						hx = hp.x * wh;
						hy = hp.y * wh;
					}
				}
			}
			if (w === 0 && hx === 0 && hy === 0) {
				out.x = px;
				out.y = py;
				return true;
			}
			// (Never off the floor for it, if the play has him on it.)
			const qx = px + wentX * w + hx;
			const qy = py + wentY * w + hy;
			const inP = inPlayX(px) === px && inPlayY(py) === py;
			out.x = inP ? inPlayX(qx) : qx;
			out.y = inP ? inPlayY(qy) : qy;
			return true;
		};
		const want = pathAsked(L.from, L.n, L.cuts, (k, out) =>
			wantNow(L.from + k * STEP_MS, out),
		).to;
		const seeAt = (t: number) => (behind(t) > 0 || tossed(t) ? 0 : LOOK_MOST);
		if (defending) {
			// (Stepped with the rest, a possession at a time: below.)
			wanted.set(tr.pid, { want, seeAt });
			continue;
		}
		finish(tr, step(tr, want, seeAt));
	}
	if (defending) {
		const { samples, anims, dribbled } = defendTogether({
			men,
			wanted,
			defending,
			attacking,
			stepInto,
			laid,
			helds,
			offenseAt,
			holderAt,
			ball: tl.ball,
			poss: tl.poss,
			joined: first?.t,
			cut,
			sharp,
			ft,
			live,
			keepsOver,
			skipAt,
			spans: spansAt,
			offFloor,
			beginOf,
			endOf,
			rowsOf,
		});
		for (const tr of men) {
			finish(tr, samples.get(tr.pid)!, anims.get(tr.pid));
			// (Done with, but for his hands below: not kept till every man is.)
			anims.delete(tr.pid);
			if (!dribbled.has(tr.pid)) {
				samples.delete(tr.pid);
			}
		}
		for (const [pid, stretches] of handsAfter ? [] : dribbled) {
			const tr = tl.tracks.get(pid);
			if (tr) {
				handsWithHim(
					tl,
					pid,
					onThePlace(samples.get(pid)!),
					stretches,
					tr.team,
				);
			}
		}
	}
	for (const tr of men) {
		delete tr.nudges;
		delete tr.sep;
	}
	for (const [pid, done] of crossedBy) {
		crossesWithHim(tl, pid, laid.get(pid)!, done);
	}
	if (!handsAfter) {
		ballAway(tl);
	}
	return tl;
};
