import { pow, sameLog } from "./sameMath.ts";

// HOW A MAN GETS ABOUT THE FLOOR: how quickly he gets up to a pace and pulls
// up from it, how long a run of his takes, and how far along it he is at any
// moment - one account of it for the director, scheduling runs, and for the
// court, showing them.
//
// Getting going, he pushes hardest from a standstill and less and less as
// he picks up pace, closing on a top speed he never quite reaches - the way
// sprinters are timed doing it: a step or two in a blink, flat out in a
// second and more. Pulling up, he brakes about as hard all the way down. A
// run timed tighter than that - a man somewhere already, or in a hurry the
// schedule insists on - is taken as hard as it has to be.

// The pace he closes on getting going (feet a second) and how quickly
// (seconds): from a standstill, eight feet a second takes him a third of a
// second, twenty-one a second and a quarter. And how hard he brakes (feet a
// second squared).
const TOP = 27;
const TAU = 0.85;
const BRAKE = 22;

// How hard (feet a second, a second) a man going v can still speed up: the
// quicker he already is, the less he has in hand.
export const pushFrom = (v: number): number =>
	(TOP - Math.min(Math.max(0, v), TOP - 0.5)) / TAU;

// How fast a run that follows straight on from another carries its pace
// through the join: all of it straight on, a third of it round a right
// angle, none turning back.
export const keepThrough = (cos: number): number =>
	pow(Math.max(0, cos * 0.5 + 0.5), 1.5);

// The log of how much nearer his top a pace is than another (see ramp and
// upTau), the last few kept: the same few asked again and again as a run is
// fitted to its time (see shapeAt) - and a log is dear, worked out the same
// on every device (see sameMath).
const LN_SLOTS = 256;
const lnA = new Float64Array(LN_SLOTS).fill(Number.NaN);
const lnB = new Float64Array(LN_SLOTS).fill(Number.NaN);
const lnV = new Float64Array(LN_SLOTS);
const lnGap = (a: number, b: number): number => {
	const i = ((a * 4099 + b * 131) | 0) & (LN_SLOTS - 1);
	if (lnA[i] === a && lnB[i] === b) {
		return lnV[i]!;
	}
	const v = sameLog((TOP - a) / (TOP - b));
	lnA[i] = a;
	lnB[i] = b;
	lnV[i] = v;
	return v;
};

// A ramp from one pace to another: how long it takes (s), at `k` times the
// usual push.
const ramp = (from: number, to: number, k: number): number => {
	if (to < from) {
		return (from - to) / (BRAKE * k);
	}
	const a = Math.min(from, TOP - 0.5);
	const b = Math.min(to, TOP - 0.5);
	return (TAU / k) * lnGap(a, b) + Math.max(0, to - b) / 4;
};

// An eased ramp from 0 to 1: how hard he pushes (or brakes) builds over
// the first part of it, holds steady, and eases off over the last - never
// harder than he must, rather than peaking halfway through. How far up it
// he is x of the way along, the area under it so far, and how steep it is
// there.
const EASE_IN = 0.2;
const EASE_TOP = 1 / (1 - EASE_IN);
const easeUp = (x: number) => {
	const r = EASE_IN;
	const c = EASE_TOP;
	return x <= r
		? (c * x * x) / (2 * r)
		: x < 1 - r
			? c * (r / 2 + x - r)
			: 1 - (c * (1 - x) * (1 - x)) / (2 * r);
};
const rampArea = (x: number) => {
	const r = EASE_IN;
	const c = EASE_TOP;
	if (x <= r) {
		return (c * x * x * x) / (6 * r);
	}
	if (x < 1 - r) {
		const u = x - r;
		return c * ((r * r) / 6 + (r / 2) * u + (u * u) / 2);
	}
	const w = 1 - x;
	return 0.5 - w + (c * w * w * w) / (6 * r);
};
const easeSteep = (x: number) =>
	EASE_TOP * Math.min(1, x / EASE_IN, (1 - x) / EASE_IN);

// Getting going over a ramp `t` seconds long, from `from` up to `to`: the
// push he has in hand all of it, from the first step - hardest then, less and
// less as he picks up pace (see pushFrom) - not built up to. The time
// constant of that push (s); nothing for a ramp that eases in and out
// instead: pulling up, or getting up to a pace he never quite reaches.
const upTau = (from: number, to: number, t: number): number | undefined =>
	to <= from + 1e-9 || to > TOP - 0.5 || t <= 0
		? undefined
		: t / lnGap(Math.max(0, from), to);

// How far (feet) a ramp from one pace to another `t` seconds long takes him,
// and how far along it he is `s` seconds in.
const rampDist = (from: number, to: number, t: number): number => {
	const tau = upTau(from, to, t);
	return tau === undefined
		? ((from + to) / 2) * t
		: TOP * t - tau * (to - from);
};
const rampAlong = (from: number, to: number, t: number, s: number): number => {
	const tau = upTau(from, to, t);
	return tau === undefined
		? from * s + (to - from) * t * rampArea(s / t)
		: TOP * s - tau * (TOP - Math.max(0, from)) * (1 - Math.exp(-s / tau));
};
// How fast he is going `s` seconds into it, and how hard he is speeding up
// (feet a second, a second - slowing, less than nothing).
const rampPace = (from: number, to: number, t: number, s: number): number => {
	const tau = upTau(from, to, t);
	const x = Math.min(1, Math.max(0, s / t));
	return tau === undefined
		? from + (to - from) * easeUp(x)
		: TOP - (TOP - Math.max(0, from)) * Math.exp(-Math.min(s, t) / tau);
};
const rampPush = (from: number, to: number, t: number, s: number): number => {
	const tau = upTau(from, to, t);
	const x = Math.min(1, Math.max(0, s / t));
	return tau === undefined
		? ((to - from) / t) * easeSteep(x)
		: ((TOP - Math.max(0, from)) / tau) * Math.exp(-Math.min(s, t) / tau);
};

// The way a run goes: up (or down) from its pace at the start to `vc`, on at
// that, then to its pace at the end.
export type RunShape = {
	T: number;
	v0: number;
	v1: number;
	vc: number;
	ta: number;
	td: number;
	L: number;
	// Steady (see evenShape): his pace going from the one end's to the
	// other's - eased, on at one and a ramp to the other, or evenly.
	even?: "eased" | "ramped" | "evenly";
};

// The shape of a run L feet long taking T seconds, from pace v0 to pace v1:
// the pace he cruises at between his ramps, found by trying them out - at
// the usual push if that gets him there in time, harder if it has to be.
// (The farther he has to go in the time, the faster he cruises and the
// longer his ramps - as far as both ramps fitting in, flat out.) A run that
// only gets quicker, or only slower, though, is one steady ramp from the one
// pace to the other, on at the pace at one end of it the rest of the way -
// not a burst, a coast and another burst the same way - if that is the
// gentler.
export const runShape = (L: number, T: number, v0 = 0, v1 = 0): RunShape => {
	if (T <= 0.001 || L <= 0) {
		return { T: Math.max(T, 0.001), v0, v1, vc: 0, ta: 0, td: 0, L };
	}
	const usual = shapeAt(L, T, v0, v1, 1);
	if (usual && (usual.vc - v0) * (v1 - usual.vc) > 0.01) {
		const one = oneRamp(L, T, v0, v1);
		if (one && one.ta + one.td >= usual.ta + usual.td) {
			return one;
		}
	}
	if (usual) {
		return usual;
	}
	for (let k = 1.1; k < 100; k *= 1.1) {
		const got = shapeAt(L, T, v0, v1, k);
		if (got) {
			return got;
		}
	}
	// Nothing fits: straight there at an even pace.
	return { T, v0: L / T, v1: L / T, vc: L / T, ta: 0, td: 0, L };
};
// One ramp from v0 to v1 and, before or after it, on at the pace at that
// end - if one fits the way and the time. (As slow as this, feet a second,
// he is all but standing.)
const STILL = 1.5;
const oneRamp = (
	L: number,
	T: number,
	v0: number,
	v1: number,
): RunShape | undefined => {
	if (v1 > TOP - 0.5 || v0 < 0 || v1 < 0) {
		return undefined;
	}
	// (How fast he goes on average over the ramp, however long it is.)
	const c =
		v1 > v0
			? TOP - (v1 - v0) / Math.log((TOP - v0) / (TOP - v1))
			: (v0 + v1) / 2;
	// On at the quicker end's pace if the way is further than the ramp
	// alone takes him in the time, the slower's if it is shorter - the ramp
	// before it or after, as that pace is the one he ends or starts at.
	const p = L >= c * T ? Math.max(v0, v1) : Math.min(v0, v1);
	const t = (p * T - L) / (p - c);
	// (Not stood still the rest of it, though: a run is going somewhere
	// all of it.)
	if (!(t > 0 && t <= T) || (p < STILL && t < T - 0.001)) {
		return undefined;
	}
	return p === v0
		? { T, v0, v1, vc: v0, ta: 0, td: t, L }
		: { T, v0, v1, vc: v1, ta: t, td: 0, L };
};
// (shapeAt's sums, for a run from v0 to v1 over T: whether a cruise at vc
// fits both ramps in; how far it takes him; between a cruise that fits (a)
// and one that doesn't (b), the edge. Written once, not made afresh for
// every run.)
const cruiseFits = (
	v0: number,
	v1: number,
	T: number,
	vc: number,
	k: number,
): boolean => ramp(v0, vc, k) + ramp(vc, v1, k) <= T + 1e-9;
const cruiseFar = (
	v0: number,
	v1: number,
	T: number,
	vc: number,
	k: number,
): number => {
	const ta = ramp(v0, vc, k);
	const td = ramp(vc, v1, k);
	return (
		rampDist(v0, vc, ta) + vc * Math.max(0, T - ta - td) + rampDist(vc, v1, td)
	);
};
const cruiseEdge = (
	v0: number,
	v1: number,
	T: number,
	a: number,
	b: number,
	k: number,
): number => {
	for (let n = 0; n < 28; n++) {
		const m = (a + b) / 2;
		if (cruiseFits(v0, v1, T, m, k)) {
			a = m;
		} else {
			b = m;
		}
	}
	return a;
};
// Whether that run plainly can't be done at `k` times the usual push: not from
// the one pace to the other in the time, or not that far in it - the farthest
// he gets in it is the ramp up straight into the ramp down (every cruise under
// that pace covers less), so one a little quicker, too quick to fit, that is
// still short of L settles it. A few sums, where finding the cruise is
// hundreds: a run in a hurry is tried at one push after another, most of them
// not hard enough. (Clear of the edge by far more than the sums round by: near
// it - or up at his top pace, where the ramps go another way - not said here,
// but found out in full.)
const outOfReach = (
	L: number,
	T: number,
	v0: number,
	v1: number,
	k: number,
): boolean => {
	let a = Math.max(v0, v1);
	let b = TOP - 0.5;
	if (Math.min(v0, v1) < 0 || a > b) {
		return false;
	}
	if (ramp(v0, a, k) + ramp(a, v1, k) > T + 1e-6) {
		return true;
	}
	for (let n = 0; n < 10; n++) {
		const m = (a + b) / 2;
		const ta = ramp(v0, m, k);
		const td = ramp(m, v1, k);
		const far = rampDist(v0, m, ta) + rampDist(m, v1, td);
		if (ta + td > T + 1e-6) {
			if (far < L - 1e-5) {
				return true;
			}
			b = m;
		} else {
			if (far + m * (T - ta - td) >= L) {
				return false;
			}
			a = m;
		}
	}
	return false;
};
// The run at `k` times the usual push, if it can be done so.
const shapeAt = (
	L: number,
	T: number,
	v0: number,
	v1: number,
	k: number,
): RunShape | undefined => {
	if (outOfReach(L, T, v0, v1, k)) {
		return undefined;
	}
	const STEPS = 80;
	const hi = Math.max(v0, v1, (2 * L) / T) * 1.5 + 1;
	// The cruises that fit both ramps in: from the slowest to the fastest.
	let first = -1;
	let last = -1;
	for (let i = 0; i <= STEPS; i++) {
		if (cruiseFits(v0, v1, T, (hi * i) / STEPS, k)) {
			if (first < 0) {
				first = i;
			}
			last = i;
		} else if (last >= 0) {
			break;
		}
	}
	if (first < 0) {
		return undefined;
	}
	const slow =
		first > 0
			? cruiseEdge(
					v0,
					v1,
					T,
					(hi * first) / STEPS,
					(hi * (first - 1)) / STEPS,
					k,
				)
			: 0;
	const fast =
		last < STEPS
			? cruiseEdge(v0, v1, T, (hi * last) / STEPS, (hi * (last + 1)) / STEPS, k)
			: hi;
	// Too little way even easing right off: he has to push harder.
	if (cruiseFar(v0, v1, T, slow, k) > L + 1e-6) {
		return undefined;
	}
	// The cruise that gets him farthest in the time - past it, the ramps
	// up to it and down from it eat more than it gives.
	let p = slow;
	let q = fast;
	for (let n = 0; n < 40; n++) {
		const m1 = p + (q - p) / 3;
		const m2 = q - (q - p) / 3;
		if (cruiseFar(v0, v1, T, m1, k) < cruiseFar(v0, v1, T, m2, k)) {
			p = m1;
		} else {
			q = m2;
		}
	}
	const best = (p + q) / 2;
	// Too far to get even so: he has to push harder.
	if (cruiseFar(v0, v1, T, best, k) < L - 1e-6) {
		return undefined;
	}
	let a = slow;
	let b = best;
	for (let n = 0; n < 30; n++) {
		const m = (a + b) / 2;
		if (cruiseFar(v0, v1, T, m, k) < L) {
			a = m;
		} else {
			b = m;
		}
	}
	return { T, v0, v1, vc: b, ta: ramp(v0, b, k), td: ramp(b, v1, k), L };
};

// A STEADY RUN: the new possession sim's men, whose runs are cut from
// their own steps (see stepper.ts toMoves) - his pace going from what it was
// at the start to what it is at the end the way his steps had it, not got
// up to a pace as hard as a man can and on at it, the court's way (see
// runShape): a man drifting a few feet over a couple of seconds eases into
// it and out of it, as real men do.
// - Eased from the one pace to the other, the way that covers the run in
//   its time - where that only ever gets quicker or only slower, as his
//   steps did (see toMoves), or bulges up between two paces too slow to
//   cover it (from standing to standing, say).
// - Otherwise, getting quicker or slower: on at the one pace and evenly to
//   the other over as much of it as covers the run - not eased through a
//   standstill and on again, a stop his steps never made.
// - A run too short for even the slower pace: evenly from the one to the
//   other, a touch slower all through to cover it.
// (An eased run's pace u of the way through it, from v0 to v1 at a mean
// of m.)
const easedPace = (u: number, v0: number, m: number, v1: number) =>
	(3 * u * u - 4 * u + 1) * v0 +
	(6 * u - 6 * u * u) * m +
	(3 * u * u - 2 * u) * v1;
export const evenShape = (L: number, T: number, v0 = 0, v1 = 0): RunShape => {
	if (T <= 0.001 || L <= 0) {
		return { T: Math.max(T, 0.001), v0, v1, vc: 0, ta: 0, td: 0, L };
	}
	const lo = Math.min(v0, v1);
	const hi = Math.max(v0, v1);
	const m = L / T;
	// (The eased run's pace u of the way through it - see easedPace - and
	// where it turns.)
	const bend = 6 * v0 - 12 * m + 6 * v1;
	const at = Math.abs(bend) > 1e-9 ? (4 * v0 - 6 * m + 2 * v1) / bend : -1;
	const turn = at > 0 && at < 1 ? easedPace(at, v0, m, v1) : undefined;
	if (m < lo) {
		return {
			T,
			v0,
			v1,
			vc: (hi * m) / ((v0 + v1) / 2),
			ta: T,
			td: 0,
			L,
			even: "evenly",
		};
	}
	if (
		m > hi ||
		hi - lo < 1e-6 ||
		turn === undefined ||
		(turn >= lo - 1e-9 && turn <= hi + 1e-9)
	) {
		return {
			T,
			v0,
			v1,
			vc: Math.max(hi, turn ?? 0),
			ta: T,
			td: 0,
			L,
			even: "eased",
		};
	}
	// (On at the one pace, and the ramp to the other: first, if he covers
	// more than evenly would - getting going early, or pulling up late.)
	const early = v1 > v0 === L > ((v0 + v1) / 2) * T;
	const span = Math.min(T, (2 * (early ? v1 * T - L : L - v0 * T)) / (v1 - v0));
	return early
		? { T, v0, v1, vc: v1, ta: span, td: 0, L, even: "ramped" }
		: { T, v0, v1, vc: v0, ta: 0, td: span, L, even: "ramped" };
};
// (Along, pace and push, u of the way through a steady run.)
const evenAlong = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td, L } = r;
	const u = s / T;
	if (r.even === "evenly") {
		const mean = ((v0 + v1) / 2) * T;
		return mean > 1e-6
			? (L * (v0 * s + ((v1 - v0) / T) * s * s * 0.5)) / mean
			: L * u;
	}
	if (r.even === "ramped") {
		if (ta > 0) {
			return s < ta
				? v0 * s + ((vc - v0) * s * s) / (2 * ta)
				: ((v0 + vc) / 2) * ta + vc * (s - ta);
		}
		const w = s - (T - td);
		return w <= 0 ? vc * s : vc * s + ((v1 - vc) * w * w) / (2 * td);
	}
	return (
		(u * u * u - 2 * u * u + u) * T * v0 +
		(3 * u * u - 2 * u * u * u) * L +
		(u * u * u - u * u) * T * v1
	);
};
const evenPace = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td, L } = r;
	const u = Math.min(1, Math.max(0, s / T));
	if (r.even === "evenly") {
		const mean = ((v0 + v1) / 2) * T;
		return mean > 1e-6 ? (L * (v0 + (v1 - v0) * u)) / mean : L / T;
	}
	if (r.even === "ramped") {
		if (ta > 0) {
			return s < ta ? v0 + ((vc - v0) * s) / ta : vc;
		}
		const w = s - (T - td);
		return w <= 0 ? vc : vc + ((v1 - vc) * Math.min(w, td)) / td;
	}
	return (
		(3 * u * u - 4 * u + 1) * v0 +
		(6 * u - 6 * u * u) * (L / T) +
		(3 * u * u - 2 * u) * v1
	);
};
const evenPush = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td, L } = r;
	const u = Math.min(1, Math.max(0, s / T));
	if (r.even === "evenly") {
		const mean = ((v0 + v1) / 2) * T;
		return mean > 1e-6 ? (L * (v1 - v0)) / mean / T : 0;
	}
	if (r.even === "ramped") {
		if (ta > 0) {
			return s < ta ? (vc - v0) / ta : 0;
		}
		return s > T - td ? (v1 - vc) / td : 0;
	}
	return ((6 * u - 4) * v0 + (6 - 12 * u) * (L / T) + (6 * u - 2) * v1) / T;
};

// How far along it (feet) a run of this shape is, s seconds in.
export const alongShape = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td, L } = r;
	if (s <= 0) {
		return 0;
	}
	if (s >= T) {
		return L;
	}
	if (r.even) {
		return Math.min(L, Math.max(0, evenAlong(r, s)));
	}
	let d: number;
	if (s < ta) {
		d = rampAlong(v0, vc, ta, s);
	} else if (s <= T - td) {
		d = rampDist(v0, vc, ta) + vc * (s - ta);
	} else {
		d =
			rampDist(v0, vc, ta) +
			vc * (T - ta - td) +
			rampAlong(vc, v1, td, s - (T - td));
	}
	return Math.min(L, Math.max(0, d));
};

// How fast (feet a second) a run of this shape has him going s seconds in -
// and how hard he is speeding up then (feet a second, a second; pulling up,
// less than nothing).
export const paceAlong = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td } = r;
	if (r.even) {
		return evenPace(r, s);
	}
	if (s < ta) {
		return rampPace(v0, vc, ta, Math.max(0, s));
	}
	return s <= T - td ? vc : rampPace(vc, v1, td, Math.min(td, s - (T - td)));
};
export const pushAlong = (r: RunShape, s: number): number => {
	const { T, v0, v1, vc, ta, td } = r;
	if (s < 0 || s > T) {
		return 0;
	}
	if (r.even) {
		return evenPush(r, s);
	}
	if (s < ta) {
		return rampPush(v0, vc, ta, s);
	}
	return s <= T - td ? 0 : rampPush(vc, v1, td, s - (T - td));
};

// All out - after a loose ball, up for a rebound - he gets going and pulls
// up this much harder than he does to get somewhere in the run of play:
// the way a player bursts through a shuttle run.
export const BURST = 1.3;

// As hard as a man pulls up (feet a second, a second): all out.
export const HARDEST_PULL_UP = BRAKE * BURST;

// How fast (feet a second) a man going v0 is going L feet on, getting going
// all he can.
export const paceAfter = (L: number, v0 = 0): number => {
	const a = Math.min(Math.max(0, v0), TOP - 0.5);
	const along = (t: number) =>
		TOP * t - TAU * (TOP - a) * (1 - Math.exp(-t / TAU));
	let lo = 0;
	let hi = 10;
	for (let n = 0; n < 40; n++) {
		const m = (lo + hi) / 2;
		if (along(m) < L) {
			lo = m;
		} else {
			hi = m;
		}
	}
	return TOP - (TOP - a) * Math.exp(-(lo + hi) / 2 / TAU);
};

// The pace (feet a second) he can pull up from in L feet, `effort` times as
// hard as he usually brakes.
export const pullUpFrom = (L: number, effort = 1): number =>
	Math.sqrt(2 * BRAKE * effort * Math.max(0, L));

// How long (ms) a run of L feet takes a man going for `speed`, already
// going v0 as he sets off, and pulled up at the end of it - to v1, if he
// goes straight on into something else - `effort` times as hard as he
// usually goes about it.
export const runMs = (
	L: number,
	speed: number,
	v0 = 0,
	effort = 1,
	v1 = 0,
): number => {
	const v = Math.max(0.5, speed);
	const s0 = Math.min(v0, v);
	const s1 = Math.min(v1, v);
	const k = effort;
	const dUp = rampDist(s0, v, ramp(s0, v, k));
	const dDown = rampDist(v, s1, ramp(v, s1, k));
	if (dUp + dDown <= L) {
		return (ramp(s0, v, k) + (L - dUp - dDown) / v + ramp(v, s1, k)) * 1000;
	}
	// Never up to it: as fast as he gets in the room there is.
	let a = Math.max(s0, s1);
	let b = v;
	for (let n = 0; n < 24; n++) {
		const m = (a + b) / 2;
		const dd =
			rampDist(s0, m, ramp(s0, m, k)) + rampDist(m, s1, ramp(m, s1, k));
		if (dd < L) {
			a = m;
		} else {
			b = m;
		}
	}
	const vp = (a + b) / 2;
	return (ramp(s0, vp, k) + ramp(vp, s1, k)) * 1000;
};

// The pace (feet a second) to go for to cover L feet in `ms` from a pace of
// v0, pulling up at the end - or going straight `on` at it - no faster than
// `most`.
export const paceFor = (
	L: number,
	ms: number,
	v0 = 0,
	most = Infinity,
	effort = 1,
	on = false,
): number => {
	const cap = Math.min(most, 60);
	if (runMs(L, cap, v0, effort, on ? cap : 0) >= ms) {
		return cap;
	}
	let a = 0.5;
	let b = cap;
	for (let n = 0; n < 22; n++) {
		const m = (a + b) / 2;
		if (runMs(L, m, v0, effort, on ? m : 0) > ms) {
			a = m;
		} else {
			b = m;
		}
	}
	return b;
};

// The farthest (feet) a man going for `speed` gets in `ms` - from
// standing, and pulled up at the end of it (see runMs) - or already going
// v0 as he sets off, and going v1 still at the end.
export const reachIn = (
	ms: number,
	speed: number,
	effort = 1,
	v0 = 0,
	v1 = 0,
): number => {
	if (ms <= 0) {
		return 0;
	}
	const far = (end: number) => {
		let a = 0;
		let b = (Math.max(0.5, speed, v0) * ms) / 1000;
		if (runMs(b, speed, v0, effort, end) <= ms) {
			return b;
		}
		for (let n = 0; n < 24; n++) {
			const m = (a + b) / 2;
			if (runMs(m, speed, v0, effort, end) <= ms) {
				a = m;
			} else {
				b = m;
			}
		}
		return a;
	};
	const d = far(v1);
	// Going v1 still at the end can be more than he gets up to in the time
	// there is - flat out at the end of half a second set off from a slide -
	// and then no run of any length is quick enough. He goes as far as he
	// gets, going as fast at the end as he does get up to: not nowhere (a
	// rebounder's run to the ball was cut to nothing that way, and the ball
	// flew the five feet to him in a frame).
	if (d > 0 || v1 <= 0) {
		return d;
	}
	let lo = 0;
	let hi = v1;
	for (let n = 0; n < 16; n++) {
		const m = (lo + hi) / 2;
		if (far(m) > 0) {
			lo = m;
		} else {
			hi = m;
		}
	}
	return far(lo);
};
