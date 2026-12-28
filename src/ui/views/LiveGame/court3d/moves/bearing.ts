// HOW A MAN CARRIES HIMSELF AS HE GOES, LEARNED OFF GAME FILM. One small net,
// every number in it fitted to NBA men running, cutting, sliding, stopping
// and giving ground in broadcast film (227 of them, two games; only the
// fitted numbers are here, bearingNet.ts - never film). Told how he goes -
// his path a quarter second either side of now, which way he turns, where
// each foot is, was and will be and how far through its step, how low he is -
// it says how the rest of him is: how his hips and shoulders turn and tip, how
// he leans, how high his hips ride, what his arms do, how a leg swings through.
// The same net for every pace and way he goes, so there is no picture of a
// walk to change into one of a run: a cut is what men's bodies did cutting.
//
// His feet are his own steps' (see possession/footsteps.ts): it is told
// them, and his legs still reach for them (see poses.ts reachFeet).
//
// What it is told and says are the film's, term for term, in a typical man's
// sizes: change what a number here means and the net has to be fitted again.

import { NET } from "./bearingNet.ts";

// What it says, in this order: a pose's angles (see poses.ts), then how high
// his hip joints ride (feet, a man with legs LEG long).
export const SAYS = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"toeN",
	"toeF",
	"shN",
	"elN",
	"abN",
	"wrN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowN",
	"elbowF",
	"hipTilt",
	"sideBend",
	"hips",
] as const;
// (Hip to ankle, feet.)
export const LEG = 3.05;

// What it is told: his path at these (ms) either side of now - and each
// foot's clock runs this long after it comes down and before it goes up (s).
export const PATH_AT = [-267, -133, 0, 133, 267] as const;
const RAMP = 0.26;
const PACE = 12;
const REACH = 1.5;
const FOOT = 9;
const FEET_FROM = PATH_AT.length * 2 + PATH_AT.length - 1;
export const TOLD = FEET_FROM + FOOT * 2 + 2;
// His own way of it: this many numbers a man (see ownBearing).
export const OWN = 6;

// Where a foot is in its step: just come down (0), stood on, just leaving
// the floor (1), swinging through (on to 2) - `since` it came down and
// `until` it goes up in seconds.
export const stoodAt = (since: number, until: number): number => {
	const r = Math.min(RAMP, (Math.min(since, 9) + Math.min(until, 9)) / 2);
	return r <= 0 ? 0.5 : (Math.min(since, r) + r - Math.min(until, r)) / (2 * r);
};

// One foot, for `told`: where it is in its step (stoodAt), where it is now,
// was at the first of PATH_AT's moments (`came`) and will be at the last of
// them (`goes`) - each from where his hips are, were or will be then, forward
// and to his left, as he faced then (feet): nothing that jumps as it comes
// down or leaves the floor - and which way it points from the way he faces
// (radians, to his left).
export const tellFoot = (
	told: Float64Array,
	foot: 0 | 1,
	at: number,
	now: readonly [number, number],
	came: readonly [number, number],
	goes: readonly [number, number],
	yaw: number,
	size: number,
) => {
	const o = FEET_FROM + foot * FOOT;
	told[o] = Math.cos(Math.PI * at);
	told[o + 1] = Math.sin(Math.PI * at);
	const k = 1 / (size * REACH);
	told[o + 2] = now[0] * k;
	told[o + 3] = now[1] * k;
	told[o + 4] = came[0] * k;
	told[o + 5] = came[1] * k;
	told[o + 6] = goes[0] * k;
	told[o + 7] = goes[1] * k;
	told[o + 8] = yaw;
};
// The way he goes at PATH_AT[i] (forward and to his left of the way he faces
// now, feet a second), and how far round he has turned by then (radians, to
// his left).
export const tellPath = (
	told: Float64Array,
	i: number,
	f: number,
	s: number,
	turned: number,
	size: number,
) => {
	const k = 1 / (PACE * Math.sqrt(size));
	told[i * 2] = f * k;
	told[i * 2 + 1] = s * k;
	if (i !== 2) {
		told[PATH_AT.length * 2 + (i < 2 ? i : i - 1)] = turned;
	}
};
// Which way he faces against the hoop he is nearer, `x` and `y` on from him
// (feet): 1 straight at it, -1 with his back to it, as a man guarding it is -
// men bend ten degrees further over so, at any pace. Less of it the further
// off it is, none from HOOP_FAR.
const HOOP_FAR = 40;
const HOOP_CLOSE = 30;
// (How much a hoop that far off (feet) counts for: 1 near it, 0 far away.)
export const hoopCounts = (off: number): number => {
	const u = Math.max(
		0,
		Math.min(1, (HOOP_FAR - off) / (HOOP_FAR - HOOP_CLOSE)),
	);
	return u * u * (3 - 2 * u);
};
export const facesHoop = (x: number, y: number, yaw: number): number => {
	const off = Math.hypot(x, y);
	return off > 0
		? ((x * Math.cos(yaw) + y * Math.sin(yaw)) / off) * hoopCounts(off)
		: 0;
};
export const TOLD_HOOP = TOLD - 2;
export const tellHoop = (
	told: Float64Array,
	x: number,
	y: number,
	yaw: number,
) => {
	told[TOLD_HOOP] = facesHoop(x, y, yaw);
};
// How low he is for the pace he goes at (0 as men mostly are, less the
// further down in his legs).
export const tellLow = (told: Float64Array, low: number) => {
	told[TOLD - 1] = low;
};

// The net: two layers of ELUs, its weights 16-bit in one string.
type Layer = { nin: number; nout: number; w: Float32Array; b: Float32Array };
type Net = {
	fm: Float32Array;
	fs: Float32Array;
	mu: Float32Array;
	sd: Float32Array;
	// How far each of them goes on film (see within): one man in 200, one in
	// 50, and the same the other way.
	least: Float32Array;
	low: Float32Array;
	high: Float32Array;
	most: Float32Array;
	zm: Float32Array;
	zc: Float32Array;
	layers: Layer[];
	x: Float64Array[];
};
// (Its weights as they are asked for: four of its sums side by side, what
// each of them takes of the first thing told, then of the next. One sum after
// another, it was twice as long over them.)
const byFours = (w: Float32Array, nin: number, nout: number): Float32Array => {
	const out = new Float32Array(w.length);
	let o = 0;
	for (let j = 0; j < nout;) {
		const many = j + 3 < nout ? 4 : 1;
		for (let i = 0; i < nin; i++) {
			for (let r = 0; r < many; r++) {
				out[o++] = w[(j + r) * nin + i]!;
			}
		}
		j += many;
	}
	return out;
};
let net: Net | undefined;
const netNow = (): Net => {
	if (net) {
		return net;
	}
	const bytes = Uint8Array.from(atob(NET.data), (c) => c.charCodeAt(0));
	const ints = new Int16Array(bytes.buffer);
	let o = 0;
	let taken = 0;
	const take = (n: number): Float32Array => {
		const out = new Float32Array(n);
		const k = NET.scales[taken]!;
		for (let i = 0; i < n; i++) {
			out[i] = ints[o + i]! * k;
		}
		o += n;
		taken++;
		return out;
	};
	const n = SAYS.length;
	const fm = take(TOLD);
	const fs = take(TOLD);
	const mu = take(n);
	const sd = take(n);
	const least = take(n);
	const low = take(n);
	const high = take(n);
	const most = take(n);
	const zm = take(OWN);
	const zc = take(OWN * OWN);
	const layers = NET.layers.map(([nin, nout]): Layer => ({
		nin,
		nout,
		w: byFours(take(nin * nout), nin, nout),
		b: take(nout),
	}));
	net = {
		fm,
		fs,
		mu,
		sd,
		least,
		low,
		high,
		most,
		zm,
		zc,
		layers,
		x: [
			new Float64Array(TOLD + OWN),
			...layers.map((l) => new Float64Array(l.nout)),
		],
	};
	return net;
};

// Numbers spread as those on film were (`spread`, a triangle of them), off
// `unit` (a number from 0 to 1 for each k): the middle the likeliest, none
// further out than FURTHEST.
const FURTHEST = 2;
const spreadSo = (
	spread: Float32Array,
	unit: (k: number) => number,
): Float32Array => {
	const least = Math.exp((-FURTHEST * FURTHEST) / 2);
	const n = new Float32Array(OWN);
	for (let k = 0; k < OWN; k++) {
		n[k] =
			Math.sqrt(-2 * Math.log(Math.max(least, unit(k * 2)))) *
			Math.cos(2 * Math.PI * unit(k * 2 + 1));
	}
	return n.map((_, i) => {
		let sum = 0;
		for (let k = 0; k <= i; k++) {
			sum += spread[i * OWN + k]! * n[k]!;
		}
		return sum;
	});
};
// His own way of it.
export const bearingOwn = (unit: (k: number) => number): Float32Array => {
	const { zm, zc } = netNow();
	return spreadSo(zc, unit).map((v, i) => v + zm[i]!);
};
// NO FURTHER THAN MEN GO. Told of a man going as none on film did - stood
// still to a sprint and still again inside a second - a net says what no body
// does: a chest 50 degrees over, then 30 back past straight. Past where one
// man in 50 is, he goes on to where one in 200 is only as he is told to go
// for ever.
const within = (v: number, from: number, to: number): number =>
	to + (from - to) * Math.exp((v - from) / (from - to));
const kept = (
	v: number,
	least: number,
	low: number,
	high: number,
	most: number,
): number =>
	v < low ? within(v, low, least) : v > high ? within(v, high, most) : v;
// (The i'th of SAYS' numbers, `v`, so.)
export const asMenGo = (i: number, v: number): number => {
	const { least, low, high, most } = netNow();
	return kept(v, least[i]!, low[i]!, high[i]!, most[i]!);
};

// How he is, told so: SAYS' numbers into `out` - `more` of each on top, what he
// does of his own (see pieces.ts).
export const bearing = (
	told: Float64Array,
	own: Float32Array,
	more: Float32Array,
	out: Float32Array,
) => {
	const { fm, fs, mu, sd, least, low, high, most, layers, x } = netNow();
	const x0 = x[0]!;
	for (let i = 0; i < TOLD; i++) {
		x0[i] = (told[i]! - fm[i]!) * fs[i]!;
	}
	x0.set(own, TOLD);
	for (let k = 0; k < layers.length; k++) {
		const { nin, nout, w, b } = layers[k]!;
		const from = x[k]!;
		const to = x[k + 1]!;
		const last = k === layers.length - 1;
		let o = 0;
		let j = 0;
		// (Four sums at once - see byFours: every man going, every frame, asks
		// this.)
		for (; j + 3 < nout; j += 4) {
			let v0 = b[j]!;
			let v1 = b[j + 1]!;
			let v2 = b[j + 2]!;
			let v3 = b[j + 3]!;
			for (let i = 0; i < nin; i++, o += 4) {
				const f = from[i]!;
				v0 += w[o]! * f;
				v1 += w[o + 1]! * f;
				v2 += w[o + 2]! * f;
				v3 += w[o + 3]! * f;
			}
			to[j] = last || v0 > 0 ? v0 : v0 / (1 - v0);
			to[j + 1] = last || v1 > 0 ? v1 : v1 / (1 - v1);
			to[j + 2] = last || v2 > 0 ? v2 : v2 / (1 - v2);
			to[j + 3] = last || v3 > 0 ? v3 : v3 / (1 - v3);
		}
		for (; j < nout; j++) {
			let v = b[j]!;
			for (let i = 0; i < nin; i++) {
				v += w[o++]! * from[i]!;
			}
			to[j] = last || v > 0 ? v : v / (1 - v);
		}
	}
	const y = x[layers.length]!;
	for (let i = 0; i < SAYS.length; i++) {
		out[i] = kept(
			mu[i]! + y[i]! * sd[i]! + more[i]!,
			least[i]!,
			low[i]!,
			high[i]!,
			most[i]!,
		);
	}
};
