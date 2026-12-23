import { sameHypot } from "../sameMath.ts";
import { SCORE_WASM } from "./score.wasm.ts";

// THE SCORING'S SUMS. Each man choosing his next move scores every one of the
// thousand he might make (see engine.ts's scoreMoves), some half a dozen
// things asked of each: worked out one at a time it was a seventh of all it
// took to stage a game. Here the ones asked over and over, over all of them at
// once - four at a time in WebAssembly where the browser has it (score.wat),
// plainly below where it has not, to the very same bits (scoreSums.test.ts
// checks the one by the other): every step rounded to a float32, and in the
// same order.
//
// The rows they work on (`l`, the scores, and what goes into them) are shared
// with the script: a term asked only now and then is written straight over
// them in engine.ts, as ever. Most new terms need nothing here: how far his
// place is then from some spot, kept between two distances, is `band`.

// Where a move is on the floor: from where he stands, the way he is turned.
export type Frame = { x0: number; y0: number; c: number; s: number };

export type MoveSums = {
	K: number;
	// (The farthest any move takes him, a tenth at a time.)
	reachAt: Float64Array;
	// The moves' scores; what the men round him make of each; how near it comes
	// to another man, and to the ball in the air, squared; how far it is out of
	// where he is held.
	l: Float32Array;
	pairs: Float32Array;
	near2: Float32Array;
	ballNear2: Float32Array;
	keep: Float32Array;
	// l = what the net makes of each, over `temp`, and pairs.
	net: (lg: Float32Array, temp: number) => void;
	// How far his place d tenths on is from (x, y): no nearer than a, no farther
	// than b - out of that by `miss`, w miss miss / g.
	band: (
		d: number,
		f: Frame,
		x: number,
		y: number,
		a: number,
		b: number,
		w: number,
		g: number,
	) => void;
	// (Into pairs.) No nearer (x, y) than a then: by how much, squared, w.
	apart: (
		d: number,
		f: Frame,
		x: number,
		y: number,
		a: number,
		w: number,
	) => void;
	// No farther from (x, y) at each tenth d from 1 to n than most[d]: by the
	// most he is over at any, squared, over g.
	within: (
		n: number,
		f: Frame,
		x: number,
		y: number,
		most: ArrayLike<number>,
		g: number,
	) => void;
	// So much against each foot the way (x, y) goes in his frame, d tenths on.
	lean: (d: number, x: number, y: number) => void;
	// So much for each foot a move takes him, all told.
	legs: (w: number) => void;
	// (Into keep.) How far nearer (ax, ay) in his frame than r he is d tenths on.
	held: (d: number, ax: number, ay: number, r: number) => void;
	// Held (keep), and out of the men's way (near2) and the ball's (ballNear2).
	near: (
		keepW: number,
		g: number,
		gap: number,
		var2: number,
		ballGap: number,
		ballVar2: number,
	) => void;
	// On the floor at the end of it, with the ground to stop in: `stop` times
	// the square of the pace he ends it at.
	bounds: (f: Frame, stop: number) => void;
	// (Into pairs.) Still in the part of the floor x from x1 to x2, off the
	// middle (`mid`) from b1 to b2, y from y1 up to y2: by how far inside it, up
	// to `edge`, w.
	zone: (
		f: Frame,
		x1: number,
		x2: number,
		mid: number,
		b1: number,
		b2: number,
		y1: number,
		y2: number,
		edge: number,
		w: number,
	) => void;
	// Going on as he was: his first two tenths by the farther either is from
	// where his last move had him (x and y of each, `at`), squared, over var2.
	going: (at: ArrayLike<number>, var2: number) => void;
	// (Into near2.) How near the moves come d tenths on to a man at (ax, ay) in
	// his frame.
	bodies: (d: number, ax: number, ay: number) => void;
	// (Into ballNear2.) How near they come then to the way from (ax, ay) on by
	// (vx, vy), in his frame: the nearest any does, squared.
	ball: (d: number, ax: number, ay: number, vx: number, vy: number) => number;
	// (Into pairs.) Those within `max` of (ax, ay) then: `tab`, a number every
	// `step` ft out, for all four tenths of it.
	pairsNear: (
		d: number,
		ax: number,
		ay: number,
		max: number,
		step: number,
		tab: number[],
	) => void;
	// One of them drawn by its score, r (0 to 1) which: as likely as exp(its
	// score), one more than 40 below the best never.
	pick: (r: number) => number;
};

// (A move's row in the nets' own: x and y at each of its four tenths.)
const ROW = 8;
const TENTHS = ROW / 2;
// (The moves drawn from this many at a time, and then one.)
const DRAWN = 16;

type Rows = Pick<MoveSums, "l" | "pairs" | "near2" | "ballNear2" | "keep">;
type Sums = Omit<MoveSums, "K" | "reachAt" | keyof Rows>;

// (Where (x, y) on the floor is in his frame.)
const hisX = (f: Frame, x: number, y: number): number =>
	(x - f.x0) * f.c + (y - f.y0) * f.s;
const hisY = (f: Frame, x: number, y: number): number =>
	-(x - f.x0) * f.s + (y - f.y0) * f.c;
// (A table for how near two men come, as both read it, a tenth's share of it:
// each number, and how much more the next one is - no more, past the last.)
const evenly = (tab: number[]): Float32Array => {
	const out = new Float32Array(tab.length * 2);
	for (const [b, v] of tab.entries()) {
		out[2 * b] = v / TENTHS;
		out[2 * b + 1] = ((tab[b + 1] ?? v) - v) / TENTHS;
	}
	return out;
};

const r = Math.fround;
// exp, near enough: 2 to the whole part of it by 2 to the rest, -1/2 to 1/2.
const LOG2E = r(1.4426950408889634);
const TWO = [
	0.0013333558146428443, 0.009618129107628477, 0.05550410866482158,
	0.24022650695910072, 0.6931471805599453, 1,
].map((c) => r(c));
const bits = new Int32Array(1);
const asFloat = new Float32Array(bits.buffer);
const expOf = (x: number): number => {
	const t = r(x * LOG2E);
	// (The nearest whole number, to the even one if between two.)
	const n = r(r(t + 12582912) - 12582912);
	const f = r(t - n);
	let e = TWO[0]!;
	for (let i = 1; i < TWO.length; i++) {
		e = r(r(e * f) + TWO[i]!);
	}
	bits[0] = (n + 127) << 23;
	return r(e * asFloat[0]!);
};

const plain = (
	C4: Float32Array,
	K: number,
	{ l, pairs, near2, ballNear2, keep }: Rows,
): Sums => {
	const p = new Float32Array(K);
	const sixteens = new Float32Array(Math.ceil(K / DRAWN));
	const far = farOf(C4, K);
	const tabs = new Map<number[], Float32Array>();
	// (How far he is d tenths on from (x, y) in his frame, squared.)
	const off2 = (k: number, d: number, x: number, y: number): number => {
		const dx = r(C4[k * ROW + 2 * d - 2]! - x);
		const dy = r(C4[k * ROW + 2 * d - 1]! - y);
		return r(r(dx * dx) + r(dy * dy));
	};
	const off = (k: number, d: number, x: number, y: number): number =>
		r(Math.sqrt(off2(k, d, x, y)));
	const less = (row: Float32Array, k: number, miss: number, w: number) => {
		row[k] = row[k]! - r(r(miss * miss) * w);
	};
	const between = (
		row: Float32Array,
		d: number,
		x: number,
		y: number,
		a: number,
		b: number,
		w: number,
	) => {
		for (let k = 0; k < K; k++) {
			const e = off(k, d, x, y);
			less(row, k, Math.max(0, r(e - b), r(a - e)), w);
		}
	};
	return {
		net(lg, temp) {
			const by = r(1 / temp);
			for (let k = 0; k < K; k++) {
				l[k] = r(lg[k]! * by) + pairs[k]!;
			}
		},
		band(d, f, x, y, a, b, w, g) {
			between(l, d, r(hisX(f, x, y)), r(hisY(f, x, y)), r(a), r(b), r(w / g));
		},
		apart(d, f, x, y, a, w) {
			between(
				pairs,
				d,
				r(hisX(f, x, y)),
				r(hisY(f, x, y)),
				r(a),
				Infinity,
				r(w),
			);
		},
		within(n, f, x, y, most, g) {
			const ax = r(hisX(f, x, y));
			const ay = r(hisY(f, x, y));
			const w = r(1 / g);
			for (let k = 0; k < K; k++) {
				let miss = 0;
				for (let d = 1; d <= n; d++) {
					miss = Math.max(miss, r(off(k, d, ax, ay) - r(most[d]!)));
				}
				less(l, k, miss, w);
			}
		},
		lean(d, x, y) {
			const px = r(x);
			const py = r(y);
			for (let k = 0; k < K; k++) {
				l[k] =
					l[k]! -
					r(
						r(C4[k * ROW + 2 * d - 2]! * px) + r(C4[k * ROW + 2 * d - 1]! * py),
					);
			}
		},
		legs(w) {
			const by = r(w);
			for (let k = 0; k < K; k++) {
				l[k] = l[k]! + r(far[k]! * by);
			}
		},
		held(d, x, y, most) {
			const ax = r(x);
			const ay = r(y);
			const by = r(most);
			for (let k = 0; k < K; k++) {
				keep[k] = Math.max(keep[k]!, r(by - off(k, d, ax, ay)));
			}
		},
		near(keepW, g, gap, var2, ballGap, ballVar2) {
			const kw = r(keepW / g);
			const gw = r(1 / var2);
			const bw = r(1 / ballVar2);
			for (let k = 0; k < K; k++) {
				less(l, k, Math.max(0, keep[k]!), kw);
				less(l, k, Math.max(0, r(r(gap) - r(Math.sqrt(near2[k]!)))), gw);
				less(
					l,
					k,
					Math.max(0, r(r(ballGap) - r(Math.sqrt(ballNear2[k]!)))),
					bw,
				);
			}
		},
		bounds(f, stop) {
			const [x0, y0, c, s, st, LINE] = [f.x0, f.y0, f.c, f.s, stop, 0.3].map(
				(v) => r(v),
			) as [number, number, number, number, number, number];
			for (let k = 0; k < K; k++) {
				const mx = C4[k * ROW + 6]!;
				const my = C4[k * ROW + 7]!;
				const vx = r(mx - C4[k * ROW + 4]!);
				const vy = r(my - C4[k * ROW + 5]!);
				// (Toward the baseline, and across it, ft a tenth as the move
				// ends: with the ground it takes him to stop from there, if he
				// is to.)
				const wx = Math.min(0, r(r(vx * c) - r(vy * s)));
				const wy = r(r(vx * s) + r(vy * c));
				const px = r(r(r(x0 + r(mx * c)) - r(my * s)) - r(r(wx * wx) * st));
				const py = r(
					r(r(y0 + r(mx * s)) + r(my * c)) + r(r(wy * Math.abs(wy)) * st),
				);
				const out = r(
					Math.max(0, r(LINE - Math.min(py, r(50 - py)))) +
						Math.max(0, r(LINE - px)),
				);
				less(l, k, out, 8);
			}
		},
		zone(f, x1, x2, mid, b1, b2, y1, y2, edge, w) {
			const [x0, y0, c, s, m, per, by] = [
				f.x0,
				f.y0,
				f.c,
				f.s,
				mid,
				1 / edge,
				w,
			].map((v) => r(v)) as [
				number,
				number,
				number,
				number,
				number,
				number,
				number,
			];
			for (let k = 0; k < K; k++) {
				const mx = C4[k * ROW + 6]!;
				const my = C4[k * ROW + 7]!;
				const x = r(r(x0 + r(mx * c)) - r(my * s));
				const y = r(r(y0 + r(mx * s)) + r(my * c));
				const o = Math.abs(r(y - m));
				const e = Math.min(
					r(x - r(x1)),
					r(r(x2) - x),
					r(o - r(b1)),
					r(r(b2) - o),
				);
				const inside = Math.max(0, Math.min(1, r(e * per)));
				if (y >= r(y1) && y < r(y2)) {
					pairs[k] = pairs[k]! - r(inside * by);
				}
			}
		},
		going(at, var2) {
			const [px, py, qx, qy, w] = [
				at[0]!,
				at[1]!,
				at[2]!,
				at[3]!,
				1 / var2,
			].map((v) => r(v)) as [number, number, number, number, number];
			for (let k = 0; k < K; k++) {
				l[k] = l[k]! - r(Math.max(off2(k, 1, px, py), off2(k, 2, qx, qy)) * w);
			}
		},
		bodies(d, x, y) {
			const ax = r(x);
			const ay = r(y);
			for (let k = 0; k < K; k++) {
				near2[k] = Math.min(near2[k]!, off2(k, d, ax, ay));
			}
		},
		ball(d, x, y, gx, gy) {
			const [ax, ay, vx, vy] = [x, y, gx, gy].map((v) => r(v)) as [
				number,
				number,
				number,
				number,
			];
			const v2 = r(1 / Math.max(1e-9, gx * gx + gy * gy));
			let least = Infinity;
			for (let k = 0; k < K; k++) {
				const dx = r(C4[k * ROW + 2 * d - 2]! - ax);
				const dy = r(C4[k * ROW + 2 * d - 1]! - ay);
				const h = Math.min(1, Math.max(0, r(r(r(dx * vx) + r(dy * vy)) * v2)));
				const ex = r(dx - r(h * vx));
				const ey = r(dy - r(h * vy));
				const e = r(r(ex * ex) + r(ey * ey));
				least = Math.min(least, e);
				ballNear2[k] = Math.min(ballNear2[k]!, e);
			}
			return least;
		},
		pairsNear(d, x, y, most, step, tab) {
			let even = tabs.get(tab);
			if (!even) {
				even = evenly(tab);
				tabs.set(tab, even);
			}
			const ax = r(x);
			const ay = r(y);
			const max = r(most);
			const per = r(1 / step);
			const top = tab.length - 1;
			for (let k = 0; k < K; k++) {
				const e = off(k, d, ax, ay);
				if (e < max) {
					const u = Math.min(top, r(e * per));
					const b = Math.floor(u);
					pairs[k] =
						pairs[k]! + r(even[2 * b]! + r(r(u - b) * even[2 * b + 1]!));
				}
			}
		},
		pick(at) {
			let mx = -Infinity;
			for (let k = 0; k < K; k++) {
				mx = Math.max(mx, l[k]!);
			}
			let sum = 0;
			for (let g = 0; g < sixteens.length; g++) {
				const four = [0, 0, 0, 0];
				for (let k = g * DRAWN; k < (g + 1) * DRAWN; k++) {
					const d = r(l[k]! - mx);
					p[k] = d > -40 ? expOf(d) : 0;
					four[k % 4] = r(four[k % 4]! + p[k]!);
				}
				sixteens[g] = r(four[0]! + four[1]!) + r(four[2]! + four[3]!);
				sum += sixteens[g]!;
			}
			let u = at * sum;
			// (The sixteen it is in, then which of them: the last there is, should
			// the sums' rounding run past them all.)
			let k = 0;
			for (let g = 0; g < sixteens.length; g++) {
				if (sixteens[g]! > 0) {
					k = g * DRAWN;
					if (u <= sixteens[g]!) {
						break;
					}
					u -= sixteens[g]!;
				}
			}
			for (let q = k, end = k + DRAWN; q < end; q++) {
				if (p[q]! > 0) {
					k = q;
					u -= p[q]!;
					if (u <= 0) {
						break;
					}
				}
			}
			return k;
		},
	};
};
// How far each move takes him, all told.
const farOf = (C4: Float32Array, K: number): Float32Array =>
	Float32Array.from({ length: K }, (_, k) =>
		sameHypot(C4[k * ROW + 6]!, C4[k * ROW + 7]!),
	);

// The same in WebAssembly: undefined if this browser can't (SIMD: phones since
// 2021, Safari since 16.4), or the moves are not so many sixteens.
let scoreModule: WebAssembly.Module | null | undefined;
type Fn = (...a: number[]) => number;
const quick = (C4: Float32Array, K: number): (Rows & Sums) | undefined => {
	if (scoreModule === undefined) {
		try {
			scoreModule = new WebAssembly.Module(
				Uint8Array.from(atob(SCORE_WASM), (c) => c.charCodeAt(0)),
			);
		} catch {
			scoreModule = null;
		}
	}
	if (!scoreModule || K % DRAWN !== 0) {
		return undefined;
	}
	const e = new WebAssembly.Instance(scoreModule).exports as unknown as {
		mem: WebAssembly.Memory;
	} & Record<
		| "grow"
		| "net"
		| "band"
		| "within"
		| "lean"
		| "legs"
		| "held"
		| "near"
		| "bounds"
		| "zone"
		| "going"
		| "bodies"
		| "ball"
		| "pairs"
		| "pick",
		Fn
	>;
	// (Where each row is, one after another, each on 16 bytes: the memory made
	// big enough for them all before any of them is looked at.)
	let end = 0;
	const room = (floats: number): number => {
		const at = end;
		end += Math.ceil(floats / 4) * 16;
		return at;
	};
	// (The moves: x of them all a tenth on, then y, then the next tenth.)
	const AT = Array.from({ length: TENTHS }, () => room(2 * K));
	const [LG, L, PAIRS, NEAR, BALL, KEEP, P, FAR] = Array.from(
		{ length: 8 },
		() => room(K),
	) as [number, number, number, number, number, number, number, number];
	const SIXTEENS = room(K / DRAWN);
	const MOST = room(TENTHS);
	// (The tables for how near two men come, as each is first asked for.)
	const TABS = room(TABS_ROOM);
	e.grow(Math.ceil(end / 65536) - 1);
	const buf = e.mem.buffer;
	const row = (at: number, n = K) => new Float32Array(buf, at, n);
	for (const [d, at] of AT.entries()) {
		const places = row(at, 2 * K);
		for (let k = 0; k < K; k++) {
			places[k] = C4[k * ROW + 2 * d]!;
			places[K + k] = C4[k * ROW + 2 * d + 1]!;
		}
	}
	row(FAR).set(farOf(C4, K));
	const lgIn = row(LG);
	const mostIn = row(MOST, TENTHS);
	const tabsIn = row(TABS, TABS_ROOM);
	const tabAt = new Map<number[], number>();
	let tabsTo = 0;
	const atOf = (tab: number[]): number => {
		let at = tabAt.get(tab);
		if (at === undefined) {
			const even = evenly(tab);
			if (tabsTo + even.length > TABS_ROOM) {
				tabAt.clear();
				tabsTo = 0;
			}
			at = TABS + tabsTo * 4;
			tabsIn.set(even, tabsTo);
			tabsTo += even.length;
			tabAt.set(tab, at);
		}
		return at;
	};
	return {
		l: row(L),
		pairs: row(PAIRS),
		near2: row(NEAR),
		ballNear2: row(BALL),
		keep: row(KEEP),
		net(lg, temp) {
			lgIn.set(lg);
			e.net(K, L, LG, PAIRS, 1 / temp);
		},
		band(d, f, x, y, a, b, w, g) {
			e.band(K, AT[d - 1]!, L, hisX(f, x, y), hisY(f, x, y), a, b, w / g);
		},
		apart(d, f, x, y, a, w) {
			e.band(
				K,
				AT[d - 1]!,
				PAIRS,
				hisX(f, x, y),
				hisY(f, x, y),
				a,
				Infinity,
				w,
			);
		},
		within(n, f, x, y, most, g) {
			for (let d = 1; d <= n; d++) {
				mostIn[d - 1] = most[d]!;
			}
			e.within(K, AT[0]!, L, hisX(f, x, y), hisY(f, x, y), n, MOST, 1 / g);
		},
		lean(d, x, y) {
			e.lean(K, AT[d - 1]!, L, x, y);
		},
		legs(w) {
			e.legs(K, FAR, L, w);
		},
		held(d, x, y, most) {
			e.held(K, AT[d - 1]!, KEEP, x, y, most);
		},
		near(keepW, g, gap, var2, ballGap, ballVar2) {
			e.near(
				K,
				L,
				KEEP,
				NEAR,
				BALL,
				keepW / g,
				gap,
				1 / var2,
				ballGap,
				1 / ballVar2,
			);
		},
		bounds(f, stop) {
			e.bounds(K, AT[TENTHS - 2]!, L, f.x0, f.y0, f.c, f.s, stop);
		},
		zone(f, x1, x2, mid, b1, b2, y1, y2, edge, w) {
			e.zone(
				K,
				AT[TENTHS - 1]!,
				PAIRS,
				f.x0,
				f.y0,
				f.c,
				f.s,
				x1,
				x2,
				mid,
				b1,
				b2,
				y1,
				y2,
				1 / edge,
				w,
			);
		},
		going(at, var2) {
			e.going(K, AT[0]!, L, at[0]!, at[1]!, at[2]!, at[3]!, 1 / var2);
		},
		bodies(d, x, y) {
			e.bodies(K, AT[d - 1]!, NEAR, x, y);
		},
		ball(d, x, y, vx, vy) {
			const v2 = 1 / Math.max(1e-9, vx * vx + vy * vy);
			return e.ball(K, AT[d - 1]!, BALL, x, y, vx, vy, v2);
		},
		pairsNear(d, x, y, max, step, tab) {
			e.pairs(
				K,
				AT[d - 1]!,
				PAIRS,
				x,
				y,
				max,
				1 / step,
				tab.length - 1,
				atOf(tab),
			);
		},
		pick: (at) => e.pick(K, L, P, SIXTEENS, at),
	};
};
const TABS_ROOM = 512;

export const moveSums = (
	C4: Float32Array,
	K: number,
	opts: { simd?: boolean } = {},
): MoveSums => {
	const reachAt = new Float64Array(TENTHS);
	for (let k = 0; k < K; k++) {
		for (let d = 0; d < TENTHS; d++) {
			const far = sameHypot(C4[k * ROW + 2 * d]!, C4[k * ROW + 2 * d + 1]!);
			reachAt[d] = Math.max(reachAt[d]!, far);
		}
	}
	const wasm = opts.simd === false ? undefined : quick(C4, K);
	if (wasm) {
		return { K, reachAt, ...wasm };
	}
	const row = () => new Float32Array(K);
	const rows: Rows = {
		l: row(),
		pairs: row(),
		near2: row(),
		ballNear2: row(),
		keep: row(),
	};
	return { K, reachAt, ...rows, ...plain(C4, K, rows) };
};
// (Worked out once for the moves there are: the nets' own.)
let had: { C4: Float32Array; sums: MoveSums } | undefined;
export const sumsFor = (C4: Float32Array, K: number): MoveSums => {
	if (had?.C4 !== C4) {
		had = { C4, sums: moveSums(C4, K) };
	}
	return had.sums;
};
