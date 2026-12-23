import { sameExp, sameHypot } from "../sameMath.ts";
import { SCORE_WASM } from "./score.wasm.ts";

// THE SCORING'S SUMS. Each man choosing his next move scores every one of the
// thousand he might make (see engine.ts's scoreMoves), some half a dozen
// things asked of each: worked out one at a time it was a seventh of all it
// took to stage a game. Here the ones asked over and over, over all of them at
// once - two at a time in WebAssembly where the browser has it (score.wat),
// plainly below where it has not, to the very same bits (scoreSums.test.ts
// checks the one by the other).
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
	// How far each takes him, all told.
	far: Float64Array;
	// The moves' scores; what the men round him make of each; how near it comes
	// to another man, and to the ball in the air, squared; how far it is out of
	// where he is held.
	l: Float64Array;
	pairs: Float64Array;
	near2: Float64Array;
	ballNear2: Float64Array;
	keep: Float64Array;
	// l = what the net makes of each, over `temp`, and pairs.
	net: (lg: Float32Array, temp: number) => void;
	// His first tenth, off (ux, uy) - going on as he was - by more than `free`,
	// ft/s each second (free2 its square): so much over squared, over `var2`.
	accel: (
		ux: number,
		uy: number,
		free2: number,
		free: number,
		var2: number,
	) => void;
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
	// (Into near2.) How near the moves come at tenth d (from 0) to a man at
	// (ax, ay) in his frame - those of them within `gap`.
	bodies: (d: number, ax: number, ay: number, gap: number) => void;
	// (Into pairs.) Those within `max` of him then: `tab`, a number every
	// `step` ft out.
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

// (A move's row: x and y at each of its four tenths.)
const ROW = 8;
const TENTHS = ROW / 2;

// The moves by where each is a tenth at a time, on a 1 ft grid in the mover's
// frame - so the ones that come near another man are found without trying all
// of them.
type Grid = { R: number; n: number; start: Int32Array; moves: Int32Array };
const gridOf = (C4: Float32Array, K: number, d: number, reach: number) => {
	const R = Math.ceil(reach) + 1;
	const n = 2 * R;
	const cellOf = (k: number) =>
		Math.floor(C4[k * ROW + 2 * d]! + R) * n +
		Math.floor(C4[k * ROW + 2 * d + 1]! + R);
	const start = new Int32Array(n * n + 1);
	for (let k = 0; k < K; k++) {
		start[cellOf(k) + 1]! += 1;
	}
	for (let c = 0; c < n * n; c++) {
		start[c + 1]! += start[c]!;
	}
	const fillAt = start.slice(0, n * n);
	const moves = new Int32Array(K);
	for (let k = 0; k < K; k++) {
		moves[fillAt[cellOf(k)]!++] = k;
	}
	return { R, n, start, moves };
};
// (Its cells within `r` of a: from, and to.)
const cellFrom = (g: Grid, a: number, r: number): number =>
	Math.max(0, Math.floor(a - r + g.R));
const cellTo = (g: Grid, a: number, r: number): number =>
	Math.min(g.n - 1, Math.floor(a + r + g.R));

type Rows = Pick<MoveSums, "l" | "pairs" | "near2" | "ballNear2" | "keep">;
type Sums = Omit<MoveSums, "K" | "reachAt" | "far" | keyof Rows>;

const plain = (
	C4: Float32Array,
	K: number,
	grids: Grid[],
	{ l, pairs, near2, ballNear2, keep }: Rows,
): Sums => {
	const p = new Float64Array(K);
	const xOf = (k: number, d: number, f: Frame): number =>
		f.x0 + C4[k * ROW + 2 * d - 2]! * f.c - C4[k * ROW + 2 * d - 1]! * f.s;
	const yOf = (k: number, d: number, f: Frame): number =>
		f.y0 + C4[k * ROW + 2 * d - 2]! * f.s + C4[k * ROW + 2 * d - 1]! * f.c;
	return {
		net(lg, temp) {
			for (let k = 0; k < K; k++) {
				l[k] = lg[k]! / temp + pairs[k]!;
			}
		},
		accel(ux, uy, free2, free, var2) {
			for (let k = 0; k < K; k++) {
				const ex = (C4[k * ROW]! - ux) * 100;
				const ey = (C4[k * ROW + 1]! - uy) * 100;
				const e2 = ex * ex + ey * ey;
				if (e2 > free2) {
					const over = Math.sqrt(e2) - free;
					l[k] = l[k]! - (over * over) / var2;
				}
			}
		},
		band(d, f, x, y, a, b, w, g) {
			for (let k = 0; k < K; k++) {
				const e = sameHypot(xOf(k, d, f) - x, yOf(k, d, f) - y);
				const miss = Math.max(0, e - b, a - e);
				l[k] = l[k]! - (w * miss * miss) / g;
			}
		},
		within(n, f, x, y, most, g) {
			for (let k = 0; k < K; k++) {
				let miss = 0;
				for (let d = 1; d <= n; d++) {
					const e = sameHypot(xOf(k, d, f) - x, yOf(k, d, f) - y);
					miss = Math.max(miss, e - most[d]!);
				}
				l[k] = l[k]! - (miss * miss) / g;
			}
		},
		near(keepW, g, gap, var2, ballGap, ballVar2) {
			for (let k = 0; k < K; k++) {
				if (keep[k]! > 0) {
					l[k] = l[k]! - (keepW * keep[k]! * keep[k]!) / g;
				}
				if (near2[k]! < gap * gap) {
					const into = gap - Math.sqrt(near2[k]!);
					l[k] = l[k]! - (into * into) / var2;
				}
				if (ballNear2[k]! < ballGap * ballGap) {
					const into = ballGap - Math.sqrt(ballNear2[k]!);
					l[k] = l[k]! - (into * into) / ballVar2;
				}
			}
		},
		bounds(f, stop) {
			const { c, s } = f;
			for (let k = 0; k < K; k++) {
				const vx = C4[k * ROW + 6]! - C4[k * ROW + 4]!;
				const vy = C4[k * ROW + 7]! - C4[k * ROW + 5]!;
				// (Toward the baseline, and across it, ft a tenth as the move
				// ends: with the ground it takes him to stop from there, if he
				// is to.)
				const wx = Math.min(0, vx * c - vy * s);
				const wy = vx * s + vy * c;
				const px = xOf(k, TENTHS, f) - stop * wx * wx;
				const py = yOf(k, TENTHS, f) + stop * wy * Math.abs(wy);
				const out =
					Math.max(0, 0.3 - Math.min(py, 50 - py)) + Math.max(0, 0.3 - px);
				l[k] = l[k]! - (out * out) / 0.125;
			}
		},
		zone(f, x1, x2, mid, b1, b2, y1, y2, edge, w) {
			for (let k = 0; k < K; k++) {
				const x = xOf(k, TENTHS, f);
				const y = yOf(k, TENTHS, f);
				const o = Math.abs(y - mid);
				const inside = Math.min(
					1,
					Math.min(x - x1, x2 - x, o - b1, b2 - o) / edge,
				);
				if (inside > 0 && y >= y1 && y < y2) {
					pairs[k] = pairs[k]! - w * inside;
				}
			}
		},
		going(at, var2) {
			for (let k = 0; k < K; k++) {
				let e2 = 0;
				for (let h = 0; h < 2; h++) {
					const dx = C4[k * ROW + 2 * h]! - at[2 * h]!;
					const dy = C4[k * ROW + 2 * h + 1]! - at[2 * h + 1]!;
					e2 = Math.max(e2, dx * dx + dy * dy);
				}
				l[k] = l[k]! - e2 / var2;
			}
		},
		bodies(d, ax, ay, gap) {
			const g = grids[d]!;
			const y1 = cellFrom(g, ay, gap);
			const y2 = cellTo(g, ay, gap);
			const x2 = cellTo(g, ax, gap);
			for (let cx = cellFrom(g, ax, gap); cx <= x2; cx++) {
				const q1 = g.start[cx * g.n + y2 + 1]!;
				for (let q = g.start[cx * g.n + y1]!; q < q1; q++) {
					const k = g.moves[q]!;
					const dx = C4[k * ROW + 2 * d]! - ax;
					const dy = C4[k * ROW + 2 * d + 1]! - ay;
					const e = dx * dx + dy * dy;
					if (e < near2[k]!) {
						near2[k] = e;
					}
				}
			}
		},
		pairsNear(d, ax, ay, max, step, tab) {
			const g = grids[d]!;
			const top = tab.length - 1 - 1e-6;
			const y1 = cellFrom(g, ay, max);
			const y2 = cellTo(g, ay, max);
			const x2 = cellTo(g, ax, max);
			for (let cx = cellFrom(g, ax, max); cx <= x2; cx++) {
				const q1 = g.start[cx * g.n + y2 + 1]!;
				for (let q = g.start[cx * g.n + y1]!; q < q1; q++) {
					const k = g.moves[q]!;
					const dx = C4[k * ROW + 2 * d]! - ax;
					const dy = C4[k * ROW + 2 * d + 1]! - ay;
					const e = Math.sqrt(dx * dx + dy * dy);
					if (e < max) {
						const u = Math.min(top, e / step);
						const b = Math.floor(u);
						pairs[k] =
							pairs[k]! +
							(tab[b]! + (tab[b + 1]! - tab[b]!) * (u - b)) / TENTHS;
					}
				}
			}
		},
		pick(r) {
			let mx = -Infinity;
			for (let k = 0; k < K; k++) {
				mx = Math.max(mx, l[k]!);
			}
			let sum = 0;
			for (let k = 0; k < K; k++) {
				const d = l[k]! - mx;
				p[k] = d > -40 ? sameExp(d) : 0;
				sum += p[k]!;
			}
			let u = r * sum;
			for (let k = 0; k < K; k++) {
				u -= p[k]!;
				if (u <= 0 && p[k]! > 0) {
					return k;
				}
			}
			for (let k = K - 1; k >= 0; k--) {
				if (p[k]! > 0) {
					return k;
				}
			}
			return K - 1;
		},
	};
};

// The same in WebAssembly: undefined if this browser can't (SIMD: phones since
// 2021, Safari since 16.4), or the moves are not two and two.
let scoreModule: WebAssembly.Module | null | undefined;
type Fn = (...a: number[]) => number;
const quick = (
	C4: Float32Array,
	K: number,
	grids: Grid[],
): (Rows & Sums) | undefined => {
	if (scoreModule === undefined) {
		try {
			scoreModule = new WebAssembly.Module(
				Uint8Array.from(atob(SCORE_WASM), (c) => c.charCodeAt(0)),
			);
		} catch {
			scoreModule = null;
		}
	}
	if (!scoreModule || K % 2 !== 0) {
		return undefined;
	}
	const e = new WebAssembly.Instance(scoreModule).exports as unknown as {
		mem: WebAssembly.Memory;
	} & Record<
		| "grow"
		| "net"
		| "accel"
		| "band"
		| "within"
		| "near"
		| "bounds"
		| "zone"
		| "going"
		| "bodies"
		| "pairs"
		| "pick",
		Fn
	>;
	// (Where each row is, one after another, each on 16 bytes: the memory made
	// big enough for them all before any of them is looked at.)
	let end = 0;
	const room = (bytes: number): number => {
		const at = end;
		end += Math.ceil(bytes / 16) * 16;
		return at;
	};
	const C = room(C4.byteLength);
	const LG = room(K * 4);
	const [L, PAIRS, NEAR, BALL, KEEP, P] = Array.from({ length: 6 }, () =>
		room(K * 8),
	) as [number, number, number, number, number, number];
	const MOST = room((TENTHS + 1) * 8);
	const starts = grids.map((g) => room(g.start.byteLength));
	const moves = grids.map((g) => room(g.moves.byteLength));
	// (The tables for how near two men come, as each is first asked for.)
	const TABS = room(TABS_ROOM * 8);
	e.grow(Math.ceil(end / 65536) - 1);
	const buf = e.mem.buffer;
	new Float32Array(buf, C, C4.length).set(C4);
	for (const [d, g] of grids.entries()) {
		new Int32Array(buf, starts[d], g.start.length).set(g.start);
		new Int32Array(buf, moves[d], K).set(g.moves);
	}
	const row = (at: number) => new Float64Array(buf, at, K);
	const lgIn = new Float32Array(buf, LG, K);
	const mostIn = new Float64Array(buf, MOST, TENTHS + 1);
	const tabsIn = new Float64Array(buf, TABS, TABS_ROOM);
	const tabAt = new Map<number[], number>();
	let tabsTo = 0;
	const atOf = (tab: number[]): number => {
		let at = tabAt.get(tab);
		if (at === undefined) {
			if (tabsTo + tab.length > TABS_ROOM) {
				tabAt.clear();
				tabsTo = 0;
			}
			at = TABS + tabsTo * 8;
			tabsIn.set(tab, tabsTo);
			tabsTo += tab.length;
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
			e.net(K, L, LG, PAIRS, temp);
		},
		accel(ux, uy, free2, free, var2) {
			e.accel(K, C, L, ux, uy, free2, free, var2);
		},
		band(d, f, x, y, a, b, w, g) {
			e.band(K, C + 8 * (d - 1), L, f.x0, f.y0, f.c, f.s, x, y, a, b, w, g);
		},
		within(n, f, x, y, most, g) {
			for (let d = 1; d <= n; d++) {
				mostIn[d] = most[d]!;
			}
			e.within(K, C, L, f.x0, f.y0, f.c, f.s, x, y, n, MOST + 8, g);
		},
		near(keepW, g, gap, var2, ballGap, ballVar2) {
			e.near(
				K,
				L,
				KEEP,
				NEAR,
				BALL,
				keepW,
				g,
				gap * gap,
				gap,
				var2,
				ballGap * ballGap,
				ballGap,
				ballVar2,
			);
		},
		bounds(f, stop) {
			e.bounds(K, C + 8 * (TENTHS - 2), L, f.x0, f.y0, f.c, f.s, stop);
		},
		zone(f, x1, x2, mid, b1, b2, y1, y2, edge, w) {
			e.zone(
				K,
				C + 8 * (TENTHS - 1),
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
				edge,
				w,
			);
		},
		going(at, var2) {
			e.going(K, C, L, at[0]!, at[1]!, at[2]!, at[3]!, var2);
		},
		bodies(d, ax, ay, gap) {
			const g = grids[d]!;
			const y1 = cellFrom(g, ay, gap);
			const y2 = cellTo(g, ay, gap);
			// (Off the grid: no move comes near him.)
			if (y1 <= y2) {
				e.bodies(
					C + 8 * d,
					NEAR,
					starts[d]!,
					moves[d]!,
					g.n,
					cellFrom(g, ax, gap),
					cellTo(g, ax, gap),
					y1,
					y2,
					ax,
					ay,
				);
			}
		},
		pairsNear(d, ax, ay, max, step, tab) {
			const g = grids[d]!;
			const y1 = cellFrom(g, ay, max);
			const y2 = cellTo(g, ay, max);
			if (y1 <= y2) {
				e.pairs(
					C + 8 * d,
					PAIRS,
					starts[d]!,
					moves[d]!,
					g.n,
					cellFrom(g, ax, max),
					cellTo(g, ax, max),
					y1,
					y2,
					ax,
					ay,
					max,
					step,
					atOf(tab),
					tab.length - 1 - 1e-6,
					TENTHS,
				);
			}
		},
		pick: (r) => e.pick(K, L, P, r),
	};
};
const TABS_ROOM = 256;

export const moveSums = (
	C4: Float32Array,
	K: number,
	opts: { simd?: boolean } = {},
): MoveSums => {
	const reachAt = new Float64Array(TENTHS);
	const far = new Float64Array(K);
	for (let k = 0; k < K; k++) {
		for (let d = 0; d < TENTHS; d++) {
			far[k] = sameHypot(C4[k * ROW + 2 * d]!, C4[k * ROW + 2 * d + 1]!);
			reachAt[d] = Math.max(reachAt[d]!, far[k]!);
		}
	}
	const grids = Array.from({ length: TENTHS }, (_, d) =>
		gridOf(C4, K, d, reachAt[d]!),
	);
	const wasm = opts.simd === false ? undefined : quick(C4, K, grids);
	if (wasm) {
		return { K, reachAt, far, ...wasm };
	}
	const row = () => new Float64Array(K);
	const rows: Rows = {
		l: row(),
		pairs: row(),
		near2: row(),
		ballNear2: row(),
		keep: row(),
	};
	return { K, reachAt, far, ...rows, ...plain(C4, K, grids, rows) };
};
// (Worked out once for the moves there are: the nets' own.)
let had: { C4: Float32Array; sums: MoveSums } | undefined;
export const sumsFor = (C4: Float32Array, K: number): MoveSums => {
	if (had?.C4 !== C4) {
		had = { C4, sums: moveSums(C4, K) };
	}
	return had.sums;
};
