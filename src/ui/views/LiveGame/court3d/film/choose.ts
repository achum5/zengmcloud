import { FILM_HZ, type FilmLib } from "./library.ts";

// WHICH FILM CARRIES HIM. His whole way over a stretch is known before any of
// it is shown: so the frames of film that carry him along all of it for the
// least are looked for - how well each goes the way he goes, half a second and a
// second either side of it, and how well one runs into the next where the film
// changes. Looked at BEAT frames at a time, the best few ways of getting this
// far kept (BEAM) and carried on, each either further into the film it is on or
// over to other film that goes his way.
export const BEAT = 2;
// (The film's own frames either side his path is told at.)
export const LOOKS = [-15, -10, -6, -3, 3, 6, 10, 15];
export const PAD = 15;
export type FilmPath = {
	// Frames from first to last, 15 a second - and PAD more at either end of
	// each: where he is (a typical man's feet, his left to the left) and the
	// way he faces.
	n: number;
	x: Float64Array;
	y: Float64Array;
	yaw: Float64Array;
	// The way he faces off the hoop he is nearer, both ways, near enough to it.
	hoopF: Float64Array;
	hoopS: Float64Array;
	// How low he is told to be (feet), and how much that counts.
	low: Float64Array;
	lowBy: Float64Array;
};
export const PARAM = {
	beam: 16,
	from: 4,
	// (Of the library's groups of like frames, the film's own and its mirror
	// image's together.)
	groups: 4,
	most: 32,
	each: 2,
	fine: 3,
	jc: 1,
	jp: 0.4,
	per: (4 / 8) * (BEAT / FILM_HZ),
};
const NONE = 1e9;
export const pathSays = (
	lib: FilmLib,
	p: FilmPath,
	i: number,
	out: Float64Array,
): void => {
	const { kf } = lib.head;
	const W = lib.W;
	const at = i + PAD;
	const x = p.x[at]!;
	const y = p.y[at]!;
	const th = p.yaw[at]!;
	const c = Math.cos(th);
	const s = Math.sin(th);
	out.fill(0, 0, kf);
	const wide = LOOKS.length * 3 + 2;
	let col = 0;
	const add = (v: number) => {
		for (let k = 0; k < kf; k++) {
			out[k] = out[k]! + W[k * wide + col]! * v;
		}
		col++;
	};
	for (const l of LOOKS) {
		const by = Math.abs(l) / FILM_HZ;
		const far = by > 0.7;
		const dx = (p.x[at + l]! - x) / by;
		const dy = (p.y[at + l]! - y) / by;
		const w = far ? 0.7 : 1;
		add((dx * c + dy * s) * w);
		add((dy * c - dx * s) * w);
		add((p.yaw[at + l]! - th) * 6 * (far ? 0.4 : 0.6));
	}
	add(p.hoopF[at]!);
	add(p.hoopS[at]!);
};

// The frames of film chosen, one a frame of the path: n more for its mirror
// image. (A little at a time: each `yield`, SOME more beats of it.)
const SOME = 32;
export function* choosing(
	lib: FilmLib,
	p: FilmPath,
): Generator<undefined, { at: Int32Array; cost: number }> {
	const { kf, kq, qf, qq, qlow, sgF, sgQ, kc } = lib.head;
	const N = lib.n;
	const F = lib.f;
	const Q = lib.q;
	const P = PARAM;
	const beats = Math.max(1, Math.ceil(p.n / BEAT));
	// (The ways of getting this far: the frame each is on, what it has cost,
	// and the last change of film on it.)
	let idx = new Int32Array(P.beam * 2 + 64);
	let cost = new Float64Array(P.beam * 2 + 64);
	let seg = new Int32Array(P.beam * 2 + 64);
	let nIdx = new Int32Array(P.beam * 2 + 64);
	let nCost = new Float64Array(P.beam * 2 + 64);
	let nSeg = new Int32Array(P.beam * 2 + 64);
	let count = 0;
	const segAt: number[] = [];
	const segIdx: number[] = [];
	const segFrom: number[] = [];
	const says = new Float64Array(kf);
	const mSays = new Float64Array(kf);
	const cIdx = new Int32Array(P.most);
	const cU = new Float64Array(P.most);
	const groupD = new Float64Array(2 * kc);
	const { order, place, start, centers, dear } = lib;
	// (How each of the best few is, a beat on - and seen in a mirror.)
	const qa = [new Float64Array(P.from * kq), new Float64Array(P.from * kq)];
	const jp = P.jp * qq * qq;
	// (His path's numbers as the library's are: whole ones, so many to one.)
	const unit = qf * qf * P.per;
	const lowUnit = qlow / qf;
	// How far the `j`th film frame (as they are grouped) goes from the way he
	// goes - or, further than `most`, that far at the least.
	const fits = (
		j: number,
		q: Float64Array,
		low: number,
		by: number,
		most: number,
	): number => {
		const o = j * kf;
		let d = dear[j]!;
		if (by > 0) {
			const e = (low - lib.low[j]!) * by;
			d += e * e;
		}
		let k = 0;
		while (k < kf) {
			const a = q[k]! - F[o + k]!;
			const b = q[k + 1]! - F[o + k + 1]!;
			d += a * a + b * b;
			k += 2;
			if (d >= most) {
				return d;
			}
		}
		return d;
	};
	// THE FILM THAT GOES HIS WAY BEST: the P.most nearest of the groups he is
	// among - the furthest of them on top (a heap), out as a nearer one comes.
	const sink = (m: number, j: number, d: number) => {
		let i = 0;
		for (;;) {
			let c = 2 * i + 1;
			if (c >= m) {
				break;
			}
			if (c + 1 < m && cU[c + 1]! > cU[c]!) {
				c++;
			}
			if (cU[c]! <= d) {
				break;
			}
			cU[i] = cU[c]!;
			cIdx[i] = cIdx[c]!;
			i = c;
		}
		cU[i] = d;
		cIdx[i] = j;
	};
	const rise = (m: number, j: number, d: number) => {
		let i = m;
		while (i > 0) {
			const u = (i - 1) >> 1;
			if (cU[u]! >= d) {
				break;
			}
			cU[i] = cU[u]!;
			cIdx[i] = cIdx[u]!;
			i = u;
		}
		cU[i] = d;
		cIdx[i] = j;
	};
	const look = (low: number, by: number): number => {
		let m = 0;
		for (let x = 0; x < 2; x++) {
			const q = x ? mSays : says;
			for (let g = 0; g < kc; g++) {
				let d = 0;
				for (let k = 0, o = g * kf; k < kf; k++, o++) {
					const e = q[k]! - centers[o]!;
					d += e * e;
				}
				groupD[x * kc + g] = d;
			}
		}
		for (let r = 0; r < P.groups; r++) {
			let g = 0;
			let nearest = Infinity;
			for (let i = 0; i < 2 * kc; i++) {
				if (groupD[i]! < nearest) {
					nearest = groupD[i]!;
					g = i;
				}
			}
			groupD[g] = Infinity;
			const mir = g >= kc;
			const q = mir ? mSays : says;
			const from = mir ? g - kc : g;
			const to = start[from + 1]!;
			for (let i = start[from]!; i < to; i++) {
				if (m < P.most) {
					const j = order[i]!;
					rise(m, mir ? j + N : j, fits(i, q, low, by, Infinity));
					m++;
				} else {
					const d = fits(i, q, low, by, cU[0]!);
					if (d < cU[0]!) {
						const j = order[i]!;
						sink(m, mir ? j + N : j, d);
					}
				}
			}
		}
		for (let i = 0; i < m; i++) {
			cU[i] = cU[i]! * unit;
		}
		return m;
	};
	const least = (
		n: number,
		c: Float64Array,
		keep: number,
		i: Int32Array,
		s: Int32Array,
	): number => {
		// (The best `keep` first, in order.)
		const k = Math.min(n, keep);
		for (let a = 0; a < k; a++) {
			let b = a;
			for (let x = a + 1; x < n; x++) {
				if (c[x]! < c[b]!) {
					b = x;
				}
			}
			if (b !== a) {
				const t = c[a]!;
				c[a] = c[b]!;
				c[b] = t;
				const u = i[a]!;
				i[a] = i[b]!;
				i[b] = u;
				const v = s[a]!;
				s[a] = s[b]!;
				s[b] = v;
			}
		}
		return k;
	};
	for (let b = 0; b < beats; b++) {
		const at = Math.min(p.n - 1, b * BEAT);
		pathSays(lib, p, at, says);
		for (let k = 0; k < kf; k++) {
			says[k] = says[k]! / qf;
			mSays[k] = says[k]! * sgF[k]!;
		}
		const low = p.low[at + PAD]! / qlow;
		const by = p.lowBy[at + PAD]! * lowUnit;
		if (b === 0) {
			const m = look(low, by);
			for (let c = 0; c < m; c++) {
				nIdx[c] = cIdx[c]!;
				nCost[c] = cU[c]!;
				segAt.push(0);
				segIdx.push(cIdx[c]!);
				segFrom.push(-1);
				nSeg[c] = segAt.length - 1;
			}
			count = m;
		} else {
			// (On in the film each is on.)
			let alive = 0;
			let best = NONE;
			let well = 0;
			for (let i = 0; i < count; i++) {
				const j = idx[i]! + BEAT;
				const own = j >= N ? j - N : j;
				const was = idx[i]! >= N ? idx[i]! - N : idx[i]!;
				if (own + BEAT - 1 > lib.end[was]!) {
					continue;
				}
				nIdx[alive] = j;
				const u =
					fits(place[own]!, j >= N ? mSays : says, low, by, Infinity) * unit;
				nCost[alive] = cost[i]! + u;
				if (nCost[alive]! < best) {
					best = nCost[alive]!;
					well = u;
				}
				nSeg[alive] = seg[i]!;
				alive++;
			}
			if (
				alive === 0 ||
				(b % P.each === 0 && (well > P.fine || b % (2 * P.each) === 0))
			) {
				// (Or over to other film, from the best few.)
				const from = Math.min(P.from, count);
				for (let i = 0; i < from; i++) {
					const w = idx[i]!;
					const mir = w >= N;
					const own = mir ? w - N : w;
					const j = Math.min(own + BEAT, lib.end[own]!);
					for (let k = 0; k < kq; k++) {
						const v = Q[j * kq + k]!;
						qa[mir ? 1 : 0]![i * kq + k] = v;
						qa[mir ? 0 : 1]![i * kq + k] = v * sgQ[k]!;
					}
				}
				const m = look(low, by);
				let made = alive;
				for (let c = 0; c < m; c++) {
					const w = cIdx[c]!;
					const mir = w >= N;
					const o = (mir ? w - N : w) * kq;
					const his = qa[mir ? 1 : 0]!;
					let best = NONE;
					let which = 0;
					for (let i = 0; i < from; i++) {
						const so = cost[i]! + P.jc;
						const most = (best - so) / jp;
						let d = 0;
						for (let k = 0, q = i * kq; k < kq && d < most; k += 3) {
							const a = his[q + k]! - Q[o + k]!;
							const b = his[q + k + 1]! - Q[o + k + 1]!;
							const c = his[q + k + 2]! - Q[o + k + 2]!;
							d += a * a + b * b + c * c;
						}
						if (d < most) {
							best = so + d * jp;
							which = i;
						}
					}
					nIdx[made] = w;
					nCost[made] = best + cU[c]!;
					nSeg[made] = -1 - which;
					made++;
				}
				count = least(made, nCost, P.beam, nIdx, nSeg);
				for (let i = 0; i < count; i++) {
					if (nSeg[i]! < 0) {
						segAt.push(at);
						segIdx.push(nIdx[i]!);
						segFrom.push(seg[-1 - nSeg[i]!]!);
						nSeg[i] = segAt.length - 1;
					}
				}
			} else {
				count = least(alive, nCost, P.beam, nIdx, nSeg);
			}
		}
		if (b === 0) {
			count = least(count, nCost, P.beam, nIdx, nSeg);
		}
		[idx, nIdx] = [nIdx, idx];
		[cost, nCost] = [nCost, cost];
		[seg, nSeg] = [nSeg, seg];
		if (b % SOME === SOME - 1) {
			yield;
		}
	}
	const out = new Int32Array(p.n);
	let to = p.n;
	let s = seg[0]!;
	while (s >= 0) {
		const a = segAt[s]!;
		for (let i = a; i < to; i++) {
			out[i] = segIdx[s]! + i - a;
		}
		to = a;
		s = segFrom[s]!;
	}
	return { at: out, cost: cost[0]! / p.n };
}
export const allOf = <T>(g: Generator<undefined, T>): T => {
	for (;;) {
		const x = g.next();
		if (x.done) {
			return x.value;
		}
	}
};
