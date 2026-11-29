// WHICH STRETCH OF REAL MOVEMENT FITS (see library.ts). Every captured frame
// is summed up by where the man was going from it (where his hips got to a
// fifth, two fifths and three fifths of a second on, and which way they
// faced then) and how he stood in it (his feet, and how they and his hips
// were moving). A man on the court is matched to the frame most like where
// his path sends him, from how he stands now - the way motion matching
// picks a body's movement in a game. All of it in legs (his thigh and shin),
// so one bank serves every man.

import { AT, fitAt, J, KINDS, type Move } from "./library.ts";

export const FPS = 30;
// How far on (frames) where he is going is looked at.
export const HORIZON = [6, 12, 18] as const;
const LAST = HORIZON.at(-1)!;
export const D = HORIZON.length * 4 + 10;
// Where in a frame's sum each part is.
export const AT_FEET = HORIZON.length * 4;
export const AT_HIPS_V = D - 2;
// How much each part of the match counts: where he is going, which way he
// faces then, where his feet are, how they move, how his hips move.
const WEIGHT = { go: 1, face: 0.7, feet: 0.45, feetV: 0.35, hipsV: 0.9 };
// Frames matched together as one block (see best).
const BLOCK = 16;
// Every so many frames of a move can be matched (he plays on through those
// between).
const EVERY = 2;

// Where frame `i` of `m` has his hips, and the way they face.
const rootOf = (m: Move, i: number) => {
	const o = Math.max(0, Math.min(m.n - 1, i)) * 4;
	return {
		x: m.root[o]!,
		z: m.root[o + 1]!,
		fx: m.root[o + 2]!,
		fz: m.root[o + 3]!,
	};
};
// Joint `k` of frame `i` on the capture's floor.
const onFloor = (m: Move, i: number, k: number): [number, number] => {
	const f = Math.max(0, Math.min(m.n - 1, i));
	const r = rootOf(m, f);
	const o = (f * J + k) * 3;
	const left = m.joints[o]!;
	const fwd = m.joints[o + 2]!;
	return [r.x + fwd * r.fx + left * r.fz, r.z + fwd * r.fz - left * r.fx];
};

// A frame's sum, into `out` at `o`. (Frame `i` must have LAST frames after it.)
export const featsOf = (m: Move, i: number, out: Float32Array, o: number) => {
	const now = rootOf(m, i);
	const lx = now.fz;
	const lz = -now.fx;
	const rel = (x: number, z: number): [number, number] => [
		(x - now.x) * now.fx + (z - now.z) * now.fz,
		(x - now.x) * lx + (z - now.z) * lz,
	];
	let p = o;
	for (const h of HORIZON) {
		const then = rootOf(m, i + h);
		const [f, s] = rel(then.x, then.z);
		out[p++] = f;
		out[p++] = s;
		out[p++] = then.fx * now.fx + then.fz * now.fz;
		out[p++] = then.fx * lx + then.fz * lz;
	}
	for (const k of [AT.rtibia, AT.ltibia]) {
		const q = (i * J + k) * 3;
		out[p++] = m.joints[q + 2]!;
		out[p++] = m.joints[q]!;
	}
	for (const k of [AT.rtibia, AT.ltibia]) {
		const a = onFloor(m, i - 1, k);
		const b = onFloor(m, i + 1, k);
		const [vf, vs] = rel(now.x + b[0] - a[0], now.z + b[1] - a[1]);
		out[p++] = (vf * FPS) / 2;
		out[p++] = (vs * FPS) / 2;
	}
	const a = rootOf(m, i - 1);
	const b = rootOf(m, i + 1);
	const [vf, vs] = rel(now.x + b.x - a.x, now.z + b.z - a.z);
	out[p++] = (vf * FPS) / 2;
	out[p++] = (vs * FPS) / 2;
};

export type Bank = {
	moves: readonly Move[];
	// Each frame that can be matched: which move, which frame of it.
	move: Int32Array;
	frame: Int32Array;
	// Where each move's frames start among them (-1: none).
	first: Int32Array;
	feats: Float32Array;
	// How much a unit of each part counts.
	scale: Float32Array;
	// Blocks of frames (each within one move): the first frame, how many,
	// the move's kind, and the least and most of each part over them.
	blockAt: Int32Array;
	blockN: Int32Array;
	blockKind: Int32Array;
	lo: Float32Array;
	hi: Float32Array;
	// Each move's kind, as its place in KINDS.
	kind: Int32Array;
	// Whether each frame can be played on from (see fitAt): fit for the
	// court itself, and the frames he plays on through after it too.
	ok: Uint8Array;
};

// Every frame of these moves summed up. `skip`: frames at the start of a
// move never matched (a capture's own set-up pose).
// (Fit on through this many frames after it, to be played: as far as he
// can go in it before another stretch is looked for and faded into.)
const FIT_ON = 16;
export const bankOf = (moves: readonly Move[], skip = 3): Bank => {
	const move: number[] = [];
	const frame: number[] = [];
	const first = new Int32Array(moves.length).fill(-1);
	moves.forEach((m, c) => {
		for (let i = skip; i + LAST < m.n; i += EVERY) {
			if (i === skip) {
				first[c] = move.length;
			}
			move.push(c);
			frame.push(i);
		}
	});
	const n = move.length;
	const ok = new Uint8Array(n);
	const fits = moves.map((m) => {
		const f = new Uint8Array(m.n);
		for (let i = 0; i < m.n; i++) {
			f[i] = fitAt(m, i) ? 1 : 0;
		}
		return f;
	});
	for (let e = 0; e < n; e++) {
		const f = fits[move[e]!]!;
		let fit = 1;
		for (let i = frame[e]!; i <= frame[e]! + FIT_ON && i < f.length; i++) {
			fit &= f[i]!;
		}
		ok[e] = fit;
	}
	const feats = new Float32Array(n * D);
	for (let e = 0; e < n; e++) {
		featsOf(moves[move[e]!]!, frame[e]!, feats, e * D);
	}
	// (Each part over how much it varies, times how much it counts.)
	const w: number[] = [];
	for (let h = 0; h < HORIZON.length; h++) {
		w.push(WEIGHT.go, WEIGHT.go, WEIGHT.face, WEIGHT.face);
	}
	w.push(
		...Array<number>(4).fill(WEIGHT.feet),
		...Array<number>(4).fill(WEIGHT.feetV),
		WEIGHT.hipsV,
		WEIGHT.hipsV,
	);
	const scale = new Float32Array(D);
	for (let d = 0; d < D; d++) {
		let m = 0;
		for (let e = 0; e < n; e++) {
			m += feats[e * D + d]!;
		}
		m /= n || 1;
		let v = 0;
		for (let e = 0; e < n; e++) {
			v += (feats[e * D + d]! - m) ** 2;
		}
		scale[d] = w[d]! / (Math.sqrt(v / (n || 1)) || 1);
	}
	// (Forward and to his left count alike: a slide's sideways as far as a
	// run's forward - each pair's spread taken as the larger of the two.)
	for (let p = 0; p < D; p += 2) {
		if (p >= AT_FEET && p < AT_FEET + 4) {
			continue;
		}
		const s = Math.min(scale[p]!, scale[p + 1]!);
		scale[p] = s;
		scale[p + 1] = s;
	}
	const kind = new Int32Array(
		moves.map((m) => Math.max(0, (KINDS as readonly string[]).indexOf(m.kind))),
	);
	const starts: number[] = [];
	for (let e = 0; e < n;) {
		starts.push(e);
		let k = e + 1;
		while (k < n && k - e < BLOCK && move[k] === move[e]) {
			k++;
		}
		e = k;
	}
	const nb = starts.length;
	const blockAt = Int32Array.from(starts);
	const blockN = new Int32Array(nb);
	const blockKind = new Int32Array(nb);
	const lo = new Float32Array(nb * D).fill(Infinity);
	const hi = new Float32Array(nb * D).fill(-Infinity);
	for (let k = 0; k < nb; k++) {
		const e0 = starts[k]!;
		const e1 = k + 1 < nb ? starts[k + 1]! : n;
		blockN[k] = e1 - e0;
		blockKind[k] = kind[move[e0]!]!;
		for (let x = e0; x < e1; x++) {
			if (ok[x] === 0) {
				continue;
			}
			for (let d = 0; d < D; d++) {
				const v = feats[x * D + d]!;
				if (v < lo[k * D + d]!) {
					lo[k * D + d] = v;
				}
				if (v > hi[k * D + d]!) {
					hi[k * D + d] = v;
				}
			}
		}
	}
	return {
		moves,
		move: Int32Array.from(move),
		frame: Int32Array.from(frame),
		first,
		feats,
		scale,
		blockAt,
		blockN,
		blockKind,
		lo,
		hi,
		kind,
		ok,
	};
};

// The bank's frame of a move at (or just before) frame `i` of it (-1: none
// there - before its first or past its last).
export const entryAt = (b: Bank, c: number, i: number): number => {
	const f = b.first[c]!;
	if (f < 0) {
		return -1;
	}
	const k = Math.floor((i - b.frame[f]!) / EVERY);
	const e = f + k;
	return k >= 0 && e < b.move.length && b.move[e] === c && b.ok[e] === 1
		? e
		: -1;
};

// What a man wants: for each of HORIZON, where his hips will be (forward,
// to his left, legs) and which way they will face (cos, sin from now, round
// to his left) - and how he stands, from the frame he is playing.
export const queryOf = (
	b: Bank,
	go: readonly (readonly [number, number, number, number])[],
	c: number,
	i: number,
	out = new Float32Array(D),
): Float32Array => {
	const m = b.moves[c]!;
	const f = Math.max(1, Math.min(Math.round(i), m.n - 1 - LAST));
	featsOf(m, f, out, 0);
	let p = 0;
	for (const g of go) {
		out[p++] = g[0];
		out[p++] = g[1];
		out[p++] = g[2];
		out[p++] = g[3];
	}
	return out;
};

export const cost = (b: Bank, q: Float32Array, e: number): number => {
	let s = 0;
	const o = e * D;
	for (let d = 0; d < D; d++) {
		const x = (q[d]! - b.feats[o + d]!) * b.scale[d]!;
		s += x * x;
	}
	return s;
};

let marked = new Int32Array(512);
let gen = 0;

// The best frame for `q`, each move's cost times what `price` puts on its
// kind (Infinity: not his to play; under 1, his own kind of move) - if any
// costs less than `under` (none: -1). Whole blocks are passed over when even
// their nearest could not do better.
export const best = (
	b: Bank,
	q: Float32Array,
	price: readonly number[],
	under = Infinity,
	// Frames passed over: each three of it a move and from and to which of
	// its frames (what he has just played - not gone back to, or he plays
	// the same few frames over and over).
	not: readonly number[] = [],
): { e: number; cost: number } => {
	let bestE = -1;
	let bestC = under;
	const { lo, hi, scale, feats } = b;
	const nb = b.blockAt.length;
	// (The moves `not` names, marked.)
	gen++;
	for (let x = 0; x < not.length; x += 3) {
		const c = not[x]!;
		if (c >= marked.length) {
			const grown = new Int32Array(Math.max(c + 1, marked.length * 2));
			grown.set(marked);
			marked = grown;
		}
		marked[c] = gen;
	}
	for (let k = 0; k < nb; k++) {
		const m = price[b.blockKind[k]!]!;
		if (m === Infinity) {
			continue;
		}
		let limit = bestC / m;
		let lb = 0;
		const o = k * D;
		for (let d = 0; d < D && lb < limit; d++) {
			const v = q[d]!;
			const l = lo[o + d]!;
			const h = hi[o + d]!;
			const x = v < l ? (l - v) * scale[d]! : v > h ? (v - h) * scale[d]! : 0;
			lb += x * x;
		}
		if (lb >= limit) {
			continue;
		}
		const e1 = b.blockAt[k]! + b.blockN[k]!;
		const skip = marked[b.move[b.blockAt[k]!]!] === gen;
		for (let e = b.blockAt[k]!; e < e1; e++) {
			if (b.ok[e] === 0) {
				continue;
			}
			if (skip) {
				let out = false;
				for (let x = 0; x < not.length; x += 3) {
					out ||=
						b.move[e] === not[x] &&
						b.frame[e]! >= not[x + 1]! &&
						b.frame[e]! <= not[x + 2]!;
				}
				if (out) {
					continue;
				}
			}
			let s = 0;
			const f = e * D;
			for (let d = 0; d < D && s < limit; d++) {
				const x = (q[d]! - feats[f + d]!) * scale[d]!;
				s += x * x;
			}
			if (s < limit) {
				limit = s;
				bestC = s * m;
				bestE = e;
			}
		}
	}
	return { e: bestE, cost: bestC };
};
