// A MAN PLAYED IN REAL MOVEMENT (see library.ts, match.ts): along the path
// the court lays for him, ten times a second the stretch of captured
// movement most like where it sends him from how he stands, carried on
// while it still fits and faded into the next when another fits better;
// played a little faster or slower to go as fast as he does. Worked out
// ahead (where the game is staged) and kept as keys - read back at any
// moment by time alone, nothing carried from one frame to the next.

import { pow } from "../sameMath.ts";
import { J, jointsAt, type Move } from "./library.ts";
import {
	AT_HIPS_V,
	type Bank,
	best,
	cost,
	D,
	entryAt,
	FPS,
	HORIZON,
	queryOf,
} from "./match.ts";

// Keys a second, and frames between them.
export const KEY_HZ = 10;
export const STEP = FPS / KEY_HZ;
// How far on (keys) where he is going is looked at.
const AHEAD = HORIZON.map((h) => h / STEP);
// Faded into the next stretch over this many frames.
export const FADE = 6;
// Switched to a better stretch only when it is this much better than
// carrying on.
const BETTER = 0.8;
// Played no slower or faster than this.
const RATE = [0.75, 1.35] as const;
// Something better looked for every so many keys.
const LOOK = 2;
// Never back into the stretch he is playing (or fading out of) less than
// this many frames back.
const BACK_OFF = 60;

// Whether frame `i` of move `c` is among `not`'s (see best).
const within = (not: readonly number[], c: number, i: number) => {
	for (let x = 0; x < not.length; x += 3) {
		if (not[x] === c && i >= not[x + 1]! && i <= not[x + 2]!) {
			return true;
		}
	}
	return false;
};

// Where the court has him at a key: on the floor (feet) and the way he
// faces (radians: forward (cos, sin), his left (sin, -cos)) - and what of
// the bank he may play there (its price on each kind, see best), or none:
// not in captured movement then (a shot, a hold - his own pose).
export type Spot = {
	x: number;
	y: number;
	yaw: number;
	price: readonly number[] | undefined;
};

// Each key: the stretch he plays (move, frame, frames a frame on to the
// next key), the one faded out of (move or -1, frame, how much of it is
// left), and none of it (move -1): his own pose - and how far he is drawn
// from where the court has him (feet, and radians round), see HELD.
export const K = 9;

// HELD TO HIS PATH: drawn where the captured man's own steps take him - so a
// foot down stays down - and drawn back to where the court has him a little
// at a time (halving every so many seconds: where, and the way he faces),
// never further off it than this (feet, radians); all the way back to it
// over the last keys before his own pose (a shot, a hold) takes over.
const HALF = { at: 0.45, yaw: 0.3 };
const OFF = { at: 0.7, yaw: 0.35 };
const BACK_KEYS = 5;
// Played a little slower when he is drawn ahead of where he is, a little
// faster behind: so far off, over his pace for this long (seconds).
const CATCH_UP = 0.8;
export type Played = Float32Array;

// What `at` says of key `j` - j from 0 to n - 1 + the last of AHEAD.
export const play = (
	bank: Bank,
	// His legs' length, hip to ankle (feet).
	leg: number,
	n: number,
	at: (j: number) => Spot,
	// What others already play at key `j` (each three a move and from and
	// to which of its frames): not his then too, or two men go about in
	// step with each other like one.
	taken?: (j: number) => readonly number[],
): Played => {
	const out = new Float32Array(n * K).fill(-1);
	const q = new Float32Array(D);
	const mean = meanOf(bank);
	let c = -1;
	let i = 0;
	let pc = -1;
	let pi = 0;
	let pw = 0;
	let was: Spot["price"];
	// (How far he is drawn off his path - feet, radians.)
	let ox = 0;
	let oy = 0;
	let oa = 0;
	const keep = {
		at: pow(0.5, 1 / KEY_HZ / HALF.at),
		yaw: pow(0.5, 1 / KEY_HZ / HALF.yaw),
	};
	const goOf = (j: number) => {
		const now = at(j);
		const cy = Math.cos(now.yaw);
		const sy = Math.sin(now.yaw);
		return AHEAD.map((h) => {
			const then = at(j + h);
			const dx = then.x - now.x;
			const dy = then.y - now.y;
			return [
				(dx * cy + dy * sy) / leg,
				(dx * sy - dy * cy) / leg,
				Math.cos(then.yaw - now.yaw),
				Math.sin(now.yaw - then.yaw),
			] as const;
		});
	};
	for (let j = 0; j < n; j++) {
		const spot = at(j);
		const price = spot.price;
		if (!price) {
			c = -1;
			pc = -1;
			was = undefined;
			ox = oy = oa = 0;
			out.fill(0, j * K + 6, j * K + 9);
			continue;
		}
		const go = goOf(j);
		if (c < 0) {
			// (Fresh: how he stands as any frame of the bank might.)
			q.set(mean);
			fill(q, go);
		} else {
			queryOf(bank, go, c, i, q);
		}
		// (How fast he is going, and which way: as the court has him - not
		// as the stretch he is in goes, which may have drifted off it.)
		{
			const a = at(Math.max(0, j - 1));
			const z = at(j + 1);
			const dt = (j === 0 ? 1 : 2) / KEY_HZ;
			const cy = Math.cos(spot.yaw);
			const sy = Math.sin(spot.yaw);
			const dx = z.x - a.x;
			const dy = z.y - a.y;
			q[AT_HIPS_V] = (dx * cy + dy * sy) / leg / dt;
			q[AT_HIPS_V + 1] = (dx * sy - dy * cy) / leg / dt;
		}
		// (Carrying on: as it fits now - if it has frames enough left to
		// reach the next key. Only something enough better is looked for.)
		const e0 = c < 0 ? -1 : entryAt(bank, c, i);
		const e1 = c < 0 ? -1 : entryAt(bank, c, i + STEP * RATE[1]);
		const busy = taken?.(j) ?? [];
		const carry =
			e0 < 0 || e1 < 0 || within(busy, c, i)
				? Infinity
				: cost(bank, q, e0) * price[bank.kind[c]!]!;
		// (Looked for every other key, or whenever it must be.)
		const look = carry === Infinity || j % LOOK === 0 || price !== was;
		was = price;
		// (Not back into what he has just played: the same few frames over.)
		const not = [
			...busy,
			...(c < 0
				? []
				: pc < 0 || pw <= 0
					? [c, i - BACK_OFF, i + FADE]
					: [c, i - BACK_OFF, i + FADE, pc, pi - BACK_OFF, pi + FADE]),
		];
		const found = look
			? best(bank, q, price, carry * BETTER, not)
			: { e: -1, cost: Infinity };
		if (found.e >= 0) {
			const fc = bank.move[found.e]!;
			const fi = bank.frame[found.e]!;
			const same = fc === c && Math.abs(fi - i) < FADE;
			if (c < 0) {
				c = fc;
				i = fi;
				pc = -1;
				pw = 0;
			} else if (carry === Infinity || !same) {
				pc = c;
				pi = i;
				pw = 1;
				c = fc;
				i = fi;
			}
		} else if (carry === Infinity) {
			c = -1;
		}
		if (c < 0) {
			ox = oy = oa = 0;
			out.fill(0, j * K + 6, j * K + 9);
			continue;
		}
		// (As fast as he goes - his first fifth of a second against the
		// stretch's own pace there.)
		const want = Math.hypot(go[0]![0], go[0]![1]) / (HORIZON[0] / FPS);
		const now = entryAt(bank, c, i);
		let rate = 1;
		if (now >= 0) {
			const o = now * D + D - 2;
			const own = Math.hypot(bank.feats[o]!, bank.feats[o + 1]!);
			if (own > 0.6 && want > 0.3) {
				// (Drawn ahead of where he is, or behind: as far off it, at his
				// pace, as he goes in CATCH_UP.)
				const [gf, gs] = go[0]!;
				const gn = Math.hypot(gf, gs) || 1;
				const cy = Math.cos(spot.yaw);
				const sy = Math.sin(spot.yaw);
				const tx = (gf * cy + gs * sy) / gn;
				const ty = (gf * sy - gs * cy) / gn;
				const ahead = (ox * tx + oy * ty) / leg / (want * CATCH_UP);
				const fix = Math.max(0.85, Math.min(1.15, 1 - ahead));
				rate = Math.max(RATE[0], Math.min(RATE[1], (want / own) * fix));
			}
		}
		const o = j * K;
		out[o] = c;
		out[o + 1] = i;
		out[o + 2] = rate;
		out[o + 3] = pw > 0 ? pc : -1;
		out[o + 4] = pi;
		out[o + 5] = pw;
		out[o + 6] = ox;
		out[o + 7] = oy;
		out[o + 8] = oa;
		// (Where the captured man's steps take him by the next key - faded
		// as his frames are - and how far that is from where the court has
		// him then.)
		{
			const g = gone(bank.moves[c]!, i, i + rate * STEP);
			if (pw > 0) {
				const e = Math.max(0, pw - STEP / 2 / FADE);
				const w = e * e * (3 - 2 * e);
				const h = gone(bank.moves[pc]!, pi, pi + rate * STEP);
				g.f += (h.f - g.f) * w;
				g.s += (h.s - g.s) * w;
				g.turn += (h.turn - g.turn) * w;
			}
			const yaw = spot.yaw + oa;
			const cy = Math.cos(yaw);
			const sy = Math.sin(yaw);
			const next = at(j + 1);
			ox = spot.x + ox + (g.f * cy + g.s * sy) * leg - next.x;
			oy = spot.y + oy + (g.f * sy - g.s * cy) * leg - next.y;
			oa = yaw - g.turn - next.yaw;
			oa -= 2 * Math.PI * Math.round(oa / (2 * Math.PI));
			ox *= keep.at;
			oy *= keep.at;
			oa *= keep.yaw;
			const d = Math.hypot(ox, oy);
			if (d > OFF.at) {
				ox *= OFF.at / d;
				oy *= OFF.at / d;
			}
			oa = Math.max(-OFF.yaw, Math.min(OFF.yaw, oa));
			// (His own pose coming: back to where the court has him by then.)
			for (let h = 1; h <= BACK_KEYS; h++) {
				if (!at(j + h).price) {
					const f = (h - 1) / (h + 1);
					ox *= f;
					oy *= f;
					oa *= f;
					break;
				}
			}
		}
		i += rate * STEP;
		if (pw > 0) {
			pi += rate * STEP;
			pw = Math.max(0, pw - STEP / FADE);
		}
	}
	return out;
};

// How far a move's hips go from frame `a` to frame `z` of it: forward and to
// his left in his frame at `a` (legs), and round to his left (radians).
const gone = (m: Move, a: number, z: number) => {
	const r = (i: number, d: number) => {
		const k = Math.max(0, Math.min(m.n - 1, i));
		const lo = Math.floor(k);
		const hi = Math.min(m.n - 1, lo + 1);
		return (
			m.root[lo * 4 + d]! +
			(m.root[hi * 4 + d]! - m.root[lo * 4 + d]!) * (k - lo)
		);
	};
	const fx = r(a, 2);
	const fz = r(a, 3);
	const n = Math.hypot(fx, fz) || 1;
	const dx = r(z, 0) - r(a, 0);
	const dz = r(z, 1) - r(a, 1);
	const gx = r(z, 2);
	const gz = r(z, 3);
	return {
		f: (dx * fx + dz * fz) / n,
		s: (dx * fz - dz * fx) / n,
		turn: Math.atan2((gx * fz - gz * fx) / n, (gx * fx + gz * fz) / n),
	};
};

// How far the captured man's hips go from key `k` on by `dk` keys, as he
// plays them (faded as his frames are - see playedAt): as `gone` has it.
export const goneAt = (
	moves: readonly Move[],
	keys: Played,
	k: number,
	dk: number,
) => {
	const j = Math.floor(k);
	if (j < 0 || j * K >= keys.length) {
		return undefined;
	}
	const o = j * K;
	const c = keys[o]!;
	if (c < 0) {
		return undefined;
	}
	const f = (k - j) * STEP;
	const rate = keys[o + 2]!;
	const a = keys[o + 1]! + rate * f;
	const g = gone(moves[c]!, a, a + rate * dk * STEP);
	const pc = keys[o + 3]!;
	const pw = keys[o + 5]! - f / FADE;
	if (pc >= 0 && pw > 0) {
		const w = pw * pw * (3 - 2 * pw);
		const b = keys[o + 4]! + rate * f;
		const h = gone(moves[pc]!, b, b + rate * dk * STEP);
		g.f += (h.f - g.f) * w;
		g.s += (h.s - g.s) * w;
		g.turn += (h.turn - g.turn) * w;
	}
	return g;
};

// How far he is drawn off his path at key `k` (part the way to the next):
// feet, and radians round - as much of it as he is in captured movement.
export const offAt = (keys: Played, k: number) => {
	const w = onAt(keys, k);
	const j = Math.floor(k);
	const n = keys.length / K;
	if (w <= 0 || j < 0 || j >= n) {
		return { x: 0, y: 0, yaw: 0 };
	}
	const f = k - j;
	const o = j * K;
	const p = j + 1 < n ? o + K : o;
	const m = (d: number) =>
		(keys[o + d]! + (keys[p + d]! - keys[o + d]!) * f) * w;
	return { x: m(6), y: m(7), yaw: m(8) };
};

const fill = (q: Float32Array, go: readonly (readonly number[])[]) => {
	let p = 0;
	for (const g of go) {
		for (const v of g) {
			q[p++] = v;
		}
	}
};

const means = new WeakMap<Bank, Float32Array>();
const meanOf = (b: Bank): Float32Array => {
	let m = means.get(b);
	if (!m) {
		m = new Float32Array(D);
		const n = b.move.length;
		for (let e = 0; e < n; e++) {
			for (let d = 0; d < D; d++) {
				m[d] = m[d]! + b.feats[e * D + d]! / n;
			}
		}
		means.set(b, m);
	}
	return m;
};

// HIM AT A MOMENT: key `k` (and part the way to the next), his joints in
// his own frame (legs - see library.ts) into `out`. False: not in captured
// movement then.
const other = new Float32Array(J * 3);
export const playedAt = (
	moves: readonly Move[],
	keys: Played,
	k: number,
	out: Float32Array,
): boolean => {
	const j = Math.floor(k);
	if (j < 0 || j * K >= keys.length) {
		return false;
	}
	const o = j * K;
	const c = keys[o]!;
	if (c < 0) {
		return false;
	}
	const f = (k - j) * STEP;
	const rate = keys[o + 2]!;
	jointsAt(moves[c]!, keys[o + 1]! + rate * f, out);
	const pc = keys[o + 3]!;
	const pw = keys[o + 5]! - f / FADE;
	if (pc >= 0 && pw > 0) {
		jointsAt(moves[pc]!, keys[o + 4]! + rate * f, other);
		// (Eased: out of the old one gently, into the new one gently.)
		const w = pw * pw * (3 - 2 * pw);
		for (let d = 0; d < J * 3; d++) {
			out[d] = out[d]! + (other[d]! - out[d]!) * w;
		}
	}
	return true;
};

// How much of him is in captured movement at key `k` (0 to 1): eased in
// over the first FADE frames of a stretch of it, and out over its last -
// out of and into his own pose (a shot, a hold) either side.
export const onAt = (keys: Played, k: number): number => {
	const j = Math.floor(k);
	const n = keys.length / K;
	if (j < 0 || j >= n || keys[j * K]! < 0) {
		return 0;
	}
	const span = FADE / STEP;
	let a = j;
	while (a > 0 && j - a < span + 1 && keys[(a - 1) * K]! >= 0) {
		a--;
	}
	let b = j + 1;
	while (b < n && b - j < span + 1 && keys[b * K]! >= 0) {
		b++;
	}
	// (The first stretch's start, or the last's end, of all he has: in it
	// already, and on in it.)
	const from = a === 0 ? -Infinity : a;
	const to = b === n ? Infinity : b;
	const u = Math.max(0, Math.min(1, Math.min(k - from, to - k) / span));
	return u * u * (3 - 2 * u);
};
