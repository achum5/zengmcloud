// HIS FEET STAY WHERE THEY COME DOWN. His hips go where the court sends
// him and his legs as the capture had them, so a foot down would slide a
// little over the floor wherever the two differ: a foot down is held where
// it landed instead, his leg bent or straightened at the knee to reach it,
// and let go as it comes up. Where each foot comes down and goes up is
// worked out ahead with the rest of his movement (see player.ts) - read
// back at any moment by time alone.

import type { Body, Limb, Skeleton } from "../poses.ts";
import { J, type Move } from "./library.ts";
import { FPS } from "./match.ts";
import { goneAt, K, type Played, playedAt, STEP } from "./player.ts";
import { legsInto, reach } from "./retarget.ts";

// A foot is down this close to the floor (feet, his ankle over where it
// sits standing), and let go this far up or this far from where it is held.
const DOWN = 0.12;
const UP = 0.22;
const SLIP = 0.45;
// ...and down only going slower than this over the floor (feet a second,
// the captured man's own foot - however he is drawn), let go going faster:
// on its way in the captured man's own step - a shuffle's foot hardly comes
// up off the floor.
const STILL = 3;
const OFF_V = 3.5;
// (Let go over this many frames, back into the capture's own step.)
export const EASE = 3;
// Let go still down - the capture's foot gone that far from where it is
// held, his hips going where the court sends him and not where the
// captured man's went - it steps: up off the floor this high (feet) and
// over to where the capture has it, over this many frames, and down there
// again. Not slid over the floor to it.
export const STEP_FRAMES = 7;
const STEP_UP = 0.28;
// (Up for no more than this many frames and down again this near where it
// was held - a flicker in the capture's foot, as where one clip is faded
// into the next: held on all through, not let go and held again.)
const FLICKER = 3;
const FLICKER_NEAR = 0.25;
// (Let go as the capture's foot comes up: lifted this much of how far it
// goes to it, no higher than a step.)
const EASE_UP = 0.35;

export type OnFloor = { x: number; y: number; yaw: number };
export const toWorld = (p: OnFloor, v: { f: number; s: number }) => {
	const c = Math.cos(p.yaw);
	const s = Math.sin(p.yaw);
	return { x: p.x + v.f * c + v.s * s, y: p.y + v.f * s - v.s * c };
};
const toBody = (p: OnFloor, x: number, y: number) => {
	const c = Math.cos(p.yaw);
	const s = Math.sin(p.yaw);
	const dx = x - p.x;
	const dy = y - p.y;
	return { f: dx * c + dy * s, s: dx * s - dy * c };
};

// His ankles in his frame (as carriedOn puts them - see legsInto) - right,
// left.
const R0: Limb = {
	root: { f: 0, s: 0, u: 0 },
	mid: { f: 0, s: 0, u: 0 },
	end: { f: 0, s: 0, u: 0 },
	tip: { f: 0, s: 0, u: 0 },
};
const L0: Limb = {
	root: { f: 0, s: 0, u: 0 },
	mid: { f: 0, s: 0, u: 0 },
	end: { f: 0, s: 0, u: 0 },
	tip: { f: 0, s: 0, u: 0 },
};
const P0 = { f: 0, s: 0, u: 0 };
const ankles = { r: R0.end, l: L0.end };
export const anklesOf = (b: Body, j: Float32Array) => {
	legsInto(b, j, R0, L0, P0);
	return ankles;
};

// Whether his leg goes to a foot held at `at` (his frame, across the floor), as
// high as the capture has it. (His hips gone on past that, the foot comes up off
// the floor behind him: held on to, it was dragged along it after him.)
const WHOLE = 0.999;
const reaches = (l: Limb, at: { f: number; s: number }, long: number) =>
	Math.hypot(at.f - l.root.f, at.s - l.root.s, l.end.u - l.root.u) <
	long * WHOLE;

// Each time a foot is down: which (0 right, 1 left), from and to (frames,
// 30 a second from the first key), where he was as it came down (feet on
// the floor, the way he faced) - where the foot is held is worked out from
// there, his own body's (see plantedAt) - and whether it steps off it (1)
// or comes up as the capture's does (0).
export const PLANT = 7;

export const plantsOf = (
	moves: readonly Move[],
	keys: Played,
	b: Body,
	// Where he is at frame `k` (30 a second from the first key), near
	// enough: between his keys, part the way.
	near: (k: number) => OnFloor,
): Float32Array => {
	const out: number[][] = [];
	const j = new Float32Array(J * 3);
	const frames = (keys.length / K) * STEP;
	const open: ({ k0: number; x: number; y: number } | undefined)[] = [
		undefined,
		undefined,
	];
	// (Stepping, till this frame: not held again before.)
	const free = [-1, -1];
	// (Where each foot was the frame before, in his frame then.)
	const last: ({ f: number; s: number } | undefined)[] = [undefined, undefined];
	// (Each foot's last let go as the capture's came up, and where it was
	// held.)
	const shut: ({ p: number[]; x: number; y: number } | undefined)[] = [
		undefined,
		undefined,
	];
	const L = b.thigh + b.shin;
	const close = (n: number, k: number, step = false) => {
		const o = open[n];
		if (o) {
			const at = near(o.k0);
			const p = [n, o.k0, k, at.x, at.y, at.yaw, step ? 1 : 0];
			out.push(p);
			open[n] = undefined;
			shut[n] = step ? undefined : { p, x: o.x, y: o.y };
			if (step) {
				free[n] = k + STEP_FRAMES;
			}
		}
	};
	for (let k = 0; k < frames; k++) {
		if (!playedAt(moves, keys, k / STEP, j)) {
			close(0, k - 1);
			close(1, k - 1);
			last[0] = last[1] = undefined;
			shut[0] = shut[1] = undefined;
			continue;
		}
		const a = anklesOf(b, j);
		const spot = near(k);
		// (How far his frame went since the frame before, the captured man's
		// own way.)
		const g = goneAt(moves, keys, (k - 1) / STEP, 1 / STEP);
		const cos = g ? Math.cos(g.turn) : 1;
		const sin = g ? Math.sin(g.turn) : 0;
		for (let n = 0; n < 2; n++) {
			const p = n === 0 ? a.r : a.l;
			const h = p.u - b.ankleH;
			const w = toWorld(spot, p);
			const was = last[n];
			const v =
				was && g
					? Math.hypot(
							g.f * L + p.f * cos - p.s * sin - was.f,
							g.s * L + p.f * sin + p.s * cos - was.s,
						) * FPS
					: 0;
			last[n] = { f: p.f, s: p.s };
			const o = open[n];
			if (o && (h > UP || v > OFF_V)) {
				close(n, k - 1);
			} else if (o && Math.hypot(w.x - o.x, w.y - o.y) > SLIP) {
				close(n, k - 1, true);
			} else if (o && !reaches(n === 0 ? R0 : L0, toBody(spot, o.x, o.y), L)) {
				close(n, k - 1);
				shut[n] = undefined;
				free[n] = k - 1 + EASE;
			}
			if (!open[n] && h < DOWN && v < STILL && k > free[n]!) {
				const c = shut[n];
				if (
					c &&
					k - c.p[2]! <= FLICKER &&
					Math.hypot(w.x - c.x, w.y - c.y) < FLICKER_NEAR
				) {
					c.p[0] = -1;
					open[n] = { k0: c.p[1]!, x: c.x, y: c.y };
				} else {
					open[n] = { k0: k, x: w.x, y: w.y };
				}
				shut[n] = undefined;
			}
		}
	}
	close(0, frames - 1);
	close(1, frames - 1);
	return Float32Array.from(out.filter((p) => p[0]! >= 0).flat());
};

// His skeleton with his feet held where they came down, at frame `k`.
const then = new Float32Array(J * 3);
export const plantedAt = (
	moves: readonly Move[],
	keys: Played,
	b: Body,
	sk: Skeleton,
	spot: OnFloor,
	plants: Float32Array,
	k: number,
): Skeleton => {
	let out = sk;
	// (From the first that could still hold a foot now: the plants are in
	// the order they ended.)
	let lo = 0;
	let hi = plants.length / PLANT;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (plants[mid * PLANT + 2]! + STEP_FRAMES < k) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	for (let p = lo; p < plants.length / PLANT; p++) {
		const o = p * PLANT;
		const k0 = plants[o + 1]!;
		if (k0 > k) {
			if (k0 > k + 60) {
				break;
			}
			continue;
		}
		const k1 = plants[o + 2]!;
		const step = plants[o + 6] === 1;
		const e = k <= k1 ? 0 : (k - k1) / (step ? STEP_FRAMES : EASE);
		if (e >= 1 || !playedAt(moves, keys, k0 / STEP, then)) {
			continue;
		}
		let w = 1 - e * e * (3 - 2 * e);
		if (w <= 0) {
			continue;
		}
		const right = plants[o] === 0;
		// (Held again just after the last let go, that one still easing off:
		// taken over from where it has the foot, not jumped to.)
		if (k - k0 < EASE) {
			for (let q = p - 1; q >= 0; q--) {
				const qo = q * PLANT;
				if (plants[qo + 2]! < k0 - STEP_FRAMES) {
					break;
				}
				if (plants[qo] === plants[o] && plants[qo + 2]! < k0) {
					const u = (k - k0 + 1) / (EASE + 1);
					w *= u * u * (3 - 2 * u);
					break;
				}
			}
		}
		// (Where it came down: his ankle then, his own body's.)
		const a = anklesOf(b, then);
		const down = toWorld(
			{ x: plants[o + 3]!, y: plants[o + 4]!, yaw: plants[o + 5]! },
			right ? a.r : a.l,
		);
		const side = right ? "legR" : "legL";
		const l: Limb = out[side];
		const at = toBody(spot, down.x, down.y);
		// (Let go: up off the floor on the way, not slid over it - a step's
		// height, or for as far as it has to go.)
		const up =
			e > 0
				? Math.sin(Math.PI * e) *
					(step
						? STEP_UP
						: Math.min(
								STEP_UP,
								EASE_UP * Math.hypot(at.f - l.end.f, at.s - l.end.s),
							))
				: 0;
		const to = {
			f: l.end.f + (at.f - l.end.f) * w,
			s: l.end.s + (at.s - l.end.s) * w,
			u: l.end.u + up,
		};
		if (out === sk) {
			out = { ...sk };
		}
		out[side] = reach(l, to, b.thigh, b.shin);
	}
	return out;
};
