import { COURT_H, COURT_W, type Pt } from "./geometry.ts";

// LOOSE ON THE FLOOR, NOBODY AFTER IT. Down off the rim with nobody to take
// it - the horn gone, say - a ball bounces the way a ball does: up off the
// hardwood with most of the speed it came down with, on the way it was
// going (a little slower each time it touches it - skidding into a roll the
// first time), straight between, each hop lower than the last - then it
// rolls to a stop. Worked out here for the director (where and when it
// stops) and for the picture (where it is meanwhile) alike.

const GRAVITY = 32.2;
const BALL_R = 0.39;
// How much of the speed it comes down with it goes back up with.
const BOUNCE_E = 0.76;
// How much of its speed along the floor it keeps touching down: skidding
// into a roll the first time, rolling already after.
const SKID_KEEP = 0.8;
const ROLL_KEEP = 0.92;
// Coming off the floor slower than this (feet a second), it just rolls.
const HOP_LEAST = 2.5;
// How hard it slows rolling (feet a second, a second).
const ROLL_DECEL = 2;

// The furthest past a line a loose ball ends up (feet): into the front row,
// no further.
export const OUT_CAP = 4;

export type FloorRoll = {
	// Its way along the floor (a unit).
	ux: number;
	uy: number;
	// How fast along it, and up, as it comes off the floor the first time
	// (feet a second); how hard it slows rolling.
	h: number;
	up: number;
	decel: number;
	// Stopped dead this far along - up against the front row - if it gets
	// that far.
	wall?: number;
};

// Its hops - how long each is in the air, and how fast it goes along the
// floor meanwhile - and how fast it rolls after.
const hopsOf = (r: FloorRoll) => {
	const hops: { s: number; h: number; up: number }[] = [];
	let up = r.up;
	let h = r.h;
	while (up >= HOP_LEAST && hops.length < 30) {
		hops.push({ s: (2 * up) / GRAVITY, h, up });
		up *= BOUNCE_E;
		h *= ROLL_KEEP;
	}
	return { hops, roll: h };
};

// Each time it comes down on the floor (for the sound of it): seconds after
// it first comes off it - that first time too - and how fast it was going
// up off it then (feet a second).
export const floorTouches = (r: FloorRoll): { s: number; up: number }[] => {
	const { hops } = hopsOf(r);
	const out = [{ s: 0, up: r.up }];
	let s = 0;
	for (const [k, hop] of hops.entries()) {
		s += hop.s;
		const next = hops[k + 1];
		out.push({ s, up: next ? next.up : hop.up * BOUNCE_E });
	}
	return out;
};

// Up against the wall, if it gets there: how long after it first comes off
// the floor, and how high it is then and how fast it is going up. (There it
// is dead: it drops where it is.)
const wallHit = (r: FloorRoll) => {
	if (r.wall === undefined) {
		return undefined;
	}
	const { hops, roll } = hopsOf(r);
	let s = 0;
	let along = 0;
	for (const k of hops) {
		if (k.h > 0 && along + k.h * k.s >= r.wall) {
			const tau = (r.wall - along) / k.h;
			return {
				s: s + tau,
				z: BALL_R + k.up * tau - 0.5 * GRAVITY * tau * tau,
				vz: Math.min(0, k.up - GRAVITY * tau),
			};
		}
		s += k.s;
		along += k.h * k.s;
	}
	const d = r.wall - along;
	if (roll > 0 && (roll * roll) / (2 * r.decel) >= d) {
		const t = (roll - Math.sqrt(roll * roll - 2 * r.decel * d)) / r.decel;
		return { s: s + t, z: BALL_R, vz: 0 };
	}
	return undefined;
};
// (For the sound of it: how long after, and how fast it was going - feet a
// second.)
export const wallHitAt = (
	r: FloorRoll,
): { s: number; fast: number } | undefined => {
	const hit = wallHit(r);
	if (!hit) {
		return undefined;
	}
	const { hops, roll } = hopsOf(r);
	let s = 0;
	for (const k of hops) {
		s += k.s;
		if (hit.s <= s) {
			return { s: hit.s, fast: Math.hypot(k.h, hit.vz) };
		}
	}
	return { s: hit.s, fast: Math.max(0, roll - r.decel * (hit.s - s)) };
};
const dropS = (z: number, vz: number) =>
	(vz + Math.sqrt(vz * vz + 2 * GRAVITY * Math.max(0, z - BALL_R))) / GRAVITY;

// How long it is on the move (s), and how far it goes.
export const floorRollSpan = (r: FloorRoll): { s: number; far: number } => {
	const hit = wallHit(r);
	if (hit) {
		return { s: hit.s + dropS(hit.z, hit.vz), far: r.wall! };
	}
	const { hops, roll } = hopsOf(r);
	let s = 0;
	let far = 0;
	for (const k of hops) {
		s += k.s;
		far += k.h * k.s;
	}
	const rollS = roll / r.decel;
	return { s: s + rollS, far: far + (roll * rollS) / 2 };
};

// Where it is `s` seconds after it first comes off the floor: how far along
// its way, and how high its middle is.
export const floorRollAt = (
	r: FloorRoll,
	s: number,
): { along: number; z: number } => {
	const hit = wallHit(r);
	if (hit && s >= hit.s) {
		const d = Math.min(s - hit.s, dropS(hit.z, hit.vz));
		return {
			along: r.wall!,
			z: Math.max(BALL_R, hit.z + hit.vz * d - 0.5 * GRAVITY * d * d),
		};
	}
	const { hops, roll } = hopsOf(r);
	let left = Math.max(0, s);
	let along = 0;
	for (const k of hops) {
		if (left <= k.s) {
			return {
				along: along + k.h * left,
				z: BALL_R + k.up * left - 0.5 * GRAVITY * left * left,
			};
		}
		left -= k.s;
		along += k.h * k.s;
	}
	const t = Math.min(left, roll / r.decel);
	return { along: along + roll * t - 0.5 * r.decel * t * t, z: BALL_R };
};

// How far it can go from `at` along (ux, uy) before it is `margin` short of
// a line - or, `margin` below 0, that far past one.
export const roomOnFloor = (
	at: Pt,
	ux: number,
	uy: number,
	margin: number,
): number => {
	const to = (p: number, u: number, hi: number) =>
		u > 1e-9 ? (hi - margin - p) / u : u < -1e-9 ? (p - margin) / -u : Infinity;
	return Math.max(0, Math.min(to(at.x, ux, COURT_W), to(at.y, uy, COURT_H)));
};

// Come down on the floor at `at` going `v` (feet a second; v.z below 0):
// how it bounces and rolls - no farther than `room` feet, and stopped
// within `most` seconds (lower and slower, if it would not be). Or, `wall`,
// as far as it goes - stopped dead `room` feet on, if it gets there.
export const floorRoll = (
	v: { x: number; y: number; z: number },
	room: number,
	most: number,
	wall = false,
): FloorRoll => {
	const along = Math.hypot(v.x, v.y);
	const ux = along > 1e-6 ? v.x / along : 1;
	const uy = along > 1e-6 ? v.y / along : 0;
	// (Its hops all over in most of the time it has: they take
	// 2 up / g / (1 - e) between them, near enough.)
	const up = Math.min(
		BOUNCE_E * Math.max(0, -v.z),
		(0.8 * most * GRAVITY * (1 - BOUNCE_E)) / 2,
	);
	const r: FloorRoll = { ux, uy, h: along * SKID_KEEP, up, decel: ROLL_DECEL };
	const { hops, roll } = hopsOf(r);
	let hopS = 0;
	let air = 0;
	for (const k of hops) {
		hopS += k.s;
		air += k.h * k.s;
	}
	if (wall) {
		r.wall = room;
		const rollV = roll;
		if (rollV > 0) {
			r.decel = Math.max(ROLL_DECEL, rollV / Math.max(0.2, most - hopS));
		}
		return r;
	}
	// Farther in the air than it has room for: it goes slower along.
	if (air > room * 0.9 && air > 0) {
		const f = (room * 0.9) / air;
		r.h *= f;
		air *= f;
	}
	const rollV = roll * (r.h / (along * SKID_KEEP || 1));
	// And rolls to a stop in the room - and the time - it has left.
	if (rollV > 0) {
		const byRoom = (rollV * rollV) / (2 * Math.max(0.3, room - air));
		const byTime = rollV / Math.max(0.2, most - hopS);
		r.decel = Math.max(ROLL_DECEL, byRoom, byTime);
	}
	return r;
};

// LOOSE ON THE FLOOR, SOMEBODY AFTER IT or nobody left in it: from where it is let down
// to where it is got hold of or comes to lie, in the time there is for it. Down, up again
// so many times, each hop lower than the last, then along the floor. Over the floor it
// goes as above, a little slower each time it touches it: where the director and the
// picture have it at any moment, one and the same. (Off at a sprint and all but stopped
// by the end, as it was worked out for the one, and bounced along as it was drawn in the
// other, it was up to four feet behind where everybody had it: the whistle went a third
// of a second before it was over the line.)
export type Hopping = { t0: number; t1: number; hops: number; h0: number };
// (Hopping for no less than this, seconds, with however little time for it.)
const LEAST_HOPS = 0.05;
// (Hopping and dropping for this much of its time at most, the rest along the floor.)
const HOPS_OF = 0.85;
// (Each hop this much as high as the one before.)
const HOP_KEEP = 0.42;
const fallS = (h: number): number =>
	Math.sqrt((2 * Math.max(0.01, h)) / GRAVITY);
// When it is down each time, ms into it - the first of them at once, if it is on the floor
// already as it starts from `z` up - and how high its first hop really is: lower, with too
// little time for it. It never falls faster than it would: only, with no time for even
// the drop, is that hurried.
export const hopsDown = (
	{ t0, t1, hops, h0 }: Hopping,
	z: number,
): { downs: number[]; h0: number } => {
	const drop = Math.max(0, z - BALL_R);
	const dropT = drop > 0.005 ? fallS(drop) : 0;
	const span = Math.max(0.001, ((t1 - t0) / 1000) * HOPS_OF);
	let high = h0;
	let hopsT = 0;
	for (let k = 0; k < hops; k++) {
		hopsT += 2 * fallS(high);
		high *= HOP_KEEP;
	}
	const low =
		dropT + hopsT <= span || hopsT <= 0
			? 1
			: (Math.max(LEAST_HOPS, span - dropT) / hopsT) ** 2;
	high = h0 * low;
	const downs = [dropT];
	for (let k = 0; k < hops; k++) {
		downs.push(downs[k]! + 2 * fallS(high));
		high *= HOP_KEEP;
	}
	const quick = Math.max(1, downs.at(-1)! / span);
	return { downs: downs.map((s) => (s * 1000) / quick), h0: h0 * low };
};
// How high off the floor the bottom of it is, `ms` into it, let down from `z` up.
export const hopsUp = (seg: Hopping, z: number, ms: number): number => {
	const { downs, h0 } = hopsDown(seg, z);
	if (ms < downs[0]!) {
		const u = ms / downs[0]!;
		return Math.max(0, z - BALL_R) * (1 - u * u);
	}
	let high = h0;
	for (let k = 1; k < downs.length; k++) {
		if (ms < downs[k]!) {
			const u = (ms - downs[k - 1]!) / (downs[k]! - downs[k - 1]!);
			return 4 * high * u * (1 - u);
		}
		high *= HOP_KEEP;
	}
	return 0;
};
type Leg = { t: number; far: number; pace: number };
const legsOver = (
	downs: readonly number[],
	span: number,
	lies: boolean,
): { legs: Leg[]; all: number } => {
	const legs: Leg[] = [{ t: 0, far: 0, pace: 1 }];
	for (const t of downs) {
		const was = legs.at(-1)!;
		legs.push({
			t,
			far: was.far + was.pace * (t - was.t),
			pace: was.pace * (legs.length === 1 ? SKID_KEEP : ROLL_KEEP),
		});
	}
	const { t, far, pace } = legs.at(-1)!;
	return { legs, all: far + pace * (span - t) * (lies ? 0.5 : 1) };
};
// HOW MUCH OF ITS WAY over the floor it has gone `ms` into the `span` it has for it, down
// at each of `downs`. `lies`: it comes to lie where it gets to, rolling to a stop.
export const hopsAlong = (
	downs: readonly number[],
	span: number,
	lies: boolean,
	ms: number,
): number => {
	const { legs, all } = legsOver(downs, span, lies);
	const at = Math.max(0, Math.min(span, ms));
	const k = legs.findLastIndex(({ t }) => t <= at);
	const { t, far, pace } = legs[k]!;
	const s = at - t;
	const slows =
		lies && k === legs.length - 1 ? (s * s) / (2 * Math.max(1, span - t)) : 0;
	return all > 0 ? Math.min(1, (far + pace * (s - slows)) / all) : 1;
};
// And when it has gone so much of it.
export const hopsWhen = (
	downs: readonly number[],
	span: number,
	lies: boolean,
	share: number,
): number => {
	const { legs, all } = legsOver(downs, span, lies);
	const goes = Math.max(0, Math.min(1, share)) * all;
	const k = legs.findLastIndex(({ far }) => far <= goes);
	const { t, far, pace } = legs[k]!;
	const s = (goes - far) / pace;
	const T = span - t;
	return Math.min(
		span,
		t +
			(lies && k === legs.length - 1
				? T * (1 - Math.sqrt(Math.max(0, 1 - (2 * s) / Math.max(1, T))))
				: s),
	);
};
// (Lying there once it is over, the ball's next piece: on the floor, not up in
// somebody's hands.)
const LIES = 1.5;
export const liesAfter = (
	next: { kind: string; at?: { z: number } } | undefined,
): boolean => next?.kind === "rest" && next.at!.z <= LIES;
