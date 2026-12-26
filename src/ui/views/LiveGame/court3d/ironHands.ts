// HANDS AND THE RIM, AS SOLID THINGS. A dunker's hand is on the ball till the
// ball is down in the ring; then on the front of the iron, his wrist outside it
// and his fingers over the top, for the moment his arm takes to stop - or as
// long as he hangs there; and off it again on the outside. (NBA film, a frame
// at a time: a thirtieth of a second after the middle of the ball is down past
// the iron his hand is at it, and stays on it a tenth to a fifth of a second
// even when he hangs on to nothing. Ours let the ball go over the rim and it
// went down without him, his hand left up a foot and a half over it and off to
// the side of it, his forearm up through the ring.)
//
// And nobody's arm is up through the ring from under it, whatever he is doing:
// it goes up outside the iron.
//
// Only the picture. Plain arithmetic, in his own frame (feet).

import { armMoved } from "./contact.ts";
import { COURT_W, endX, LIP_DOWN, LIP_R, RIM_R, RIM_Z } from "./geometry.ts";
import type { Limb, V3 } from "./poses.ts";

// (His hand goes up and in over the iron from his wrist: see LIP_R.)
const LIP_IN = 0.6;
const LIP_UP = 0.8;
// (Both hands on it: this far apart, half of it.)
export const LIP_HALF = 0.42;

// The middle of the ring a spot on the floor is nearest.
export const ringBy = (x: number): { x: number; y: number; z: number } => ({
	x: endX(x < COURT_W / 2 ? 0 : 1),
	y: 25,
	z: RIM_Z,
});

// Where that hand's wrist goes, and the way his hand goes from it: `ring` the
// middle of the ring, `at` where on the front of it he has hold (both in his
// own frame); `side` 1 his left hand, -1 his right, 0 the one hand on it alone.
export const lipOf = (
	ring: V3,
	at: V3,
	side: 1 | 0 | -1,
): { wrist: V3; way: V3 } => {
	let f = at.f - ring.f;
	let s = at.s - ring.s;
	const l = Math.hypot(f, s) || 1;
	f /= l;
	s /= l;
	if (side !== 0) {
		// (Round the ring from there, to his own side of it.)
		const sin = (LIP_HALF / LIP_R) * (f * side >= 0 ? 1 : -1);
		const cos = Math.sqrt(1 - sin * sin);
		[f, s] = [f * cos - s * sin, s * cos + f * sin];
	}
	return {
		wrist: {
			f: ring.f + f * LIP_R,
			s: ring.s + s * LIP_R,
			u: ring.u - LIP_DOWN,
		},
		way: { f: -f * LIP_IN, s: -s * LIP_IN, u: LIP_UP },
	};
};

// HIS HAND THROUGH THE SLAM, `ms` after the ball is out of it as the game has
// it, `down` of them till the ball is down in the ring: how much his hand is
// still on the ball, and how much it is on the iron.
const OFF_BALL_MS = 50;
const LIP_FROM_MS = 10;
const LIP_TILL_MS = 130;
const LIP_OFF_MS = 270;
export const SLAM_MS = LIP_TILL_MS + LIP_OFF_MS;
const smooth = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
export const slamHand = (
	ms: number,
	down: number,
): { ball: number; lip: number } => ({
	ball: ms <= down ? 1 : 1 - smooth((ms - down) / OFF_BALL_MS),
	lip:
		smooth((ms - LIP_FROM_MS) / (down - LIP_FROM_MS + OFF_BALL_MS)) *
		(1 - smooth((ms - LIP_TILL_MS) / LIP_OFF_MS)),
});
// (No lower than this over the iron does his hand go with the ball, feet: the
// ball's middle.)
export const SLAM_LOW = 0;

// A HAND ON THE IRON ONLY AS FAR AS HIS ARM GOES: how much of it, his wrist's
// place on it so far (feet) past where a straight arm gets to from his shoulder
// - or, not hanging on it, behind it, gone on by under the rim: his own way on
// taking it off, not his arm drawn out or bent back after it.
const LIP_PAST = 1.6;
const LIP_BACK = [0.2, 1.7] as const;
export const lipWithin = (root: V3, wrist: V3, reach: number): number =>
	1 -
	smooth(
		(Math.hypot(wrist.f - root.f, wrist.s - root.s, wrist.u - root.u) - reach) /
			LIP_PAST,
	);
export const lipAhead = (root: V3, wrist: V3): number =>
	1 - smooth((root.f - wrist.f - LIP_BACK[0]) / (LIP_BACK[1] - LIP_BACK[0]));

// NO ARM UP THROUGH THE RING: his forearm and his hand, where they go up past
// the iron, outside it by half as thick as they are - put there across the
// floor, out the side of it his shoulder is on, his elbow bending to it. Coming
// up to the height of the iron, more and more of it, so nothing is put aside in
// a frame. (`share` of it: none for the hand on the iron.)
const FORE_R = 0.12;
const RING_BY = RIM_R + FORE_R;
const RING_FROM = 0.3;
const RING_GOES = 3;
export const outOfRing = (arm: Limb, ring: V3, share: number): Limb => {
	let a = arm;
	if (share <= 0) {
		return a;
	}
	for (let k = 0; k < RING_GOES; k++) {
		const tip = a.tip ?? a.end;
		const mid = a.mid.u - ring.u;
		const end = a.end.u - ring.u;
		const top = tip.u - ring.u;
		const high = Math.max(end, top);
		// (All of it well under the iron, or his elbow up over it: his hand
		// comes down onto it from there.)
		if (high <= -RING_FROM || mid >= 0) {
			return a;
		}
		// (Where it goes past the iron - or, not up to it yet, its top.)
		const fore = end >= 0 || end >= top;
		const p = fore ? a.mid : a.end;
		const q = fore ? a.end : tip;
		const pu = fore ? mid : end;
		const qu = fore ? end : top;
		const x = qu > 0 ? -pu / (qu - pu) : 1;
		const f = p.f + (q.f - p.f) * x - ring.f;
		const s = p.s + (q.s - p.s) * x - ring.s;
		const r = Math.hypot(f, s);
		if (r >= RING_BY) {
			return a;
		}
		// (Out the way it is off the middle, and toward his shoulder: that way
		// alone, right in the middle of it.)
		const hf = a.root.f - ring.f;
		const hs = a.root.s - ring.s;
		const h = Math.hypot(hf, hs) || 1;
		let df = f + (hf / h) * RIM_R;
		let ds = s + (hs / h) * RIM_R;
		const d = Math.hypot(df, ds) || 1;
		df /= d;
		ds /= d;
		const along = f * df + s * ds;
		const out = Math.sqrt(along * along - r * r + RING_BY * RING_BY) - along;
		const w =
			out *
			share *
			smooth((high + RING_FROM) / RING_FROM) *
			(fore ? 1 / Math.max(0.5, x) : 1);
		a = withinArm(a, { f: df * w, s: ds * w, u: 0 });
	}
	return a;
};
// (Moved so, or as much further down with it as keeps his arm its own length.)
const withinArm = (a: Limb, by: V3): Limb => {
	const len =
		Math.hypot(a.mid.f - a.root.f, a.mid.s - a.root.s, a.mid.u - a.root.u) +
		Math.hypot(a.end.f - a.mid.f, a.end.s - a.mid.s, a.end.u - a.mid.u);
	const f = a.end.f + by.f - a.root.f;
	const s = a.end.s + by.s - a.root.s;
	const u = a.end.u + by.u - a.root.u;
	const flat = Math.hypot(f, s);
	const most = len * 0.995;
	if (f * f + s * s + u * u <= most * most) {
		return armMoved(a, by);
	}
	const up = Math.sqrt(Math.max(0, most * most - flat * flat));
	const to = u > 0 ? Math.min(u, up) : Math.max(u, -up);
	return armMoved(a, { ...by, u: by.u + to - u });
};
