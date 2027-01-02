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
// it goes up outside the iron. Nor through the glass: see outOfGlass.
//
// Only the picture. Plain arithmetic, in his own frame (feet).

import { armMoved } from "./contact.ts";
import { COURT_W, endX, LIP_DOWN, LIP_R, RIM_R, RIM_Z } from "./geometry.ts";
import { BOARD_BACK, BOARD_HALF, BOARD_LOW } from "./physics.ts";
import type { Limb, V3 } from "./poses.ts";

// (His hand goes up and in over the iron from his wrist: see LIP_R.)
const LIP_IN = 0.6;
const LIP_UP = 0.8;
// (Both hands on it: this far apart, half of it.)
const LIP_HALF = 0.42;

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
// still on the ball, and how much it is on the iron - for as long as he has hold of
// it, `holds` of them from there (see dunkHolds).
// (Down in the ring this soon at the latest.)
export const SLAM_DOWN = 40;
const OFF_BALL_MS = 50;
const LIP_FROM_MS = 10;
const LIP_OFF_MS = 200;
// (Coming off it already, so long before it is off it.)
const LIP_GIVES_MS = 60;
// (As most do: NBA film, see dunkHolds.)
const HOLDS_MS = 140;
const smooth = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
export const slamHand = (
	ms: number,
	down: number,
	holds = HOLDS_MS,
): { ball: number; lip: number } => ({
	ball: ms <= down ? 1 : 1 - smooth((ms - down) / OFF_BALL_MS),
	lip:
		smooth((ms - LIP_FROM_MS) / (down - LIP_FROM_MS + OFF_BALL_MS)) *
		(1 - smooth((ms - down - holds + LIP_GIVES_MS) / LIP_OFF_MS)),
});
export const slamOver = (down: number, holds = HOLDS_MS): number =>
	down + holds - LIP_GIVES_MS + LIP_OFF_MS;

// A HAND ON THE IRON ONLY AS FAR AS HIS ARM GOES: how much of it, his wrist's
// place on it so far (feet) past where a straight arm gets to from his shoulder
// - or, not hanging on it, how far back from straight up off his shoulder (feet
// back for each up), gone on by under the rim: his own way on taking it off, not his
// arm drawn out or bent back after it.
const LIP_PAST = 1.6;
const LIP_BACK = [0.45, 1.45] as const;
const LIP_LOW = 0.3;
export const lipWithin = (root: V3, wrist: V3, reach: number): number =>
	1 -
	smooth(
		(Math.hypot(wrist.f - root.f, wrist.s - root.s, wrist.u - root.u) - reach) /
			LIP_PAST,
	);
export const lipAhead = (root: V3, wrist: V3): number =>
	1 -
	smooth(
		((root.f - wrist.f) / Math.max(LIP_LOW, wrist.u - root.u) - LIP_BACK[0]) /
			(LIP_BACK[1] - LIP_BACK[0]),
	);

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

// NO ARM THROUGH THE GLASS. The way he flies keeps him out of it as his move
// has his arms (see the director's glassRoom); an arm swung further back than
// that as he drops off the rim - a filmed man's own way of coming down, his
// hand put on the ball or the iron - stops at it, the way a real one does:
// each part of it from his shoulder out turned back as far as its face, its
// own length. From whichever side of it his shoulder is on. (Under it and past
// its ends there is room behind it, as much as he is off the edge: so his hand
// slides off it, not through to the back of it in a frame.)
export const ARM_R = 0.12;
export const HAND_R = 0.07;
// (His shoulder this far off it, feet, for all of this: none of it for a man in
// under it with a shoulder on either side.)
const GLASS_OFF = 0.35;
// (How far through the face of it `p` is, the room there taken off.)
// (`edge`: how much room a foot off the edge of it gives him.)
const through = (
	p: V3,
	ring: V3,
	n: V3,
	by: number,
	r: number,
	edge = 1,
): number => {
	const f = p.f - ring.f;
	const s = p.s - ring.s;
	const deep = f * n.f + s * n.s - BOARD_BACK;
	const wide = Math.abs(f * n.s - s * n.f) - BOARD_HALF;
	const low = ring.u - (RIM_Z - BOARD_LOW) - p.u;
	return deep * by + r - edge * Math.max(0, wide, low);
};
// (And of the front of it, for whatever else of him is up there: see backOut in
// evaluate.ts. Only so far in under it, at that: his arm goes up from there, in
// front of it.)
const UNDER_EDGE = 0.4;
export const pastGlass = (p: V3, ring: V3, n: V3, r: number): number =>
	through(p, ring, n, 1, r, UNDER_EDGE);
// (`q` turned round `p` till it is as far off the face as `past` says it is
// through it, as long as it was.)
const turnedBack = (p: V3, q: V3, n: V3, by: number, past: number): V3 => {
	const f = q.f - p.f;
	const s = q.s - p.s;
	const u = q.u - p.u;
	const l = Math.hypot(f, s, u);
	const was = (f * n.f + s * n.s) * by;
	const to = Math.max(-l, was - past);
	// (What of it goes along the face - and a little of it down, for one
	// pointing straight at it.)
	const af = f - was * by * n.f;
	const as = s - was * by * n.s;
	const au = u - 0.02 * l;
	const k = Math.sqrt(Math.max(0, l * l - to * to)) / Math.hypot(af, as, au);
	return {
		f: p.f + to * by * n.f + af * k,
		s: p.s + to * by * n.s + as * k,
		u: p.u + au * k,
	};
};
// (`n`: the way to the glass from the ring, across the floor. `front`: a dunker,
// on the rim's side of it wherever his shoulder has got to: swung on in under it,
// his hand comes down the front of it and after him. `free`: how much of him is
// not still on the ball.)
export const outOfGlass = (
	arm: Limb,
	ring: V3,
	n: V3,
	front: boolean,
	free = 1,
): Limb => {
	const { root } = arm;
	const off = -((root.f - ring.f) * n.f + (root.s - ring.s) * n.s - BOARD_BACK);
	const by = off < 0 && !front ? -1 : 1;
	const share = free * (front ? 1 : smooth(Math.abs(off) / GLASS_OFF));
	if (share <= 0) {
		return arm;
	}
	const joints = [root, arm.mid, arm.end, arm.tip ?? arm.end];
	let moved = false;
	for (let i = 1; i < (arm.tip ? 4 : 3); i++) {
		// (Turned back, it is somewhere else against the edges of it.)
		for (let k = 0; k < GLASS_GOES; k++) {
			const past = through(joints[i]!, ring, n, by, i === 1 ? ARM_R : HAND_R);
			if (past <= 0.002) {
				break;
			}
			const was = joints[i]!;
			const at = turnedBack(joints[i - 1]!, was, n, by, past * share);
			for (let j = i; j < 4; j++) {
				const q = joints[j]!;
				joints[j] = {
					f: q.f + at.f - was.f,
					s: q.s + at.s - was.s,
					u: q.u + at.u - was.u,
				};
			}
			moved = true;
		}
	}
	return moved
		? {
				...arm,
				mid: joints[1]!,
				end: joints[2]!,
				...(arm.tip ? { tip: joints[3]! } : {}),
			}
		: arm;
};
const GLASS_GOES = 3;
