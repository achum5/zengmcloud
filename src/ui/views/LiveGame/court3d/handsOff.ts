// HIS HANDS NOT INSIDE ANOTHER MAN. However his arms are posed - swung as
// he runs, out in his stance, up at a pass, tucked in off a man (see
// evaluate.ts tuckAt), on another man's body (a hand check, an arm bar -
// see scene.ts palmsOn) - a hand of his that would be inside another man's
// body, as the two of them are drawn, stops at it: drawn back along the line
// from his shoulder, his elbow bending to keep it there (see contact.ts
// armMoved) - or, a man up against him on that side, round the other man's
// body - only as far as takes it out to the other man's front, back or
// side. (The awkward-moment scan, 12-10: a hand inside another man's body
// about once a minute on the screen - a man a step or two away, his arm out
// at the ball, out wide in his stance or swung through as he went by.)
//
// Worked out for each moment with everybody's state in it (scene.ts
// momentNow), kept on his state (`handsOff`), and taken up wherever he is
// drawn (sculpt.ts build).
//
// Not a hand on the ball - holding it, on his dribble, pushing it down, up
// on the rim - nor two men meant to be up against each other (dapping up,
// hugging: see EMBRACES).

import { armMoved } from "./contact.ts";
import {
	bodyPoint,
	EMBRACES,
	onRim,
	type PlayerState,
	poseOf,
	pushedOn,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import {
	type Body,
	type Limb,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";

// (Only men this near each other across the floor, feet, middle to middle:
// further apart, a hand of one gets into the other hardly ever - 1 in 50 of
// the hands kept off at 3.8 ft (the scan's tapes, 12-10) - and looking
// costs a man's pose and skeleton each.)
const NEAR = 3.2;
// His torso as drawn (see sculpt.ts torsoMasses): out to his sides this
// far, shares of his own build - across his chest (his shoulders' width
// and the lats under them) and across his hips - out in front and behind
// this far of his depth; and, past the ends of his spine, down under his
// hips and up over his chest this far (feet).
const CHEST_SIDE_SW = 0.6;
const CHEST_SIDE_DP = 0.42;
const HIP_SIDE_THIGH = 1.15;
const FRONT_DP = 0.5;
const UNDER = 0.4;
const OVER = 0.3;
// (A hand is this thick, half of it, feet: its middle that far off him.)
const HAND_HALF = 0.07;
// Drawn back no further than this share of the way to his shoulder - past
// that, the two of them are too far into each other for his arm to help it
// (see solid.ts).
const BACK_MOST = 0.9;
// Round another man's body, his hand goes no further than this (feet),
// and his arm out to no more than this share of its length.
const ROUND_MOST = 1;
const REACH_MOST = 0.98;
// (Round him only if that is no more than this share of the way back.)
const ROUND_SHORTER = 0.7;
// (Looked at in this many goes along the way, then narrowed down.)
const LOOKS = 14;
const NARROW = 5;
// (Kept, and drawn, to this much of a foot: his picture is made again only
// when it moves that much - see sprite.ts.)
export const HANDS_OFF_STEP = 0.03;

type Torso = {
	// His hips and chest, and across them (to his left), level.
	a: Pt3;
	b: Pt3;
	sa: [number, number];
	sb: [number, number];
	// How far out to his sides (at his hips, at his chest), in front and
	// behind.
	wa: number;
	wb: number;
	d: number;
	// His head, and how big round.
	h: Pt3;
	hr: number;
};

const across = (st: PlayerState, l: Limb, r: Limb) => {
	const L = bodyPoint(st, l.root);
	const R = bodyPoint(st, r.root);
	const x = L.x - R.x;
	const y = L.y - R.y;
	const n = Math.hypot(x, y);
	if (n < 1e-6) {
		// (Square to the way he faces.)
		return [Math.sin(st.yaw), -Math.cos(st.yaw)] as [number, number];
	}
	return [x / n, y / n] as [number, number];
};

export const torsoOf = (st: PlayerState, body: Body, sk: Skeleton): Torso => ({
	a: bodyPoint(st, sk.pelvis),
	b: bodyPoint(st, sk.chest),
	sa: across(st, sk.legL, sk.legR),
	sb: across(st, sk.armL, sk.armR),
	wa: body.hipW + body.thighR * HIP_SIDE_THIGH + HAND_HALF,
	wb: body.shoulderW * CHEST_SIDE_SW + body.depth * CHEST_SIDE_DP + HAND_HALF,
	d: body.depth * FRONT_DP + HAND_HALF,
	h: bodyPoint(st, sk.head),
	hr: body.headR + HAND_HALF,
});

// Is this point inside him?
export const inside = (T: Torso, x: number, y: number, z: number): boolean => {
	if ((x - T.h.x) ** 2 + (y - T.h.y) ** 2 + (z - T.h.z) ** 2 < T.hr * T.hr) {
		return true;
	}
	const ax = T.b.x - T.a.x;
	const ay = T.b.y - T.a.y;
	const az = T.b.z - T.a.z;
	const L2 = ax * ax + ay * ay + az * az || 1e-9;
	const vx = x - T.a.x;
	const vy = y - T.a.y;
	const vz = z - T.a.z;
	const along = (vx * ax + vy * ay + vz * az) / L2;
	const u = Math.max(0, Math.min(1, along));
	// Off his spine, and past either end of it.
	const ox = vx - ax * u;
	const oy = vy - ay * u;
	const past = (along - u) * Math.sqrt(L2);
	const cap = (past < 0 ? UNDER : OVER) + HAND_HALF;
	const sx = T.sa[0] + (T.sb[0] - T.sa[0]) * u;
	const sy = T.sa[1] + (T.sb[1] - T.sa[1]) * u;
	const sn = Math.hypot(sx, sy) || 1;
	const side = (ox * sx + oy * sy) / sn;
	const front = (ox * sy - oy * sx) / sn;
	const w = T.wa + (T.wb - T.wa) * u;
	const e = (side / w) ** 2 + (front / T.d) ** 2 + (past / cap) ** 2;
	return e < 1;
};

// Where this arm's hand goes to be out of them all (in his own frame, from
// where it is) - nowhere, if it is in none of them, or his arm cannot take
// it out: back along the line to his shoulder, or round the other man's
// body, straight out from it - that only if it is well the shorter way (the
// hand kept to one way, not flicking between two).
const keptOffBy = (
	st: PlayerState,
	arm: Limb,
	them: readonly Torso[],
): V3 | undefined => {
	const tip = arm.tip ?? arm.end;
	const pts = [
		bodyPoint(st, arm.end),
		bodyPoint(st, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		}),
		bodyPoint(st, tip),
	];
	const inAny = (wx: number, wy: number, wz: number, k: number) => {
		for (const p of pts) {
			const x = p.x + wx * k;
			const y = p.y + wy * k;
			const z = p.z + wz * k;
			for (const T of them) {
				if (inside(T, x, y, z)) {
					return true;
				}
			}
		}
		return false;
	};
	if (!inAny(0, 0, 0, 0)) {
		return undefined;
	}
	// (The least share of the way that is out of them all, out to `most`.)
	const least = (wx: number, wy: number, wz: number, most: number) => {
		let lo = 0;
		let hi = -1;
		for (let i = 1; i <= LOOKS; i++) {
			const k = (most * i) / LOOKS;
			if (!inAny(wx, wy, wz, k)) {
				hi = k;
				break;
			}
			lo = k;
		}
		if (hi < 0) {
			return -1;
		}
		for (let i = 0; i < NARROW; i++) {
			const m = (lo + hi) / 2;
			if (inAny(wx, wy, wz, m)) {
				lo = m;
			} else {
				hi = m;
			}
		}
		return hi;
	};
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	// (A way in his own frame, on the floor's - see bodyPoint.)
	const bf = arm.root.f - arm.end.f;
	const bs = arm.root.s - arm.end.s;
	const k = least(
		bf * c + bs * sn,
		bf * sn - bs * c,
		arm.root.u - arm.end.u,
		BACK_MOST,
	);
	// (A step past where it comes out of him: kept to HANDS_OFF_STEP, it
	// would be back in him half the time.)
	const kk =
		k +
		HANDS_OFF_STEP / Math.max(0.1, Math.hypot(bf, bs, arm.root.u - arm.end.u));
	const back: V3 | undefined =
		k >= 0
			? {
					f: (arm.root.f - arm.end.f) * kk,
					s: (arm.root.s - arm.end.s) * kk,
					u: (arm.root.u - arm.end.u) * kk,
				}
			: undefined;
	const round = roundBy(st, arm, pts, them, least);
	return !round || (back && len(round) > len(back) * ROUND_SHORTER)
		? back
		: round;
};
const len = (v: V3) => Math.hypot(v.f, v.s, v.u);
// Round him: straight out from his spine, level - through his hand, or
// back toward himself - as far as his arm reaches.
const roundBy = (
	st: PlayerState,
	arm: Limb,
	pts: readonly Pt3[],
	them: readonly Torso[],
	least: (wx: number, wy: number, wz: number, most: number) => number,
): V3 | undefined => {
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	const h = pts[1]!;
	const T = them.find((T) => pts.some((p) => inside(T, p.x, p.y, p.z)))!;
	const ax = T.b.x - T.a.x;
	const ay = T.b.y - T.a.y;
	const az = T.b.z - T.a.z;
	const L2 = ax * ax + ay * ay + az * az || 1e-9;
	const u = Math.max(
		0,
		Math.min(
			1,
			((h.x - T.a.x) * ax + (h.y - T.a.y) * ay + (h.z - T.a.z) * az) / L2,
		),
	);
	const reach =
		Math.hypot(
			arm.mid.f - arm.root.f,
			arm.mid.s - arm.root.s,
			arm.mid.u - arm.root.u,
		) +
		Math.hypot(
			arm.end.f - arm.mid.f,
			arm.end.s - arm.mid.s,
			arm.end.u - arm.mid.u,
		);
	// Out through his hand, or back toward himself - whichever is less far
	// (in his own frame - and no further from his shoulder than his arm
	// reaches).
	let best: V3 | undefined;
	let bestM = Infinity;
	for (const [wx, wy] of [
		[h.x - T.a.x - ax * u, h.y - T.a.y - ay * u],
		[st.x - T.a.x - ax * u, st.y - T.a.y - ay * u],
	] as const) {
		const on = Math.hypot(wx, wy);
		if (on < 1e-3) {
			continue;
		}
		const ox = wx / on;
		const oy = wy / on;
		const m = least(ox, oy, 0, ROUND_MOST);
		if (m < 0 || m >= bestM) {
			continue;
		}
		const mm = m + HANDS_OFF_STEP;
		const by: V3 = {
			f: (ox * c + oy * sn) * mm,
			s: (ox * sn - oy * c) * mm,
			u: 0,
		};
		const to = Math.hypot(
			arm.end.f + by.f - arm.root.f,
			arm.end.s + by.s - arm.root.s,
			arm.end.u - arm.root.u,
		);
		if (to < reach * REACH_MOST) {
			best = by;
			bestM = m;
		}
	}
	return best;
};

// (Each man's skeleton as his pose has it, worked out once a moment for
// whatever asks - see scene.ts.)
export const bonesFor = (bodyFor: (pid: number) => Body) => {
	const bones = new Map<PlayerState, Skeleton>();
	return (q: PlayerState): Skeleton => {
		let sk = bones.get(q);
		if (!sk) {
			sk = skeleton(bodyFor(q.pid), poseOf(q));
			bones.set(q, sk);
		}
		return sk;
	};
};
// For a moment: each man's hands kept off the rest (`handsOff` on his
// state, in his own frame).
export const handsOffBodies = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf = bonesFor(bodyFor),
): void => {
	const torsos = new Map<PlayerState, Torso>();
	const torsoAt = (q: PlayerState) => {
		let T = torsos.get(q);
		if (!T) {
			T = torsoOf(q, bodyFor(q.pid), bonesOf(q));
			torsos.set(q, T);
		}
		return T;
	};
	for (const p of players) {
		if (
			p.holding ||
			p.grip !== undefined ||
			(p.dunk?.grip ?? 0) > 0 ||
			EMBRACES.has(p.anim)
		) {
			continue;
		}
		const near = players.filter(
			(q) =>
				q !== p &&
				!EMBRACES.has(q.anim) &&
				Math.hypot(q.x - p.x, q.y - p.y) < NEAR,
		);
		if (near.length === 0) {
			continue;
		}
		const them = near.map(torsoAt);
		// (His arms as built - see sculpt.ts build: not holding the ball, a
		// hand on it never moved here.)
		const body = bodyFor(p.pid);
		const sk = pushedOn(onRim(bonesOf(p), p, body), p, body);
		// (Not a hand on the ball: dribbling it, bringing it across, pushing
		// it down.)
		const onBall = (hand: "R" | "L") =>
			(p.dribble !== undefined &&
				(p.dribbleHand === hand || p.dribbleFrom === hand)) ||
			(p.push !== undefined && p.push.w > 0 && p.push.hand === hand);
		const off: { R?: [number, number, number]; L?: [number, number, number] } =
			{};
		for (const [hand, arm] of [
			["R", sk.armR],
			["L", sk.armL],
		] as const) {
			if (onBall(hand)) {
				continue;
			}
			const by = keptOffBy(p, arm, them);
			if (by) {
				const q = HANDS_OFF_STEP;
				off[hand] = [
					Math.round(by.f / q),
					Math.round(by.s / q),
					Math.round(by.u / q),
				];
			}
		}
		if (off.R || off.L) {
			p.handsOff = off;
		}
	}
};

// His skeleton with his hands kept off the rest, as worked out for the
// moment (see handsOffBodies).
export const handsKeptOff = (sk: Skeleton, st: PlayerState): Skeleton => {
	const o = st.handsOff;
	if (!o) {
		return sk;
	}
	const q = HANDS_OFF_STEP;
	const by = (v: readonly [number, number, number]) => ({
		f: v[0] * q,
		s: v[1] * q,
		u: v[2] * q,
	});
	return {
		...sk,
		...(o.R ? { armR: armMoved(sk.armR, by(o.R)) } : {}),
		...(o.L ? { armL: armMoved(sk.armL, by(o.L)) } : {}),
	};
};
