import { inside, type Torso, torsoShape } from "./bodyShape.ts";
import { armMoved } from "./contact.ts";
import type { Pt3 } from "./geometry.ts";
import {
	type Body,
	bodyOf,
	type Limb,
	type Skeleton,
	type V3,
} from "./poses.ts";

// THE BALL KEPT OFF THE MAN ON HIM. However a man with the ball holds it -
// out in front of him walking it up, up at his chest sizing his man up, on
// his dribble - the ball and the hands on it are never inside the man
// guarding him, as the two of them are drawn: up on him (a foot and a half
// to two and a half off, as close as NBA defenders play a man with the
// ball), the ball is kept off him - and his hands with it, the two moved
// together, his elbows bending to carry them (see contact.ts armMoved) -
// out from the man's body the way it already is off it: back in toward
// himself, or, the two of them too close for it there, out round to his
// side, the ball squeezed out from between them. (The awkward-moment scan,
// 12-10: a holder's hand or the ball inside his man about 6 times in 10
// minutes on the screen, walking it up held out in front of him, or on his
// dribble with his man on him.)
//
// Worked out for him as he is drawn (see evaluate.ts ballKeptFor - his own
// build, his pose), kept on his state (`keep`, his own frame, in KEEP_STEP
// steps) - and taken up by everything that puts the ball in his hands or
// draws them: his hands on it (holdOf), the ball under his dribbling hand
// (underHand), and his arms drawn (sculpt.ts build): one move, so the ball
// and his hands always agree.

// (The men looked at: theirs and his own side's - a mate setting a screen,
// cutting by, taking a handoff - this near him across the floor, middle to
// middle - further off, the ball held right out at him does not reach.)
export const KEEP_NEAR = 4;
// (A little more than touching, feet: the man on him as worked out is a
// typical man - see evaluate.ts guardsAt; drawn, he is his own build.)
const KEEP_PAD = 0.12;
// (Half a hand's thickness, feet; the ball's size.)
const HAND_HALF = 0.07;
const BALL_R = 0.39;
// A hand this near the middle of the ball (feet, from his wrist) is on it,
// and goes with it.
const ON_BALL = 0.85;
// (Further off it than that, on his way to it or just off it, it goes with
// it by less the further it is, and not at all this far (feet): not left
// where it was till it is on the ball and then thrown over to it in a
// frame - a rebounder's other hand, coming down onto a ball held away from
// the man on him.)
const OFF_BALL = 1.7;
// (Every way round him this many, level - each looked along in this many
// goes, then narrowed down; one that turns away from the way the ball is
// off the man already costs this much more, all the way round.)
const WAYS = 16;
const LOOKS = 12;
const NARROW = 5;
const KEEP_TURN = 0.5;
// Moved no further than this (feet), and his arm out to no more than this
// share of its length.
const KEEP_MOST = 1.2;
const KEEP_REACH = 0.97;
// (Kept, and drawn, to this much of a foot: his picture is made again only
// when it moves that much - see sprite.ts.)
export const KEEP_STEP = 0.03;

// The man on him, as he is at the moment (the floor's frame): his hips,
// chest and head, and across his hips and his shoulders (to his left,
// level).
export type Guard = {
	a: Pt3;
	b: Pt3;
	h: Pt3;
	sa: readonly [number, number];
	sb: readonly [number, number];
};

const TYPICAL = bodyOf();

const offBall = (arm: Limb, ball: V3): number =>
	Math.hypot(arm.end.f - ball.f, arm.end.s - ball.s, arm.end.u - ball.u);
// (Whether this hand of his is on the ball.)
export const handOn = (arm: Limb, ball: V3): boolean =>
	offBall(arm, ball) < ON_BALL;

export const keepOf = (k: readonly [number, number, number]): V3 => ({
	f: k[0] * KEEP_STEP,
	s: k[1] * KEEP_STEP,
	u: k[2] * KEEP_STEP,
});
// His arm, its hand on the ball, gone where the ball goes.
export const keptArm = (arm: Limb, k: readonly [number, number, number]) =>
	armMoved(arm, keepOf(k));
// How much on the ball that arm's hand is (0 to 1).
export const onBallShare = (arm: Limb, ball: V3): number => {
	const x = Math.max(
		0,
		Math.min(1, (OFF_BALL - offBall(arm, ball)) / (OFF_BALL - ON_BALL)),
	);
	return x * x * (3 - 2 * x);
};
// Either arm of his, gone with the ball as far as its hand is on it.
export const keptWith = (
	arm: Limb,
	ball: V3,
	k: readonly [number, number, number],
): Limb => {
	const on = onBallShare(arm, ball);
	if (on >= 1) {
		return keptArm(arm, k);
	}
	if (on <= 0) {
		return arm;
	}
	const w = on * KEEP_STEP;
	return armMoved(arm, { f: k[0] * w, s: k[1] * w, u: k[2] * w });
};
// How much of that the arms on it can go: none of them drawn out past its own
// length by it. (Worked out for a moment and eased over: his arm further out
// by then, going up with it over a man, it was stretched after the ball.)
export const keptWithin = (
	arms: readonly Limb[],
	ball: V3,
	k: readonly [number, number, number],
): readonly [number, number, number] => {
	const by = keepOf(k);
	let most = 1;
	for (const arm of arms) {
		if (offBall(arm, ball) >= OFF_BALL) {
			continue;
		}
		const { root, mid, end } = arm;
		const f = end.f - root.f;
		const s = end.s - root.s;
		const u = end.u - root.u;
		const now = f * f + s * s + u * u;
		const all =
			Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u) +
			Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u);
		const room = Math.max(0, all * all - now);
		// (Out along it by `x` of the way: now + 2x(out) + x*x(far).)
		const out = f * by.f + s * by.s + u * by.u;
		const far = by.f * by.f + by.s * by.s + by.u * by.u;
		if (far > 0 && 2 * out + far > room) {
			most = Math.min(
				most,
				Math.max(0, (Math.sqrt(out * out + far * room) - out) / far),
			);
		}
	}
	return most < 1 ? [k[0] * most, k[1] * most, k[2] * most] : k;
};

// How far the ball and the hands on it go (his own frame, feet) to be out
// of the men on him - undefined if they are in none of them, or his arms
// cannot take them out.
// `me`: where he stands and the way he faces; `sk`: as his move has him, in
// his own frame; `balls`: where his move has the ball (on his dribble, down
// the way it bounces - see evaluate.ts ballKeptFor); `arms`: those with
// their hands on it.
export const keptBy = (
	me: { x: number; y: number; z: number; yaw: number },
	body: Body,
	sk: Skeleton,
	balls: readonly V3[],
	arms: readonly Limb[],
	guards: readonly Guard[],
): [number, number, number] | undefined => {
	if (guards.length === 0) {
		return undefined;
	}
	const c = Math.cos(me.yaw);
	const sn = Math.sin(me.yaw);
	// (Everything in his own frame: forward, to his left, up from his feet,
	// as x y z.)
	const mine = (p: Pt3): Pt3 => {
		const dx = p.x - me.x;
		const dy = p.y - me.y;
		return { x: dx * c + dy * sn, y: dx * sn - dy * c, z: p.z - me.z };
	};
	const way = (wx: number, wy: number): [number, number] => [
		wx * c + wy * sn,
		wx * sn - wy * c,
	];
	// What goes: the ball, and each hand on it (its wrist, the middle of it,
	// its fingertips) - each that much round.
	const pts: { x: number; y: number; z: number; ball: boolean }[] = balls.map(
		(b) => ({ x: b.f, y: b.s, z: b.u, ball: true }),
	);
	for (const arm of arms) {
		const tip = arm.tip ?? arm.end;
		for (const k of [0, 0.5, 1]) {
			pts.push({
				x: arm.end.f + (tip.f - arm.end.f) * k,
				y: arm.end.s + (tip.s - arm.end.s) * k,
				z: arm.end.u + (tip.u - arm.end.u) * k,
				ball: false,
			});
		}
	}
	// Each man on him, as solid as he is drawn - for the ball, and for a
	// hand - and which way is off him, right on his spine: toward the man
	// with the ball.
	const them = guards.map((g) => {
		const a = mine(g.a);
		const b = mine(g.b);
		const h = mine(g.h);
		const sa = way(g.sa[0], g.sa[1]);
		const sb = way(g.sb[0], g.sb[1]);
		const off = Math.hypot(a.x, a.y) || 1;
		return {
			ball: torsoShape(a, b, sa, sb, h, TYPICAL, BALL_R + KEEP_PAD, 1),
			hand: torsoShape(a, b, sa, sb, h, TYPICAL, HAND_HALF + KEEP_PAD, 1),
			back: [-a.x / off, -a.y / off] as [number, number],
		};
	});
	// And himself, for the ball: not pushed back into his own chest (unless
	// his move already has it there - a chin, a rip through).
	const across = (l: Limb, r: Limb): [number, number] => {
		const x = l.root.f - r.root.f;
		const y = l.root.s - r.root.s;
		const n = Math.hypot(x, y);
		return n < 1e-6 ? [0, 1] : [x / n, y / n];
	};
	const own: Torso = torsoShape(
		{ x: sk.pelvis.f, y: sk.pelvis.s, z: sk.pelvis.u },
		{ x: sk.chest.f, y: sk.chest.s, z: sk.chest.u },
		across(sk.legL, sk.legR),
		across(sk.armL, sk.armR),
		{ x: sk.head.f, y: sk.head.s, z: sk.head.u },
		body,
		BALL_R,
		1,
	);
	const ownToo = balls.filter((b) => !inside(own, b.f, b.s, b.u));
	// Clear of them all, moved by this much?
	const clear = (dx: number, dy: number, dz: number) => {
		for (const p of pts) {
			for (const T of them) {
				if (inside(p.ball ? T.ball : T.hand, p.x + dx, p.y + dy, p.z + dz)) {
					return false;
				}
			}
		}
		for (const b of ownToo) {
			if (inside(own, b.f + dx, b.s + dy, b.u + dz)) {
				return false;
			}
		}
		return true;
	};
	if (clear(0, 0, 0)) {
		return undefined;
	}
	// (Each arm no further out than it reaches - as far as it was, if it
	// was further.)
	const reach = arms.map((arm) => {
		const A = Math.hypot(
			arm.mid.f - arm.root.f,
			arm.mid.s - arm.root.s,
			arm.mid.u - arm.root.u,
		);
		const B = Math.hypot(
			arm.end.f - arm.mid.f,
			arm.end.s - arm.mid.s,
			arm.end.u - arm.mid.u,
		);
		return Math.max(
			(A + B) * KEEP_REACH,
			Math.hypot(
				arm.end.f - arm.root.f,
				arm.end.s - arm.root.s,
				arm.end.u - arm.root.u,
			),
		);
	});
	const fits = (dx: number, dy: number, dz: number) =>
		arms.every(
			(arm, i) =>
				Math.hypot(
					arm.end.f + dx - arm.root.f,
					arm.end.s + dy - arm.root.s,
					arm.end.u + dz - arm.root.u,
				) <= reach[i]!,
		);
	// The way it is off the nearest of them already (level): out that way
	// if it is near enough as short as any other.
	const g = them[0]!;
	const b0 = pts[0]!;
	let px = b0.x - (g.ball.a.x + g.ball.b.x) / 2;
	let py = b0.y - (g.ball.a.y + g.ball.b.y) / 2;
	const pn = Math.hypot(px, py);
	[px, py] = pn > 1e-6 ? [px / pn, py / pn] : g.back;
	// Every way round, level: the least far that is clear of them all and
	// in his reach.
	let best: [number, number, number] | undefined;
	let bestCost = Infinity;
	for (let w = 0; w < WAYS; w++) {
		const a = (w * Math.PI * 2) / WAYS;
		const ux = Math.cos(a);
		const uy = Math.sin(a);
		const cost = 1 + KEEP_TURN * (1 - (ux * px + uy * py));
		let lo = 0;
		let hi = -1;
		for (let i = 1; i <= LOOKS; i++) {
			const k = (KEEP_MOST * i) / LOOKS;
			if (k * cost >= bestCost || !fits(ux * k, uy * k, 0)) {
				break;
			}
			if (clear(ux * k, uy * k, 0)) {
				hi = k;
				break;
			}
			lo = k;
		}
		if (hi < 0) {
			continue;
		}
		for (let i = 0; i < NARROW; i++) {
			const m = (lo + hi) / 2;
			if (clear(ux * m, uy * m, 0)) {
				hi = m;
			} else {
				lo = m;
			}
		}
		if (hi * cost < bestCost) {
			bestCost = hi * cost;
			best = [ux * hi, uy * hi, 0];
		}
	}
	if (!best) {
		return undefined;
	}
	const [dx, dy, dz] = best;
	// (A step past where it comes clear: kept to KEEP_STEP, it would be
	// back in him half the time.)
	const n = Math.hypot(dx, dy, dz) || 1;
	const out = 1 + KEEP_STEP / n;
	return [dx * out, dy * out, dz * out];
};
