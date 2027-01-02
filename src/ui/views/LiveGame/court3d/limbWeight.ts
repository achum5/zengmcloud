// A LIMB HAS WEIGHT. What a man on the floor is at is put together out of many
// things - himself as he learned to move, the game's own man, an arm kept off
// somebody, a hand out at a shot, the ball in his hands - and each is handed on
// to the next at a moment of its own. Where two of them have an arm or a leg in
// different places it went from the one to the other in a frame: a hand a foot
// and a half off sixty times a second is ninety feet a second, and no man's does
// that. His muscles can only change how his limb goes so much at a time.
//
// So the last thing done to him before he is drawn: where a bone of his is asked
// to change its way harder than any real man's does (BACK to LEG_ENDS, off film), it goes on
// as it was going, and comes over to where it is asked to be over the next tenth of
// a second and a bit, as a limb does. What is left of the change is kept (`off`)
// and dies away like a weight on a spring just stiff enough not to swing past
// (SPRING). All the rest of the time there is nothing left of any: he is as he was
// worked out to be, to the bit.
//
// By the way each bone of his back points and where each hand is from his shoulder, each foot
// from his hip, in the court's own frame: each bone is as long as it is, and his turning is
// no change of his arms. A hand on the ball or the iron, a foot on the floor, stays on it
// (see armOn). Looked at again only with him a frame on from the last (GAP): after a cut,
// or run back, he is as he is then.

import type { CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	handDribbles,
	holdOf,
	ironOn,
	type PlayerState,
	poseOf,
	toBody,
} from "./evaluate.ts";
import type { Torso } from "./bodyShape.ts";
import type { Pt3 } from "./geometry.ts";
import type { Body, Limb, Pose, Skeleton, V3 } from "./poses.ts";

// How much the way a bone points may change its going by from one frame to the next, a
// sixtieth of a second: about what it does on film one frame in ten to a hundred
// thousand. His back, across his shoulders, his neck, then each arm's three, each leg's
// three.
const FRAME = 1000 / 60;
const BACK = 0.028;
const SHOULDERS = 0.09;
const NECK = 0.045;
const ARM_HAND = 0.7;
const BONES = 15;
// (And each arm and leg once more, as it is kept off the others.)
const KEPT_LIMBS = 12;
// And his hand, from his shoulder, feet; and his elbow round the line between the two.
// (And an elbow folds 145 degrees at most: see handsOff.ts FOLDED. A knee, as his legs have
// it.)
const ARM_ENDS = [0.28, 0.12, ARM_HAND, 1.638, 1] as const;
// (His foot from his hip, and his knee, the same. That is 22 times what anything falls with:
// of all the frames men run, cut and land in, one in three hundred asked for more. What is
// left of a change dies away that much quicker too, last: he has to be on his feet in time.)
const LEG_ENDS = [0.2, 0.12, 0.9, 2, 1.5] as const;
// (His elbow no further off that line than this, feet, goes round as if it were: his arm is
// as good as straight.)
const STRAIGHT = 0.05;
// (A hand this much nearer his shoulder than his elbow folds, feet, is put out to there.)
const FOLDS_BY = 0.02;
// (The same pull over a longer frame bends it that much more; a shorter, less.)
const bendsIn = (ms: number): number => (ms / FRAME) * Math.sqrt(ms / FRAME);
// (Further apart than this, ms, they are not one frame and the next.)
const GAP = 60;
// How quick what is left of a change dies away (1/s): half of it gone in some 75 ms.
const SPRING = 22;
// (And so much quicker of a hand that is on the ball.)
const ON_IT = 2;
// (Nothing left of one, in all it is worth.)
const NONE = 1e-7;

// What is kept of each bone: where it pointed as he was drawn, how it went (a ms), what
// has been put off of its changes and how that goes (a s), whether any is (1), and last
// whether how it went is known yet (-1: no). And when that was, and how he was drawn then.
const KEPT = 16;
type Idle = {
	arm: Limb;
	c: number;
	s: number;
	// (And the frame before that, `ms` earlier.)
	ms: number;
	arm0?: Limb;
	c0: number;
	s0: number;
};
export type Weight = {
	now: number;
	// (How long since the last, ms: NaN, none to go on from.)
	ms: number;
	at: Float64Array;
	// (How free each hand was, right and left: see freeOf.)
	free: [number, number];
	drawn?: Skeleton;
	// (And how he had the ball.)
	held?: { sk: Skeleton; ball: V3 };
	// (His arms as they are kept off the others: when, and how.)
	kept: number;
	arms?: [Limb, Limb];
	// (His legs the same.)
	stands: number;
	legs?: [Limb, Limb];
	// (Each arm, each leg as it was last, with nothing to do: and the way he faced.)
	idle: (Idle | undefined)[];
	// (Where what each limb of his is on was from the top of it - the ball, or the ring,
	// from his right shoulder and his left, the floor from his hips: NaN, on nothing.)
	balls: Float64Array;
	// (And how far that has gone since: NaN, it is not on it.)
	went: Float64Array;
	stood?: { now: Stood; was: Stood | undefined };
	// (His legs as he is posed, out on the floor - see legsGo - and which way each was off
	// whose, by whom: now, and the last frame.)
	step?: Twice;
	// (How quick they go, then: his right one and his left, as posed and as drawn.)
	paces?: readonly [Float64Array, Float64Array, Float64Array, Float64Array];
	offs?: Map<number, Twice>;
	// (How far his knees and his ankles are kept off the others' legs: see legsEased.)
	by?: Twice;
};
// (Numbers of him now, `t`, and as they were the frame before: `had` - none there.)
type Twice = {
	t: number;
	// (How long between the two, ms.)
	ms: number;
	now: Float64Array;
	was: Float64Array;
	had: boolean;
};
const twice = (on: Twice | undefined, t: number, n: number): Twice => {
	if (!on) {
		return {
			t,
			ms: 0,
			now: new Float64Array(n),
			was: new Float64Array(n),
			had: false,
		};
	}
	if (on.t !== t) {
		const { now, was } = on;
		on.ms = t - on.t;
		on.had = on.ms > 0 && on.ms < GAP;
		on.was = now;
		on.now = was;
		on.now.fill(0);
		if (!on.had) {
			on.was.fill(0);
		}
		on.t = t;
	}
	return on;
};
const weights = new WeakMap<CourtTimeline, Map<number, Weight>>();
// (Told a man as he is worked out for the picture: at `t`.)
export const weightAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	ball?: Pt3,
	held = false,
): { of: Weight; t: number; ball?: Pt3; held?: boolean } => {
	let men = weights.get(tl);
	if (!men) {
		men = new Map();
		weights.set(tl, men);
	}
	let of = men.get(pid);
	if (!of) {
		of = {
			now: Number.NaN,
			ms: Number.NaN,
			at: new Float64Array((BONES + KEPT_LIMBS) * KEPT),
			free: [1, 1],
			kept: Number.NaN,
			stands: Number.NaN,
			idle: [undefined, undefined, undefined, undefined],
			balls: new Float64Array(4 * 3).fill(Number.NaN),
			went: new Float64Array(4 * 3).fill(Number.NaN),
		};
		men.set(pid, of);
	}
	return { of, t, ball, held };
};

type Going = { x: number; y: number; z: number };
// Where something of him is now (`x`, `y`, `z`), a frame of `ms` on from the last:
// what is left of its changes taken on, in K from `o` + 6 - whether any is. `most` is
// how hard it may be bent; `gone` how far what it is on went since, if it is on anything
// (then to stay on that is as good as to go on as it was), `quick` how much quicker than
// SPRING what is left dies away.
const weighOn = (
	K: Float64Array,
	o: number,
	x: number,
	y: number,
	z: number,
	ms: number,
	most: number,
	gone?: Going,
	quick = 1,
): boolean => {
	if (!(ms > 0)) {
		// (The first of him here.)
		K.fill(0, o, o + KEPT);
		K[o] = x;
		K[o + 1] = y;
		K[o + 2] = z;
		// (How it goes: not known till the next.)
		K[o + 15] = -1;
		return false;
	}
	const first = K[o + 15]! < 0;
	const dt = ms / 1000;
	let left = 0;
	if (K[o + 12] === 1) {
		// (What is left of what was put off, a frame on.)
		const spring = SPRING * quick;
		const w = spring * dt;
		const dies = 1 / (1 + w * (1 + w * (0.48 + 0.235 * w)));
		for (let i = o + 6; i < o + 9; i++) {
			const goes = (K[i + 3]! + spring * K[i]!) * dt;
			K[i + 3] = (K[i + 3]! - spring * goes) * dies;
			K[i] = (K[i]! + goes) * dies;
			left += K[i]! * K[i]! + (K[i + 3]! * dt) ** 2;
		}
		if (left < NONE) {
			K.fill(0, o + 6, o + 13);
			left = 0;
		}
	}
	const dx = x + K[o + 6]! - K[o]!;
	const dy = y + K[o + 7]! - K[o + 1]!;
	const dz = z + K[o + 8]! - K[o + 2]!;
	let ex = dx - K[o + 3]! * ms;
	let ey = dy - K[o + 4]! * ms;
	let ez = dz - K[o + 5]! * ms;
	let much = Math.sqrt(ex * ex + ey * ey + ez * ez);
	if (gone && much > most) {
		// (Brought to a stop by what it is on, all the way or some of it: a foot by the
		// floor, a hand by the ball. Nothing stops it past that.)
		const wx = K[o + 3]! * ms - gone.x;
		const wy = K[o + 4]! * ms - gone.y;
		const wz = K[o + 5]! * ms - gone.z;
		const gx = dx - gone.x;
		const gy = dy - gone.y;
		const gz = dz - gone.z;
		const on = Math.max(
			0,
			Math.min(
				1,
				(gx * wx + gy * wy + gz * wz) /
					Math.max(1e-9, wx * wx + wy * wy + wz * wz),
			),
		);
		ex = gx - wx * on;
		ey = gy - wy * on;
		ez = gz - wz * on;
		much = Math.sqrt(ex * ex + ey * ey + ez * ez);
	}
	// (What is past what he can: put off.)
	const off = first || much <= most ? 0 : 1 - most / much;
	if (off > 0) {
		K[o + 6] = K[o + 6]! - ex * off;
		K[o + 7] = K[o + 7]! - ey * off;
		K[o + 8] = K[o + 8]! - ez * off;
		K[o + 9] = K[o + 9]! - (ex * off) / dt;
		K[o + 10] = K[o + 10]! - (ey * off) / dt;
		K[o + 11] = K[o + 11]! - (ez * off) / dt;
		K[o + 12] = 1;
		left = 1;
	}
	K[o] = x + K[o + 6]!;
	K[o + 1] = y + K[o + 7]!;
	K[o + 2] = z + K[o + 8]!;
	K[o + 3] = (dx - ex * off) / ms;
	K[o + 4] = (dy - ey * off) / ms;
	K[o + 5] = (dz - ez * off) / ms;
	K[o + 15] = 0;
	return left > 0;
};

// The bone from `a` to `b` of him: on `o` by what is left of its changes, written into
// OUT - whether any is. (`c`, `s`: the way he faces.)
const OUT = { f: 0, s: 0, u: 0 };
const boneOn = (
	K: Float64Array,
	o: number,
	a: V3,
	b: V3,
	c: number,
	s: number,
	ms: number,
	bends: number,
	quick = 1,
): boolean => {
	const f = b.f - a.f;
	const l = b.s - a.s;
	const u = b.u - a.u;
	const long = Math.sqrt(f * f + l * l + u * u);
	if (long < 1e-4) {
		return false;
	}
	const x = (f * c + l * s) / long;
	const y = (f * s - l * c) / long;
	const z = u / long;
	if (!weighOn(K, o, x, y, z, ms, bends * bendsIn(ms), undefined, quick)) {
		return false;
	}
	const px = x + K[o + 6]!;
	const py = y + K[o + 7]!;
	const pz = z + K[o + 8]!;
	const k = long / Math.max(1e-3, Math.sqrt(px * px + py * py + pz * pz));
	OUT.f = (px * c + py * s) * k;
	OUT.s = (px * s - py * c) * k;
	OUT.u = pz * k;
	return true;
};

// (How near the ball the middle of his hand is as it is on it, feet; and off it that
// much further.)
const ON_BALL = 0.7;
const OFF_BALL = 0.5;
// (Or in the air, on its way to him: he has to be there as it is.)
const COMES_IN = 1.5;
// (And how long it takes to be all on it, ms.)
const COMES_ON = 90;
// (Thrown down, as much on the iron as this it is the ring he has, not the ball.)
const IRON_HOLDS = 0.5;
const freeOf = (
	st: PlayerState,
	hand: "R" | "L",
	arm: Limb,
	ball: V3 | undefined,
	off: number,
): number => {
	let free = (1 - handDribbles(st, hand)) * (1 - ironOn(st, hand));
	if (ball && free > 0) {
		const tip = arm.tip ?? arm.end;
		const f = (arm.end.f + tip.f) / 2 - ball.f;
		const s = (arm.end.s + tip.s) / 2 - ball.s;
		const u = (arm.end.u + tip.u) / 2 - ball.u;
		free *= Math.max(
			0,
			Math.min(1, (Math.sqrt(f * f + s * s + u * u) - ON_BALL) / off),
		);
	}
	return free;
};

// AN ARM OF HIS: where his hand is from his shoulder, how far round the line between
// the two his elbow is, and how his hand points out of his wrist, each with a weight of
// its own. (Not bone by bone as a leg: his hand can be held where it is - on the ball -
// with his elbow coming over on its own, and never through that line to its other side.)
//
// A HAND ON THE BALL goes where the ball goes, however hard (`goes`: how far that is since
// the last frame, off his shoulder; `free` of 0): that is no change of its own. But put on
// it, or somewhere else on it, or off it in a frame, it comes over to there as it does to
// anywhere else, only quicker (ON_IT).
//
// (So with a hand on the ring, and a foot on the floor: that stays as he goes by over it. And
// a leg of his is the same as an arm: his foot from his hip, his knee, his toes.)
const armOn = (
	K: Float64Array,
	o: number,
	arm: Limb,
	c: number,
	s: number,
	ms: number,
	ends: readonly [number, number, number, number, number],
	free: number,
	by: V3,
	goes?: Going,
): Limb => {
	const { root, mid, end, tip } = arm;
	const wf = end.f - root.f;
	const wl = end.s - root.s;
	const wx = wf * c + wl * s;
	const wy = wf * s - wl * c;
	const wz = end.u - root.u;
	const ef = mid.f - root.f;
	const el = mid.s - root.s;
	const ex = ef * c + el * s;
	const ey = ef * s - el * c;
	const ez = mid.u - root.u;
	const far = Math.max(1e-4, Math.sqrt(wx * wx + wy * wy + wz * wz));
	const ax = wx / far;
	const ay = wy / far;
	const az = wz / far;
	// (Which way his elbow is off that line, and how far.)
	const up = ex * ax + ey * ay + ez * az;
	let px = ex - ax * up;
	let py = ey - ay * up;
	let pz = ez - az * up;
	let out = Math.sqrt(px * px + py * py + pz * pz);
	const per = 1 / Math.max(1e-4, out);
	px *= per;
	py *= per;
	pz *= per;

	// His hand.
	const quick = ends[4] + (ON_IT - 1) * (1 - free);
	const hand = weighOn(
		K,
		o,
		wx,
		wy,
		wz,
		ms,
		ends[0] * bendsIn(ms),
		goes,
		quick,
	);
	const palm =
		tip !== undefined &&
		boneOn(K, o + 2 * KEPT, end, tip, c, s, ms, ends[2], quick);
	// (On the ball it stays there, however his shoulder has gone.)
	const stays = free < 1 && (by.f !== 0 || by.s !== 0 || by.u !== 0);
	const upper = Math.sqrt(ex * ex + ey * ey + ez * ez);
	const fx = wx - ex;
	const fy = wy - ey;
	const fz = wz - ez;
	const fore = Math.sqrt(fx * fx + fy * fy + fz * fz);
	// (No nearer his shoulder than his elbow folds.)
	const least = Math.sqrt(
		Math.max(0, upper * upper + fore * fore - ends[3] * upper * fore),
	);
	const reaches = hand || stays || far < least - FOLDS_BY;
	// The line to where it is now, and the way his elbow is to be off that: the way off
	// the other carried over with it.
	let lx = ax;
	let ly = ay;
	let lz = az;
	let along = up;
	let long = far;
	if (reaches) {
		let tx = wx;
		let ty = wy;
		let tz = wz;
		if (hand) {
			tx += K[o + 6]!;
			ty += K[o + 7]!;
			tz += K[o + 8]!;
		}
		if (stays) {
			tx -= (by.f * c + by.s * s) * (1 - free);
			ty -= (by.f * s - by.s * c) * (1 - free);
			tz -= by.u * (1 - free);
		}
		const all = Math.max(1e-4, Math.sqrt(tx * tx + ty * ty + tz * tz));
		lx = tx / all;
		ly = ty / all;
		lz = tz / all;
		long = Math.max(
			least + 1e-4,
			Math.min(Math.max(far, (upper + fore) * 0.999), all),
		);
		const k =
			(px * lx + py * ly + pz * lz) /
			Math.max(0.05, 1 + ax * lx + ay * ly + az * lz);
		px -= (ax + lx) * k;
		py -= (ay + ly) * k;
		pz -= (az + lz) * k;
		const one = 1 / Math.max(1e-4, Math.sqrt(px * px + py * py + pz * pz));
		px *= one;
		py *= one;
		pz *= one;
		along = (upper * upper - fore * fore + long * long) / (2 * long);
		out = Math.sqrt(Math.max(0, upper * upper - along * along));
	}

	// His elbow: how far round that line it is to go from where it was drawn last (K from
	// `o` of the next: the way it was off it, and then how it goes round).
	const E = o + KEPT;
	let turn = 0;
	if (ms > 0) {
		const k = K[E]! * lx + K[E + 1]! * ly + K[E + 2]! * lz;
		const qx = K[E]! - lx * k;
		const qy = K[E + 1]! - ly * k;
		const qz = K[E + 2]! - lz * k;
		turn = Math.atan2(
			lx * (qy * pz - qz * py) +
				ly * (qz * px - qx * pz) +
				lz * (qx * py - qy * px),
			qx * px + qy * py + qz * pz,
		);
	}
	const swings = swungOn(K, E + 6, E + KEPT - 1, turn, ms, out, ends[1]);
	if (swings !== 0) {
		const cr = Math.cos(swings);
		const sr = Math.sin(swings);
		const x = px * cr + (ly * pz - lz * py) * sr;
		const y = py * cr + (lz * px - lx * pz) * sr;
		pz = pz * cr + (lx * py - ly * px) * sr;
		px = x;
		py = y;
	}
	K[E] = px;
	K[E + 1] = py;
	K[E + 2] = pz;
	if (!reaches && !palm && swings === 0) {
		return movedBy(arm, by);
	}
	const it = movedBy({ ...arm }, by);
	if (reaches || swings !== 0) {
		const put = (x: number, y: number, z: number): V3 => ({
			f: it.root.f + x * c + y * s,
			s: it.root.s + x * s - y * c,
			u: it.root.u + z,
		});
		it.mid = put(
			lx * along + px * out,
			ly * along + py * out,
			lz * along + pz * out,
		);
		if (reaches) {
			it.end = put(lx * long, ly * long, lz * long);
		}
	}
	if (tip) {
		const on = palm
			? OUT
			: { f: tip.f - end.f, s: tip.s - end.s, u: tip.u - end.u };
		it.tip = {
			f: it.end.f + on.f,
			s: it.end.s + on.s,
			u: it.end.u + on.u,
		};
	}
	return it;
};
// (The same weight for one angle: `turn` more of it, from where it was drawn, to where it is
// to be. K from `o`: how fast it goes, what is left of its changes and how that goes;
// `flag` as in weighOn. Judged by how far his elbow goes round with it, `out` off the line.)
const swungOn = (
	K: Float64Array,
	o: number,
	flag: number,
	turn: number,
	ms: number,
	out: number,
	elbow: number,
): number => {
	if (!(ms > 0)) {
		K.fill(0, o, flag);
		K[flag] = -1;
		return 0;
	}
	if (K[flag]! < 0) {
		K[o] = turn / ms;
		K[flag] = 0;
		return 0;
	}
	const dt = ms / 1000;
	const had = K[o + 1] !== 0 || K[o + 2] !== 0;
	if (had) {
		const w = SPRING * dt;
		const dies = 1 / (1 + w * (1 + w * (0.48 + 0.235 * w)));
		const goes = (K[o + 2]! + SPRING * K[o + 1]!) * dt;
		K[o + 2] = (K[o + 2]! - SPRING * goes) * dies;
		K[o + 1] = (K[o + 1]! + goes) * dies;
	}
	const went = had ? halfRound(turn + K[o + 1]!) : turn;
	const e = went - K[o]! * ms;
	const most = (elbow * bendsIn(ms)) / Math.max(STRAIGHT, out);
	const off = Math.abs(e) <= most ? 0 : e - Math.sign(e) * most;
	K[o] = (went - off) / ms;
	if (!had && off === 0) {
		return 0;
	}
	K[o + 1] = halfRound(went - off - turn);
	K[o + 2] = K[o + 2]! - off / dt;
	if (Math.abs(K[o + 1]!) + Math.abs(K[o + 2]! * dt) < 1e-4) {
		K[o + 1] = 0;
		K[o + 2] = 0;
	}
	return K[o + 1]!;
};
// (Never more than half way round: there, the other way is as short.)
const halfRound = (a: number): number =>
	a - 2 * Math.PI * Math.round(a / (2 * Math.PI));
const movedBy = (a: Limb, { f, s, u }: V3): Limb => {
	if (f === 0 && s === 0 && u === 0) {
		return a;
	}
	const by = (p: V3): V3 => ({ f: p.f + f, s: p.s + s, u: p.u + u });
	const out: Limb = {
		...a,
		root: by(a.root),
		mid: by(a.mid),
		end: by(a.end),
	};
	if (a.tip) {
		out.tip = by(a.tip);
	}
	return out;
};

const STILL: V3 = { f: 0, s: 0, u: 0 };
const NOWHERE: Pt3 = { x: 0, y: 0, z: 0 };
const WENT: Going = { x: 0, y: 0, z: 0 };
const wentBy = (of: Weight, i: number): Going | undefined => {
	const x = of.went[i * 3]!;
	if (Number.isNaN(x)) {
		return undefined;
	}
	WENT.x = x;
	WENT.y = of.went[i * 3 + 1]!;
	WENT.z = of.went[i * 3 + 2]!;
	return WENT;
};
// (How far what limb `i` is on, `at` now, has gone from the top of it since the last frame.)
const restWent = (
	of: Weight,
	i: number,
	root: V3,
	at: V3 | undefined,
	c: number,
	s: number,
	ms: number,
): void => {
	const B = of.balls;
	const o = i * 3;
	const f = at ? at.f - root.f : Number.NaN;
	const l = at ? at.s - root.s : Number.NaN;
	const x = f * c + l * s;
	const y = f * s - l * c;
	const z = at ? at.u - root.u : Number.NaN;
	const on = ms > 0;
	of.went[o] = on ? x - B[o]! : Number.NaN;
	of.went[o + 1] = y - B[o + 1]!;
	of.went[o + 2] = z - B[o + 2]!;
	B[o] = x;
	B[o + 1] = y;
	B[o + 2] = z;
};
const weighted = (sk: Skeleton, st: PlayerState, ball?: V3): Skeleton => {
	const { of, t } = st.weight!;
	const ms = t - of.now;
	const next = ms > 0 && ms < GAP ? ms : Number.NaN;
	const K = of.at;
	of.now = t;
	of.ms = next;
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const on = (i: number, a: V3, b: V3, bends: number) =>
		boneOn(K, i * KEPT, a, b, c, s, next, bends);
	const { ball: seen, held: has } = st.weight!;
	const near = seen && toBody(st, seen);
	const air = has ? undefined : near;
	// (The ring and the floor stay where they are, whichever way he goes.)
	const still = toBody(st, NOWHERE);
	// (His back first, all there is on it gone with it; his shoulders round or over.)
	let { chest } = sk;
	let [f, l, u] = [0, 0, 0];
	if (on(0, sk.pelvis, chest, BACK)) {
		f = sk.pelvis.f + OUT.f - chest.f;
		l = sk.pelvis.s + OUT.s - chest.s;
		u = sk.pelvis.u + OUT.u - chest.u;
		chest = { f: chest.f + f, s: chest.s + l, u: chest.u + u };
	}
	let { head } = sk;
	if (on(1, sk.chest, head, NECK)) {
		head = { f: chest.f + OUT.f, s: chest.s + OUT.s, u: chest.u + OUT.u };
	} else if (chest !== sk.chest) {
		head = { f: head.f + f, s: head.s + l, u: head.u + u };
	}
	const [r0, l0] = [sk.armR.root, sk.armL.root];
	// (How far his left shoulder goes with that, his right as far the other way.)
	let [rf, rl, ru] = [0, 0, 0];
	if (on(2, r0, l0, SHOULDERS)) {
		rf = (OUT.f - (l0.f - r0.f)) / 2;
		rl = (OUT.s - (l0.s - r0.s)) / 2;
		ru = (OUT.u - (l0.u - r0.u)) / 2;
	}
	const arm = (a: Limb, hand: "R" | "L", o: number, side: 1 | -1) => {
		// (Off the ball at once, and on it a little at a time.)
		const i = side < 0 ? 0 : 1;
		const free = Math.max(
			freeOf(st, hand, a, ball ?? air, ball ? OFF_BALL : COMES_IN),
			next > 0 ? of.free[i]! - next / COMES_ON : 0,
		);
		of.free[i] = free;
		const on =
			(st.dunk?.grip ?? 0) > 0 || ironOn(st, hand) > IRON_HOLDS
				? still
				: (ball ?? near);
		restWent(of, i, a.root, on, c, s, free < 1 ? next : Number.NaN);
		// (Where he holds it, his shoulders going with his back.)
		const by = { f: f + rf * side, s: l + rl * side, u: u + ru * side };
		return armOn(K, o * KEPT, a, c, s, next, ARM_ENDS, free, by, wentBy(of, i));
	};
	const armR = arm(sk.armR, "R", 3, -1);
	const armL = arm(sk.armL, "L", 6, 1);
	const leg = (l: Limb, o: number, i: number) => {
		restWent(of, i, l.root, still, c, s, next);
		return armOn(K, o * KEPT, l, c, s, next, LEG_ENDS, 1, STILL, wentBy(of, i));
	};
	const legR = leg(sk.legR, 9, 2);
	const legL = leg(sk.legL, 12, 3);
	of.drawn =
		chest === sk.chest &&
		head === sk.head &&
		armR === sk.armR &&
		armL === sk.armL &&
		legR === sk.legR &&
		legL === sk.legL
			? sk
			: { ...sk, chest, head, armR, armL, legR, legL };
	return of.drawn;
};

// HIS BONES AS HE IS POSED (see evaluate.ts armsDrawn), all of it with its weight: once a
// moment, for whatever keeps his arms and legs off the others and whatever draws him.
export const bonesOwn = (
	st: PlayerState,
	body: Body,
	q?: Pose,
	held?: { sk: Skeleton; ball: V3 },
): Skeleton => {
	const w = st.weight;
	if (!w) {
		return armsDrawn(st, body, q, held);
	}
	if (w.of.now === w.t && w.of.drawn) {
		return w.of.drawn;
	}
	const at = q ?? poseOf(st);
	const has =
		held ??
		(st.holding || st.grip !== undefined ? holdOf(st, body, at) : undefined);
	w.of.held = has;
	return weighted(
		armsDrawn(st, body, at, has),
		st,
		st.holding ? has?.ball : undefined,
	);
};

// How he has the ball, in his hands or just out of them, as his bones were worked out
// with it.
export const heldOwn = (
	st: PlayerState,
	body: Body,
	q: Pose,
): { sk: Skeleton; ball: V3 } | undefined => {
	if (!st.holding && st.grip === undefined) {
		return undefined;
	}
	const w = st.weight;
	return w && w.of.now === w.t && w.of.held ? w.of.held : holdOf(st, body, q);
};

// HIS ARMS AND HIS LEGS, KEPT OFF THE OTHERS (`sk`), with their weight: the whole of how each goes - his
// own way and what he is kept off by are two things at once, and each by itself could be as
// much as an arm does.
// (One nothing has moved has had all that done to it: see weighted. Only kept as it
// is, and as it was before, to go on from when something does.)
const KEPT_ENDS = [0.2, 0.12, ARM_HAND, 1.638, 1] as const;
// (Put where it is drawn in the end, `arm`, from where it is to be, `to`: it goes on from
// there. Held up there, it goes no further that way, and is not thrown back the other.)
const LINE = { x: 0, y: 0, z: 0, long: 0, px: 0, py: 0, pz: 0 };
const lineOf = ({ root, mid, end }: Limb, c: number, s: number): void => {
	const f = end.f - root.f;
	const l = end.s - root.s;
	const x = f * c + l * s;
	const y = f * s - l * c;
	const z = end.u - root.u;
	const long = Math.max(1e-4, Math.sqrt(x * x + y * y + z * z));
	LINE.x = x / long;
	LINE.y = y / long;
	LINE.z = z / long;
	LINE.long = long;
	const ef = mid.f - root.f;
	const el = mid.s - root.s;
	const ex = ef * c + el * s;
	const ey = ef * s - el * c;
	const ez = mid.u - root.u;
	const on = ex * LINE.x + ey * LINE.y + ez * LINE.z;
	const px = ex - LINE.x * on;
	const py = ey - LINE.y * on;
	const pz = ez - LINE.z * on;
	const out = Math.max(1e-4, Math.sqrt(px * px + py * py + pz * pz));
	LINE.px = px / out;
	LINE.py = py / out;
	LINE.pz = pz / out;
};
const armPut = (
	of: Weight,
	i: number,
	to: Limb,
	arm: Limb,
	c: number,
	s: number,
): void => {
	const K = of.at;
	const o = (BONES + 3 * i) * KEPT;
	const E = o + KEPT;
	lineOf(to, c, s);
	const tx = LINE.x * LINE.long;
	const ty = LINE.y * LINE.long;
	const tz = LINE.z * LINE.long;
	const { px: tpx, py: tpy, pz: tpz, x: ax, y: ay, z: az } = LINE;
	lineOf(arm, c, s);
	const { x: lx, y: ly, z: lz, long, px, py, pz } = LINE;
	const x = lx * long;
	const y = ly * long;
	const z = lz * long;
	const dx = x - K[o]!;
	const dy = y - K[o + 1]!;
	const dz = z - K[o + 2]!;
	const much = dx * dx + dy * dy + dz * dz;
	if (much > 1e-10) {
		if (of.ms > 0) {
			const goes = K[o + 3]! * dx + K[o + 4]! * dy + K[o + 5]! * dz;
			const by = Math.min(1 / of.ms, Math.max(0, -goes) / much);
			K[o + 3] = K[o + 3]! + dx * by;
			K[o + 4] = K[o + 4]! + dy * by;
			K[o + 5] = K[o + 5]! + dz * by;
		}
		K[o] = x;
		K[o + 1] = y;
		K[o + 2] = z;
		K[o + 6] = x - tx;
		K[o + 7] = y - ty;
		K[o + 8] = z - tz;
		K.fill(0, o + 9, o + 12);
		K[o + 12] = 1;
	}
	// (His elbow: how far round from the one way off to the other.)
	const round = (ax: number, ay: number, az: number): number => {
		const k = ax * lx + ay * ly + az * lz;
		const qx = ax - lx * k;
		const qy = ay - ly * k;
		const qz = az - lz * k;
		return Math.atan2(
			lx * (qy * pz - qz * py) +
				ly * (qz * px - qx * pz) +
				lz * (qx * py - qy * px),
			qx * px + qy * py + qz * pz,
		);
	};
	const on = round(K[E]!, K[E + 1]!, K[E + 2]!);
	if (Math.abs(on) > 1e-5) {
		if (of.ms > 0) {
			const v = K[E + 6]!;
			const more = on / of.ms;
			K[E + 6] =
				v * more >= 0 ? v : Math.abs(more) > Math.abs(v) ? 0 : v + more;
		}
		K[E] = px;
		K[E + 1] = py;
		K[E + 2] = pz;
		const k =
			(tpx * lx + tpy * ly + tpz * lz) /
			Math.max(0.05, 1 + ax * lx + ay * ly + az * lz);
		K[E + 7] = round(
			tpx - (ax + lx) * k,
			tpy - (ay + ly) * k,
			tpz - (az + lz) * k,
		);
		K[E + 8] = 0;
	}
};
// (From where it was as nothing moved it, and how it went.)
const goesOn = (of: Weight, i: number): void => {
	const had = of.idle[i];
	if (!had) {
		return;
	}
	of.idle[i] = undefined;
	const on = ({ arm, c, s }: Pick<Idle, "arm" | "c" | "s">, ms: number) =>
		armOn(
			of.at,
			(BONES + 3 * i) * KEPT,
			arm,
			c,
			s,
			ms,
			i < 2 ? KEPT_ENDS : LEG_ENDS,
			1,
			STILL,
		);
	const { arm0 } = had;
	if (arm0) {
		on({ arm: arm0, c: had.c0, s: had.s0 }, Number.NaN);
	}
	on(had, arm0 ? had.ms : Number.NaN);
};
// (His right arm, his left one, his right leg, his left one.)
const limbKept = (
	of: Weight,
	i: number,
	arm: Limb,
	c: number,
	s: number,
	ms: number,
): Limb => {
	const K = of.at;
	const o = (BONES + 3 * i) * KEPT;
	const had = of.idle[i];
	const was = of.drawn;
	const own =
		i === 0 ? was?.armR : i === 1 ? was?.armL : i === 2 ? was?.legR : was?.legL;
	if (
		arm === own &&
		(!(ms > 0) ||
			had ||
			(K[o + 12] === 0 &&
				K[o + KEPT + 7] === 0 &&
				K[o + KEPT + 8] === 0 &&
				K[o + 2 * KEPT + 12] === 0))
	) {
		if (had) {
			had.arm0 = ms > 0 ? had.arm : undefined;
			had.c0 = had.c;
			had.s0 = had.s;
			had.arm = arm;
			had.c = c;
			had.s = s;
			had.ms = ms;
		} else {
			of.idle[i] = { arm, c, s, ms, arm0: undefined, c0: c, s0: s };
		}
		return arm;
	}
	goesOn(of, i);
	return armOn(
		K,
		o,
		arm,
		c,
		s,
		ms,
		i < 2 ? KEPT_ENDS : LEG_ENDS,
		i < 2 ? of.free[i]! : 1,
		STILL,
		wentBy(of, i),
	);
};
export const armsKept = (sk: Skeleton, st: PlayerState): Skeleton => {
	if (!st.weight) {
		return sk;
	}
	const { of, t } = st.weight;
	if (of.now !== t) {
		return sk;
	}
	if (of.kept !== t || !of.arms) {
		const ms = t - of.kept === of.ms ? of.ms : Number.NaN;
		const [c, s] = [Math.cos(st.yaw), Math.sin(st.yaw)];
		of.arms = [
			limbKept(of, 0, sk.armR, c, s, ms),
			limbKept(of, 1, sk.armL, c, s, ms),
		];
		of.kept = t;
	}
	const [armR, armL] = of.arms;
	return armR === sk.armR && armL === sk.armL ? sk : { ...sk, armR, armL };
};

export const legsKept = (sk: Skeleton, st: PlayerState): Skeleton => {
	if (!st.weight) {
		return sk;
	}
	const { of, t } = st.weight;
	if (of.now !== t) {
		return sk;
	}
	if (of.stands !== t || !of.legs) {
		const ms = t - of.stands === of.ms ? of.ms : Number.NaN;
		const [c, s] = [Math.cos(st.yaw), Math.sin(st.yaw)];
		of.legs = [
			limbKept(of, 2, sk.legR, c, s, ms),
			limbKept(of, 3, sk.legL, c, s, ms),
		];
		of.stands = t;
	}
	const [legR, legL] = of.legs;
	return legR === sk.legR && legL === sk.legL ? sk : { ...sk, legR, legL };
};

// HOW QUICK HIS LEGS GO over the floor, his right one's and then his left one's hip, knee,
// ankle and toes (feet a second, x and y each): from where they are (`at`) and were the
// last frame. None, and it was not the one before this. (Written over each time.)
export const legsGo = (
	{ of, t }: { of: Weight; t: number },
	at: readonly [readonly Pt3[], readonly Pt3[]],
): NonNullable<Weight["paces"]> => {
	const step = (of.step = twice(of.step, t, 16));
	const out = (of.paces ??= [
		new Float64Array(8),
		new Float64Array(8),
		new Float64Array(8),
		new Float64Array(8),
	]);
	const { now, was, ms, had } = step;
	for (let leg: 0 | 1 = 0; leg < 2; leg++) {
		for (let i = 0; i < 4; i++) {
			const p = at[leg]![i]!;
			const o = leg * 8 + i * 2;
			now[o] = p.x;
			now[o + 1] = p.y;
			out[leg]![i * 2] = had ? ((p.x - was[o]!) * 1000) / ms : 0;
			out[leg]![i * 2 + 1] = had ? ((p.y - was[o + 1]!) * 1000) / ms : 0;
		}
	}
	return out;
};
// (Which way each leg of his is off each of that man's, as the two are posed and then as
// they are drawn: see legsApart.ts.)
export const legsWere = (
	{ of, t }: { of: Weight; t: number },
	pid: number,
): Twice => {
	of.offs ??= new Map();
	const on = twice(of.offs.get(pid), t, 24);
	of.offs.set(pid, on);
	return on;
};

// (A LEG IS LED OFF ANOTHER, AND LET BACK, A LITTLE AT A TIME: no more at once than this,
// feet a frame of a 60th. All of it on in one and gone the next, as the two touch and
// don't, threw the leg there and back.)
const EASED = 0.12;
export const legsEased = (
	{ of, t }: { of: Weight; t: number },
	right: [number, number, number, number],
	left: [number, number, number, number],
	size: number,
): void => {
	const { now, was, ms, had } = (of.by = twice(of.by, t, 8));
	const most = (EASED * size * ms * 60) / 1000;
	for (let o = 0; o < 8; o += 2) {
		const by = o < 4 ? right : left;
		const k = o % 4;
		if (had) {
			const x = by[k]! - was[o]!;
			const y = by[k + 1]! - was[o + 1]!;
			const far = Math.sqrt(x * x + y * y);
			if (far > most) {
				by[k] = was[o]! + (x * most) / far;
				by[k + 1] = was[o + 1]! + (y * most) / far;
			}
		}
		now[o] = by[k]!;
		now[o + 1] = by[k + 1]!;
	}
};

// AND OUT OF WHOEVER HE IS IN THERE (see handsOff.ts outOfThem). Its weight takes an arm
// of his through a man as through nothing: it is stopped by him. So, last, the arm as it
// is now (`arm`) is where the man leaves it, `by` that (feet) further - and
// that is where it goes on from, and how it goes.
export const armsNow = ({
	of,
	t,
}: {
	of: Weight;
	t: number;
}): [Limb, Limb] | undefined => (of.kept === t ? of.arms : undefined);
export const armStopped = (
	of: Weight,
	i: 0 | 1,
	to: Limb,
	arm: Limb,
	st: { yaw: number },
): void => {
	goesOn(of, i);
	of.arms![i] = arm;
	armPut(of, i, to, arm, Math.cos(st.yaw), Math.sin(st.yaw));
};
// (And a leg of his, as armStopped.)
export const legStopped = (
	of: Weight,
	i: 0 | 1,
	to: Limb,
	leg: Limb,
	st: { yaw: number },
): void => {
	goesOn(of, 2 + i);
	of.legs![i] = leg;
	armPut(of, 2 + i, to, leg, Math.cos(st.yaw), Math.sin(st.yaw));
};
// (Where he stood, his arms and his body, near somebody: as he is now, and the last
// frame - none, if it was not the one before this.)
export type Stood = {
	t: number;
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw">;
	arms: [Limb, Limb];
	torso: Torso;
	// (How quick each elbow and hand went, feet a ms.)
	goes: [number, number, number, number];
};
const before = ({ now, was }: NonNullable<Weight["stood"]>, ms: number) =>
	was && now.t - was.t === ms ? was : undefined;
export const stoodAt = (
	{ of, t }: { of: Weight; t: number },
	st: PlayerState,
	torso: Torso,
): Stood | undefined => {
	const on = of.stood;
	// (The one before the last is this one's: nothing made anew a frame.)
	const now = on?.was ?? {
		t,
		st: { x: 0, y: 0, z: 0, yaw: 0 },
		arms: of.arms!,
		torso,
		goes: [0, 0, 0, 0],
	};
	now.t = t;
	now.st.x = st.x;
	now.st.y = st.y;
	now.st.z = st.z;
	now.st.yaw = st.yaw;
	now.arms = of.arms!;
	now.torso = torso;
	now.goes.fill(0);
	if (!on) {
		of.stood = { now, was: undefined };
		return undefined;
	}
	on.was = on.now;
	on.now = now;
	return before(on, of.ms);
};
// (Of another of them, looked at yet this moment or not.)
export const stoodBefore = ({
	of,
	t,
}: {
	of: Weight;
	t: number;
}): Torso | undefined => {
	const s = of.stood;
	return (s?.now.t === t ? before(s, of.ms) : s?.now)?.torso;
};
