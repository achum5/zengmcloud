// A LIMB HAS WEIGHT. What a man on the floor is at is put together out of many
// things - himself as he learned to move, the game's own man, an arm kept off
// somebody, a hand out at a shot, the ball in his hands - and each is handed on
// to the next at a moment of its own. Where two of them have an arm or a leg in
// different places it went from the one to the other in a frame: a hand a foot
// and a half off sixty times a second is ninety feet a second, and no man's does
// that. His muscles can only change how his limb goes so much at a time.
//
// So the last thing done to him before he is drawn: where a bone of his is asked
// to change its way harder than any real man's does (BACK to ELBOW, off film), it goes on
// as it was going, and comes over to where it is asked to be over the next tenth of
// a second and a bit, as a limb does. What is left of the change is kept (`off`)
// and dies away like a weight on a spring just stiff enough not to swing past
// (SPRING). All the rest of the time there is nothing left of any: he is as he was
// worked out to be, to the bit.
//
// By the way each bone points, in the court's own frame: it is as long as it is,
// and his turning is no change of his arms. Not a hand on the ball, nor on the iron:
// that stays where they are. Looked at again only with him a frame on from the last
// (GAP): after a cut, or run back, he is as he is then.

import type { CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	handDribbles,
	holdOf,
	type PlayerState,
	poseOf,
	toBody,
} from "./evaluate.ts";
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
const LEG = [0.45, 0.5, 0.9] as const;
const BONES = 15;
// (And how far each limb is kept off the others, his arms and then his legs: his elbow
// round and his hand, his knee and his foot.)
const OFFS = 8;
// (And each elbow once more, with his hand where that has it.)
const ROUNDS = 6;
// And his hand, from his shoulder, feet; and his elbow round the line between the two.
const WRIST = 0.28;
const ELBOW = 0.12;
// (His elbow no further off that line than this, feet, his arm is straight; from so far,
// it is bent.)
const STRAIGHT = 0.12;
const BENT = 0.24;
// (The same pull over a longer frame bends it that much more; a shorter, less.)
const bendsIn = (ms: number): number => (ms / FRAME) * Math.sqrt(ms / FRAME);
// (Further apart than this, ms, they are not one frame and the next.)
const GAP = 60;
// How quick what is left of a change dies away (1/s): half of it gone in some 75 ms.
const SPRING = 22;
// (Nothing left of one, in all it is worth.)
const NONE = 1e-7;

// What is kept of each bone: where it pointed as he was drawn, how it went (a ms), what
// has been put off of its changes and how that goes (a s), whether any is (1), and last
// whether how it went is known yet (-1: no). And when that was, and how he was drawn then.
const KEPT = 16;
type Idle = { arm: Limb; c: number; s: number; round: number };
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
	// (Each arm as it was last, with nothing to do: and the way he faced, and how fast
	// his elbow went round.)
	idle: [Idle | undefined, Idle | undefined];
	// (And how far each limb was kept off them: when, and how far.)
	offAt: [number, number, number, number];
	offs: Float64Array;
};
const weights = new WeakMap<CourtTimeline, Map<number, Weight>>();
// (Told a man as he is worked out for the picture: at `t`.)
export const weightAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	ball?: Pt3,
): { of: Weight; t: number; ball?: Pt3 } => {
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
			at: new Float64Array((BONES + OFFS + ROUNDS) * KEPT),
			free: [1, 1],
			kept: Number.NaN,
			idle: [undefined, undefined],
			offAt: [Number.NaN, Number.NaN, Number.NaN, Number.NaN],
			offs: new Float64Array(4 * 6),
		};
		men.set(pid, of);
	}
	return { of, t, ball };
};

// Where something of him is now (`x`, `y`, `z`), a frame of `ms` on from the last:
// what is left of its changes taken on, in K from `o` + 6 - whether any is. `most` is
// how hard it may be bent; `takes` how much of a change past that his weight takes up.
const weighOn = (
	K: Float64Array,
	o: number,
	x: number,
	y: number,
	z: number,
	ms: number,
	most: number,
	takes: number,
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
		const w = SPRING * dt;
		const dies = 1 / (1 + w * (1 + w * (0.48 + 0.235 * w)));
		for (let i = o + 6; i < o + 9; i++) {
			const goes = (K[i + 3]! + SPRING * K[i]!) * dt;
			K[i + 3] = (K[i + 3]! - SPRING * goes) * dies;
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
	const ex = dx - K[o + 3]! * ms;
	const ey = dy - K[o + 4]! * ms;
	const ez = dz - K[o + 5]! * ms;
	const much = Math.sqrt(ex * ex + ey * ey + ez * ez);
	// (What is past what he can: put off.)
	const off = first || much <= most ? 0 : (1 - most / much) * takes;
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
	takes = 1,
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
	if (!weighOn(K, o, x, y, z, ms, bends * bendsIn(ms), takes)) {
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

const limbOn = (
	K: Float64Array,
	o: number,
	l: Limb,
	c: number,
	s: number,
	ms: number,
	bends: readonly [number, number, number],
): Limb => {
	let on: Limb | undefined;
	// (How far what came before it has gone.)
	let f = 0;
	let side = 0;
	let u = 0;
	let from = l.root;
	for (let i = 0; i < 3; i++) {
		const to = i === 0 ? l.mid : i === 1 ? l.end : l.tip;
		if (!to) {
			break;
		}
		if (boneOn(K, o + i * KEPT, from, to, c, s, ms, bends[i]!)) {
			f += OUT.f - (to.f - from.f);
			side += OUT.s - (to.s - from.s);
			u += OUT.u - (to.u - from.u);
			on ??= { ...l };
		}
		if (on) {
			on[i === 0 ? "mid" : i === 1 ? "end" : "tip"] = {
				f: to.f + f,
				s: to.s + side,
				u: to.u + u,
			};
		}
		from = to;
	}
	return on ?? l;
};

// (How near the ball the middle of his hand is as it is on it, feet; and off it that
// much further.)
const ON_BALL = 0.7;
const OFF_BALL = 0.5;
// (Or in the air, on its way to him: he has to be there as it is.)
const COMES_IN = 1.5;
// (And how long it takes to be all on it, ms.)
const COMES_ON = 90;
// (What is left of a change gone that much quicker once it is, ms.)
const COMES_OVER = 30;
const freeOf = (
	st: PlayerState,
	hand: "R" | "L",
	arm: Limb,
	ball: V3 | undefined,
	off: number,
): number => {
	let free = (1 - handDribbles(st, hand)) * (1 - (st.dunk?.grip ?? 0));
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
// What his hand had left to go as it comes on the ball (`free` of 0) it goes at once.
const armOn = (
	K: Float64Array,
	o: number,
	arm: Limb,
	c: number,
	s: number,
	ms: number,
	free: number,
	by: V3,
	// (Only his elbow: his hand is where it is.)
	round = false,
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
	const out = Math.sqrt(px * px + py * py + pz * pz);
	const per = 1 / Math.max(1e-4, out);
	px *= per;
	py *= per;
	pz *= per;

	// His hand, and what it had left gone as it comes on the ball.
	const comes =
		ms > 0 && !round ? (1 - free) * Math.min(1, ms / COMES_OVER) : 0;
	if (comes > 0) {
		for (let i = o + 6; i < o + 12; i++) {
			K[i] = K[i]! * (1 - comes);
			K[i + 2 * KEPT] = K[i + 2 * KEPT]! * (1 - comes);
		}
	}
	const hand =
		!round && weighOn(K, o, wx, wy, wz, ms, WRIST * bendsIn(ms), free);

	// His elbow: how far round it has gone since the last, the line itself turned
	// (`o` of the next: that line and the way off it, and then how it goes round).
	const E = o + KEPT;
	const flag = E + KEPT - 1;
	let turn = 0;
	if (ms > 0) {
		const bx = K[E]!;
		const by = K[E + 1]!;
		const bz = K[E + 2]!;
		const k =
			(K[E + 3]! * ax + K[E + 4]! * ay + K[E + 5]! * az) /
			Math.max(0.05, 1 + bx * ax + by * ay + bz * az);
		const qx = K[E + 3]! - (bx + ax) * k;
		const qy = K[E + 4]! - (by + ay) * k;
		const qz = K[E + 5]! - (bz + az) * k;
		turn = Math.atan2(
			ax * (qy * pz - qz * py) +
				ay * (qz * px - qx * pz) +
				az * (qx * py - qy * px),
			qx * px + qy * py + qz * pz,
		);
	}
	K[E] = ax;
	K[E + 1] = ay;
	K[E + 2] = az;
	K[E + 3] = px;
	K[E + 4] = py;
	K[E + 5] = pz;
	const swings = swungOn(K, E + 6, flag, turn, ms, out);

	const palm =
		!round &&
		tip !== undefined &&
		boneOn(K, o + 2 * KEPT, end, tip, c, s, ms, ARM_HAND, free);
	// (On the ball it stays there, however his shoulder has gone.)
	const stays = !round && free < 1 && (by.f !== 0 || by.s !== 0 || by.u !== 0);
	if (!hand && !palm && !stays && swings === 0) {
		return movedBy(arm, by);
	}
	const it = movedBy({ ...arm }, by);
	const reaches = hand || stays;
	if (reaches || swings !== 0) {
		const w = [wx, wy, wz] as const;
		const way = [ax, ay, az] as const;
		const p = [px, py, pz] as const;
		const upper = Math.sqrt(ex * ex + ey * ey + ez * ez);
		const fore = Math.sqrt(
			(end.f - mid.f) ** 2 + (end.s - mid.s) ** 2 + (end.u - mid.u) ** 2,
		);
		const to: [number, number, number] = [w[0], w[1], w[2]];
		if (hand) {
			for (let i = 0; i < 3; i++) {
				to[i]! += K[o + 6 + i]!;
			}
		}
		if (stays) {
			const b = [by.f * c + by.s * s, by.f * s - by.s * c, by.u];
			for (let i = 0; i < 3; i++) {
				to[i]! -= b[i]! * (1 - free);
			}
		}
		const long = Math.max(1e-4, Math.sqrt(dot(to, to)));
		const goes = reaches
			? Math.max(
					Math.abs(upper - fore) + 1e-4,
					Math.min(Math.max(far, (upper + fore) * 0.999), long),
				)
			: far;
		const line: [number, number, number] = [
			to[0] / long,
			to[1] / long,
			to[2] / long,
		];
		// (The way off it carried over with it, then round.)
		const k = dot(p, line) / Math.max(0.05, 1 + dot(way, line));
		const q: [number, number, number] = [
			p[0] - (way[0] + line[0]) * k,
			p[1] - (way[1] + line[1]) * k,
			p[2] - (way[2] + line[2]) * k,
		];
		const [cr, sr] = [Math.cos(swings), Math.sin(swings)];
		const along = (upper * upper - fore * fore + goes * goes) / (2 * goes);
		const off = Math.sqrt(Math.max(0, upper * upper - along * along));
		const at = (i: number): number => {
			const [a, b] = [(i + 1) % 3, (i + 2) % 3];
			return (
				line[i]! * along +
				(q[i]! * cr + (line[a]! * q[b]! - line[b]! * q[a]!) * sr) * off
			);
		};
		const put = (x: number, y: number, z: number): V3 => ({
			f: it.root.f + x * c + y * s,
			s: it.root.s + x * s - y * c,
			u: it.root.u + z,
		});
		it.mid = put(at(0), at(1), at(2));
		if (reaches) {
			it.end = put(line[0] * goes, line[1] * goes, line[2] * goes);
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
const dot = (a: readonly number[], b: readonly number[]): number =>
	a[0]! * b[0]! + a[1]! * b[1]! + a[2]! * b[2]!;
// (The same weight for one angle, `turn` more of it now: how fast it goes, what is left
// of its changes and how that goes, the last change; `flag` as in weighOn. Judged by how
// far his elbow goes round with it, `out` off the line.)
const swungOn = (
	K: Float64Array,
	o: number,
	flag: number,
	turn: number,
	ms: number,
	out: number,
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
	const had = K[o + 1]!;
	// (His arm as good as straight, no elbow to speak of is off that line: none of this.)
	const bent = Math.max(0, Math.min(1, (out - STRAIGHT) / (BENT - STRAIGHT)));
	if (had !== 0 || K[o + 2] !== 0) {
		const w = SPRING * dt;
		const dies = 1 / (1 + w * (1 + w * (0.48 + 0.235 * w)));
		const goes = (K[o + 2]! + SPRING * had) * dt;
		K[o + 2] = (K[o + 2]! - SPRING * goes) * dies * bent;
		K[o + 1] = (had + goes) * dies * bent;
	}
	const went = turn + K[o + 1]! - had;
	const ex = went - K[o]! * ms;
	const most = (ELBOW * bendsIn(ms)) / Math.max(1e-3, out);
	const off = Math.abs(ex) <= most ? 0 : (ex - Math.sign(ex) * most) * bent;
	if (off !== 0) {
		// (Never more than half way round of it: there, the other way is as short.)
		const all = K[o + 1]! - off;
		K[o + 1] = all - 2 * Math.PI * Math.round(all / (2 * Math.PI));
		K[o + 2] = K[o + 2]! - off / dt;
	}
	K[o] = (went - off) / ms;
	if (Math.abs(K[o + 1]!) + Math.abs(K[o + 2]! * dt) < 1e-4) {
		K[o + 1] = 0;
		K[o + 2] = 0;
		return 0;
	}
	return K[o + 1]!;
};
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
	const air = st.weight!.ball && toBody(st, st.weight!.ball);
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
		// (Where he holds it, his shoulders going with his back.)
		const by = { f: f + rf * side, s: l + rl * side, u: u + ru * side };
		return armOn(K, o * KEPT, a, c, s, next, free, by);
	};
	const armR = arm(sk.armR, "R", 3, -1);
	const armL = arm(sk.armL, "L", 6, 1);
	const legR = limbOn(K, 9 * KEPT, sk.legR, c, s, next, LEG);
	const legL = limbOn(K, 12 * KEPT, sk.legL, c, s, next, LEG);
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

// HOW FAR A LIMB OF HIS IS KEPT OFF THE OTHERS (`v`, feet: see handsOff.ts; `i`: his arms,
// his legs, the right one first), with its weight too: written into `v`. As much as
// `clear` lets it (1: all): what would have him back in somebody, he goes out of at once.
export const offOn = (
	{ of, t }: { of: Weight; t: number },
	i: 0 | 1 | 2 | 3,
	v: number[],
	clear?: (v: readonly number[]) => number,
): void => {
	if (of.offAt[i] !== t) {
		of.offAt[i] = t;
		offNow(of, i, v, clear);
		for (let k = 0; k < 6; k++) {
			of.offs[i * 6 + k] = v[k]!;
		}
		return;
	}
	// (Asked of the same moment again: as it was.)
	for (let k = 0; k < 6; k++) {
		v[k] = of.offs[i * 6 + k]!;
	}
};
// (Nothing keeps it off them now: nor is anything left of when it did?)
export const offRests = (
	{ of, t }: { of: Weight; t: number },
	i: 0 | 1 | 2 | 3,
): boolean => {
	if (of.offAt[i] === t) {
		return false;
	}
	const K = of.at;
	const from = (BONES + 2 * i) * KEPT;
	if (!(of.ms > 0) || K[from + 15] !== 0 || K[from + KEPT + 15] !== 0) {
		return false;
	}
	for (const o of [from, from + KEPT]) {
		for (let k = o; k < o + 13; k++) {
			if (K[k] !== 0) {
				return false;
			}
		}
	}
	of.offAt[i] = t;
	of.offs.fill(0, i * 6, i * 6 + 6);
	return true;
};
const offNow = (
	of: Weight,
	i: 0 | 1 | 2 | 3,
	v: number[],
	clear?: (v: readonly number[]) => number,
): void => {
	const K = of.at;
	const o = (BONES + 2 * i) * KEPT;
	const most = WRIST * bendsIn(of.ms);
	const round = weighOn(K, o, v[0]!, v[1]!, v[2]!, of.ms, most, 1);
	const hand = weighOn(K, o + KEPT, v[3]!, v[4]!, v[5]!, of.ms, most, 1);
	if (!round && !hand) {
		return;
	}
	const has = v.map((x, k) => x + K[o + (k < 3 ? 6 + k : KEPT + 3 + k)]!);
	const w = clear ? clear(has) : 1;
	for (let k = 0; k < 6; k++) {
		v[k] = v[k]! + (has[k]! - v[k]!) * w;
	}
	if (w < 1) {
		for (const at of [o, o + KEPT]) {
			for (let k = at; k < at + 3; k++) {
				// (And so he is there already, and was on his way there.)
				const gone = K[k + 6]! * (1 - w);
				K[k] = K[k]! - gone;
				K[k + 3] = K[k + 3]! - gone / of.ms;
				K[k + 6] = K[k + 6]! * w;
				K[k + 9] = K[k + 9]! * w;
			}
		}
	}
};

// HIS ELBOWS, HIS HANDS KEPT OFF THE OTHERS (`sk`): a hand gone by his shoulder from the
// one side of it to the other has his elbow over on the other side too, and that takes
// him as long as any other way there.
// (An arm nothing has moved has had all that done to it: see weighted. Only kept as it
// is, to go on from when something does.)
const NOWHERE: V3 = { f: 0, s: 0, u: 0 };
const elbowOn = (
	of: Weight,
	i: 0 | 1,
	arm: Limb,
	c: number,
	s: number,
	ms: number,
): Limb => {
	const K = of.at;
	const o = (BONES + OFFS + 3 * i) * KEPT;
	const E = o + KEPT;
	const had = of.idle[i];
	const own = i === 0 ? of.drawn?.armR : of.drawn?.armL;
	if (arm === own && (!(ms > 0) || had || (K[E + 7] === 0 && K[E + 8] === 0))) {
		of.idle[i] = { arm, c, s, round: K[(3 + 3 * i + 1) * KEPT + 6]! };
		return arm;
	}
	if (had) {
		of.idle[i] = undefined;
		if (ms > 0) {
			// (Where his elbow was, and how it went.)
			armOn(K, o, had.arm, had.c, had.s, Number.NaN, 0, NOWHERE, true);
			K[E + 6] = had.round;
			K[E + KEPT - 1] = 0;
		}
	}
	return armOn(K, o, arm, c, s, ms, 0, NOWHERE, true);
};
export const elbowsOn = (sk: Skeleton, st: PlayerState): Skeleton => {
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
			elbowOn(of, 0, sk.armR, c, s, ms),
			elbowOn(of, 1, sk.armL, c, s, ms),
		];
		of.kept = t;
	}
	const [armR, armL] = of.arms;
	return armR === sk.armR && armL === sk.armL ? sk : { ...sk, armR, armL };
};
