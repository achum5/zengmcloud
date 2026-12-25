import { nearest, NEAR } from "./armsApart.ts";
import type { Pt3 } from "./geometry.ts";
import type { Limb, V3 } from "./poses.ts";

// TWO MEN'S LEGS, OFF EACH OTHER. Their feet come down where there is room for
// them (see possession/legRoom.ts), planned from where their hips will be, near
// enough; as they are drawn, a knee swinging through still went through the
// thigh of the man it was going by, a foot through his shin. So, last, wherever
// two men's legs are in each other as they are at the moment, both give, each
// off the other man the way he stands from him: a leg in the air goes round
// (its knee and its foot, from his hip), one stood on lets its knee go aside a
// little - its foot is down, and stays there.
//
// The way is the one from man to man, so it is the same way all the while two
// go by each other. A leg all the way over on the far side of the other's has no
// way back but through it, and is let be (see THROUGH).

// So big round, at a man's hip, his knee, his ankle and his toes (feet, on a man
// of 7.06: see possession/legRoom.ts HALF_THICK).
export const ROUND = [0.325, 0.22, 0.14, 0.13] as const;
// (Pressed together this much: flesh gives, and shorts.)
const GIVE = 0.05;
// (Past the middle of the other's this share of the two of them together, none
// of it: all of it, up to the middle.)
const THROUGH = 0.4;
// A LEG GOES ASIDE AS THE OTHER COMES BY, not when the two touch: one still short
// of the other, before or behind it, is on its way out of its way already - as far
// short as it may be and no nearer counts for this much of it, and into that and
// out of it eased over this share of the two of them together.
const BEFORE = 0.7;
const EASED = 0.35;
// AND ONLY AS FAR AS A LEG CAN in the time the other takes to go by. A foot
// swings through at twenty feet a second and more, past a shin in a frame or two:
// thrown aside for that and back again, it was a knee jerked a hand's breadth out
// in one frame, where nobody's legs could have gone. (Feet a second, each second.)
const GIVES_WAY = 4000;
// How far aside, that way, a piece of a leg goes for another: `on` of the way
// off it already, `by` past it (before it, behind it, over it), the two `R`
// thick between them, going by each other at `v` feet a second.
const aside = (
	R: number,
	on: number,
	by: number,
	through: number,
	v: number,
) => {
	const short = R - (by * by) / R - on;
	const soft = R * EASED;
	const far =
		(short <= -soft
			? 0
			: short >= soft
				? short
				: ((short + soft) * (short + soft)) / (4 * soft)) *
		smooth01(1 + on / (through * R));
	if (v <= 0) {
		return far;
	}
	const most = (GIVES_WAY / 2) * (R / v) * (R / v);
	return far / Math.sqrt(1 + (far / most) * (far / most));
};
// (His hip gives nothing: a touch near it moves his knee as one this far down
// his thigh would.)
const NEAR_HIP = 0.45;
// (A knee over a foot that is down, against one in the air.)
const STOOD = 0.6;
// (No further than this, his knee stood on it and his leg in the air: feet.)
const MOST = [0.22, 0.5] as const;

type LegAt = readonly [Pt3, Pt3, Pt3, Pt3];
export type LegHere = {
	// His hip, knee, ankle and toes (the floor's frame): as he is posed, and as
	// far as it has gone from there.
	was: LegAt;
	at: LegAt;
	size: number;
	// How much of it is in the air (0 to 1), and how quick its foot goes over the
	// floor (feet a second).
	free: number;
	v?: readonly [number, number];
	// How far his knee and his ankle go across the floor, worked out here
	// (x, y, x, y).
	by: [number, number, number, number];
};

const smooth01 = (x: number) => {
	const k = Math.max(0, Math.min(1, x));
	return k * k * (3 - 2 * k);
};

// (How easily a leg gives `k` of the way along piece `i` of it - his thigh, his
// shin, his foot.)
const gives = (i: number, k: number, free: number) => {
	const knee = free + (1 - free) * STOOD;
	return i === 0
		? Math.max(k, NEAR_HIP) ** 2 * knee
		: i === 1
			? (1 - k) ** 2 * knee + k * free
			: free;
};

// (How quick the one's foot goes by the other's.)
const NONE = [0, 0] as const;
const speedBy = (a: LegHere, b: LegHere) => {
	const [ax, ay] = a.v ?? NONE;
	const [bx, by] = b.v ?? NONE;
	return Math.hypot(ax - bx, ay - by);
};

// (How far each leg of the two men goes, knee and ankle, for what of it is
// deepest in the other's.)
const far = new Float64Array(8);
// (`by`, so far along piece `i` of a leg: how far its knee goes for it, and its
// ankle.)
const kneeFor = (i: number, k: number, by: number, free: number) =>
	Math.min(
		MOST[0] + (MOST[1] - MOST[0]) * free,
		i === 0
			? by / Math.max(k, NEAR_HIP)
			: i === 1
				? by / Math.max(0.4, 1 - k + k * free)
				: by * 0.6 * free,
	);
const ankleFor = (i: number, k: number, by: number, free: number) =>
	(i === 2
		? Math.min(MOST[0] + (MOST[1] - MOST[0]) * free, by)
		: kneeFor(i, k, by, free)) * free;
const asked = (leg: number, i: number, k: number, by: number, free: number) => {
	far[leg * 2] = Math.max(far[leg * 2]!, kneeFor(i, k, by, free));
	far[leg * 2 + 1] = Math.max(far[leg * 2 + 1]!, ankleFor(i, k, by, free));
};

// One man's legs (right and left) and another's: how far each goes, added to
// each. (dx, dy): from the second to the first, a foot long. Said back: whether
// they were in each other.
export const legsApart = (
	a: readonly [LegHere, LegHere],
	b: readonly [LegHere, LegHere],
	dx: number,
	dy: number,
): boolean => {
	far.fill(0);
	let any = false;
	for (let m = 0; m < 2; m++) {
		const A = a[m]!;
		for (let n = 0; n < 2; n++) {
			const B = b[n]!;
			// (Nowhere near each other.)
			const kx = A.at[1].x - B.at[1].x;
			const ky = A.at[1].y - B.at[1].y;
			if (kx * kx + ky * ky > 9) {
				continue;
			}
			const v = speedBy(A, B);
			for (let i = 0; i < 3; i++) {
				for (let j = 0; j < 3; j++) {
					nearest(A.at[i]!, A.at[i + 1]!, B.at[j]!, B.at[j + 1]!);
					const { s, t, x, y, z } = NEAR;
					const R =
						(ROUND[i]! + (ROUND[i + 1]! - ROUND[i]!) * s) * A.size +
						(ROUND[j]! + (ROUND[j + 1]! - ROUND[j]!) * t) * B.size -
						GIVE;
					const on = x * dx + y * dy;
					const off = Math.hypot((y * dx - x * dy) * BEFORE, z);
					const by = aside(R, on, off, THROUGH, v);
					if (by <= 0) {
						continue;
					}
					const ga = gives(i, s, A.free);
					const gb = gives(j, t, B.free);
					const all = ga + gb;
					if (all < 1e-6) {
						continue;
					}
					any = true;
					asked(m, i, s, (by * ga) / all, A.free);
					asked(2 + n, j, t, (by * gb) / all, B.free);
				}
			}
		}
	}
	if (!any) {
		return false;
	}
	for (let k = 0; k < 4; k++) {
		const leg = k < 2 ? a[k]! : b[k - 2]!;
		const w = k < 2 ? 1 : -1;
		leg.by[0] += dx * w * far[k * 2]!;
		leg.by[1] += dy * w * far[k * 2]!;
		leg.by[2] += dx * w * far[k * 2 + 1]!;
		leg.by[3] += dy * w * far[k * 2 + 1]!;
	}
	return true;
};

// HIS OWN TWO LEGS, the same: one swung by the other, or crossed over it, goes
// round it on its own side, his right to his right as his hips are - and right
// over on the other's, none of it. (Not whichever way they are off each other
// where they are nearest: a leg coming through was pushed back, then aside, then
// on, in three frames.) (Not his thighs: those rub.)
const OWN = [0.2, 0.2, 0.13, 0.125] as const;
const OWN_THROUGH = 0.5;
const own = new Float64Array(8);
export const legsOwn = (two: readonly [LegHere, LegHere]): boolean => {
	const [A, B] = two;
	own.fill(0);
	let all = 0;
	const hx = A.at[0].x - B.at[0].x;
	const hy = A.at[0].y - B.at[0].y;
	const hips = Math.hypot(hx, hy) || 1e-6;
	const dx = hx / hips;
	const dy = hy / hips;
	const v = speedBy(A, B);
	for (let i = 0; i < 3; i++) {
		for (let j = i === 0 ? 1 : 0; j < 3; j++) {
			nearest(A.at[i]!, A.at[i + 1]!, B.at[j]!, B.at[j + 1]!);
			const { s, t, x, y, z } = NEAR;
			const R =
				(OWN[i]! + (OWN[i + 1]! - OWN[i]!) * s) * A.size +
				(OWN[j]! + (OWN[j + 1]! - OWN[j]!) * t) * B.size;
			const off = Math.hypot((y * dx - x * dy) * BEFORE, z);
			const by = aside(R, x * dx + y * dy, off, OWN_THROUGH, v);
			if (by <= 0) {
				continue;
			}
			const ga = gives(i, s, A.free);
			const gb = gives(j, t, B.free);
			if (ga + gb < 1e-6) {
				continue;
			}
			const a = (by * ga) / (ga + gb);
			const b = (by * gb) / (ga + gb);
			all += by;
			for (const [k, v] of [
				kneeFor(i, s, a, A.free),
				ankleFor(i, s, a, A.free),
				-kneeFor(j, t, b, B.free),
				-ankleFor(j, t, b, B.free),
			].entries()) {
				own[k * 2] = own[k * 2]! + dx * by * v;
				own[k * 2 + 1] = own[k * 2 + 1]! + dy * by * v;
			}
		}
	}
	if (all < 1e-6) {
		return false;
	}
	// (Asked for by more than one piece of them: the mean of it, the deeper the
	// more of it.)
	for (let k = 0; k < 4; k++) {
		A.by[k]! += own[k]! / all;
		B.by[k]! += own[k + 4]! / all;
	}
	return true;
};

// (His knee goes round no further than this, against how far it is bent out of
// the straight.)
const KNEE_ROUND = 0.8;
// That leg, its ankle gone (af, as) and its knee as near as it goes to (kf, ks)
// from where it was: as long as it was, his hip where it is.
export const legWith = (
	l: Limb,
	kf: number,
	ks: number,
	af: number,
	as: number,
): Limb => {
	const { root, mid, end, tip } = l;
	const upper = Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u);
	const lower = Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u);
	let ef = end.f + af - root.f;
	let es = end.s + as - root.s;
	let eu = end.u - root.u;
	let d = Math.hypot(ef, es, eu) || 1e-6;
	const was = Math.hypot(end.f - root.f, end.s - root.s, end.u - root.u);
	// (No straighter than it was, or than a leg is: his foot comes up for it.)
	const long = Math.max(was, (upper + lower) * 0.995);
	if (d > long) {
		ef *= long / d;
		es *= long / d;
		eu *= long / d;
		d = long;
	}
	const xf = ef / d;
	const xs = es / d;
	const xu = eu / d;
	const along = (d * d + upper * upper - lower * lower) / (2 * d);
	const out = Math.sqrt(Math.max(0, upper * upper - along * along));
	// (Which way his knee is off the line from his hip to his ankle: as it was,
	// and so far round from there.)
	let bf = mid.f - root.f;
	let bs = mid.s - root.s;
	let bu = mid.u - root.u;
	const b = bf * xf + bs * xs + bu * xu;
	bf -= b * xf;
	bs -= b * xs;
	bu -= b * xu;
	const bow = Math.hypot(bf, bs, bu);
	if (bow > 1e-6) {
		bf /= bow;
		bs /= bow;
		bu /= bow;
	}
	// (Square to both: how much of what is asked of it is round.)
	const rf = xs * bu - xu * bs;
	const rs = xu * bf - xf * bu;
	const ru = xf * bs - xs * bf;
	const by = along / d;
	const ask = ((kf - af * by) * rf + (ks - as * by) * rs) / Math.max(out, 0.05);
	const round = (KNEE_ROUND * ask) / Math.sqrt(KNEE_ROUND ** 2 + ask * ask);
	const n = out / Math.sqrt(1 + round * round);
	const v3 = (f: number, s: number, u: number): V3 => ({ f, s, u });
	const e = v3(root.f + ef, root.s + es, root.u + eu);
	// (His foot as it was: as flat on the floor, its toes bent as much.)
	const moved: Limb = {
		...l,
		mid: v3(
			root.f + xf * along + (bf + rf * round) * n,
			root.s + xs * along + (bs + rs * round) * n,
			root.u + xu * along + (bu + ru * round) * n,
		),
		end: e,
	};
	if (tip) {
		moved.tip = v3(
			tip.f + e.f - end.f,
			tip.s + e.s - end.s,
			tip.u + e.u - end.u,
		);
	}
	return moved;
};
// (On to where it has gone so far, all but what its knee does not give.)
export const legMoved = (leg: LegHere): void => {
	const [root, mid, end, tip] = leg.was.map((p) => ({
		f: p.x,
		s: p.y,
		u: p.z,
	}));
	const l = legWith(
		{ root: root!, mid: mid!, end: end!, tip: tip! },
		...leg.by,
	);
	const at = (p: V3): Pt3 => ({ x: p.f, y: p.s, z: p.u });
	leg.at = [at(l.root), at(l.mid), at(l.end), at(l.tip!)];
};
