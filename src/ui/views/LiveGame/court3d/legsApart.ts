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
	const in1 = R / v + SOON;
	const most = (GIVES_WAY / 2) * in1 * in1;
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
	// How much of it is in the air (0 to 1), how much so if it swings through low (see
	// handsOff.ts legsFree), and how quick its foot goes over the floor (feet a second).
	free: number;
	low: number;
	v?: readonly [number, number];
	// (Each of the four, the same: from how it was drawn last.)
	goes?: Float64Array;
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

// (How quick the one goes by the other over the floor, where the two are nearest.)
const goesBy = (l: LegHere, i: number, k: number, c: 0 | 1): number => {
	const { goes } = l;
	return goes
		? goes[i * 2 + c]! + (goes[i * 2 + 2 + c]! - goes[i * 2 + c]!) * k
		: (l.v?.[c] ?? 0);
};

// WHICH WAY OFF EACH OTHER: the way they are, where the one is deepest in the other. A
// leg of his between another man's two is off each of them its own way, and off the far
// one that is back toward him: everything of his was once pushed the one way, from man to
// man, and a leg that stood clear beside another went right into it. Going by each other,
// it is round, not back the way it came and then on: only across the way the one goes by
// the other, the quicker it does the more of it only that.
const BY = [0.5, 3] as const;
// (Dead on, his own side of it. So much of a foot is nothing either way.)
const DEAD_ON = 0.03;
// (Through it all the same, it is off it on its new side from nothing up, over so long:
// not thrown over in a frame. Ms.)
const ROUND_MS = 90;
const TURNS_MS = 50;
const WAY = { x: 0, y: 0, w: 1 };
const wayOff = (
	x: number,
	y: number,
	vx: number,
	vy: number,
	dx: number,
	dy: number,
	// (The way it was the last frame, if they were in each other: on from there, till it
	// is through.)
	hx: number,
	hy: number,
	hw: number,
	most: number,
	ms: number,
): void => {
	let gx = x + dx * DEAD_ON;
	let gy = y + dy * DEAD_ON;
	const v = Math.sqrt(vx * vx + vy * vy);
	const w = smooth01((v - BY[0]) / (BY[1] - BY[0]));
	if (w > 0) {
		const ux = vx / v;
		const uy = vy / v;
		const on = (gx * ux + gy * uy) * w;
		gx -= ux * on;
		gy -= uy * on;
	}
	let long = Math.sqrt(gx * gx + gy * gy);
	if (long < 1e-4) {
		gx = dx;
		gy = dy;
		long = 1;
	}
	gx /= long;
	gy /= long;
	WAY.w = hw > 0 ? Math.min(1, hw + ms / ROUND_MS) : 1;
	if (gx * hx + gy * hy < 0) {
		if (x * gx + y * gy < most) {
			// (Over to the other side of it, by less than is through.)
			gx = -gx;
			gy = -gy;
		} else {
			WAY.w = ms / ROUND_MS;
			hw = 0;
		}
	}
	if (hw > 0) {
		// (Over to it from the way it was, as quick as that, and the quicker they go.)
		const w = Math.min(1, (ms / TURNS_MS) * (1 + v / BY[1]));
		gx = hx + (gx - hx) * w;
		gy = hy + (gy - hy) * w;
		long = Math.max(1e-4, Math.sqrt(gx * gx + gy * gy));
		gx /= long;
		gy /= long;
	}
	WAY.x = gx;
	WAY.y = gy;
};

// (How far each leg of the two men goes: its knee and its ankle, x and y.)
const gone = new Float64Array(16);
const goes = (o: number, x: number, y: number, far: number): void => {
	// (As far that way as it is asked to, and no further for going there already.)
	const on = gone[o]! * x + gone[o + 1]! * y;
	if (on < far) {
		gone[o] = gone[o]! + x * (far - on);
		gone[o + 1] = gone[o + 1]! + y * (far - on);
	}
};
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
const asked = (
	leg: number,
	i: number,
	k: number,
	by: number,
	free: number,
	x: number,
	y: number,
) => {
	goes(leg * 4, x, y, kneeFor(i, k, by, free));
	goes(leg * 4 + 2, x, y, ankleFor(i, k, by, free));
};

// HE SEES IT COMING: a leg is on its way round the other from as long as this before it
// would be in it, going as they do, and still a little after (seconds).
const SOON = 0.08;
const LATE = 0.03;
// (Each piece of the one by each of the other's: how far along each, and the way between,
// and how thick the two are there.)
const PIECES = new Float64Array(9 * 6);

// One man's legs (right and left) and another's: how far each goes, added to
// each. (dx, dy): from the second to the first, a foot long. `was`, `now`: the way each two
// of them are off each other, x and y, and how much of it counts, as it was `ms` ago and
// as it is, twelve numbers of each `from` there. Said back: whether they were in each other
// (2), or near enough that they could be as the two are drawn (1: see AS_DRAWN), or not (0).
const AS_DRAWN = -2;
export const legsApart = (
	a: readonly [LegHere, LegHere],
	b: readonly [LegHere, LegHere],
	dx: number,
	dy: number,
	was?: Float64Array,
	now?: Float64Array,
	ms = 0,
	from = 0,
): 0 | 1 | 2 => {
	gone.fill(0);
	let close = false;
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
			// (How they go by each other and which way they are off each other: of all that
			// is in each other, the deeper the more of it.)
			let all = 0;
			let [mx, my, mR, mvx, mvy] = [0, 0, 0, 0, 0];
			for (let i = 0; i < 3; i++) {
				for (let j = 0; j < 3; j++) {
					nearest(A.at[i]!, A.at[i + 1]!, B.at[j]!, B.at[j + 1]!);
					const { s, t, z } = NEAR;
					const vx = goesBy(A, i, s, 0) - goesBy(B, j, t, 0);
					const vy = goesBy(A, i, s, 1) - goesBy(B, j, t, 1);
					const v = Math.sqrt(vx * vx + vy * vy);
					let { x, y } = NEAR;
					if (v > 0.1) {
						// (As they will be by then: see SOON.)
						const on = -(x * vx + y * vy) / (v * v);
						const k = Math.max(-LATE, Math.min(SOON, on));
						x += vx * k;
						y += vy * k;
					}
					const d = Math.sqrt(x * x + y * y + z * z);
					const o = (i * 3 + j) * 6;
					const R =
						(ROUND[i]! + (ROUND[i + 1]! - ROUND[i]!) * s) * A.size +
						(ROUND[j]! + (ROUND[j + 1]! - ROUND[j]!) * t) * B.size -
						GIVE;
					PIECES[o] = s;
					PIECES[o + 1] = t;
					PIECES[o + 2] = x;
					PIECES[o + 3] = y;
					PIECES[o + 4] = z;
					PIECES[o + 5] = R;
					const deep = 1 - d / R + EASED;
					close ||= deep > AS_DRAWN;
					if (deep > 0) {
						const w = deep * deep;
						all += w;
						mx += x * w;
						my += y * w;
						mR += R * w;
						mvx += vx * w;
						mvy += vy * w;
					}
				}
			}
			if (all < 1e-6) {
				continue;
			}
			const pair = from + (m * 2 + n) * 3;
			wayOff(
				mx / all,
				my / all,
				mvx / all,
				mvy / all,
				dx,
				dy,
				was?.[pair] ?? 0,
				was?.[pair + 1] ?? 0,
				was?.[pair + 2] ?? 0,
				(mR / all) * THROUGH,
				ms,
			);
			const gx = WAY.x;
			const gy = WAY.y;
			// (None of it, as far past the middle of the other as is through.)
			const past = (mx * gx + my * gy) / (mR * THROUGH);
			const w = WAY.w * smooth01(1 + past);
			if (now) {
				now[pair] = gx;
				now[pair + 1] = gy;
				now[pair + 2] = WAY.w;
			}
			for (let i = 0; i < 3; i++) {
				for (let j = 0; j < 3; j++) {
					const o = (i * 3 + j) * 6;
					const [s, t] = [PIECES[o]!, PIECES[o + 1]!];
					const [x, y, z] = [PIECES[o + 2]!, PIECES[o + 3]!, PIECES[o + 4]!];
					const on = x * gx + y * gy;
					const across = (y * gx - x * gy) * BEFORE;
					const off = Math.sqrt(across * across + z * z);
					const vx = goesBy(A, i, s, 0) - goesBy(B, j, t, 0);
					const vy = goesBy(A, i, s, 1) - goesBy(B, j, t, 1);
					const by =
						w *
						aside(
							PIECES[o + 5]!,
							on,
							off,
							2 * THROUGH,
							Math.sqrt(vx * vx + vy * vy),
						);
					if (by <= 0) {
						continue;
					}
					const ga = gives(i, s, A.free);
					const gb = gives(j, t, B.free);
					const both = ga + gb;
					if (both < 1e-6) {
						continue;
					}
					any = true;
					asked(m, i, s, (by * ga) / both, A.free, gx, gy);
					asked(2 + n, j, t, (by * gb) / both, B.free, -gx, -gy);
				}
			}
		}
	}
	if (!any) {
		return close ? 1 : 0;
	}
	for (let k = 0; k < 4; k++) {
		const leg = k < 2 ? a[k]! : b[k - 2]!;
		const most = MOST[0] + (MOST[1] - MOST[0]) * leg.free;
		for (let c = 0; c < 4; c += 2) {
			const x = leg.by[c]! + gone[k * 4 + c]!;
			const y = leg.by[c + 1]! + gone[k * 4 + c + 1]!;
			const less = Math.min(1, most / Math.max(1e-6, Math.sqrt(x * x + y * y)));
			leg.by[c] = x * less;
			leg.by[c + 1] = y * less;
		}
	}
	return 2;
};

// HIS OWN TWO LEGS, the same: one swung by the other, or crossed over it, goes
// round it on its own side, his right to his right as his hips are - and right
// over on the other's, none of it. (Not whichever way they are off each other
// where they are nearest: a leg coming through was pushed back, then aside, then
// on, in three frames.) (Not his thighs: those rub.)
const OWN = [0.2, 0.2, 0.13, 0.125] as const;
const OWN_THROUGH = 0.5;
const own = new Float64Array(8);
// (How far over on his right side each end of a piece of his right leg is, and of his left
// one: further off than this by more than any two pieces touch, there is nothing to do.)
const sides = new Float64Array(8);
const OWN_CLEAR = 2 * OWN[0] * (1 + EASED);
export const legsOwn = (two: readonly [LegHere, LegHere]): boolean => {
	const [A, B] = two;
	own.fill(0);
	let all = 0;
	const hx = A.at[0].x - B.at[0].x;
	const hy = A.at[0].y - B.at[0].y;
	const hips = Math.sqrt(hx * hx + hy * hy) || 1e-6;
	const dx = hx / hips;
	const dy = hy / hips;
	for (let i = 0; i < 4; i++) {
		const a = A.at[i]!;
		const b = B.at[i]!;
		sides[i] = a.x * dx + a.y * dy;
		sides[4 + i] = b.x * dx + b.y * dy;
	}
	const clear = OWN_CLEAR * A.size;
	const vx = (A.v?.[0] ?? 0) - (B.v?.[0] ?? 0);
	const vy = (A.v?.[1] ?? 0) - (B.v?.[1] ?? 0);
	const v = Math.sqrt(vx * vx + vy * vy);
	for (let i = 0; i < 3; i++) {
		const near = Math.min(sides[i]!, sides[i + 1]!) - clear;
		for (let j = i === 0 ? 1 : 0; j < 3; j++) {
			if (near >= Math.max(sides[4 + j]!, sides[5 + j]!)) {
				continue;
			}
			nearest(A.at[i]!, A.at[i + 1]!, B.at[j]!, B.at[j + 1]!);
			const { s, t, x, y, z } = NEAR;
			const R =
				(OWN[i]! + (OWN[i + 1]! - OWN[i]!) * s) * A.size +
				(OWN[j]! + (OWN[j + 1]! - OWN[j]!) * t) * B.size;
			const across = (y * dx - x * dy) * BEFORE;
			const off = Math.sqrt(across * across + z * z);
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
