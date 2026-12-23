import type { Pt3 } from "./geometry.ts";
import type { Body } from "./poses.ts";

// A MAN'S TORSO AND HEAD AS DRAWN, as something solid another thing can be
// in or out of: round his spine from his hips to his chest, wider across
// than front to back (see sculpt.ts torsoMasses), and his head a ball on
// top. Whatever goes in it - another man's hand (see handsOff.ts), the
// ball and the hands on it (see keepBall.ts) - is in him that much (`pad`,
// feet, its own half-thickness) further out from him than its middle.
// (Any frame: the floor's, x y z, or a man's own, f s u as x y z.)

// Out to his sides this far, shares of his own build - across his chest
// (his shoulders' width and the lats under them) and across his hips - out
// in front and behind this far of his depth; and, past the ends of his
// spine, down under his hips and up over his chest this far (feet).
const CHEST_SIDE_SW = 0.6;
const CHEST_SIDE_DP = 0.42;
const HIP_SIDE_THIGH = 1.15;
const FRONT_DP = 0.5;
const UNDER = 0.4;
const OVER = 0.3;

export type Torso = {
	// His hips and chest, and across them (to his left), level.
	a: Pt3;
	b: Pt3;
	sa: readonly [number, number];
	sb: readonly [number, number];
	// How far out to his sides (at his hips, at his chest), in front and
	// behind, and past the ends of his spine (under, over).
	wa: number;
	wb: number;
	d: number;
	under: number;
	over: number;
	// His head, and how big round.
	h: Pt3;
	hr: number;
};

export const torsoShape = (
	a: Pt3,
	b: Pt3,
	sa: readonly [number, number],
	sb: readonly [number, number],
	h: Pt3,
	body: Body,
	pad: number,
): Torso => ({
	a,
	b,
	sa,
	sb,
	wa: body.hipW + body.thighR * HIP_SIDE_THIGH + pad,
	wb: body.shoulderW * CHEST_SIDE_SW + body.depth * CHEST_SIDE_DP + pad,
	d: body.depth * FRONT_DP + pad,
	under: UNDER + pad,
	over: OVER + pad,
	h,
	hr: body.headR + pad,
});

// How far into his torso a point is (under 1 inside, 1 on his surface).
const into = (T: Torso, x: number, y: number, z: number): number => {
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
	const cap = past < 0 ? T.under : T.over;
	const sx = T.sa[0] + (T.sb[0] - T.sa[0]) * u;
	const sy = T.sa[1] + (T.sb[1] - T.sa[1]) * u;
	const sn = Math.hypot(sx, sy) || 1;
	const side = (ox * sx + oy * sy) / sn;
	const front = (ox * sy - oy * sx) / sn;
	const w = T.wa + (T.wb - T.wa) * u;
	return (side / w) ** 2 + (front / T.d) ** 2 + (past / cap) ** 2;
};

// The point on his torso nearest which this one is, straight out from his
// spine (`by` of the way out to his surface: 1 on it), and which way is
// square off him there, however he leans.
export const onTorso = (
	T: Torso,
	x: number,
	y: number,
	z: number,
	by: number,
): { at: Pt3; off: Pt3 } => {
	const ax = T.b.x - T.a.x;
	const ay = T.b.y - T.a.y;
	const az = T.b.z - T.a.z;
	const L2 = ax * ax + ay * ay + az * az || 1e-9;
	const u = Math.max(
		0,
		Math.min(1, ((x - T.a.x) * ax + (y - T.a.y) * ay + (z - T.a.z) * az) / L2),
	);
	const cx = T.a.x + ax * u;
	const cy = T.a.y + ay * u;
	const cz = T.a.z + az * u;
	const k = by / Math.sqrt(into(T, x, y, z) || 1e-9);
	const at = {
		x: cx + (x - cx) * k,
		y: cy + (y - cy) * k,
		z: cz + (z - cz) * k,
	};
	const e = 1e-3;
	const here = into(T, at.x, at.y, at.z);
	const gx = into(T, at.x + e, at.y, at.z) - here;
	const gy = into(T, at.x, at.y + e, at.z) - here;
	const gz = into(T, at.x, at.y, at.z + e) - here;
	const g = Math.hypot(gx, gy, gz) || 1e-9;
	return { at, off: { x: gx / g, y: gy / g, z: gz / g } };
};

// How far out from him a point is, on his own shape (under 1 inside him,
// 1 on his surface): the nearer of his torso and his head.
export const outFrom = (T: Torso, x: number, y: number, z: number): number =>
	Math.min(
		Math.hypot(x - T.h.x, y - T.h.y, z - T.h.z) / T.hr,
		Math.sqrt(into(T, x, y, z)),
	);
// Is this point inside him?
export const inside = (T: Torso, x: number, y: number, z: number): boolean =>
	(x - T.h.x) ** 2 + (y - T.h.y) ** 2 + (z - T.h.z) ** 2 < T.hr * T.hr ||
	into(T, x, y, z) < 1;
