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
// (his shoulders' width and the lats under them) and across his hips - and,
// past the ends of his spine, down under his hips and up over his chest this
// far (feet).
const CHEST_SIDE_SW = 0.56;
const CHEST_SIDE_DP = 0.37;
const HIP_SIDE_THIGH = 1;
// (Out in front of his spine and behind it, up it from his hips - shares of
// his depth, by how far up it squared and so on: his belly, his chest and in
// again to his throat; the small of his back, his shoulder blades. Measured
// off the players as they are drawn in games.)
const FRONT_DP = [0.734, -1.46, 6.177, -8.76, 3.597] as const;
const BACK_DP = [0.621, -0.872, 5.519, -7.765, 2.967] as const;
const UNDER = 0.4;
const OVER = 0.3;

export type Torso = {
	// His hips and chest, and across them (to his left), level.
	a: Pt3;
	b: Pt3;
	sa: readonly [number, number];
	sb: readonly [number, number];
	// How far out to his sides (at his hips, at his chest), in front and
	// behind (of his build, `pad` over: see depthAt), and past the ends of his
	// spine (under, over).
	wa: number;
	wb: number;
	dp: number;
	pad: number;
	// (Which way round his left is from the way he faces: 1, in his own frame;
	// -1, on the floor, where it is the other way.)
	hand: 1 | -1;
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
	hand: 1 | -1 = -1,
): Torso => ({
	a,
	b,
	sa,
	sb,
	wa: body.hipW + body.thighR * HIP_SIDE_THIGH + pad,
	wb: body.shoulderW * CHEST_SIDE_SW + body.depth * CHEST_SIDE_DP + pad,
	dp: body.depth,
	pad,
	hand,
	under: UNDER + pad,
	over: OVER + pad,
	h,
	hr: body.headR + pad,
});

// How thick he is `u` of the way up his spine, in front of it or behind
// (`ahead`: which, by the turn from where it is to his left - see Torso hand).
export const depthAt = (T: Torso, u: number, ahead: number): number => {
	const [a, b, c, d, e] = ahead * T.hand > 0 ? FRONT_DP : BACK_DP;
	return T.dp * (a + u * (b + u * (c + u * (d + u * e)))) + T.pad;
};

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
	return (
		(side / w) ** 2 + (front / depthAt(T, u, front)) ** 2 + (past / cap) ** 2
	);
};

// HIS SKIN, for a hand's fingers to lie on (see handRig.ts poseFingers): the
// point of it nearest which this one is and which way is square off it there,
// into SKIN - the one, always: every finger on anybody, every frame. (`by`:
// of the way out to his surface from his spine, 1 on it; `pad`: how much of
// what is over him taken off again.)
export const SKIN = { f: 0, s: 0, u: 0, nf: 0, ns: 0, nu: 0 };
const E = 1e-3;
export const skinOf = (
	T: Torso,
	x: number,
	y: number,
	z: number,
	by = 1,
	pad = T.pad,
): void => {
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
	const px = cx + (x - cx) * k;
	const py = cy + (y - cy) * k;
	const pz = cz + (z - cz) * k;
	const here = into(T, px, py, pz);
	const gx = into(T, px + E, py, pz) - here;
	const gy = into(T, px, py + E, pz) - here;
	const gz = into(T, px, py, pz + E) - here;
	const g = Math.sqrt(gx * gx + gy * gy + gz * gz) || 1e-9;
	SKIN.nf = gx / g;
	SKIN.ns = gy / g;
	SKIN.nu = gz / g;
	SKIN.f = px - SKIN.nf * pad;
	SKIN.s = py - SKIN.ns * pad;
	SKIN.u = pz - SKIN.nu * pad;
};
// The point on his torso nearest which this one is, straight out from his
// spine (`by` of the way out to his surface), and which way is square off him
// there, however he leans.
export const onTorso = (
	T: Torso,
	x: number,
	y: number,
	z: number,
	by: number,
): { at: Pt3; off: Pt3 } => {
	skinOf(T, x, y, z, by, 0);
	const { f, s, u, nf, ns, nu } = SKIN;
	return { at: { x: f, y: s, z: u }, off: { x: nf, y: ns, z: nu } };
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
