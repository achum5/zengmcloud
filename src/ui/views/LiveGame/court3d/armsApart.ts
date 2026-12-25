import type { Pt3 } from "./geometry.ts";

// TWO MEN'S ARMS, OFF EACH OTHER. Each man's arms are posed, laid on a man and
// kept out of the others' bodies on their own (see handsOff.ts) - and two arms
// that would be in the same place were: a hand through the arm it reached past,
// a forearm through a forearm. So, last, wherever two men's arms are in each
// other as they are at the moment, both give: each goes its share of the way
// out, the one that gives more easily the more - a hand before an elbow, an
// elbow before a shoulder, an arm with nothing in its hand before one with the
// ball.
//
// Only as far as one can lie along the other: two arms right through each
// other, their middles all but on the one line, have no way out nearer than
// the other, and would be thrown to the one side and then the other as they
// go by. Those are let go by (see THROUGH).

// So big round, at a man's shoulder, his elbow, his wrist and his fingertips
// (feet, on a man of 7.06).
const ROUND = [0.19, 0.155, 0.1, 0.06] as const;
// (So far through each other, a share of the two of them together, middle to
// middle: none of it done to there, all of it from there.)
const THROUGH = [0.1, 0.5] as const;
// (His shoulder gives nothing: a touch so near it moves his elbow as one this
// far down his upper arm would.)
const NEAR_SHOULDER = 0.4;

export type ArmHere = {
	// His shoulder, elbow, wrist and fingertips (the floor's frame).
	at: readonly [Pt3, Pt3, Pt3, Pt3];
	size: number;
	// How far his hand is let be moved (0 to 1): none, on the ball.
	free: number;
	// How far his elbow and his wrist go: worked out here (x, y, z, x, y, z).
	by: number[];
	// How quick his hand goes (feet a second, the floor's frame).
	v?: Pt3;
};
// (Two arms going by each other give no more than so far, over the square of
// how quick that is: gone again before either could.)
const GIVES_BY = 4;

const smooth01 = (x: number) => {
	const k = Math.max(0, Math.min(1, x));
	return k * k * (3 - 2 * k);
};

// How far along each of two lines they come nearest each other, and how far
// apart they are there: into NEAR.
export const NEAR = { s: 0, t: 0, x: 0, y: 0, z: 0, d: 0 };
export const nearest = (a: Pt3, b: Pt3, c: Pt3, d: Pt3) => {
	const ux = b.x - a.x;
	const uy = b.y - a.y;
	const uz = b.z - a.z;
	const vx = d.x - c.x;
	const vy = d.y - c.y;
	const vz = d.z - c.z;
	const wx = a.x - c.x;
	const wy = a.y - c.y;
	const wz = a.z - c.z;
	const uu = ux * ux + uy * uy + uz * uz || 1e-9;
	const vv = vx * vx + vy * vy + vz * vz || 1e-9;
	const uv = ux * vx + uy * vy + uz * vz;
	const uw = ux * wx + uy * wy + uz * wz;
	const vw = vx * wx + vy * wy + vz * wz;
	const D = uu * vv - uv * uv;
	let s = D > 1e-9 ? Math.max(0, Math.min(1, (uv * vw - vv * uw) / D)) : 0.5;
	let t = (uv * s + vw) / vv;
	if (t < 0 || t > 1) {
		t = Math.max(0, Math.min(1, t));
		s = Math.max(0, Math.min(1, (uv * t - uw) / uu));
	}
	const x = wx + ux * s - vx * t;
	const y = wy + uy * s - vy * t;
	const z = wz + uz * s - vz * t;
	NEAR.s = s;
	NEAR.t = t;
	NEAR.x = x;
	NEAR.y = y;
	NEAR.z = z;
	NEAR.d = Math.sqrt(x * x + y * y + z * z);
};

// (How easily an arm gives `k` of the way along piece `i` of it - his upper
// arm, his forearm, his hand.)
const gives = (i: number, k: number, free: number) =>
	i === 0
		? Math.max(k, NEAR_SHOULDER) ** 2 / 2
		: i === 1
			? (1 - k) ** 2 / 2 + k * k * free
			: free;
const move = (
	arm: ArmHere,
	i: number,
	k: number,
	x: number,
	y: number,
	z: number,
	far: number,
) => {
	const m = i === 0 ? Math.max(k, NEAR_SHOULDER) : i === 1 ? 1 - k : 0;
	const e = i === 0 ? 0 : i === 1 ? k * arm.free : arm.free > 0 ? 1 : 0;
	const all = i === 1 ? m * m + e * k : m * m + e * e;
	if (all < 1e-6) {
		return;
	}
	const by = far / all;
	arm.by[0]! += x * by * m;
	arm.by[1]! += y * by * m;
	arm.by[2]! += z * by * m;
	arm.by[3]! += x * by * e;
	arm.by[4]! += y * by * e;
	arm.by[5]! += z * by * e;
};

// One arm and another man's: how far each goes, added to each (`much` of it).
export const armsApart = (a: ArmHere, b: ArmHere, much = 1): void => {
	// (Nowhere near each other.)
	const mx = a.at[1].x - b.at[1].x;
	const my = a.at[1].y - b.at[1].y;
	const mz = a.at[1].z - b.at[1].z;
	if (mx * mx + my * my + mz * mz > 16) {
		return;
	}
	let most = 0;
	let I = 0;
	let J = 0;
	let S = 0;
	let T = 0;
	let x = 0;
	let y = 0;
	let z = 0;
	for (let i = 0; i < 3; i++) {
		for (let j = 0; j < 3; j++) {
			nearest(a.at[i]!, a.at[i + 1]!, b.at[j]!, b.at[j + 1]!);
			const { s, t, d } = NEAR;
			const R =
				(ROUND[i]! + (ROUND[i + 1]! - ROUND[i]!) * s) * a.size +
				(ROUND[j]! + (ROUND[j + 1]! - ROUND[j]!) * t) * b.size;
			if (d >= R || d < 1e-6) {
				continue;
			}
			const far =
				(R - d) * smooth01((d / R - THROUGH[0]) / (THROUGH[1] - THROUGH[0]));
			if (far > most) {
				most = far;
				I = i;
				J = j;
				S = s;
				T = t;
				x = NEAR.x / d;
				y = NEAR.y / d;
				z = NEAR.z / d;
			}
		}
	}
	most *= much;
	if (most <= 0) {
		return;
	}
	if (a.v && b.v) {
		const v2 =
			(a.v.x - b.v.x) ** 2 + (a.v.y - b.v.y) ** 2 + (a.v.z - b.v.z) ** 2;
		most /= Math.sqrt(1 + ((most * v2) / GIVES_BY) ** 2);
	}
	const ga = gives(I, S, a.free);
	const gb = gives(J, T, b.free);
	const all = ga + gb;
	if (all < 1e-6) {
		return;
	}
	move(a, I, S, x, y, z, (most * ga) / all);
	move(b, J, T, -x, -y, -z, (most * gb) / all);
};
