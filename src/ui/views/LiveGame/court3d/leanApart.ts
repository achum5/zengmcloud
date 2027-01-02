// TWO BODIES ARE NEVER IN THE SAME PLACE. Where two men stand the floor keeps
// apart (see solid.ts: their middles no nearer than a body's depth) - but a man
// is not a post stood on his spot: bent down over a dribble or into a stance his
// head is a foot and a half out in front of his feet, running he leans the way he
// goes, and none of that knows who else is there. So a crouched man's head went
// into the hip of a man stepping across him, a shoulder into the face of the man
// it went by (staged games, 12-24: seven times a minute of play, a quarter of a
// foot deep).
//
// So wherever two of them would be in each other, as each is posed, they lean off
// each other over their own feet - which stay where they are - by the least that
// has them clear: each his share, the one who is free to the more of it. It is
// worked out from the two bodies alone, whoever they are and whatever they are
// doing, and nothing is picked: a man's head by another's ear is a degree of it.
//
// A body here is a handful of round balls set in it - his head, his shoulders, his
// chest, his waist, his hips, the tops of his thighs - as big as he is drawn (see
// ownBody.ts, where his shape is measured). Which men, when, and eased from moment
// to moment: see evaluate.ts apartNow, apartAt.
import type { Pt3 } from "./geometry.ts";
import type { Body, Skeleton, V3 } from "./poses.ts";

// How far each ball is up the line from his hips to his chest, how far out to
// either side of it, and how big round (feet, on a man of MADE_AT feet, off the
// mesh he is made of).
const TRUNK = [
	[0, 0.28, 0.42],
	[0.36, 0.22, 0.42],
	[0.72, 0.29, 0.47],
	[1.02, 0.36, 0.38],
] as const;
const MADE_AT = 7.062;
// (His head, against its radius as it is told: as it is sculpted, with his hair on
// it - further front to back than across. His arm where it comes out of his
// shoulder, and his thigh half way down it.)
const HEAD = 0.92;
const SHOULDER = 0.24;
const THIGH = 0.36;
export const BALLS = TRUNK.length * 2 + 5;

// (Sunk into each other this much, feet: flesh gives.)
const GIVE = 0.04;
// Him, as so many balls (x, y, z and radius of each in turn): `at`, a place on him
// out on the floor.
export const ballsOf = (
	out: Float64Array,
	sk: Skeleton,
	body: Body,
	// (How much bigger he is than the man `sk` is posed on.)
	by: number,
	at: (p: V3) => Pt3,
): Float64Array => {
	const k = body.H / MADE_AT;
	const p: V3 = { f: 0, s: 0, u: 0 };
	let n = 0;
	const put = (r: number) => {
		p.f *= by;
		p.s *= by;
		p.u *= by;
		const w = at(p);
		out[n] = w.x;
		out[n + 1] = w.y;
		out[n + 2] = w.z;
		out[n + 3] = r;
		n += 4;
	};
	const { pelvis, chest, head, armL, armR, legL, legR } = sk;
	const df = armL.root.f - armR.root.f;
	const ds = armL.root.s - armR.root.s;
	const du = armL.root.u - armR.root.u;
	const hf = legL.root.f - legR.root.f;
	const hs = legL.root.s - legR.root.s;
	const hu = legL.root.u - legR.root.u;
	const d = Math.hypot(df, ds, du) || 1;
	const h = Math.hypot(hf, hs, hu) || 1;
	for (const [u, side, r] of TRUNK) {
		const w = Math.min(1, u);
		const c = (w * side * k) / (d * by);
		const l = ((1 - w) * side * k) / (h * by);
		for (let i = -1; i <= 1; i += 2) {
			p.f = pelvis.f + (chest.f - pelvis.f) * u + i * (df * c + hf * l);
			p.s = pelvis.s + (chest.s - pelvis.s) * u + i * (ds * c + hs * l);
			p.u = pelvis.u + (chest.u - pelvis.u) * u + i * (du * c + hu * l);
			put(r * k);
		}
	}
	for (const { root } of [armR, armL]) {
		p.f = root.f;
		p.s = root.s;
		p.u = root.u;
		put(SHOULDER * k);
	}
	for (const { root, mid } of [legR, legL]) {
		p.f = (root.f + mid.f) / 2;
		p.s = (root.s + mid.s) / 2;
		p.u = (root.u + mid.u) / 2;
		put(THIGH * k);
	}
	p.f = head.f;
	p.s = head.s;
	p.u = head.u;
	put(HEAD * body.headR);
	return out;
};

// THE LEAST WAY OUT. Two men stood in each other lean straight off each other; two
// going by each other lean aside, each to his own side, not back the way they came
// and then on after each other - so it is worked out over a stretch of time at once
// (`add`, once for each moment of it): the one way, and the least of it, that has
// them clear of each other all through it.
//
// (Each two balls that could meet, at each of those moments: the way from the one
// to the other across the floor, how near they come before they touch, and how
// far a radian of it takes them there.)
const MOST = 1300;
const FIELDS = 4;
const near = new Float64Array(MOST * FIELDS);
let count = 0;
let meets = false;
// (Leaning no more than this, radians, is all there is to be had.)
const FURTHEST = 0.45;
// (Looked for this far, all the same: too deep in each other to be had clear, they
// are leant all they can be the nearest way out of it - not stood up straight again,
// just where they are the most in each other.)
const LOOKED = 1.3;
export const startApart = (): void => {
	count = 0;
	meets = false;
};
// The two of them at a moment: A's share of it and B's, and how high off the
// floor the feet of each are.
export const addApart = (
	A: Float64Array,
	B: Float64Array,
	a: number,
	b: number,
	za: number,
	zb: number,
): void => {
	for (let i = 0; i < A.length; i += 4) {
		const ax = A[i]!;
		const ay = A[i + 1]!;
		const az = A[i + 2]!;
		const ar = A[i + 3]! - GIVE;
		// (His feet under him: nothing of him goes less far than a foot up does.)
		const la = Math.max(1, az - za) * a;
		for (let j = 0; j < B.length; j += 4) {
			const r = ar + B[j + 3]!;
			const dz = B[j + 2]! - az;
			const flat2 = r * r - dz * dz;
			if (flat2 <= 0) {
				continue;
			}
			const dx = B[j]! - ax;
			const dy = B[j + 1]! - ay;
			const d2 = dx * dx + dy * dy;
			const lever = la + Math.max(1, B[j + 2]! - zb) * b;
			const reach = Math.sqrt(flat2) + lever * FURTHEST;
			if (d2 > reach * reach || count === MOST) {
				continue;
			}
			if (d2 < flat2) {
				meets = true;
			}
			const k = count * FIELDS;
			near[k] = dx;
			near[k + 1] = dy;
			near[k + 2] = flat2;
			near[k + 3] = lever;
			count++;
		}
	}
};
// How far they lean between them, B that way and A the other, to be clear.
const leanThat = (x: number, y: number, most: number): number => {
	let lean = 0;
	for (let go = 0; go < 6; go++) {
		let clear = true;
		for (let k = 0; k < count * FIELDS; k += FIELDS) {
			const dx = near[k]!;
			const dy = near[k + 1]!;
			const flat2 = near[k + 2]!;
			const lever = near[k + 3]!;
			const x1 = dx + x * lean * lever;
			const y1 = dy + y * lean * lever;
			if (x1 * x1 + y1 * y1 < flat2 - 1e-6) {
				const across = dx * y - dy * x;
				lean =
					(Math.sqrt(Math.max(0, flat2 - across * across)) - dx * x - dy * y) /
					lever;
				if (lean >= most) {
					return most;
				}
				clear = false;
			}
		}
		if (clear) {
			break;
		}
	}
	return lean;
};
// (Looked for this many ways round, then nearer the best of them.)
const ROUND = 12;
const NEARER = 4;
const lean = { x: 0, y: 0 };
// That way, and how far (radians): undefined, they are not in each other at all.
// (Written over each time.)
export const leanApart = (): { x: number; y: number } | undefined => {
	if (!meets) {
		return undefined;
	}
	let best = LOOKED;
	let way = 0;
	const look = (to: number) => {
		const n = leanThat(Math.cos(to), Math.sin(to), best);
		if (n < best) {
			best = n;
			way = to;
		}
	};
	for (let i = 0; i < ROUND; i++) {
		look((i / ROUND) * 2 * Math.PI);
	}
	let by = Math.PI / ROUND;
	for (let i = 0; i < NEARER; i++) {
		const from = way;
		look(from - by);
		look(from + by);
		by /= 2;
	}
	if (best >= LOOKED) {
		return undefined;
	}
	best = Math.min(best, FURTHEST);
	lean.x = Math.cos(way) * best;
	lean.y = Math.sin(way) * best;
	return lean;
};

// ALL OF THEM AT ONCE. Off one man, he may lean into another: who stood between two
// was put off each of them by the one's own sum, and into the one by the other's. So
// once they have all leant, whoever is in anybody yet is looked at again, leant as he
// is by then, and gives what it takes on top, and so on round.
export type Two = {
	a: number;
	b: number;
	// (How much of it is A's and how much B's, and of all of it there is to be had.)
	sa: number;
	sb: number;
	all: number;
	// (Both of them at every moment of it: see addApart.)
	each: (
		add: (A: Float64Array, B: Float64Array, za: number, zb: number) => void,
	) => void;
};
type Leant = [number, number];
const ROUNDS = 4;
const LEANT_A = new Float64Array(BALLS * 4);
const LEANT_B = new Float64Array(BALLS * 4);
const leantBy = (
	out: Float64Array,
	balls: Float64Array,
	z: number,
	by: Leant | undefined,
): Float64Array => {
	if (!by) {
		return balls;
	}
	for (let i = 0; i < balls.length; i += 4) {
		const up = Math.max(1, balls[i + 2]! - z);
		out[i] = balls[i]! + by[0] * up;
		out[i + 1] = balls[i + 1]! + by[1] * up;
		out[i + 2] = balls[i + 2]!;
		out[i + 3] = balls[i + 3]!;
	}
	return out;
};
// (Each man's lean by his pid, radians, across the floor. Undefined: nobody is in
// anybody.)
export const leansOf = (
	pairs: readonly Two[],
): Map<number, Leant> | undefined => {
	let out: Map<number, Leant> | undefined;
	const give = (pid: number, x: number, y: number) => {
		out ??= new Map();
		const p = out.get(pid);
		out.set(pid, p ? [p[0] + x, p[1] + y] : [x, y]);
	};
	// (Neither has leant any other way since they were looked at: as they were.)
	const seen: (readonly [Leant | undefined, Leant | undefined] | undefined)[] =
		[];
	for (let round = 0; round < ROUNDS; round++) {
		let gave = false;
		for (const [i, { a, b, sa, sb, all, each }] of pairs.entries()) {
			const la = out?.get(a);
			const lb = out?.get(b);
			const was = seen[i];
			if (was && was[0] === la && was[1] === lb) {
				continue;
			}
			startApart();
			each((A, B, za, zb) => {
				addApart(
					leantBy(LEANT_A, A, za, la),
					leantBy(LEANT_B, B, zb, lb),
					sa / all,
					sb / all,
					za,
					zb,
				);
			});
			const off = leanApart();
			if (off) {
				gave = true;
				const { x, y } = off;
				if (sa > 0) {
					give(a, -x * sa, -y * sa);
				}
				if (sb > 0) {
					give(b, x * sb, y * sb);
				}
			}
			seen[i] = [out?.get(a), out?.get(b)];
		}
		if (!gave) {
			break;
		}
	}
	return out;
};
