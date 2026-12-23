// FILMED MEN IN THE GAME'S OWN LANGUAGE. A man lifted off game film a frame
// at a time - his joints (see library.ts) - put into poses (poses.ts Pose):
// each frame the pose that turns our man's bones the ways the filmed man's
// went, found against the game's own skeleton. Shared by the filmed moves
// (finish.ts at the rim, dribble.ts with the ball).

import { bodyOf, pose, type Pose, skeleton } from "../poses.ts";
import type { Skeleton, V3 } from "../poses.ts";
import { AT, J, type JointName, type Move } from "./library.ts";
import { trunkOf } from "./retarget.ts";

// THE FIT. The pose's angles that turn our man's bones (a typical man's -
// see bodyOf) the ways the filmed man's point: his spine and the line of his
// shoulders, each leg's thigh, shin and foot, each arm's upper arm, forearm
// and hand - in his own frame, his hips square. Each frame from the last
// one's, a few steps of damped least squares on the game's own skeleton.
export const FIT: (keyof Pose)[] = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"toeN",
	"toeF",
	"shN",
	"elN",
	"abN",
	"wrN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowN",
	"elbowF",
];
// (Each nudged this far to see which way it goes - degrees, but feet for
// how wide, and 0 to 1 for a pointed foot - and kept within a body's
// reach: an arm up over his head by way of his front or his side, never the
// long way round behind him, though its bones would point the same.)
const NUDGE: Partial<Record<keyof Pose, number>> = {
	wideN: 0.01,
	wideF: 0.01,
	toeN: 0.02,
	toeF: 0.02,
};
const LEAST: Partial<Record<keyof Pose, number>> = {
	kneeN: 0,
	kneeF: 0,
	elN: 0,
	elF: 0,
	toeN: 0,
	toeF: 0,
	wrN: -88,
	wrF: -88,
	wideN: -0.6,
	wideF: -0.6,
	lean: -40,
	twist: -50,
	tilt: -35,
	hipN: -45,
	hipF: -45,
	spinN: -70,
	spinF: -70,
	shN: -80,
	shF: -80,
	abN: -75,
	abF: -75,
	elbowN: -110,
	elbowF: -110,
};
const MOST: Partial<Record<keyof Pose, number>> = {
	kneeN: 150,
	kneeF: 150,
	elN: 152,
	elF: 152,
	toeN: 1,
	toeF: 1,
	wrN: 82,
	wrF: 82,
	wideN: 1,
	wideF: 1,
	lean: 75,
	twist: 50,
	tilt: 35,
	hipN: 130,
	hipF: 130,
	spinN: 70,
	spinF: 70,
	shN: 215,
	shF: 215,
	abN: 100,
	abF: 100,
	elbowN: 110,
	elbowF: 110,
};
// (A man losing his feet goes past what one on them ever does: sat back on
// his hands, over sideways on the one - see falls.ts. Fitted, so, within
// these.)
// (And out flat on his chest, his legs behind him: his thighs as far back
// from straight down as his back is forward from straight up.)
const DOWN_LEAST: typeof LEAST = {
	...LEAST,
	lean: -80,
	tilt: -75,
	twist: -70,
	hipN: -125,
	hipF: -125,
};
const DOWN_MOST: typeof MOST = { ...MOST, lean: 105, tilt: 75, twist: 70 };
let bounds = [LEAST, MOST] as const;
export const fittedDown = <T>(fit: () => T): T => {
	bounds = [DOWN_LEAST, DOWN_MOST];
	try {
		return fit();
	} finally {
		bounds = [LEAST, MOST];
	}
};
// How much each bone counts: his spine most, his hands and feet least (the
// film has them least surely).
const SPINE_W = 1.5;
const FOOT_W = 0.4;
const HAND_W = 0.3;
// Steps a frame (more for the first), every so many frames of the film.
export const STEPS = 4;
export const STEPS_FIRST = 15;
export const EVERY = 2;
// A frame the fit can't get near (the filmed man's bones not a body's - a
// slip of the film's), left out: the poses either side of it carry over.
export const MISFIT = 1.5;

export const TYPICAL = bodyOf();
const v = (f: number, s: number, u: number): V3 => ({ f, s, u });
const dirOf = (a: V3, b: V3, out: number[], o: number, w: number) => {
	const f = b.f - a.f;
	const s = b.s - a.s;
	const u = b.u - a.u;
	const n = Math.hypot(f, s, u) || 1;
	out[o] = (f / n) * w;
	out[o + 1] = (s / n) * w;
	out[o + 2] = (u / n) * w;
};
const BONES = 15;
// The bones' ways, weighted, of the filmed man (`j`: his joints, legs) or
// ours (`k`) - in the same order, into `out`.
export const filmWays = (j: Float32Array, out: number[]) => {
	const P = (n: JointName): V3 => {
		const o = AT[n] * 3;
		return v(j[o + 2]!, j[o]!, j[o + 1]!);
	};
	const mid = (a: V3, b: V3) =>
		v((a.f + b.f) / 2, (a.s + b.s) / 2, (a.u + b.u) / 2);
	dirOf(
		mid(P("lhipjoint"), P("rhipjoint")),
		mid(P("lclavicle"), P("rclavicle")),
		out,
		0,
		SPINE_W,
	);
	dirOf(P("rclavicle"), P("lclavicle"), out, 3, 1);
	dirOf(P("rhipjoint"), P("lhipjoint"), out, 6, 1);
	let o = 9;
	for (const s of ["r", "l"] as const) {
		dirOf(P(`${s}hipjoint`), P(`${s}femur`), out, o, 1);
		dirOf(P(`${s}femur`), P(`${s}tibia`), out, o + 3, 1);
		dirOf(P(`${s}tibia`), P(`${s}toes`), out, o + 6, FOOT_W);
		o += 9;
	}
	for (const s of ["r", "l"] as const) {
		dirOf(P(`${s}clavicle`), P(`${s}humerus`), out, o, 1);
		dirOf(P(`${s}humerus`), P(`${s}radius`), out, o + 3, 1);
		dirOf(P(`${s}radius`), P(`${s}fingers`), out, o + 6, HAND_W);
		o += 9;
	}
};
const ourWays = (k: Skeleton, out: number[]) => {
	dirOf(k.pelvis, k.chest, out, 0, SPINE_W);
	dirOf(k.armR.root, k.armL.root, out, 3, 1);
	dirOf(k.legR.root, k.legL.root, out, 6, 1);
	let o = 9;
	for (const l of [k.legR, k.legL]) {
		dirOf(l.root, l.mid, out, o, 1);
		dirOf(l.mid, l.end, out, o + 3, 1);
		dirOf(l.end, l.tip ?? l.end, out, o + 6, FOOT_W);
		o += 9;
	}
	for (const l of [k.armR, k.armL]) {
		dirOf(l.root, l.mid, out, o, 1);
		dirOf(l.mid, l.end, out, o + 3, 1);
		dirOf(l.end, l.tip ?? l.end, out, o + 6, HAND_W);
		o += 9;
	}
};
export const R = BONES * 3;
export const poseFrom = (x: readonly number[]): Pose => {
	const q: Partial<Pose> = { wide: 0, plant: 0 };
	FIT.forEach((k, i) => {
		q[k] = x[i]!;
	});
	return pose(q);
};
export const kept = (x: number[]) => {
	const [least, most] = bounds;
	FIT.forEach((k, i) => {
		x[i] = Math.min(
			most[k] ?? Infinity,
			Math.max(least[k] ?? -Infinity, x[i]!),
		);
	});
	return x;
};
// How far off the film our man is at `x` (into `r`), summed squared.
export const offBy = (
	x: readonly number[],
	film: number[],
	r: number[],
): number => {
	ourWays(skeleton(TYPICAL, poseFrom(x)), r);
	let e = 0;
	for (let m = 0; m < R; m++) {
		r[m] = r[m]! - film[m]!;
		e += r[m]! * r[m]!;
	}
	return e;
};
// (Solved in place: A x = y, A square.)
const solve = (A: number[][], y: number[]): number[] => {
	const n = y.length;
	const M = A.map((row, i) => [...row, y[i]!]);
	for (let c = 0; c < n; c++) {
		let p = c;
		for (let r = c + 1; r < n; r++) {
			if (Math.abs(M[r]![c]!) > Math.abs(M[p]![c]!)) {
				p = r;
			}
		}
		[M[c], M[p]] = [M[p]!, M[c]!];
		const d = M[c]![c]! || 1e-12;
		for (let r = 0; r < n; r++) {
			if (r !== c) {
				const f = M[r]![c]! / d;
				if (f !== 0) {
					for (let k = c; k <= n; k++) {
						M[r]![k] = M[r]![k]! - f * M[c]![k]!;
					}
				}
			}
		}
	}
	return M.map((row, i) => row[n]! / (row[i] || 1e-12));
};
// A frame's pose, from `x` on: `steps` steps, each taken only if it gets
// nearer. (A generator: it yields after every look at our man, so the work
// can be spread over frames of the page - see loadFinishes.)
// Held to `near`, the poses either side of his, when told to: every angle
// free to go where the film has it, those it hardly settles (which way a
// straight arm's elbow points) not wandering off.
const HOLD = 3e-5;
export function* fitFrame(
	x0: number[],
	film: number[],
	steps: number,
	near?: readonly number[],
): Generator<undefined, { x: number[]; e: number }> {
	const n = FIT.length;
	let x = [...x0];
	const r = new Array<number>(R).fill(0);
	const off = (y: readonly number[], into: number[]) => {
		let s = offBy(y, film, into);
		if (near) {
			for (let i = 0; i < n; i++) {
				const d = (y[i]! - near[i]!) / (NUDGE[FIT[i]!] ?? 0.5) / 2;
				s += HOLD * d * d;
			}
		}
		return s;
	};
	let e = off(x, r);
	let damp = 1e-2;
	const rn = new Array<number>(R).fill(0);
	for (let it = 0; it < steps; it++) {
		const Jc: number[][] = [];
		for (let i = 0; i < n; i++) {
			const h = NUDGE[FIT[i]!] ?? 0.5;
			const xp = [...x];
			xp[i] = xp[i]! + h;
			offBy(xp, film, rn);
			Jc.push(rn.map((val, m) => (val - r[m]!) / h));
			yield;
		}
		const A = Jc.map((a) =>
			Jc.map((c) => a.reduce((s, val, m) => s + val * c[m]!, 0)),
		);
		const g = Jc.map((col) => -col.reduce((s, val, m) => s + val * r[m]!, 0));
		if (near) {
			for (let i = 0; i < n; i++) {
				const w = HOLD / ((NUDGE[FIT[i]!] ?? 0.5) * 2) ** 2;
				A[i]![i] = A[i]![i]! + w;
				g[i] = g[i]! - w * (x[i]! - near[i]!);
			}
		}
		let better = false;
		for (let tries = 0; tries < 4 && !better; tries++) {
			const dx = solve(
				A.map((row, a) =>
					row.map((val, c) =>
						a === c ? val + damp * (val + 1e-6) + 1e-9 : val,
					),
				),
				g,
			);
			const xn = kept(x.map((val, i) => val + dx[i]!));
			const en = off(xn, rn);
			yield;
			if (en < e) {
				x = xn;
				e = en;
				for (let m = 0; m < R; m++) {
					r[m] = rn[m]!;
				}
				damp = Math.max(1e-4, damp / 3);
				better = true;
			} else {
				damp *= 4;
			}
		}
		if (!better) {
			break;
		}
	}
	return { x, e: near ? offBy(x, film, rn) : e };
}

// (A one-frame jump in a fitted angle - the film's tracking losing a limb
// for a frame - is the middle of it and its neighbours; then each eased a
// little toward theirs.)
export const smoothed = (xs: number[][]): number[][] => {
	const mid = xs.map((x, i) =>
		x.map((v, k) => {
			if (i === 0 || i === xs.length - 1) {
				return v;
			}
			const a = xs[i - 1]![k]!;
			const b = xs[i + 1]![k]!;
			return Math.max(Math.min(a, b), Math.min(Math.max(a, b), v));
		}),
	);
	return mid.map((x, i) =>
		x.map(
			(v, k) =>
				(2 * v +
					(mid[Math.max(0, i - 1)]![k] ?? v) +
					(mid[Math.min(mid.length - 1, i + 1)]![k] ?? v)) /
				4,
		),
	);
};

// A filmed man's poses, every `every`th frame of him: each fitted from the
// last (the first from his spine as the film has it); a frame the fit can't
// get near (MISFIT) left out. A generator, as fitFrame is.
export function* posesOf(
	m: Move,
	every = EVERY,
): Generator<undefined, { at: number[]; poses: Pose[]; errs: number[] }> {
	const j = new Float32Array(J * 3);
	const film = new Array<number>(R).fill(0);
	const at: number[] = [];
	const xs: number[][] = [];
	const errs: number[] = [];
	let x: number[] | undefined;
	for (let i = 0; i < m.n; i += every) {
		j.set(m.joints.subarray(i * J * 3, (i + 1) * J * 3));
		filmWays(j, film);
		const first = x === undefined;
		if (!x) {
			const t = trunkOf(j);
			const base = pose({});
			x = kept(
				FIT.map((k) =>
					k === "lean"
						? t.lean
						: k === "twist"
							? t.twist
							: k === "tilt"
								? t.tilt
								: base[k],
				),
			);
		}
		const f = yield* fitFrame(x, film, first ? STEPS_FIRST : STEPS);
		x = f.x;
		if (f.e <= MISFIT) {
			at.push(i);
			xs.push([...f.x]);
			errs.push(f.e);
		}
	}
	return { at, poses: smoothed(xs).map(poseFrom), errs };
}
