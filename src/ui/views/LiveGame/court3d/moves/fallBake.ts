// A MAN LOSING HIS FEET, PUT INTO THE GAME'S LANGUAGE (see falls.ts, which
// plays them). An NBA man rocked back on his heels, down on his seat, up
// over one hand and away - lifted off broadcast film a frame at a time, his
// joints (see library.ts) where they were on the floor - each frame the pose
// that puts our man's bones the ways his went, his hands, his feet and his
// seat on the floor where, and as long as, the filmed man's were: a hand
// down holds him up, and stays put. Worked out ahead and kept with the game
// (falls.tool.test.ts), never on the page.

import { type Pose, skeleton, type V3 } from "../poses.ts";
import { posesNear } from "./finishBake.ts";
import {
	filmWays,
	FIT,
	fittedDown,
	kept,
	offBy,
	poseFrom,
	R,
	smoothed,
	TYPICAL,
} from "./fit.ts";
import type { Fall } from "./falls.ts";
import { AT, J, type JointName, type Move } from "./library.ts";

// What touches the floor: each joint, whose of ours it is, how high it is
// with that part of him down (feet, ours; the filmed man's is said by its
// own height off the floor), and how sure the film is of it.
type Touch = {
	of: JointName[];
	at: (sk: ReturnType<typeof skeleton>) => V3;
	down: number;
	film: number;
};
// (His seat: his hips this high off the floor sat on it.)
export const SEAT_UP = 0.47;
const TOUCH: Touch[] = [
	{
		of: ["rtibia"],
		at: (s) => s.legR.end,
		down: TYPICAL.ankleH,
		film: 0.28,
	},
	{
		of: ["ltibia"],
		at: (s) => s.legL.end,
		down: TYPICAL.ankleH,
		film: 0.28,
	},
	{ of: ["rradius"], at: (s) => s.armR.end, down: 0.22, film: 0.24 },
	{ of: ["lradius"], at: (s) => s.armL.end, down: 0.22, film: 0.24 },
	{
		of: ["lhipjoint", "rhipjoint"],
		at: (s) => s.pelvis,
		down: SEAT_UP,
		film: 0.42,
	},
];
// Nothing of him through the floor: these no lower than this.
const CLEAR: [(sk: ReturnType<typeof skeleton>) => V3, number][] = [
	[(s) => s.legR.end, TYPICAL.ankleH],
	[(s) => s.legL.end, TYPICAL.ankleH],
	[(s) => s.legR.tip!, 0.1],
	[(s) => s.legL.tip!, 0.1],
	[(s) => s.legR.mid, 0.24],
	[(s) => s.legL.mid, 0.24],
	[(s) => s.armR.mid, 0.2],
	[(s) => s.armL.mid, 0.2],
	[(s) => s.armR.end, 0.2],
	[(s) => s.armL.end, 0.2],
	[(s) => s.armR.tip!, 0.07],
	[(s) => s.armL.tip!, 0.07],
	[(s) => s.pelvis, SEAT_UP],
];
// (Down: within this of the floor, feet, and going no faster than this,
// feet a second.)
const DOWN_NEAR = 0.2;
const DOWN_PACE = 2.2;
const TOUCH_W = 5;
const CLEAR_W = 5;
const ROOT_W = 0.35;
const NEAR_W = 6e-3;

const LEG = TYPICAL.thigh + TYPICAL.shin;
// (The filmed man's ankle, stood on that foot: feet.)
const ANKLE_FILM = 0.28;

export const fallOf = (
	m: Move,
	// (How long his legs are, feet: everything of his is over that.)
	filmLeg: number,
): { fall: Fall; off: number; slip: number } => {
	const { at, poses } = fittedDown(() => posesNear(m, 1));
	const P = (i: number, n: JointName) => {
		const o = (i * J + AT[n]) * 3;
		const [x, z, fx, fz] = m.root.subarray(i * 4, i * 4 + 4) as unknown as [
			number,
			number,
			number,
			number,
		];
		const s = m.joints[o]!;
		const f = m.joints[o + 2]!;
		// (Over the floor, legs: his left is (fz, -fx).)
		return {
			x: x + s * fz + f * fx,
			z: z - s * fx + f * fz,
			u: m.joints[o + 1]! + ANKLE_FILM / filmLeg,
		};
	};
	const [x0, z0, fx0, fz0] = [m.root[0]!, m.root[1]!, m.root[2]!, m.root[3]!];
	// Every frame of the film: each touch's place (ours, feet), and whether
	// it is down.
	const spots = at.map((i) =>
		TOUCH.map(({ of, film, down }) => {
			const mean = (k: number) => {
				const ps = of.map((n) => P(Math.min(m.n - 1, Math.max(0, k)), n));
				return {
					x: ps.reduce((s, p) => s + p.x, 0) / ps.length,
					z: ps.reduce((s, p) => s + p.z, 0) / ps.length,
					u: ps.reduce((s, p) => s + p.u, 0) / ps.length,
				};
			};
			const p = mean(i);
			const a = mean(i - 1);
			const b = mean(i + 1);
			const pace =
				(Math.hypot(b.x - a.x, b.z - a.z) * filmLeg * m.fps) /
				Math.max(1, Math.min(m.n - 1, i + 1) - Math.max(0, i - 1));
			const up = p.u * filmLeg - film;
			const dx = p.x - x0;
			const dz = p.z - z0;
			const w =
				Math.min(1, Math.max(0, 1.6 - up / DOWN_NEAR)) *
				Math.min(1, Math.max(0, 2 - pace / DOWN_PACE));
			return {
				f: (dx * fx0 + dz * fz0) * LEG,
				s: (dx * fz0 - dz * fx0) * LEG,
				u: down + Math.max(0, up) * (LEG / filmLeg),
				w,
			};
		}),
	);
	const turned: number[] = [];
	at.forEach((i, k) => {
		const fx = m.root[i * 4 + 2]!;
		const fz = m.root[i * 4 + 3]!;
		const now = Math.atan2(fx0 * fz - fz0 * fx, fx0 * fx + fz0 * fz);
		const was = turned[k - 1] ?? 0;
		turned.push(was + Math.atan2(Math.sin(now - was), Math.cos(now - was)));
	});
	const round = smoothed(turned.map((a) => [a])).map(([a]) => a!);
	const films = at.map((i) => {
		const film = new Array<number>(R).fill(0);
		filmWays(m.joints.slice(i * J * 3, (i + 1) * J * 3), film);
		return film;
	});
	const roots = at.map((i) => {
		const dx = m.root[i * 4]! - x0;
		const dz = m.root[i * 4 + 1]! - z0;
		return [(dx * fx0 + dz * fz0) * LEG, (dx * fz0 - dz * fx0) * LEG];
	});
	// How far off at `v` - his pose's angles, then where he is (three): the
	// film's ways, what touches the floor, nothing through it.
	const n = FIT.length;
	const ways = new Array<number>(R).fill(0);
	const resid = (v: number[], k: number, near: number[] | undefined) => {
		const x = v.slice(0, n);
		offBy(x, films[k]!, ways);
		const r = [...ways];
		const sk = skeleton(TYPICAL, poseFrom(x));
		const c = Math.cos(round[k]!);
		const s = Math.sin(round[k]!);
		const [rf, rs, lift] = v.slice(n) as [number, number, number];
		TOUCH.forEach((t, q) => {
			const spot = spots[k]![q]!;
			const p = t.at(sk);
			// (Round to his right: his forward falls that much to his right.)
			const f = rf + p.f * c + p.s * s;
			const l = rs + p.s * c - p.f * s;
			const w = spot.w * TOUCH_W;
			r.push(
				(f - spot.f) * w * 0.6,
				(l - spot.s) * w * 0.6,
				(p.u + lift - spot.u) * w,
			);
		});
		for (const [of, least] of CLEAR) {
			r.push(Math.max(0, least - of(sk).u - lift) * CLEAR_W);
		}
		r.push((rf - roots[k]![0]!) * ROOT_W, (rs - roots[k]![1]!) * ROOT_W);
		// (His hips as high as the filmed man's.)
		const hip =
			((P(at[k]!, "lhipjoint").u + P(at[k]!, "rhipjoint").u) / 2) * LEG;
		r.push((sk.pelvis.u + lift - hip) * 0.8);
		if (near) {
			v.forEach((a, i) => {
				r.push(
					(a - near[i]!) * (i < n ? NEAR_W * (FINE.has(i) ? 60 : 1) : 1.2),
				);
			});
		}
		return r;
	};
	const FINE = new Set(
		["wideN", "wideF", "toeN", "toeF"].map((k) => FIT.indexOf(k as keyof Pose)),
	);
	const step = (v0: number[], k: number, near: number[] | undefined) => {
		let v = v0;
		let r = resid(v, k, near);
		let e = r.reduce((s, a) => s + a * a, 0);
		let damp = 1e-2;
		for (let it = 0; it < 14; it++) {
			const cols = v.map((_, i) => {
				const h = i >= n || FINE.has(i) ? 0.01 : 0.4;
				const w = [...v];
				w[i] = w[i]! + h;
				const q = resid(w, k, near);
				return q.map((a, z) => (a - r[z]!) / h);
			});
			const A = cols.map((a) =>
				cols.map((b) => a.reduce((s, x, z) => s + x * b[z]!, 0)),
			);
			const g = cols.map((a) => -a.reduce((s, x, z) => s + x * r[z]!, 0));
			let better = false;
			for (let tries = 0; tries < 5 && !better; tries++) {
				const d = solved(
					A.map((row, i) =>
						row.map((a, j) => (i === j ? a * (1 + damp) + 1e-9 : a)),
					),
					g,
				);
				const w = v.map((a, i) => a + d[i]!);
				const next = [...fittedDown(() => kept(w.slice(0, n))), ...w.slice(n)];
				const q = resid(next, k, near);
				const f = q.reduce((s, a) => s + a * a, 0);
				if (f < e) {
					better = true;
					damp = Math.max(1e-5, damp / 4);
					v = next;
					r = q;
					e = f;
				} else {
					damp *= 5;
				}
			}
			if (!better) {
				break;
			}
		}
		return v;
	};
	let all: number[][] = at.map((_, k) => {
		const x = FIT.map((f) => poses[k]![f]);
		const sk = skeleton(TYPICAL, poses[k]!);
		const hip =
			((P(at[k]!, "lhipjoint").u + P(at[k]!, "rhipjoint").u) / 2) * LEG;
		return [...x, roots[k]![0]!, roots[k]![1]!, hip - sk.pelvis.u];
	});
	all = all.map((v, k) => step(v, k, undefined));
	for (let sweep = 0; sweep < 6; sweep++) {
		for (const odd of [0, 1]) {
			for (let k = odd; k < all.length; k += 2) {
				const a = all[k - 1] ?? all[k + 1]!;
				const b = all[k + 1] ?? all[k - 1]!;
				all[k] = step(
					all[k]!,
					k,
					all[k]!.map((_, i) => (a[i]! + b[i]!) / 2),
				);
			}
		}
	}
	// How far what is down slips, on the mean (feet a frame), and how far his
	// bones are off the film's.
	let slip = 0;
	let slips = 0;
	let off = 0;
	const put = all.map((v, k) => {
		const sk = skeleton(TYPICAL, poseFrom(v.slice(0, n)));
		const c = Math.cos(round[k]!);
		const s = Math.sin(round[k]!);
		off += offBy(v.slice(0, n), films[k]!, ways);
		return TOUCH.map((t) => {
			const p = t.at(sk);
			return [
				v[n]! + p.f * c + p.s * s,
				v[n + 1]! + p.s * c - p.f * s,
			] as const;
		});
	});
	for (let k = 1; k < put.length; k++) {
		TOUCH.forEach((_, q) => {
			if (q < 4 && spots[k]![q]!.w > 0.9 && spots[k - 1]![q]!.w > 0.9) {
				slip += Math.hypot(
					put[k]![q]![0] - put[k - 1]![q]![0],
					put[k]![q]![1] - put[k - 1]![q]![1],
				);
				slips++;
			}
		});
	}
	const rows = new Float32Array(at.length * (n + 4));
	all.forEach((v, k) => {
		rows.set([...v.slice(0, n), round[k]!, ...v.slice(n)], k * (n + 4));
	});
	return {
		fall: { name: m.name, fps: m.fps, at, rows },
		off: off / all.length,
		slip: slip / Math.max(1, slips),
	};
};
const solved = (A: number[][], y: number[]): number[] => {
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
			const f = r === c ? 0 : M[r]![c]! / d;
			if (f !== 0) {
				for (let k = c; k <= n; k++) {
					M[r]![k] = M[r]![k]! - f * M[c]![k]!;
				}
			}
		}
	}
	return M.map((row, i) => row[n]! / (row[i] || 1e-12));
};
