// A MAN LOSING HIS FEET, PUT INTO THE GAME'S LANGUAGE (see falls.ts, which
// plays them). An NBA man rocked back on his heels, down on his seat, up
// over one hand and away - lifted off broadcast film a frame at a time, his
// joints (see library.ts) where they were on the floor - each frame the pose
// that puts our man's bones the ways his went, his hands, his feet and his
// seat on the floor where, and as long as, the filmed man's were: a hand
// down holds him up, and stays put. And a man gone down flat, the same way
// from recorded movement (see layOf). Worked out ahead and kept with the game
// (falls.tool.test.ts), never on the page.

import {
	footSlope,
	footUnder,
	type Limb,
	type Pose,
	skeleton,
	type V3,
} from "../poses.ts";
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
import { type Fall, FALL_PER } from "./falls.ts";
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
const THROWN_W = 2.2;
const THROWN = 10;
const NEAR_W = 3e-2;
// (Where his hips are, each frame between those next to it: they are too heavy
// to jump as a foot or a hand comes down.)
const ROOT_NEAR_W = 5;
// (How high he is off it, going down flat.)
const LOW_W = 2;
// (A man who ends up on the floor: his hips come down and up as the filmed
// man's all through it.)
const HIPS_W = 4;
const DOWN_W = 12;

// (A frame this far off the film's is still his: bent as nobody is on his feet, and
// put on the floor where the filmed man was after this.)
const ROUGH = 2.5;

const LEG = TYPICAL.thigh + TYPICAL.shin;
// (The filmed man's ankle, stood on that foot: feet.)
const ANKLE_FILM = 0.28;

export const fallOf = (
	m: Move,
	// (How long his legs are, feet: everything of his is over that.)
	filmLeg: number,
	// (Whether he is laid out on the floor in it: see layOf.)
	lies = false,
): { fall: Fall; off: number; slip: number } => {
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
	const lays = lies ? layOf(m, P) : undefined;
	const stood = lays?.stood ?? m;
	const { at, poses } = fittedDown(() => posesNear(stood, 1, ROUGH));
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
		const fx = stood.root[i * 4 + 2]!;
		const fz = stood.root[i * 4 + 3]!;
		const now = Math.atan2(fx0 * fz - fz0 * fx, fx0 * fx + fz0 * fz);
		const was = turned[k - 1] ?? 0;
		turned.push(was + Math.atan2(Math.sin(now - was), Math.cos(now - was)));
	});
	const round = smoothed(turned.map((a) => [a])).map(([a]) => a!);
	const films = at.map((i) => {
		const film = new Array<number>(R).fill(0);
		filmWays(stood.joints.slice(i * J * 3, (i + 1) * J * 3), film);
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
	const lay = at.map((i) => lays?.lay[i] ?? [0, 0, 0]);
	const posed = (x: number[], k: number): Pose => {
		const q = poseFrom(x);
		[q.layF, q.layS, q.layU] = lay[k]! as [number, number, number];
		return q;
	};
	// (Thrown into it, his hips go on as the filmed man's did, and his foot
	// gives.)
	const rootsW = at.map((_, k) => {
		const [a, b] = [
			roots[Math.max(0, k - 1)]!,
			roots[Math.min(k + 1, at.length - 1)]!,
		];
		const pace = (Math.hypot(b[0]! - a[0]!, b[1]! - a[1]!) * m.fps) / 2;
		return ROOT_W + (lies ? Math.min(1, pace / THROWN) * THROWN_W : 0);
	});
	const resid = (v: number[], k: number, near: number[] | undefined) => {
		const x = v.slice(0, n);
		offBy(x, films[k]!, ways);
		const r = [...ways];
		const sk = skeleton(TYPICAL, posed(x, k));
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
		r.push(
			(rf - roots[k]![0]!) * rootsW[k]!,
			(rs - roots[k]![1]!) * rootsW[k]!,
		);
		// (His hips as high as the filmed man's: all the more the more he is
		// turned over.)
		const hip =
			((P(at[k]!, "lhipjoint").u + P(at[k]!, "rhipjoint").u) / 2) * LEG;
		const laid = Math.min(
			1,
			Math.max(0, (Math.hypot(...lay[k]!) - LEANS) / (LIES - LEANS)),
		);
		r.push((sk.pelvis.u + lift - hip) * (lies ? HIPS_W : 0.8 + LOW_W * laid));
		if (lies) {
			// (Turned over, he is already resting on whatever of him is lowest
			// - poses.ts laidOver: up off that in the air, never down into it.
			// And his shoulders: lying there, not held up off it by a leg under
			// him.)
			const neck =
				((P(at[k]!, "lclavicle").u + P(at[k]!, "rclavicle").u) / 2) * LEG;
			r.push(
				Math.min(0, lift) * DOWN_W * laid,
				((sk.armL.root.u + sk.armR.root.u) / 2 + lift - neck) * LOW_W * laid,
			);
		}
		if (lies) {
			// (His feet trailing behind him no further open than ankles go.)
			for (const l of [sk.legR, sk.legL]) {
				r.push(Math.max(0, opened(l) - OPENS) * OPENS_W);
			}
		}
		if (near) {
			v.forEach((a, i) => {
				r.push(
					(a - near[i]!) *
						(i < n ? NEAR_W * (FINE.has(i) ? 60 : 1) : ROOT_NEAR_W),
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
		const sk = skeleton(TYPICAL, posed(x, k));
		const hip =
			((P(at[k]!, "lhipjoint").u + P(at[k]!, "rhipjoint").u) / 2) * LEG;
		return [...x, roots[k]![0]!, roots[k]![1]!, hip - sk.pelvis.u];
	});
	all = all.map((v, k) => step(v, k, undefined));
	const off2 = (v: number[], k: number, near: number[]) =>
		resid(v, k, near).reduce((s, a) => s + a * a, 0);
	const hips = (v: number[], k: number) =>
		skeleton(TYPICAL, posed(v.slice(0, n), k)).pelvis.u + v[n + 2]!;
	const films2 = (k: number) =>
		((P(at[k]!, "lhipjoint").u + P(at[k]!, "rhipjoint").u) / 2) * LEG;
	const jumps = (v: number[], k: number, w: number[], j: number) =>
		at[j] === undefined
			? 0
			: Math.abs(hips(v, k) - hips(w, j) - films2(k) + films2(j));
	for (let sweep = 0; sweep < 6; sweep++) {
		for (const odd of [0, 1]) {
			for (let k = odd; k < all.length; k += 2) {
				const a = all[k - 1] ?? all[k + 1]!;
				const b = all[k + 1] ?? all[k - 1]!;
				const near = all[k]!.map((_, i) => (a[i]! + b[i]!) / 2);
				let v = step(all[k]!, k, near);
				// (Settled on another way to hold himself than the frames next to
				// it, his hips jumping where the film's do not: theirs, if it does
				// as well.)
				if (Math.max(jumps(v, k, a, k - 1), jumps(v, k, b, k + 1)) > JUMPS) {
					for (const from of [a, b, near]) {
						const w = step(from, k, near);
						if (off2(w, k, near) < off2(v, k, near)) {
							v = w;
						}
					}
				}
				all[k] = v;
			}
		}
	}
	// How far what is down slips, on the mean (feet a frame), and how far his
	// bones are off the film's.
	let slip = 0;
	let slips = 0;
	let off = 0;
	const put = all.map((v, k) => {
		const sk = skeleton(TYPICAL, posed(v.slice(0, n), k));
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
	const rows = new Float32Array(at.length * FALL_PER);
	all.forEach((v, k) => {
		rows.set(
			[...v.slice(0, n), round[k]!, ...v.slice(n), ...lay[k]!],
			k * FALL_PER,
		);
	});
	return {
		fall: { name: m.name, fps: m.fps, at, rows },
		off: off / all.length,
		slip: slip / Math.max(1, slips),
	};
};
// How far his ankle is open, the line from it to his toes down from square to his
// shin (radians): so far past where it is with his foot flat on the floor.
const OPENS = 50 / 57.2958 + footSlope(TYPICAL);
const OPENS_W = 8;
// (Feet, one frame to the next.)
const JUMPS = 0.1;
const opened = ({ mid, end, tip, toes = 0 }: Limb): number => {
	const shin = [end.f - mid.f, end.s - mid.s, end.u - mid.u] as const;
	const foot = [tip!.f - end.f, tip!.s - end.s, tip!.u - end.u] as const;
	const along =
		(shin[0] * foot[0] + shin[1] * foot[1] + shin[2] * foot[2]) /
		(Math.hypot(...shin) * Math.hypot(...foot));
	return Math.asin(Math.max(-1, Math.min(1, along))) + footUnder(toes);
};
// HOW HE IS TURNED OVER, a man who goes down flat: the frame of his hips -
// across them, and up his back - turned back to stood up straight, facing
// the way he does along the floor (on his feet or his side, the way his
// front does; on his chest, where his head points; on his back, where his
// feet do - so it goes round smoothly as he rolls from one to the other).
// What is left is how he bends, as on his feet: `stood`, the same man turned
// up onto them. (Turned less than LEANS he is only bent over: his back's to
// do, eased into turning by LIES. And at either end of it, on his feet.)
const LEANS = 35;
const LIES = 65;
const ENDS = 5;
const layOf = (
	m: Move,
	P: (i: number, n: JointName) => { x: number; z: number; u: number },
): { stood: Move; lay: number[][] } => {
	type W = [number, number, number];
	const dot = (a: W, b: W) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
	const less = (a: W, b: W, k: number): W => [
		a[0] - b[0] * k,
		a[1] - b[1] * k,
		a[2] - b[2] * k,
	];
	const unit = (a: W): W => {
		const l = Math.hypot(...a) || 1;
		return [a[0] / l, a[1] / l, a[2] / l];
	};
	const cross = (a: W, b: W): W => [
		a[1] * b[2] - a[2] * b[1],
		a[2] * b[0] - a[0] * b[2],
		a[0] * b[1] - a[1] * b[0],
	];
	// (The floor's own frame: x, -z, up - a man facing x has -z on his left.)
	const at = (i: number, n: JointName): W => {
		const p = P(Math.min(m.n - 1, Math.max(0, i)), n);
		return [p.x, -p.z, p.u];
	};
	const mean = (i: number, of: (i: number) => W): W => {
		const sum: W = [0, 0, 0];
		for (const [d, w] of [
			[-2, 1],
			[-1, 2],
			[0, 3],
			[1, 2],
			[2, 1],
		] as const) {
			const v = of(i + d);
			sum[0] += v[0] * w;
			sum[1] += v[1] * w;
			sum[2] += v[2] * w;
		}
		return unit(sum);
	};
	const root = new Float32Array(m.root);
	const joints = new Float32Array(m.joints);
	const lay: number[][] = [];
	for (let i = 0; i < m.n; i++) {
		const across = mean(i, (k) =>
			unit(less(at(k, "lhipjoint"), at(k, "rhipjoint"), 1)),
		);
		const back = mean(i, (k) => {
			const c = [at(k, "lclavicle"), at(k, "rclavicle")] as const;
			const h = [at(k, "lhipjoint"), at(k, "rhipjoint")] as const;
			return unit([
				c[0][0] + c[1][0] - h[0][0] - h[1][0],
				c[0][1] + c[1][1] - h[0][1] - h[1][1],
				c[0][2] + c[1][2] - h[0][2] - h[1][2],
			]);
		});
		const up = unit(less(back, across, dot(back, across)));
		const front = cross(across, up);
		const face = Math.atan2(
			front[1] - up[1] * front[2],
			front[0] - up[0] * front[2],
		);
		const c = Math.cos(face);
		const s = Math.sin(face);
		// (Each of his ways, in that frame: forward, his left, up.)
		const own = (v: W): W => [v[0] * c + v[1] * s, v[1] * c - v[0] * s, v[2]];
		const [f, l, u] = [own(front), own(across), own(up)];
		const turn = Math.acos(
			Math.min(1, Math.max(-1, (f[0] + l[1] + u[2] - 1) / 2)),
		);
		const k = unit([l[2] - u[1], u[0] - f[2], f[1] - l[0]]);
		const deg = (turn * 180) / Math.PI;
		const ease = (x: number) => {
			const w = Math.min(1, Math.max(0, x));
			return w * w * (3 - 2 * w);
		};
		const by =
			turn *
			ease((deg - LEANS) / (LIES - LEANS)) *
			ease(i / ENDS) *
			ease((m.n - 1 - i) / ENDS);
		lay.push(k.map((a) => (a * by * 180) / Math.PI));
		root[i * 4 + 2] = c;
		root[i * 4 + 3] = -s;
		// (Turned back by it, about his hips.)
		const cb = Math.cos(by);
		const sb = Math.sin(by);
		const [hr, hl] = [at(i, "rhipjoint"), at(i, "lhipjoint")];
		const hips: W = [(hr[0] + hl[0]) / 2, (hr[1] + hl[1]) / 2, 0];
		const high = (hr[2] + hl[2]) / 2;
		for (const [name, o] of Object.entries(AT) as [JointName, number][]) {
			const v = own(less(at(i, name), hips, 1));
			v[2] -= high;
			const x = cross(k, v);
			const along = dot(k, v) * (1 - cb);
			joints.set(
				[
					v[1] * cb - x[1] * sb + k[1] * along,
					v[2] * cb - x[2] * sb + k[2] * along + high,
					v[0] * cb - x[0] * sb + k[0] * along,
				],
				(i * J + o) * 3,
			);
		}
	}
	return { stood: { ...m, root, joints }, lay };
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
