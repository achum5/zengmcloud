// REAL FINISHES AT THE RIM, FROM GAME FILM. NBA men's layups lifted off
// broadcast film a frame at a time - each a man's joints (see library.ts),
// gather to landing, with the moments it turns on: off the floor, the ball
// let go, down again (Move.marks) - fetched once (public/img/moves/
// finishes.bin, packed by moves/finishes.tool.test.ts) and put into
// the game's own language: each frame the pose (see poses.ts Pose) that
// puts our man's bones the ways the filmed man's went, found against the
// game's own skeleton. A finish at the rim (poses.ts LAYUPS) is then played
// from whichever filmed one goes the way its own keys do - up off the same
// feet, the ball carried up the same way - laid over its span: off the floor
// as it has him go up, the ball let go as it leaves his hand, down as it has
// him land; up as high as his own jump has him (the act's: the film's jump
// is the filmed man's); turned in the air as the filmed man was, from the
// way he went in to it, and back round to square as he comes down. One for
// the other hand is the same turned round (as every finish is: see poses.ts
// mirror). None that goes its way, or none in yet: its own keys, as ever.
//
// Only the picture: where the ball goes, and when, is the game's.

import {
	ANIMS,
	type AnimName,
	bodyOf,
	pose,
	type Pose,
	skeleton,
} from "../poses.ts";
import type { Skeleton, V3 } from "../poses.ts";
import { AT, J, type JointName, type Move, unpack } from "./library.ts";
import { trunkOf } from "./retarget.ts";

export const FINISHES_URL = "/img/moves/finishes.bin?v=1";

type Keys = [number, Pose][];
// A filmed finish laid over an act: his poses through it (as an act's own
// keys are), and how far round he is turned through it (radians, round to
// his right - see Finish's turn), each at its fraction of the act.
export type Film = { keys: Keys; turn: [number, number][] };
// (How far round he is turned at `u` of the act.)
export const filmTurnAt = (film: Film, u: number): number => {
	const t = film.turn;
	for (let k = 1; k < t.length; k++) {
		if (t[k]![0] >= u) {
			const [u0, a0] = t[k - 1]!;
			const [u1, a1] = t[k]!;
			return u1 > u0 ? a0 + ((a1 - a0) * Math.max(0, u - u0)) / (u1 - u0) : a1;
		}
	}
	return 0;
};

// A filmed finish as the game plays it: the pose each so often (`at`, its
// frames), and what it is.
export type Finish = {
	move: Move;
	at: number[];
	poses: Pose[];
	// How fast he came in to it (feet a second, our man's legs: see pace).
	pace: number;
	// How near our man came to him, off the floor (the fit's mean misfit).
	fit: number;
	// How far round he is, each pose, from the way he went in to it
	// (radians, round to his right, as the game's yaw turns): his hips
	// turned as the filmed man's were up to letting the ball go, then
	// coming back round to square by the time he is down.
	turn: number[];
};

// THE FIT. The pose's angles that turn our man's bones (a typical man's -
// see bodyOf) the ways the filmed man's point: his spine and the line of his
// shoulders, each leg's thigh, shin and foot, each arm's upper arm, forearm
// and hand - in his own frame, his hips square. Each frame from the last
// one's, a few steps of damped least squares on the game's own skeleton.
const FIT: (keyof Pose)[] = [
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
// reach.)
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
};
// How much each bone counts: his spine most, his hands and feet least (the
// film has them least surely).
const SPINE_W = 1.5;
const FOOT_W = 0.4;
const HAND_W = 0.3;
// Steps a frame (more for the first), every so many frames of the film.
const STEPS = 4;
const STEPS_FIRST = 15;
const EVERY = 2;
// A frame the fit can't get near (the filmed man's bones not a body's - a
// slip of the film's), left out: the poses either side of it carry over.
const MISFIT = 1.5;
// One our man can't follow closely in the air - no more off than this on
// the mean, there - left out: a filmed finish the film's tracking kept
// losing him in, not a good one to play.
const FIT_OFF = 0.25;

const TYPICAL = bodyOf();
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
const filmWays = (j: Float32Array, out: number[]) => {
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
const R = BONES * 3;
const poseFrom = (x: readonly number[]): Pose => {
	const q: Partial<Pose> = { wide: 0, plant: 0 };
	FIT.forEach((k, i) => {
		q[k] = x[i]!;
	});
	return pose(q);
};
const kept = (x: number[]) => {
	FIT.forEach((k, i) => {
		x[i] = Math.min(
			MOST[k] ?? Infinity,
			Math.max(LEAST[k] ?? -Infinity, x[i]!),
		);
	});
	return x;
};
// How far off the film our man is at `x` (into `r`), summed squared.
const offBy = (x: readonly number[], film: number[], r: number[]): number => {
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
function* fitFrame(
	x0: number[],
	film: number[],
	steps: number,
): Generator<undefined, { x: number[]; e: number }> {
	const n = FIT.length;
	let x = [...x0];
	const r = new Array<number>(R).fill(0);
	let e = offBy(x, film, r);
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
			const en = offBy(xn, film, rn);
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
	return { x, e };
}

// How fast he came in to it over the last quarter second before he left
// the floor (feet a second, our man's legs).
const PACE_S = 0.25;
const paceOf = (m: Move): number => {
	const off = m.marks?.off ?? 0;
	const a = Math.max(0, Math.round(off - PACE_S * m.fps));
	if (off <= a) {
		return 0;
	}
	const d = Math.hypot(
		m.root[off * 4]! - m.root[a * 4]!,
		m.root[off * 4 + 1]! - m.root[a * 4 + 1]!,
	);
	return (d * (TYPICAL.thigh + TYPICAL.shin) * m.fps) / (off - a);
};

// (A one-frame jump in a fitted angle - the film's tracking losing a limb
// for a frame - is the middle of it and its neighbours; then each eased a
// little toward theirs.)
const smoothed = (xs: number[][]): number[][] => {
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
// (Which way he went in to it, over the last of his time on the floor; and
// which way his hips faced a frame: x, z, as the move's root has them.)
const wayIn = (m: Move): [number, number] => {
	const off = m.marks?.off ?? 0;
	const a = Math.max(0, Math.round(off - PACE_S * m.fps));
	const wx = m.root[off * 4]! - m.root[a * 4]!;
	const wz = m.root[off * 4 + 1]! - m.root[a * 4 + 1]!;
	const n = Math.hypot(wx, wz);
	return n > 1e-6
		? [wx / n, wz / n]
		: [m.root[off * 4 + 2]!, m.root[off * 4 + 3]!];
};
const facing = (m: Move, i: number): [number, number] => [
	m.root[i * 4 + 2]!,
	m.root[i * 4 + 3]!,
];
// (Turned from (ax, az) to (bx, bz), anticlockwise, radians.)
const turnOf = (ax: number, az: number, bx: number, bz: number) =>
	Math.atan2(ax * bz - az * bx, ax * bx + az * bz);
function* finishOf(m: Move): Generator<undefined, Finish | undefined> {
	const j = new Float32Array(J * 3);
	const [wx, wz] = wayIn(m);
	const rel = m.marks?.release ?? 0;
	const land = m.marks?.land ?? m.n - 1;
	const film = new Array<number>(R).fill(0);
	const turned: number[] = [];
	let was = 0;
	const at: number[] = [];
	const xs: number[][] = [];
	let air = 0;
	let airN = 0;
	let x: number[] | undefined;
	for (let i = 0; i < m.n; i += EVERY) {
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
		if (i >= (m.marks?.off ?? 0) && i <= (m.marks?.land ?? m.n)) {
			air += f.e;
			airN++;
		}
		if (f.e <= MISFIT) {
			const [fx, fz] = facing(m, i);
			const now = turnOf(wx, wz, fx, fz);
			// (Kept going round, not back the short way past half a turn.)
			was =
				at.length === 0
					? now
					: was + Math.atan2(Math.sin(now - was), Math.cos(now - was));
			at.push(i);
			xs.push([...f.x]);
			turned.push(was);
		}
	}
	const poses = smoothed(xs).map(poseFrom);
	const fit = air / Math.max(1, airN);
	if (!m.marks || poses.length < 4 || fit > FIT_OFF) {
		return undefined;
	}
	// (As far round as he was at landing taken off again from letting the
	// ball go to landing - eased - so he comes down square.)
	const round = smoothed(turned.map((a) => [a])).map(([a]) => a!);
	let down = round.length - 1;
	for (let k = 0; k < at.length; k++) {
		if (at[k]! >= land) {
			down = k;
			break;
		}
	}
	const back = round[down]!;
	const turn = round.map((a, k) => {
		const i = at[k]!;
		if (i >= land) {
			return 0;
		}
		const w = Math.min(1, Math.max(0, (i - rel) / Math.max(1, land - rel)));
		return a - back * w * w * (3 - 2 * w);
	});
	return { move: m, at, poses, pace: paceOf(m), fit, turn };
}

// THE LIBRARY: each filmed finish as it is fitted - laid in with his right
// (see finishes.tool.test.ts) - in the order of the file.
let ready: Finish[] = [];
let loading: Promise<void> | undefined;
// (Bumped as they come in: what was worked out before is worked out again -
// see evaluate.ts filmedKeys.)
let version = 0;
export const finishesVersion = () => version;

// Fitted a little at a time on the page - no more than this long a go (ms),
// a go about each frame - so the picture never stutters for it; all of them
// in together once done.
const SLICE_MS = 4;
const SLICE_EVERY_MS = 16;
const fitAll = (moves: Move[]): Promise<void> =>
	new Promise((done) => {
		const todo = moves.map((m) => finishOf(m));
		const fitted: Finish[] = [];
		let k = 0;
		const go = () => {
			const until = performance.now() + SLICE_MS;
			while (k < todo.length && performance.now() < until) {
				const step = todo[k]!.next();
				if (step.done) {
					if (step.value) {
						fitted.push(step.value);
					}
					k += 1;
				}
			}
			if (k < todo.length) {
				setTimeout(go, SLICE_EVERY_MS);
			} else {
				ready = fitted;
				version += 1;
				done();
			}
		};
		go();
	});

export const loadFinishes = (): Promise<void> => {
	loading ??= fetch(FINISHES_URL)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`finishes: ${r.status}`);
			}
			// (Gzipped - see library.ts's pack.)
			return new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
		})
		.then((buf) => fitAll(unpack(buf)))
		.catch((error: unknown) => {
			// (Not to be had: tried again the next time it is asked for.)
			loading = undefined;
			throw error;
		});
	return loading;
};
// (For tests and tools: the library as given, fitted there and then.)
export const setFinishes = (moves: readonly Move[] | undefined) => {
	ready = [];
	version += 1;
	for (const m of moves ?? []) {
		const g = finishOf(m);
		let step = g.next();
		while (!step.done) {
			step = g.next();
		}
		if (step.value) {
			ready.push(step.value);
		}
	}
	loading = moves ? Promise.resolve() : undefined;
};
export const finishesNow = (): readonly Finish[] => ready;

// HOW AN ACT GOES: the fractions of it he leaves the floor at, lets the
// ball go at and lands at, and how long it is (ms).
export type Span = { off: number; release: number; land: number; ms: number };
// (Spans this near one another are the same span.)
const spanId = (span: Span) =>
	`${span.off.toFixed(3)} ${span.release.toFixed(3)} ${span.land.toFixed(3)} ${Math.round(span.ms / 10)}`;

// A filmed finish laid over a span: its frames before he leaves the floor
// played as fast as the film's own (as much of the gather as there is
// time for), its time in the air stretched or squeezed to the span's - off
// the floor, the ball gone and down again just as the span has them - and
// as much of its landing as is left, at its own pace.
const laid = new WeakMap<Finish, Map<string, Film>>();
export const keysOver = (fin: Finish, span: Span): Film => {
	const id = spanId(span);
	let byId = laid.get(fin);
	const had = byId?.get(id);
	if (had) {
		return had;
	}
	const m = fin.move;
	const { off, release, land } = m.marks as {
		off: number;
		release: number;
		land: number;
	};
	const fps = m.fps;
	const before = Math.min(off, (span.off * span.ms * fps) / 1000);
	const after = ((1 - span.land) * span.ms * fps) / 1000;
	// The film's frame `i` as a fraction of the act.
	const uOf = (i: number) =>
		i <= off
			? span.off - ((off - i) / Math.max(1e-6, before)) * span.off
			: i <= release
				? span.off +
					((i - off) / Math.max(1e-6, release - off)) *
						(span.release - span.off)
				: i <= land
					? span.release +
						((i - release) / Math.max(1e-6, land - release)) *
							(span.land - span.release)
					: span.land + ((i - land) / Math.max(1e-6, after)) * (1 - span.land);
	const keys: Keys = [];
	const turn: [number, number][] = [[0, 0]];
	fin.at.forEach((i, k) => {
		const u = uOf(i);
		if (u >= -0.05 && u <= 1.05) {
			keys.push([u, fin.poses[k]!]);
		}
		if (u > 0 && u < 1) {
			// (Come round into it from square over his time on the floor,
			// from the way the game has him facing as he goes into it.)
			const w = Math.min(1, u / Math.max(1e-6, span.off));
			turn.push([u, fin.turn[k]! * w * w * (3 - 2 * w)]);
		}
	});
	turn.push([1, 0]);
	// (From 0 to 1 whole: the first and last as they are at either end.)
	const at = (u: number): Pose => {
		for (let k = 1; k < keys.length; k++) {
			if (keys[k]![0] >= u) {
				const [u0, p0] = keys[k - 1]!;
				const [u1, p1] = keys[k]!;
				const w = u1 > u0 ? Math.min(1, Math.max(0, (u - u0) / (u1 - u0))) : 1;
				const out = { ...p0 };
				for (const f of FIT) {
					out[f] = p0[f] + (p1[f] - p0[f]) * w;
				}
				return out;
			}
		}
		return keys.at(-1)![1];
	};
	const inside = keys.filter(([u]) => u > 0 && u < 1);
	const out: Film = { keys: [[0, at(0)], ...inside, [1, at(1)]], turn };
	if (!byId) {
		byId = new Map();
		laid.set(fin, byId);
	}
	byId.set(id, out);
	return out;
};

// WHAT A FINISH IS, as either its own keys or a filmed one has it: off
// both feet or one - and if one, which - and the shooting hand's way up
// (how high over his head, how far out from his chest - whichever way, as
// he turns in the air - through the rise and as it goes), all on a typical
// man.
type Shape = { two: boolean; left: boolean; hand: number[] };
const keyedAt = (keys: Keys, u: number): Pose => {
	for (let k = 1; k < keys.length; k++) {
		if (keys[k]![0] >= u) {
			const [u0, p0] = keys[k - 1]!;
			const [u1, p1] = keys[k]!;
			const w = u1 > u0 ? (u - u0) / (u1 - u0) : 1;
			const out = { ...p0 };
			for (const f of Object.keys(p0) as (keyof Pose)[]) {
				out[f] = p0[f] + (p1[f] - p0[f]) * w;
			}
			return out;
		}
	}
	return keys.at(-1)![1];
};
// (Both feet down - within this of each other, feet - over the last of his
// time on the floor, this much of the act.)
const BOTH_DOWN = 0.3;
const LAST_DOWN = 0.08;
// (The shooting hand looked at so far up through the rise, and at the top.)
const RISE_AT = [0.25, 0.5, 0.75, 1];
const shapeOf = (keys: Keys, span: Span): Shape => {
	const sk = (u: number) => skeleton(TYPICAL, keyedAt(keys, u));
	let both = 0;
	const looks = 3;
	for (let k = 0; k < looks; k++) {
		const s = sk(span.off - (LAST_DOWN * (k + 0.5)) / looks);
		both += Math.abs(s.legR.end.u - s.legL.end.u) < BOTH_DOWN ? 1 : 0;
	}
	const atOff = sk(span.off - 0.01);
	const hand: number[] = [];
	for (const r of RISE_AT) {
		const s = sk(span.off + (span.release - span.off) * r);
		hand.push(
			s.armR.end.u - s.head.u,
			Math.hypot(s.armR.end.f - s.chest.f, s.armR.end.s - s.chest.s),
		);
	}
	return {
		two: both * 2 > looks,
		left: atOff.legL.end.u < atOff.legR.end.u,
		hand,
	};
};
const shapes = new WeakMap<Keys, Map<string, Shape>>();
const shapeOfKeys = (keys: Keys, span: Span): Shape => {
	let byId = shapes.get(keys);
	if (!byId) {
		byId = new Map();
		shapes.set(keys, byId);
	}
	const id = spanId(span);
	let s = byId.get(id);
	if (!s) {
		s = shapeOf(keys, span);
		byId.set(id, s);
	}
	return s;
};
// The shooting hand's way up no further from its own than this (feet, the
// root of the mean square) for a filmed one to go its way.
const HAND_OFF = 0.5;
// How much a man's pace in, against the filmed man's, counts beside that
// (feet a second, for as much as a foot of the hand's way).
const PACE_FOR = 6;

// The act's own keys (an act, see poses.ts ANIMS) over its span.
const ownKeysOf = (anim: AnimName): Keys | undefined => {
	const a = ANIMS[anim];
	return a.kind === "act" ? a.keys : undefined;
};

// HIS BALANCE IS THE GAME'S. How far his upper body leans over his hips -
// forward or back, and over to a side - is the one thing film gives least
// surely (each shot's camera tipped a little, read off the court's lines,
// tips the whole filmed man with it - and turned in the air, a lean to his
// side is a lean back from the rim). So a filmed finish leans as the act's
// own keys do, through it; what the filmed man did with his legs and arms,
// and how far round he turned, are the film's.
const balanced = new WeakMap<Film, Map<AnimName, Film>>();
const balancedAs = (film: Film, anim: AnimName, own: Keys): Film => {
	let byAnim = balanced.get(film);
	const had = byAnim?.get(anim);
	if (had) {
		return had;
	}
	const out: Film = {
		keys: film.keys.map(([u, q]) => {
			const o = keyedAt(own, u);
			return [u, { ...q, lean: o.lean, tilt: o.tilt }];
		}),
		turn: film.turn,
	};
	if (!byAnim) {
		byAnim = new Map();
		balanced.set(film, byAnim);
	}
	byAnim.set(anim, out);
	return out;
};

// THE PICK: for a finish of his (its anim, as it is drawn - his own way of
// it), over `span`, come in at `pace` - a filmed one that goes its way, the
// nearer his pace in and its way the likelier (`draw`, 0-1: the same for
// him every time he is drawn); none, its own keys.
export const finishFor = (
	anim: AnimName,
	span: Span,
	pace: number,
	draw: number,
): Film | undefined => {
	if (ready.length === 0) {
		return undefined;
	}
	const own = ownKeysOf(anim);
	if (!own) {
		return undefined;
	}
	const want = shapeOfKeys(own, span);
	const fits: [Film, number][] = [];
	for (const fin of ready) {
		const film = balancedAs(keysOver(fin, span), anim, own);
		const s = shapeOfKeys(film.keys, span);
		if (s.two !== want.two || (!s.two && s.left !== want.left)) {
			continue;
		}
		let d = 0;
		for (let k = 0; k < s.hand.length; k++) {
			d += (s.hand[k]! - want.hand[k]!) ** 2;
		}
		const off = Math.sqrt(d / s.hand.length);
		if (off > HAND_OFF) {
			continue;
		}
		fits.push([
			film,
			(off / HAND_OFF) ** 2 + ((pace - fin.pace) / PACE_FOR) ** 2,
		]);
	}
	if (fits.length === 0) {
		return undefined;
	}
	const odds = fits.map(([, cost]) => Math.exp(-cost));
	let x = draw * odds.reduce((a, b) => a + b, 0);
	for (let k = 0; k < fits.length; k++) {
		x -= odds[k]!;
		if (x <= 0) {
			return fits[k]![0];
		}
	}
	return fits.at(-1)![0];
};
