// A FILMED FINISH, PUT INTO THE GAME'S LANGUAGE (see finish.ts, which plays
// them). An NBA man's layup or dunk lifted off broadcast film a frame at a
// time - his joints (see library.ts), gather to landing, with the moments it
// turns on (Move.marks) - each frame the pose that puts our man's bones the
// ways the filmed man's went, found against the game's own skeleton; how
// fast he came in; how far round he turned in the air. A second or so's work
// a finish on a phone: done ahead, and kept with the game
// (finishes.tool.test.ts), never on the page.

import type { Pose } from "../poses.ts";
import {
	filmWays,
	fitFrame,
	FIT,
	kept,
	MISFIT,
	offBy,
	poseFrom,
	R,
	smoothed,
	STEPS_FIRST,
	TYPICAL,
} from "./fit.ts";
import { type Finish, type Marks, SAYS } from "./finish.ts";
import { J, type Move } from "./library.ts";

// One our man can't follow closely in the air - no more off than this on
// the mean, there - left out: a filmed finish the film's tracking kept
// losing him in, not a good one to play.
export const FIT_OFF = 0.25;
// (Poses kept about this many a second.)
const POSES_S = 30;

// How fast he came in to it over the last quarter second before he left
// the floor (feet a second, our man's legs).
const PACE_S = 0.25;
const paceOf = (m: Move, marks: Marks): number => {
	const off = marks.off;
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

// (Which way he went in to it, over the last of his time on the floor; and
// which way his hips faced a frame: x, z, as the move's root has them. Up
// from where he stood, or as good as, he went the way he faced.)
const STOOD = 8;
const wayIn = (m: Move, marks: Marks): [number, number] => {
	const off = marks.off;
	const a = Math.max(0, Math.round(off - PACE_S * m.fps));
	const wx = m.root[off * 4]! - m.root[a * 4]!;
	const wz = m.root[off * 4 + 1]! - m.root[a * 4 + 1]!;
	const n = Math.hypot(wx, wz);
	return paceOf(m, marks) > STOOD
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

// THE POSES, A FRAME AT A TIME. Following the last frame's (fit.ts posesOf)
// loses an arm that comes down past his ear, or swings round behind him: the
// angles that got it up there can't be eased into the ones it comes down
// on. With the time to look, each frame is come at from more than one way -
// the frame before's, the frame after's, and an arm or a leg put afresh
// wherever is near - and the run of them chosen that follows him closest
// with no limb thrown round from one frame to the next.
const every = (...of: number[][]): number[][] =>
	of.reduce<number[][]>(
		(all, xs) => all.flatMap((a) => xs.map((x) => [...a, x])),
		[[]],
	);
const ARMS = every(
	[-40, 10, 60, 110, 160],
	[-30, 5, 40, 80],
	[-60, 0, 60],
	[10, 60, 110],
);
const LEGS = every([-30, 20, 70], [10, 60, 110], [-50, 0, 50], [-0.2, 0.3]);
const LIMBS: [(keyof Pose)[], number[][]][] = [
	[["shN", "abN", "elbowN", "elN"], ARMS],
	[["shF", "abF", "elbowF", "elF"], ARMS],
	[["hipN", "kneeN", "spinN", "wideN"], LEGS],
	[["hipF", "kneeF", "spinF", "wideF"], LEGS],
];
const run = <T>(g: Generator<undefined, T>): T => {
	for (;;) {
		const s = g.next();
		if (s.done) {
			return s.value;
		}
	}
};
type Try = { x: number[]; e: number };
// (An angle gone so far round from one frame to the next counts as much as
// a misfit of 1: degrees, a frame at 30 a second.)
const THROWN = 30;
const FEET = new Set<keyof Pose>(["wideN", "wideF", "toeN", "toeF"]);
// (His feet and hands are held the game's own way - see fit.ts FOOT_W: how
// near the rest of him came is how near he came.)
const ENDS = [5, 8, 11, 14];
// (`most`: a frame no nearer than this is left out.)
export const posesNear = (m: Move, step: number, most = MISFIT) => {
	const at: number[] = [];
	const films: number[][] = [];
	for (let i = 0; i < m.n; i += step) {
		at.push(i);
		const film = new Array<number>(R).fill(0);
		filmWays(m.joints.slice(i * J * 3, (i + 1) * J * 3), film);
		films.push(film);
	}
	const r = new Array<number>(R).fill(0);
	const tries: Try[][] = at.map(() => []);
	const from = (order: number[]) => {
		let x = kept(FIT.map(() => 10));
		for (const k of order) {
			const got = run(
				fitFrame(x, films[k]!, STEPS_FIRST, k === order[0] ? undefined : x),
			);
			({ x } = got);
			tries[k]!.push(got);
		}
	};
	const there = at.map((_, k) => k);
	from(there);
	from(there.toReversed());
	for (const k of there) {
		const came = tries[k]!.slice();
		for (const near of came) {
			let { x } = near;
			for (const [angles, ways] of LIMBS) {
				const put = angles.map((a) => FIT.indexOf(a));
				let least = offBy(x, films[k]!, r);
				let best = x;
				for (const way of ways) {
					const y = [...x];
					put.forEach((i, n) => {
						y[i] = way[n]!;
					});
					const e = offBy(y, films[k]!, r);
					if (e < least) {
						least = e;
						best = y;
					}
				}
				x = best;
			}
			tries[k]!.push(run(fitFrame(x, films[k]!, STEPS_FIRST, x)));
		}
	}
	// (And on from a frame that got near after all.)
	for (const [order, back] of [
		[there, 1],
		[there.toReversed(), -1],
	] as const) {
		for (const k of order) {
			const last = tries[k - back];
			if (last) {
				const best = last.reduce((a, b) => (b.e < a.e ? b : a));
				tries[k]!.push(run(fitFrame(best.x, films[k]!, STEPS_FIRST, best.x)));
			}
		}
	}
	// The run of them.
	const apart = (a: Try, b: Try) =>
		a.x.reduce(
			(s, v, i) => s + (FEET.has(FIT[i]!) ? 0 : ((v - b.x[i]!) / THROWN) ** 2),
			0,
		);
	const cost = tries.map((of) => of.map(({ e }) => e));
	const via = tries.map((of) => of.map(() => 0));
	for (let k = 1; k < tries.length; k++) {
		tries[k]!.forEach((t, n) => {
			let least = Infinity;
			tries[k - 1]!.forEach((p, q) => {
				const c = cost[k - 1]![q]! + apart(p, t);
				if (c < least) {
					least = c;
					via[k]![n] = q;
				}
			});
			cost[k]![n]! += least;
		});
	}
	const picked: Try[] = [];
	let n = cost.at(-1)!.indexOf(Math.min(...cost.at(-1)!));
	for (let k = tries.length - 1; k >= 0; k--) {
		picked[k] = tries[k]![n]!;
		n = via[k]![n]!;
	}
	// (And each held to the ones either side of it.)
	for (let sweep = 0; sweep < 4; sweep++) {
		for (let k = 1; k < picked.length - 1; k++) {
			const near = picked[k]!.x.map(
				(_, i) => (picked[k - 1]!.x[i]! + picked[k + 1]!.x[i]!) / 2,
			);
			picked[k] = run(fitFrame(picked[k]!.x, films[k]!, STEPS_FIRST, near));
		}
	}
	const good = there.filter((k) => picked[k]!.e <= most);
	return {
		at: good.map((k) => at[k]!),
		poses: smoothed(good.map((k) => picked[k]!.x)).map(poseFrom),
		errs: good.map((k) => {
			offBy(picked[k]!.x, films[k]!, r);
			let e = 0;
			r.forEach((d, i) => {
				e += ENDS.includes(Math.floor(i / 3)) ? 0 : d * d;
			});
			return e;
		}),
	};
};

// How near our man came to him in the air (the fit's mean misfit), and the
// finish as the game plays it.
export const finishOf = (m: Move): { fit: number; fin: Finish } => {
	const marks = m.marks as Marks;
	const { at, poses, errs } = posesNear(
		m,
		Math.max(1, Math.round(m.fps / POSES_S)),
	);
	let air = 0;
	let airN = 0;
	const [wx, wz] = wayIn(m, marks);
	let was = 0;
	const turned = at.map((i, k) => {
		if (i >= marks.off && i <= marks.land) {
			air += errs[k]!;
			airN++;
		}
		const now = turnOf(wx, wz, ...facing(m, i));
		// (Kept going round, not back the short way past half a turn.)
		was =
			k === 0
				? now
				: was + Math.atan2(Math.sin(now - was), Math.cos(now - was));
		return was;
	});
	// (As far round as he was at landing taken off again from letting the
	// ball go to landing - eased - so he comes down square.)
	const round = smoothed(turned.map((a) => [a])).map(([a]) => a!);
	const { release, land } = marks;
	const down = at.findIndex((i) => i >= land);
	const back = round.at(down)!;
	const per = SAYS.length + 1;
	const rows = new Float32Array(at.length * per);
	at.forEach((i, k) => {
		const w = Math.min(
			1,
			Math.max(0, (i - release) / Math.max(1, land - release)),
		);
		rows.set(
			[
				...SAYS.map((f) => poses[k]![f]),
				i >= land ? 0 : round[k]! - back * w * w * (3 - 2 * w),
			],
			k * per,
		);
	});
	return {
		fit: air / Math.max(1, airN),
		fin: {
			name: m.name,
			kind: m.kind,
			fps: m.fps,
			marks,
			pace: Math.round(paceOf(m, marks) * 10) / 10,
			at,
			rows,
		},
	};
};
