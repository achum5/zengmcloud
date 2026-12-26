// HIS WAY TO HIS SHOT, UP, AND DOWN. An NBA man does not go to where he
// shoots from, stop, and then shoot: he is still coming. One who catches it
// for a three is on his way to the ball all the while it comes, 3.5 ft/s
// .8 s before it leaves him and 3 ft/s .6 s before, and brakes over his last
// two steps; one off the dribble comes at 8 and is still going 2.3 as it
// leaves. And he goes up the way he was coming, or on in under it, or back
// from his man, and lands .4 ft to 1.8 ft from where he left the floor. All
// of it is one thing. Told only where to be and when, ours ran at the spot
// at 6 ft/s from 2 s out, were there a second early and stood on it.
//
// So he goes the way one of them went, all of it: from 2.4 s before the ball
// leaves his hand till he is down. The engine picks it as the shot nears, of
// the men who were where he is, going as he is, to a shot from about there,
// who had it as long; he follows it, and the floor (../floor/inGame.ts) has
// his last strides, his flight and where he lands off the same one. The ways
// are in shotRunWays.ts; the frame is the closeouts' (closeRuns.ts).
//
// A STEP-BACK is one of these too, and never came out of them: no more than one
// in thirty of the ways is one, and where he was and how he was going as his run
// was picked says nothing of it. So a shot said to be one (shotKinds.ts) is
// picked among theirs alone: into his man, planted 1.5 ft nearer than he shoots
// from and 3 ft off to the side, 0.8 s before it leaves him, and back at 5 ft/s,
// still going 2.5 as it does.

import { onFloor, type ShotFrame } from "./closeRuns.ts";
import { DIGITS } from "./closeRunWays.ts";
import { SHOT_RUN_AT, SHOT_RUNS, STEP_BACK_RUNS } from "./shotRunWays.ts";

type Pt = { x: number; y: number };

const KNOTS = SHOT_RUN_AT.length;
export const SHOT_RUN_FROM = SHOT_RUN_AT[0]!;
export const SHOT_RUN_TILL = SHOT_RUN_AT.at(-1)!;
const LEFT = SHOT_RUN_AT.indexOf(0);
const HEAD = 3;
const LONG = HEAD + (KNOTS - 1) * 4;
const N = DIGITS.length;
const MID2 = (N * N - 1) / 2;

type Runs = {
	n: number;
	// (A run after a run, x and y by turns.)
	way: Float32Array;
	far: Float32Array;
	round: Float32Array;
	had: Float32Array;
	// (The step-backs come after the rest, from this one on; and when each
	// planted for it, ms from the ball leaving him.)
	steps: number;
	plant: Float32Array;
};
// (Read once, as one is first asked for.)
let read: Runs | undefined;
const runs = (): Runs => {
	if (!read) {
		const steps = SHOT_RUNS.length / LONG;
		const back = STEP_BACK_RUNS.length / (LONG + 1);
		const n = steps + back;
		read = {
			n,
			way: new Float32Array(n * KNOTS * 2),
			far: new Float32Array(n),
			round: new Float32Array(n),
			had: new Float32Array(n),
			steps,
			plant: new Float32Array(back),
		};
		for (let i = 0; i < n; i++) {
			const said = i < steps ? SHOT_RUNS : STEP_BACK_RUNS;
			const d = (c: number) => DIGITS.indexOf(said[c]!);
			const o = i < steps ? i * LONG : (i - steps) * (LONG + 1);
			read.far[i] = d(o) * 0.5;
			read.round[i] = d(o + 1) * 2;
			read.had[i] = d(o + 2) * 0.05;
			for (let k = 0; k < (KNOTS - 1) * 2; k++) {
				const c = o + HEAD + k * 2;
				// (Where he let it go from is 0.)
				const at = k + (k >= LEFT * 2 ? 2 : 0);
				read.way[i * KNOTS * 2 + at] = (d(c) * N + d(c + 1) - MID2) * 0.01;
			}
			if (i >= steps) {
				read.plant[i - steps] = d(o + LONG) * -20;
			}
		}
	}
	return read;
};

// When the man on run i planted to step back, ms from the ball leaving his hand;
// none, no step-back.
export const steppedBack = (i: number): number | undefined => {
	const { n, steps, plant } = runs();
	return i < steps ? undefined : plant[(i < n ? i : i - n + steps) - steps];
};

// Where the man on run i is, t ms from the ball leaving his hand. (Past the last
// of them: a step-back the other way round, his left for his right.)
export const shotRunAt = (i: number, t: number, out: Pt): Pt => {
	const { n, steps, way: q } = runs();
	if (i >= n) {
		shotRunAt(i - n + steps, t, out);
		out.y = -out.y;
		return out;
	}
	const T = SHOT_RUN_AT;
	const x = Math.min(T.at(-1)!, Math.max(T[0]!, t));
	let k = 0;
	while (k < KNOTS - 2 && T[k + 1]! <= x) {
		k++;
	}
	const h = T[k + 1]! - T[k]!;
	const f = (x - T[k]!) / h;
	const f2 = f * f;
	const f3 = f2 * f;
	const h1 = 3 * f2 - 2 * f3;
	const p = Math.max(0, k - 1);
	const s = Math.min(KNOTS - 1, k + 2);
	const g0 = ((f3 - 2 * f2 + f) * h) / (T[k + 1]! - T[p]!);
	const g1 = ((f3 - f2) * h) / (T[s]! - T[k]!);
	const o = i * KNOTS * 2;
	const at = (c: number) => {
		const a = q[o + k * 2 + c]!;
		const b = q[o + k * 2 + 2 + c]!;
		return (
			a * (1 - h1) +
			b * h1 +
			(b - q[o + p * 2 + c]!) * g0 +
			(q[o + s * 2 + c]! - a) * g1
		);
	};
	out.x = at(0);
	out.y = at(1);
	return out;
};

// (How far apart two shooters on their way are: this many feet where they
// are - more of it farther off - and ft/s count the same, and this much of
// the rest; and where he is to catch it.)
const LIKE_FT = 0.6;
const LIKE_FAR = 0.06;
const LIKE_V = 1.5;
const LIKE_SHOT = 4;
const LIKE_ROUND = 20;
const LIKE_HAD = 0.3;
const LIKE_CATCH = 1.2;
// (Over this far off where he is: no use looking at the rest.)
const NOT_HIM = 60;
// (One of this many nearest is his, the nearer the likelier.)
const NEAREST = 12;
// (No farther round the floor than this, degrees, he has room to step back either
// way, as they had: there are few enough of them, from three above all, that the
// nearest was often well off where he was.)
const BOTH_WAYS = 50;
// (Theirs all had it no longer than it is told by, s.)
const HAD_MOST = 3;

const turned = (F: ShotFrame, x: number, y: number): Pt => ({
	x: x * F.ux + y * F.uy,
	y: F.over * (y * F.ux - x * F.uy),
});

// THE WAY of a man at P going V (ft/s), t ms from his shot in frame F, who
// will have had it `had` s, by his draw u (0 to 1); one still to catch it,
// where he is to and when (ms from the shot). -1: nobody ever came from there.
export const pickShotRun = (
	F: ShotFrame,
	P: Pt,
	V: Pt,
	t: number,
	had: number,
	u: number,
	caught?: { at: Pt; t: number },
	// (Said to be a step-back: one of theirs. Else one of the rest.)
	back = false,
): number => {
	const R = runs();
	const p = turned(F, P.x - F.x, P.y - F.y);
	const v = turned(F, V.x, V.y);
	const c = caught && turned(F, caught.at.x - F.x, caught.at.y - F.y);
	const ft = LIKE_FT + LIKE_FAR * Math.hypot(p.x, p.y);
	const h = Math.min(HAD_MOST, had);
	const q = { x: 0, y: 0 };
	const t0 = Math.max(SHOT_RUN_FROM, t - 100);
	const s = (t + 100 - t0) / 1000;
	const near: { i: number; off: number }[] = [];
	const turns = F.round < BOTH_WAYS ? R.n - R.steps : 0;
	for (let i = back ? R.steps : 0; i < (back ? R.n + turns : R.steps); i++) {
		const his = i < R.n ? i : i - R.n + R.steps;
		shotRunAt(i, t, q);
		let off = ((q.x - p.x) ** 2 + (q.y - p.y) ** 2) / (ft * ft);
		if (off > NOT_HIM) {
			continue;
		}
		shotRunAt(i, t + 100, q);
		const x = q.x;
		const y = q.y;
		shotRunAt(i, t0, q);
		off +=
			(((x - q.x) / s - v.x) ** 2 + ((y - q.y) / s - v.y) ** 2) /
				(LIKE_V * LIKE_V) +
			((R.far[his]! - F.far) / LIKE_SHOT) ** 2 +
			((R.round[his]! - F.round) / LIKE_ROUND) ** 2 +
			((R.had[his]! - h) / LIKE_HAD) ** 2;
		if (c) {
			shotRunAt(i, caught.t, q);
			off += ((q.x - c.x) ** 2 + (q.y - c.y) ** 2) / LIKE_CATCH ** 2;
		}
		if (near.length < NEAREST || off < near.at(-1)!.off) {
			let j = near.length;
			while (j > 0 && near[j - 1]!.off > off) {
				j -= 1;
			}
			near.splice(j, 0, { i, off });
			near.length = Math.min(near.length, NEAREST);
		}
	}
	if (near.length === 0) {
		return -1;
	}
	const w = near.map(({ off }) => Math.exp((near[0]!.off - off) / 2));
	let left = u * w.reduce((a, b) => a + b, 0);
	for (const [j, { i }] of near.entries()) {
		left -= w[j]!;
		if (left <= 0) {
			return i;
		}
	}
	return near.at(-1)!.i;
};

// (Shot from this far out and more, ft, as theirs were; and a step-back.)
export const SHOT_RUN_OUT = 12;
export const STEP_BACK_OUT = 9.5;
// A MAN ABOUT TO STEP BACK HAS BEEN WORKING BY WHERE HE DOES: with the ball 2.4 s
// before he lets it go he is 10 ft off it at the middle, twice that one time in
// nine (134 of theirs who had it by then) - ours, coming to it from anywhere, was
// 16, and flew into his plant. So the last BACK_ON tenths he is no farther off it
// than one of theirs, by his draw, and what a man covers till then at BACK_PACE.
const BACK_WITHIN = [7, 9, 11, 14, 18, 23] as const;
const BACK_PACE = 0.7;
export const BACK_ON = 50;
// (In from farther at this at the most, ft a tenth; as near as this is there, ft.)
export const BACK_MOST = 1.2;
export const BACK_BAND = 1;
export const backWithin = (u: number, left: number): number => {
	const x = Math.min(1, Math.max(0, u)) * (BACK_WITHIN.length - 1);
	const k = Math.min(BACK_WITHIN.length - 2, Math.floor(x));
	return (
		BACK_WITHIN[k]! +
		(BACK_WITHIN[k + 1]! - BACK_WITHIN[k]!) * (x - k) +
		BACK_PACE * Math.max(0, left - SHOT_RUN_ON)
	);
};
// In the engine's own tenths: from this many before the shot. (He is after
// his run each tenth, off it where he was as he took it up, which goes over
// this many - or what there is; and takes up another if he is this far off
// it, ft: kept off it, or run into.)
export const SHOT_RUN_ON = -SHOT_RUN_FROM / 100;
const ONTO = 8;
const LOST = 2.5;
// (As near where his run has him as this, ft, is on it; how hard he is kept
// to it, and by how much at most, ft, the move he makes is put right to it:
// as the men out at him, closeRuns.ts.)
export const SHOT_RUN_BAND = 0.1;
export const SHOT_RUN_W = 32;
export const SHOT_RUN_PUT = 0.8;

export type ShotRun = {
	run: number;
	t: number;
	off: Pt;
	// (The tenth it goes.)
	rel: number;
	F: ShotFrame;
};
const shotRunTo = (o: ShotRun, f: number): Pt => {
	const at = onFloor(o.F, shotRunAt(o.run, (f - o.rel) * 100, { x: 0, y: 0 }));
	const k =
		1 - Math.min(1, (f - o.t) / Math.max(1, Math.min(ONTO, o.rel - o.t)));
	const w = k * k * (3 - 2 * k);
	return { x: at.x + o.off.x * w, y: at.y + o.off.y * w };
};
// (Is he on it still at tenth f, at P then?)
export const onShotRun = (o: ShotRun, f: number, P: Pt): boolean => {
	const at = shotRunTo(o, f);
	return Math.hypot(at.x - P.x, at.y - P.y) <= LOST;
};
// Where he, at P going V at tenth t, is to be `ahead` tenths on: on the run
// he had, `was`, or another.
export const goShotRun = (
	was: ShotRun | undefined,
	t: number,
	ahead: number,
	rel: number,
	F: ShotFrame,
	P: Pt,
	V: Pt,
	had: number,
	caught: { at: Pt; t: number } | undefined,
	rng: () => number,
	back = false,
): { on: ShotRun; to: Pt } | undefined => {
	let on = was?.rel === rel && onShotRun(was, t, P) ? was : undefined;
	if (!on) {
		const run = pickShotRun(
			F,
			P,
			V,
			(t - rel) * 100,
			had,
			rng(),
			caught && { at: caught.at, t: (caught.t - rel) * 100 },
			back,
		);
		if (run < 0) {
			return;
		}
		const at = onFloor(F, shotRunAt(run, (t - rel) * 100, { x: 0, y: 0 }));
		on = { run, t, rel, F, off: { x: P.x - at.x, y: P.y - at.y } };
	}
	return { on, to: shotRunTo(on, t + ahead) };
};
