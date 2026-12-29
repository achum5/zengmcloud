// OUT AT THE SHOOTER, AND PAST HIM. A man closing out does not run to a spot
// in front of the shooter and stop there. An NBA one is still going 9.4 ft/s
// as the ball leaves if he had 11 ft or more to come .8 s before, and 8.7 .4 s
// after; more than half of those go by the shooter, on one side of him or the
// other, and turn round behind him. Where he brakes, how near he comes, which
// side he goes by and where he is a second later are one thing, not five: told
// only how far off to be, step by step (closeouts.ts), ours got there at 7,
// were down to 5 by .4 s after and went by one time in eleven.
//
// So he goes the way one of them went, all of it: from 1.6 s before the shot
// to 2 s after. The engine picks it as the shot nears (pickRun: the men who
// were where he is, going as he is, on a shooter who had had it as long) and
// has him go after it; as the ball leaves he goes on with it - or, not on one,
// or that one through where the shooter comes down, one is picked by how
// things turned out - till he has turned round (floor/inGame.ts,
// ../flyBy.ts). The runs are in closeRunWays.ts.
//
// THE SHOT'S FRAME: where the shooter is as it leaves is 0, x to the rim, y
// across, turned over so the shot is always from the one side.

import { BLOCK_RUNS } from "./blockRunWays.ts";
import { DIGITS, RUNS } from "./closeRunWays.ts";
import { RUN_LIKE } from "./shotLook.ts";

export type Pt = { x: number; y: number };

// (A run, ms from the ball leaving his hand.)
export const RUN_FROM = -1600;
export const RUN_TILL = 2000;
const EVERY = 400;
const KNOTS = (RUN_TILL - RUN_FROM) / EVERY + 1;
// (Where the shooter was, those of them before it left.)
const HIS = -RUN_FROM / EVERY;
const HEAD = 4;
const LONG = HEAD + KNOTS * 4 + HIS * 2;
const N = DIGITS.length;
const MID = (N - 1) / 2;
const MID2 = (N * N - 1) / 2;

// A MAN WHO GETS A HAND ON IT goes the way one who did went: a list of its own
// (blockRunWays.ts), written after these. Most of them are between him and the
// rim or beside him, a step or two off him half a second before; told only to be
// near him by then, ours came in flat out from ten feet off, went by, and blocked
// it from behind his back every other time in close (NBA men 1 in 8).
type Runs = {
	n: number;
	// (How many of them, the first, are the closeouts.)
	outs: number;
	// (A run after a run, x and y by turns: his, and the shooter's.)
	way: Float32Array;
	his: Float32Array;
	far: Float32Array;
	round: Float32Array;
	had: Float32Array;
	made: Uint8Array;
};
// (Read once, as one is first asked for.)
let read: Runs | undefined;
const runs = (): Runs => {
	if (!read) {
		const all = RUNS + BLOCK_RUNS;
		const n = all.length / LONG;
		read = {
			n,
			outs: RUNS.length / LONG,
			way: new Float32Array(n * KNOTS * 2),
			his: new Float32Array(n * (HIS + 1) * 2),
			far: new Float32Array(n),
			round: new Float32Array(n),
			had: new Float32Array(n),
			made: new Uint8Array(n),
		};
		const d = (i: number) => DIGITS.indexOf(all[i]!);
		for (let i = 0; i < n; i++) {
			const o = i * LONG;
			read.far[i] = d(o) * 0.5;
			read.round[i] = d(o + 1) * 2;
			read.had[i] = d(o + 2) * 0.05;
			read.made[i] = all[o + 3] === "1" ? 1 : 0;
			for (let k = 0; k < KNOTS * 2; k++) {
				const c = o + HEAD + k * 2;
				read.way[i * KNOTS * 2 + k] = (d(c) * N + d(c + 1) - MID2) * 0.01;
			}
			// (The last of his is where it left from: 0.)
			for (let k = 0; k < HIS * 2; k++) {
				read.his[i * (HIS + 1) * 2 + k] =
					(d(o + HEAD + KNOTS * 4 + k) - MID) * 0.5;
			}
		}
	}
	return read;
};

// Through n knots of q from o on, x of them on: smooth, on each.
export const onKnots = (
	q: Float32Array,
	o: number,
	n: number,
	at: number,
	out: Pt,
): Pt => {
	const x = Math.min(n - 1, Math.max(0, at));
	const k = Math.min(n - 2, Math.floor(x));
	const f = x - k;
	const f2 = f * f;
	const f3 = f2 * f;
	const h1 = 3 * f2 - 2 * f3;
	const g0 = (f3 - 2 * f2 + f) / 2;
	const g1 = (f3 - f2) / 2;
	const a = o + k * 2;
	const b = a + 2;
	const before = o + Math.max(0, k - 1) * 2;
	const after = o + Math.min(n - 1, k + 2) * 2;
	const by = (c: number) =>
		q[a + c]! * (1 - h1) +
		q[b + c]! * h1 +
		(q[b + c]! - q[before + c]!) * g0 +
		(q[after + c]! - q[a + c]!) * g1;
	out.x = by(0);
	out.y = by(1);
	return out;
};
// (The same, knots EVERY apart from RUN_FROM, at t.)
const along = (q: Float32Array, o: number, n: number, t: number, out: Pt): Pt =>
	onKnots(q, o, n, (t - RUN_FROM) / EVERY, out);
// Where the man on run i is, and the shooter he went out at (till it left).
export const runAt = (i: number, t: number, out: Pt): Pt =>
	along(runs().way, i * KNOTS * 2, KNOTS, t, out);
export const runHis = (i: number, t: number, out: Pt): Pt =>
	along(runs().his, i * (HIS + 1) * 2, HIS + 1, t, out);

export type ShotFrame = {
	x: number;
	y: number;
	// (To the rim; and which way across is over.)
	ux: number;
	uy: number;
	over: 1 | -1;
	far: number;
	round: number;
};
// A shot from S at the rim, on a floor whose middle is `mid`.
export const shotFrame = (S: Pt, rim: Pt, mid: Pt): ShotFrame => {
	const far = Math.max(0.1, Math.hypot(rim.x - S.x, rim.y - S.y));
	const c = mid.x >= rim.x ? 1 : -1;
	const round = Math.atan2(c * (S.y - rim.y), c * (S.x - rim.x));
	return {
		x: S.x,
		y: S.y,
		ux: (rim.x - S.x) / far,
		uy: (rim.y - S.y) / far,
		over: round >= 0 ? 1 : -1,
		far,
		round: Math.abs((round * 180) / Math.PI),
	};
};
const turned = (F: ShotFrame, x: number, y: number): Pt => ({
	x: x * F.ux + y * F.uy,
	y: F.over * (y * F.ux - x * F.uy),
});
// (Out of the frame again: where q is on the floor.)
export const onFloor = (F: ShotFrame, q: Pt): Pt => ({
	x: F.x + q.x * F.ux - F.over * q.y * F.uy,
	y: F.y + q.x * F.uy + F.over * q.y * F.ux,
});

// (How far apart two men coming out are: this many feet where they are - more
// of it farther off - and ft/s count the same, and this much of the rest.)
const LIKE_FT = 0.6;
const LIKE_FAR = 0.06;
const LIKE_V = 1.5;
const LIKE_SHOT = 4;
const LIKE_ROUND = 20;
const LIKE_HAD = 0.3;
const LIKE_HIS = 2.5;
const OTHER_END = 4;
// (Over this far off where he is: no use looking at the rest.)
const NOT_HIM = 60;
// (One of this many nearest is his, the nearer the likelier.)
const NEAREST = 12;
// (Theirs all had it at least this long, or no longer than it is told by, s.)
const HAD_MOST = 2.5;

// WHICH SIDE OF HIM a block comes from: 0 between him and the rim, 1 beside him, 2
// behind him, as he gets to it (ms after it leaves his hand). As one of the men who
// blocked a shot from about there got to it, any of them: left to where he happens to
// be a second and a half before, he is on the far side of the lane from the man driving
// it, and every other time the way that fits is to run by him.
const GETS_TO_IT = 100;
const SHOT_LIKE = 3;
const OTHER_SIDE = 90;
const sideOf = (i: number): 0 | 1 | 2 => {
	const at = runAt(i, GETS_TO_IT, { x: 0, y: 0 });
	const c = at.x / Math.max(0.1, Math.hypot(at.x, at.y));
	return c > 0.5 ? 0 : c > -0.5 ? 1 : 2;
};
const sideFor = (F: ShotFrame, u: number): 0 | 1 | 2 => {
	const R = runs();
	const like: number[] = [];
	for (let i = R.outs; i < R.n; i++) {
		if (Math.abs(R.far[i]! - Math.min(F.far, FAR_MOST)) <= SHOT_LIKE) {
			like.push(i);
		}
	}
	return like.length === 0
		? 0
		: sideOf(like[Math.min(like.length - 1, Math.floor(u * like.length))]!);
};
const FAR_MOST = 25;

// (How far off him run i has him as the ball goes, ft.)
const endOf = (i: number): number => {
	const at = runAt(i, 0, { x: 0, y: 0 });
	return Math.hypot(at.x, at.y);
};

// THE RUN of a man at P going V, t ms from the shot, by his draw u (0 to 1):
// before it, by how long the shooter will have had it, where he is and where
// he is to be EVERY ms on; after, by whether it is in. One that `ok` has for
// good, if one of them is. -1: nobody ever came from there.
export const pickRun = (
	F: ShotFrame,
	P: Pt,
	V: Pt,
	t: number,
	so: { had: number; his: Pt; then: Pt } | { made: boolean },
	u: number,
	ok?: (i: number) => boolean,
	// (To get a hand on it: one of those, and by this draw the side of him he gets
	// to it from.)
	block?: number,
	// (How far off him he is to be as it goes: shotLook.ts.)
	away?: number,
): number => {
	const R = runs();
	const from0 = block === undefined ? 0 : R.outs;
	const upTo = block === undefined ? R.outs : R.n;
	const side = block === undefined ? 0 : sideFor(F, block);
	const p = turned(F, P.x - F.x, P.y - F.y);
	const v = turned(F, V.x, V.y);
	const his = "his" in so && turned(F, so.his.x - F.x, so.his.y - F.y);
	const then = "his" in so && turned(F, so.then.x - F.x, so.then.y - F.y);
	const ft = LIKE_FT + LIKE_FAR * Math.hypot(p.x, p.y);
	const q = { x: 0, y: 0 };
	const near: { i: number; off: number }[] = [];
	for (let i = from0; i < upTo; i++) {
		runAt(i, t, q);
		let off = ((q.x - p.x) ** 2 + (q.y - p.y) ** 2) / (ft * ft);
		if (off > NOT_HIM) {
			continue;
		}
		const t0 = Math.max(RUN_FROM, t - 100);
		const s = (t + 100 - t0) / 1000;
		runAt(i, t + 100, q);
		const x = q.x;
		const y = q.y;
		runAt(i, t0, q);
		off +=
			(((x - q.x) / s - v.x) ** 2 + ((y - q.y) / s - v.y) ** 2) /
				(LIKE_V * LIKE_V) +
			((R.far[i]! - F.far) / LIKE_SHOT) ** 2 +
			((R.round[i]! - F.round) / LIKE_ROUND) ** 2;
		if ("made" in so) {
			off += (R.made[i] === 1) === so.made ? 0 : OTHER_END;
		} else if (his && then) {
			off += ((R.had[i]! - Math.min(HAD_MOST, so.had)) / LIKE_HAD) ** 2;
			runHis(i, t, q);
			off += ((q.x - his.x) ** 2 + (q.y - his.y) ** 2) / LIKE_HIS ** 2;
			runHis(i, Math.min(0, t + EVERY), q);
			off += ((q.x - then.x) ** 2 + (q.y - then.y) ** 2) / LIKE_HIS ** 2;
		}
		if (away !== undefined) {
			off += ((endOf(i) - away) / RUN_LIKE) ** 2;
		}
		if (block !== undefined && sideOf(i) !== side) {
			off += OTHER_SIDE;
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
	const good = ok ? near.filter(({ i }) => ok(i)) : near;
	const from = good.length > 0 ? good : near;
	if (from.length === 0) {
		return -1;
	}
	const w = from.map(({ off }) => Math.exp((from[0]!.off - off) / 2));
	let left = u * w.reduce((a, b) => a + b, 0);
	for (const [j, { i }] of from.entries()) {
		left -= w[j]!;
		if (left <= 0) {
			return i;
		}
	}
	return from.at(-1)!.i;
};

// Before the shot, in the engine's own tenths. (He is after his run EVERY
// tenth, off it where he was as he took it up, which goes over this many; and
// takes up another if he is this far off it, ft - kept off it, or run into -
// or the shooter is that far from where theirs was going, and he has been on
// it a while.)
const ONTO = 8;
const LOST = 2.5;
const LEAST = 4;
// (As near where his run has him as this, ft, is on it.)
export const RUN_BAND = 0.15;
// (From so near him, ft, it is no run any more: he is on him, and guards him by
// his own steps - guardStep.ts. All of them on runs, a man was within 3 ft of
// 17 jump shooters in 100, without any 14, NBA men of 12; but without any they
// closed at 5.5 ft/s from 9 to 13 ft off, where NBA men do at 7.7.)
export const RUN_LEAST = 5;
// (How hard he is kept to it - four times what a distance is, CLOSE_W: a run
// at a man goes nearer him, and by him, than the mover has anybody go, and
// weighed against that he pulled up short: closing at 1.2 ft/s as it left,
// theirs at 3.1, off men who had been within 7 ft .8 s before. And the move
// he makes is put right to it, by so much at most, ft: nextStep.ts STEP_PUT.)
export const RUN_W = 32;
export const RUN_PUT = 0.6;
// (Tenths before the shot he is on one from.)
export const RUN_ON = -RUN_FROM / 100;

export type CloseRun = {
	i: number;
	run: number;
	t: number;
	off: Pt;
	// (The tenth it goes.)
	rel: number;
	F: ShotFrame;
};
const closeRunAt = (o: CloseRun, f: number): Pt => {
	const at = onFloor(o.F, runAt(o.run, (f - o.rel) * 100, { x: 0, y: 0 }));
	const k = 1 - Math.min(1, (f - o.t) / ONTO);
	const w = k * k * (3 - 2 * k);
	return { x: at.x + o.off.x * w, y: at.y + o.off.y * w };
};
// (Is he on it still at tenth f, at P then?)
export const stillOn = (o: CloseRun, f: number, P: Pt): boolean => {
	const at = closeRunAt(o, f);
	return Math.hypot(at.x - P.x, at.y - P.y) <= LOST;
};
// Where man i, at P going V at tenth t, is to be at tenth t + ahead: on the
// run he had, `was`, or another. `his` is the shooter's way; `rng` drawn from
// once for each run taken up.
export const closeRunTo = (
	was: CloseRun | undefined,
	i: number,
	t: number,
	ahead: number,
	rel: number,
	F: ShotFrame,
	P: Pt,
	V: Pt,
	had: number,
	his: (f: number) => Pt,
	rng: () => number,
	block?: number,
	away?: number,
): { on: CloseRun; to: Pt } | undefined => {
	const next = Math.min(rel, t + EVERY / 100);
	let on = was?.i === i && was.rel === rel ? was : undefined;
	if (on) {
		const at = closeRunAt(on, t);
		if (Math.hypot(at.x - P.x, at.y - P.y) > LOST) {
			on = undefined;
		} else if (t - on.t >= LEAST) {
			const m = onFloor(F, runHis(on.run, (next - rel) * 100, { x: 0, y: 0 }));
			const h = his(next);
			if (Math.hypot(m.x - h.x, m.y - h.y) > LOST) {
				on = undefined;
			}
		}
	}
	if (!on) {
		const run = pickRun(
			F,
			P,
			V,
			(t - rel) * 100,
			{ had, his: his(t), then: his(next) },
			rng(),
			undefined,
			block,
			away,
		);
		if (run < 0) {
			return;
		}
		on = { i, run, t, rel, F, off: { x: 0, y: 0 } };
		const at = closeRunAt(on, t);
		on.off = { x: P.x - at.x, y: P.y - at.y };
	}
	return { on, to: closeRunAt(on, t + ahead) };
};
