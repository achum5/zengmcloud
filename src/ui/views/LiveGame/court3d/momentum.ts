// NOBODY CHANGES PACE IN NO TIME. A man going somewhere is two hundred pounds
// of him going there, and all he has to speed up, pull up or turn with is his
// shoes on the floor: real men's hips change by no more than so much a second,
// whatever they are at. Where each of ours goes is laid down by one thing after
// another - the play, the chase for a ball off the rim, the run back, what comes
// with a shot, the walk to the line - each of them a way a man could go, and
// each handing him to the next wherever that has him, going however it has him
// going: between the two he was over there, or off the other way at a run, in a
// twentieth of a second.
//
// So here, once it is settled where each man goes, whoever settled it: all of
// his way in one, and wherever it asks more of him than his shoes can give, the
// nearest way to it that does not. He pulls up sooner for what he is about to
// turn back from, swings wide round what he would have turned on the spot for,
// and is where the play has him everywhere else, to the inch.
//
// The nearest way: of all those with no push in them harder than GRIP, the one
// least off where he was sent (squares of it, added up), a step at a time. Each
// step's push has a price (`price`), nothing where he is within his shoes and as
// much as it takes where he is not: found by asking for the way those prices
// make, putting each one up by how much harder than GRIP it still is there and
// down by how much less, and asking again.
import {
	type BallSeg,
	type CourtTimeline,
	IN_PLACE,
	type Move,
	type Track,
} from "./director.ts";
import { asideTo, floorSpotTo, forgetTurns } from "./evaluate.ts";
import { TYPICAL_LB, weighs } from "./heavy.ts";
import { cutAt, type Joins, type Sample, STEP_MS, toMoves } from "./stepper.ts";

// The hardest he pushes off the floor, feet a second a second, over a step of it
// (STEP_MS): NBA men's tracking has one moment in ten thousand harder than 41.
const GRIP = 40;
// (Harder than this much more of it, his way is looked at.)
const OVER = 1.05;
// His way is his own again within this long (ms) either side of what was asked
// of him there.
const ROOM = 1500;
// (Farther than this in one step (feet), he was put there, not sent - as he is
// as the picture cuts, or he comes onto the floor.)
const PUT = 10;
// (Nearer than this to where he was, feet: the same way.)
const SAME = 0.02;
// (As he was sent for more than this many steps: laid anew either side of it.)
const OWN = 10;
const ROUNDS = 400;
// How much more it takes to have him off his spot as the ball leaves his hands
// or comes to them, this long (ms) either side of it - and as long as he stands
// there set, in a screen say: he has pulled up by then.
const TOUCH = 25;
const TOUCH_MS = 75;
// (Where he is held to be: as he goes on into the next part of the game, or
// comes out of the last.)
const HELD = 1e6;
// How cheap a push gets, and how dear.
const LEAST = 1e-9;
// HOW MUCH OF IT HIS WEIGHT TAKES. What is a hard stop for a guard is a harder
// one for a man sixty pounds heavier, who goes at it sooner and rounder: at the
// same pace NBA men of 260 brake and turn about a tenth less hard than men of
// 210 (the hardest 3% of it, 211 men, SportVU), and over 41 or so nobody does. So
// every push has a price for a heavy man, small ones too: this much (the same
// squares, feet, a step) for so many pounds
// over an ordinary man's.
const HEAVY = 0.3;
const MOST = 1e9;
const FIRST = 1e-3;

const S = STEP_MS / 1000;

const touchesOf = (ball: readonly BallSeg[]): Map<number, number[]> => {
	const out = new Map<number, number[]>();
	const add = (pid: number, t: number) => {
		const has = out.get(pid);
		if (has) {
			has.push(t);
		} else {
			out.set(pid, [t]);
		}
	};
	for (const s of ball) {
		if (s.kind === "fly") {
			if ("pid" in s.from) {
				add(s.from.pid, s.t0);
			}
			if ("pid" in s.to) {
				add(s.to.pid, s.t1);
			}
		}
	}
	return out;
};

// The way of `n` steps at `px`, `py` (each worth `w` to be on), nowhere pushed
// harder than GRIP: written over them.
const withinGrip = (
	n: number,
	px: Float64Array,
	py: Float64Array,
	w: Float64Array,
	his: number,
): void => {
	const x = px.slice(0, n);
	const y = py.slice(0, n);
	// (`price[k]`: of the push at step k, 1 to n - 2.)
	const price = new Float64Array(n).fill(Math.max(FIRST, his));
	price[0] = 0;
	price[n - 1] = 0;
	const d = new Float64Array(n);
	const e = new Float64Array(n);
	const f = new Float64Array(n);
	const most = (GRIP * S * S) ** 2;
	const least = Math.max(LEAST, his);
	for (let round = 0; round < ROUNDS; round++) {
		// (The sums for it, five to a row and the same either side of the middle:
		// each row worked out off the two before it, and back.)
		for (let k = 0; k < n; k++) {
			const a = k > 0 ? price[k - 1]! : 0;
			const b = price[k]!;
			const c = k + 1 < n ? price[k + 1]! : 0;
			let dd = w[k]! + a + 4 * b + c;
			let ee = -2 * (b + c);
			const ff = c;
			let gx = w[k]! * px[k]!;
			let gy = w[k]! * py[k]!;
			if (k > 0) {
				const m = e[k - 1]!;
				dd -= m * m * d[k - 1]!;
				ee -= m * f[k - 1]! * d[k - 1]!;
				gx -= m * x[k - 1]!;
				gy -= m * y[k - 1]!;
			}
			if (k > 1) {
				const m = f[k - 2]!;
				dd -= m * m * d[k - 2]!;
				gx -= m * x[k - 2]!;
				gy -= m * y[k - 2]!;
			}
			d[k] = dd;
			e[k] = k + 1 < n ? ee / dd : 0;
			f[k] = k + 2 < n ? ff / dd : 0;
			x[k] = gx;
			y[k] = gy;
		}
		for (let k = n - 1; k >= 0; k--) {
			let gx = x[k]! / d[k]!;
			let gy = y[k]! / d[k]!;
			if (k + 1 < n) {
				gx -= e[k]! * x[k + 1]!;
				gy -= e[k]! * y[k + 1]!;
			}
			if (k + 2 < n) {
				gx -= f[k]! * x[k + 2]!;
				gy -= f[k]! * y[k + 2]!;
			}
			x[k] = gx;
			y[k] = gy;
		}
		let worst = 0;
		for (let k = 1; k < n - 1; k++) {
			const ax = x[k - 1]! - 2 * x[k]! + x[k + 1]!;
			const ay = y[k - 1]! - 2 * y[k]! + y[k + 1]!;
			const over = Math.sqrt((ax * ax + ay * ay) / most);
			worst = Math.max(worst, over);
			price[k] = Math.min(
				MOST,
				Math.max(least, price[k]! * Math.min(4, Math.max(0.25, over))),
			);
		}
		if ((round > 8 || his > 0) && worst < OVER) {
			break;
		}
	}
	px.set(x);
	py.set(y);
};

type Joined = CourtTimeline & { joins?: Joins };
const keeps = (
	tl: Joined,
	tr: Track,
	from: number,
	touches: readonly number[],
) => {
	const his = HEAVY * Math.max(0, weighs(tl, tr.pid) - TYPICAL_LB);
	const at = { x: 0, y: 0 };
	// (Held where he goes into this part, or out of it: as both have him there.)
	const held: [number, number][] = [];
	const { from: J0, to: J1 } = tl.joins ?? {};
	if (J0) {
		held.push([-Infinity, J0.t + STEP_MS]);
	}
	if (J1) {
		held.push([J1.t - 2 * STEP_MS, Infinity]);
	}
	// (Stood where he starts out till his first run, and where his last left him
	// after it.)
	const first = Math.max(from, (tr.moves[0]?.t0 ?? Infinity) - ROOM);
	const last = Math.min(tl.end, (tr.moves.at(-1)?.t1 ?? -Infinity) + ROOM);
	const spans: [number, number][] = [];
	for (const [i, [t, on]] of tr.shown.entries()) {
		const t1 = Math.min(last, tr.shown[i + 1]?.[0] ?? last);
		const t0 = Math.max(first, t);
		if (on && t1 - t0 > 4 * STEP_MS) {
			spans.push([t0, t1]);
		}
	}
	const set = tr.acts.filter((a) => IN_PLACE.has(a.anim));
	const laid: [Sample[], number, number][] = [];
	for (const [t0, t1] of spans) {
		const lo = Math.ceil(t0 / STEP_MS) * STEP_MS;
		const N = Math.floor((t1 - lo) / STEP_MS) + 1;
		const xs = new Float64Array(N);
		const ys = new Float64Array(N);
		for (let k = 0; k < N; k++) {
			// (Off the floor at the very end of it: as he last was.)
			if (floorSpotTo(tr, lo + k * STEP_MS, at) || k === 0) {
				xs[k] = at.x;
				ys[k] = at.y;
			} else {
				xs[k] = xs[k - 1]!;
				ys[k] = ys[k - 1]!;
			}
		}
		// (Where he was put: each stretch between two of them by itself.)
		const puts = [0];
		for (let k = 1; k < N; k++) {
			const t = lo + k * STEP_MS;
			if (
				(xs[k]! - xs[k - 1]!) ** 2 + (ys[k]! - ys[k - 1]!) ** 2 > PUT * PUT ||
				tl.cuts.some((c) => c > t - STEP_MS && c <= t)
			) {
				puts.push(k);
			}
		}
		puts.push(N);
		const most = (GRIP * OVER * S * S) ** 2;
		const room = ROOM / STEP_MS;
		for (let p = 0; p + 1 < puts.length; p++) {
			const a = puts[p]!;
			const b = puts[p + 1]!;
			// (A heavy man's: all of it.)
			let k = a + 1;
			while (k < b - 1) {
				const hard = (i: number) =>
					(xs[i - 1]! - 2 * xs[i]! + xs[i + 1]!) ** 2 +
						(ys[i - 1]! - 2 * ys[i]! + ys[i + 1]!) ** 2 >
					most;
				if (!(his > 0) && !hard(k)) {
					k += 1;
					continue;
				}
				// (All that is asked of him too soon after this to be another.)
				let last = his > 0 ? b - 2 : k;
				for (let i = last + 1; i < b - 1 && i - last <= 2 * room; i++) {
					if (hard(i)) {
						last = i;
					}
				}
				const i0 = Math.max(a, k - room);
				const i1 = Math.min(b - 1, last + room);
				const n = i1 - i0 + 1;
				k = last + 1;
				if (n < 5) {
					continue;
				}
				const px = xs.slice(i0, i1 + 1);
				const py = ys.slice(i0, i1 + 1);
				const w = new Float64Array(n).fill(1);
				for (let i = 0; i < n; i++) {
					const t = lo + (i0 + i) * STEP_MS;
					if (
						touches.some((q) => Math.abs(q - t) < TOUCH_MS) ||
						set.some((a) => a.t0 <= t && t <= a.t1)
					) {
						w[i] = TOUCH;
					}
					if (
						held.some(([h0, h1]) => t >= h0 && t <= h1) ||
						(i < 2 && i0 > a) ||
						(i > n - 3 && i1 < b - 1)
					) {
						w[i] = HELD;
					}
				}
				withinGrip(n, px, py, w, his);
				// What of it is another way than he had.
				const off = (i: number) =>
					(px[i]! - xs[i0 + i]!) ** 2 + (py[i]! - ys[i0 + i]!) ** 2 >
					SAME * SAME;
				// (Each stretch of it by itself, his own again for so long between.)
				let c0 = 0;
				while (c0 < n) {
					if (!off(c0)) {
						c0 += 1;
						continue;
					}
					let c1 = c0;
					for (let i = c0 + 1; i < n && i - c1 <= OWN; i++) {
						if (off(i)) {
							c1 = i;
						}
					}
					const first = Math.max(0, c0 - 1);
					const last = Math.min(n - 1, c1 + 1);
					c0 = c1 + 1;
					const samples: Sample[] = [];
					for (let i = first; i <= last; i++) {
						const t = lo + (i0 + i) * STEP_MS;
						asideTo(tr.nudges ?? [], tr.sep ?? [], t, at);
						samples.push({
							t,
							x: px[i]! - at.x,
							y: py[i]! - at.y,
							vx: 0,
							vy: 0,
						});
					}
					for (const [i, q] of samples.entries()) {
						const u = samples[Math.max(0, i - 1)]!;
						const v = samples[Math.min(samples.length - 1, i + 1)]!;
						q.vx = ((v.x - u.x) * 1000) / (v.t - u.t);
						q.vy = ((v.y - u.y) * 1000) / (v.t - u.t);
					}
					laid.push([samples, samples[0]!.t, samples.at(-1)!.t]);
				}
			}
		}
	}
	// (From the last back: each is laid in the runs he had - and where he had
	// none, setting off on his next before its time or pulling up from his last
	// after it, he goes the way he does in that one, sliding with his man, say.)
	const old = tr.moves;
	const animAt = (t: number): Move | undefined => {
		let near: Move | undefined;
		let best = ROOM;
		for (const m of old) {
			if (m.t0 <= t && t < m.t1) {
				return m;
			}
			const off = t < m.t0 ? m.t0 - t : t - m.t1;
			if (off < best) {
				best = off;
				near = m;
			}
		}
		return near && (near.face !== undefined || !GAITS.has(near.anim))
			? near
			: undefined;
	};
	for (const [samples, t0, t1] of laid.reverse()) {
		tr.moves = [
			...cutAt(tr, t0, false),
			...toMoves(samples, animAt, undefined, true, CURVED),
			...cutAt(tr, t1, true),
		];
		forgetTurns([tr]);
	}
};
// (Just going there: how is a matter of how fast.)
const GAITS = new Set<Move["anim"]>([
	"walk",
	"jog",
	"run",
	"sprint",
	"dribble",
]);
// (Laid down as he goes it, curves and all: no run off it by more, feet.)
const CURVED = 0.03;

// Everybody, from `from` on.
export const keepsMomentum = (tl: Joined, from = -Infinity): void => {
	const touches = touchesOf(tl.ball);
	for (const tr of tl.tracks.values()) {
		if (tr.pid >= 0) {
			keeps(tl, tr, from, touches.get(tr.pid) ?? []);
		}
	}
};
