import type { BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import { floorSpotOf, forgetTurns, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { type Sample, STEP_MS, toMoves } from "./stepper.ts";

// BOTH FEET IN WITH IT. A man with the ball live in his hands - holding it or
// on his dribble - never has a foot on a line or over it: that is the ball
// out of bounds, the other team's. Whatever staged his trip (the director, the
// stepper, the learned engine's frames - a man off an offensive board carried
// on past the baseline by the run he came in on, one walked into the corner
// with a pass he caught), he is eased up short of the line instead, and back
// onto his own way once he has let it go: where he goes otherwise, and when,
// all as it was. (Alex 2026-12-09: PHX's man off the boards walked out past
// the baseline with it, no dribble, and threw it back in - noCarry.ts leaves
// alone a man who ends up out there, as an inbounder does.)
//
// His middle this far in from every line, feet - both feet in - and further
// on his dribble, the ball bounced out to his side and ahead of him not on it
// either.
const BOUNDS_IN = 1.2;
const BOUNDS_DRIBBLE_IN = 2;
// (Let go of it, still headed out there the way he was: kept in this long at
// most, ms - not walked out over the line the moment it leaves his hands.)
const BOUNDS_AFTER = 2000;
// Eased in over this long (ms) before he is up against it, and back out over
// this long after.
const BOUNDS_EASE = 450;
// (Less over than this, feet: on it already, near as makes no odds.)
const BOUNDS_LEAST = 0.03;

// (A whistle - or the ball through the net: dead till it is thrown back in.
// As noCarry.ts has it.)
const BOUNDS_WHISTLE =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|tov|gameOver)/;
const BOUNDS_DEAD =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|tov|gameOver|fg[A-Z]|tp$)/;

const boundsOut = (P: Pt) =>
	P.x < 0 || P.x > COURT_W || P.y < 0 || P.y > COURT_H;

// How far past the line kept `m` feet off it a spot is, along x and along y
// (feet): + over the far one, - over the near one.
const boundsOver = (P: Pt, m = BOUNDS_IN): Pt => ({
	x: Math.max(0, P.x - (COURT_W - m)) - Math.max(0, m - P.x),
	y: Math.max(0, P.y - (COURT_H - m)) - Math.max(0, m - P.y),
});

const boundsSmooth = (u: number) => u * u * (3 - 2 * u);

// Each man's stretches with the ball live in his hands, from `from` on: from
// when he has it to when it leaves them.
export const liveHolds = (
	tl: CourtTimeline,
	from = -Infinity,
): { pid: number; t0: number; t1: number; segs: BallSeg[] }[] => {
	const ball: readonly BallSeg[] = tl.ball;
	const where = (tr: Track, t: number): Pt | undefined =>
		floorSpotOf(tr, t) ?? runSpotOf(tr, t);
	// Thrown in from out of bounds: when each throw leaves his hands.
	const thrownIn: number[] = [];
	for (const s of ball) {
		if (s.kind === "fly" && "pid" in s.from) {
			const tr = tl.tracks.get(s.from.pid);
			const P = tr && where(tr, s.t0);
			if (P && boundsOut(P)) {
				thrownIn.push(s.t0);
			}
		}
	}
	const deadAt = (t: number): boolean => {
		let last: (typeof tl.beats)[number] | undefined;
		for (const b of tl.beats) {
			if (b.actionStart > t) {
				break;
			}
			last = b;
		}
		if (!last || !BOUNDS_DEAD.test(last.type)) {
			return false;
		}
		const at = last.actionStart;
		return !thrownIn.some((x) => x > at && x <= t);
	};
	const whistledIn = (t0: number, t1: number) =>
		tl.beats.some(
			(b) =>
				b.actionStart > t0 && b.actionStart < t1 && BOUNDS_WHISTLE.test(b.type),
		);
	const out: { pid: number; t0: number; t1: number; segs: BallSeg[] }[] = [];
	for (let j = 0; j < ball.length; j++) {
		const s = ball[j]!;
		if (s.kind !== "hold") {
			continue;
		}
		const prev = ball[j - 1];
		if (prev?.kind === "hold" && prev.pid === s.pid) {
			continue;
		}
		let k = j + 1;
		while (k < ball.length) {
			const n = ball[k]!;
			if (n.kind !== "hold" || n.pid !== s.pid) {
				break;
			}
			k += 1;
		}
		const t1 = ball[k]?.t0;
		const tr = tl.tracks.get(s.pid);
		if (
			t1 === undefined ||
			s.t0 < from ||
			!tr ||
			deadAt(s.t0) ||
			// (Called dead while he has it - stepped out on the line, fouled,
			// the horn: as the game has it.)
			whistledIn(s.t0 - 100, t1 + 100)
		) {
			continue;
		}
		// (Taken out of bounds to throw in: his to walk out there.)
		const P = where(tr, s.t0);
		if (!P || boundsOut(P)) {
			continue;
		}
		out.push({ pid: s.pid, t0: s.t0, t1, segs: ball.slice(j, k) });
	}
	return out;
};

// Every man with the ball live in his hands kept in bounds, from `from` on
// (the part just staged). How many it eased in.
export const keepInBounds = (tl: CourtTimeline, from = -Infinity): number => {
	let n = 0;
	for (const h of liveHolds(tl, from)) {
		const tr = tl.tracks.get(h.pid);
		// (Kept further in on his dribble than with it in his hands.)
		const keptIn = (t: number): number => {
			let s: BallSeg | undefined;
			for (const x of h.segs) {
				if (x.t0 > t) {
					break;
				}
				s = x;
			}
			return s?.kind === "hold" && s.style !== "hold"
				? BOUNDS_DRIBBLE_IN
				: BOUNDS_IN;
		};
		if (tr && boundsEasedIn(tr, h.t0, h.t1, from, keptIn)) {
			n += 1;
		}
	}
	return n;
};

// His runs about [t0, t1] laid again, eased short of every line all through
// it - if he went over. Whether he did.
const boundsEasedIn = (
	tr: Track,
	t0: number,
	t1: number,
	from: number,
	keptIn: (t: number) => number,
): boolean => {
	const over: { t: number; x: number; y: number }[] = [];
	const add = (t: number, o: Pt) => {
		if (Math.abs(o.x) > BOUNDS_LEAST || Math.abs(o.y) > BOUNDS_LEAST) {
			over.push({ t, ...o });
			return true;
		}
		return false;
	};
	for (let t = t0; ; t += STEP_MS) {
		const tt = Math.min(t, t1);
		const P = floorSpotOf(tr, tt);
		if (P) {
			add(tt, boundsOver(P, keptIn(tt)));
		}
		if (tt >= t1) {
			break;
		}
	}
	if (over.length === 0) {
		return false;
	}
	// (And on from there while his way still has him out there.)
	if (over.at(-1)!.t >= t1 - STEP_MS) {
		for (let t = t1 + STEP_MS; t <= t1 + BOUNDS_AFTER; t += STEP_MS) {
			const P = floorSpotOf(tr, t);
			if (!P || !add(t, boundsOver(P))) {
				break;
			}
		}
	}
	const A = over[0]!.t - BOUNDS_EASE;
	const B = over.at(-1)!.t + BOUNDS_EASE;
	// (Not back into a part of the game staged already.)
	if (A < from) {
		return false;
	}
	// How far in he is eased at t: as far as the furthest over near it, all
	// of it where he was that far over, less and less as it is further off.
	const inAt = (t: number): Pt => {
		let px = 0;
		let nx = 0;
		let py = 0;
		let ny = 0;
		for (const o of over) {
			const d = Math.abs(t - o.t);
			if (d >= BOUNDS_EASE) {
				continue;
			}
			const w = boundsSmooth(1 - d / BOUNDS_EASE);
			px = Math.max(px, o.x * w);
			nx = Math.max(nx, -o.x * w);
			py = Math.max(py, o.y * w);
			ny = Math.max(ny, -o.y * w);
		}
		return { x: nx - px, y: ny - py };
	};
	// From his last knot a while before it to his first after it: laid again
	// a step at a time, every man's way the stepper lays them (see toMoves).
	const old = tr.moves;
	let L = A;
	for (const m of old) {
		if (m.t0 <= A - 200) {
			L = m.t0;
		}
	}
	for (const m of old) {
		if (m.t0 < L && m.t1 > L) {
			L = m.t0;
		}
	}
	if (L < from) {
		return false;
	}
	let R = B;
	for (const m of old) {
		if (m.t0 >= B) {
			R = m.t0;
			break;
		}
		if (m.t1 >= B) {
			R = m.t1;
			break;
		}
	}
	const raw: Pt[] = [];
	const ts: number[] = [];
	for (let t = L; t < R + STEP_MS - 1e-6; t += STEP_MS) {
		const tt = Math.min(t, R);
		const r = runSpotOf(tr, tt);
		const d = inAt(tt);
		ts.push(tt);
		raw.push({ x: r.x + d.x, y: r.y + d.y });
	}
	const samples: Sample[] = raw.map((p, i) => {
		const a = raw[Math.max(0, i - 1)]!;
		const b = raw[Math.min(raw.length - 1, i + 1)]!;
		const dt =
			(ts[Math.min(raw.length - 1, i + 1)]! - ts[Math.max(0, i - 1)]!) / 1000;
		return {
			t: ts[i]!,
			x: p.x,
			y: p.y,
			vx: dt > 0 ? (b.x - a.x) / dt : 0,
			vy: dt > 0 ? (b.y - a.y) / dt : 0,
		};
	});
	const animAt = (t: number): Pick<Move, "anim" | "face"> | undefined => {
		let m: Move | undefined;
		for (const x of old) {
			if (x.t0 <= t) {
				m = x;
			} else {
				break;
			}
		}
		return m && t <= m.t1 + STEP_MS
			? { anim: m.anim, ...(m.face ? { face: m.face } : {}) }
			: undefined;
	};
	const fresh = toMoves(samples, animAt, undefined, true);
	tr.moves = [
		...old.filter((m) => m.t1 <= L + 1e-6),
		...fresh,
		...old.filter((m) => m.t0 >= R - 1e-6),
	].sort((a, b) => a.t0 - b.t0);
	forgetTurns([tr]);
	return true;
};
