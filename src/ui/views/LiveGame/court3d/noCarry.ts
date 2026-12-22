import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { beatsAt, beatTime, dribbleStart, rateOf } from "./dribbleClock.ts";
import { floorSpotOf, runSpotOf } from "./evaluate.ts";
import {
	COURT_H,
	COURT_W,
	type Pt,
	rimX,
	switchedAt,
	withBaskets,
} from "./geometry.ts";
import { isLefty } from "./lefty.ts";
import type { Hand } from "./poses.ts";
import {
	GATHER_LANDS,
	goingMode,
	slidesPerSecond,
} from "./possession/footsteps.ts";
import { inchesOf, stepsPerSecond } from "./possession/gait.ts";
import { dribbleBeat } from "./stepper.ts";
import { wrapAngle } from "./turnCurve.ts";

// NO WALKING WITH IT. A man with the ball in his hands, the ball live, gets
// the step he gathers it on and two more, as the rule has it - and once he
// stands with it (caught stood, or stopped after those), his pivot foot:
// the other steps round it as he likes (a pivot, a jab, a step through),
// but it stays put till the ball leaves his hands. Going on further than
// that with it, he has it on the floor: into his dribble as he sets off -
// caught on the move, a step on from the catch - and up into his hands
// again no sooner than the rest of his way is his to take with it (off his
// own dribble too). Whatever staged the trip (the director, the stepper,
// the learned engine's last seconds of it), this holds of what is drawn -
// the ball's timeline alone is changed, nobody's run.
const GATHER_STEPS = 2.5;
// (Drawn, those two steps are his feet coming down twice after he has it -
// GATHER_LANDS: set on his pivot foot then, if not stood with it sooner - see
// footsteps.ts HIS PIVOT FOOT.)
// (Caught slower than a slow walk, he is not going anywhere with it - settling
// where it found him: no gather steps, only the foot he had up as it came,
// down.)
const PROGRESSING = 3;
// (Slower than this (feet a second), he is not stepping off anywhere - set,
// or round on his pivot foot - and stood, so, over SET_FOR (ms).)
const MOVING = 1.5;
const SET_FOR = 100;
// On his pivot foot, stepped out over the other as far as a stride reaches,
// his hips are no further than this from where he stood (feet, for a man
// 6 ft 6 in): further, the pivot foot came up with the ball in his hands.
const PIVOT_REACH = 2;
const REACH_INCHES = 78;
// (His steps counted every this often, ms.)
const EVERY = 50;
// Caught, it is in his hands this long (ms) at least before it goes down;
// picked up, this long at least before it leaves them (the throw's wind).
const SETTLE = 150;
// (Within this much of a bounce of its top, the ball is up in his hand.)
const ON_TOP = 0.06;
const LET_GO = 150;
// (Up off the floor for it and down with it - chinned till he is through
// that, not bounced in the middle of it.)
const CHINNED = /^(board|rebound)$/;
// No quicker a bounce than this, ms: NBA handlers' quickest beat (0.47 s,
// flat out with a man on him - see dribbleBeat) at the twentieth of their
// bounces that ran shortest of it (0.61 of it - see the stepper's rhythm).
const BOUNCE_LEAST = 290;

// (A whistle - or the ball through the net: dead till it is thrown back
// in.)
const WHISTLE =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|tov|gameOver)/;
const DEAD =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|tov|gameOver|fg[A-Z]|tp$)/;

const offFloor = (P: Pt) =>
	P.x < 0 || P.x > COURT_W || P.y < 0 || P.y > COURT_H;

const where = (tr: Track, t: number): Pt =>
	floorSpotOf(tr, t) ?? runSpotOf(tr, t);

// The ball's timeline, from `from` on (the part just staged), with nobody
// walking with it.
export const noCarry = (tl: CourtTimeline, from = -Infinity): void => {
	const ball = tl.ball;
	if (ball.length < 2) {
		return;
	}
	// Put back in play after a whistle - or the ball through the net: the
	// first time it leaves the hands it was given to, thrown in (from out
	// of bounds, or wherever the restart has him) or bounced on a dribble.
	// Till then it is dead and he may walk with it; from then it is live.
	// (Not only a throw from off the floor: a restart staged from on it -
	// the ball handed to a man after a foul, who throws it on or dribbles
	// away - had every hold of the trip after it counted dead, walked with
	// as far as he liked.)
	const restarts: number[] = [];
	for (let j = 1; j < ball.length; j++) {
		const s = ball[j]!;
		const p = ball[j - 1]!;
		if (
			(s.kind === "fly" && "pid" in s.from) ||
			(s.kind === "hold" &&
				s.style !== "hold" &&
				!(p.kind === "hold" && p.pid === s.pid && p.style !== "hold"))
		) {
			restarts.push(s.t0);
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
		if (!last || !DEAD.test(last.type)) {
			return false;
		}
		const at = last.actionStart;
		return !restarts.some((x) => x > at && x <= t);
	};
	const whistledIn = (t0: number, t1: number) =>
		tl.beats.some(
			(b) => b.actionStart > t0 && b.actionStart < t1 && WHISTLE.test(b.type),
		);
	const out: BallSeg[] = [];
	let changed = false;
	for (let j = 0; j < ball.length; j++) {
		let s = ball[j]!;
		out.push(s);
		const n = ball[j + 1];
		if (s.kind !== "hold" || s.style !== "hold" || s.t0 < from || !n) {
			continue;
		}
		const pid = s.pid;
		const t1 = n.t0;
		// PICKED UP ON THE BEAT. Off his own dribble, he takes it into his
		// hands at the top of a bounce - where his hand is on it - not
		// halfway down to the floor or on its way back up, his hands a foot
		// and more over it as it comes up to them: at the top before, or the
		// one after if it was nearly there again (and he has time to have it
		// before it goes on, or before he goes up into what he does with it).
		const p = out.at(-2);
		if (p?.kind === "hold" && p.pid === pid && p.style !== "hold") {
			const r0 = dribbleStart(out, out.length - 2);
			const b = beatsAt(out, r0, s.t0);
			const n0 = Math.floor(b);
			const u = b - n0;
			if (u > ON_TOP && u < 1 - ON_TOP) {
				const before = beatTime(out, r0, n0);
				const after = beatTime(out, r0, n0 + 1);
				const tr = tl.tracks.get(pid);
				const late = after <= (tr ? intoAt(tr, s.t0, t1) : t1 - LET_GO);
				const early = n0 >= 1 && before > p.t0;
				const at =
					(u >= 0.5 && late) || !early ? (late ? after : undefined) : before;
				if (at !== undefined) {
					s = { ...s, t0: at };
					out[out.length - 1] = s;
					changed = true;
				}
			}
		}
		const end =
			n.kind === "fly" && "pid" in n.from && n.from.pid === pid && !n.dead
				? "throw"
				: n.kind === "hold" && n.pid !== pid
					? "hand"
					: n.kind === "hold" && n.style !== "hold"
						? "dribble"
						: undefined;
		const tr = tl.tracks.get(pid);
		if (
			!end ||
			!tr ||
			t1 - s.t0 < SETTLE + LET_GO ||
			deadAt(s.t0) ||
			whistledIn(s.t0 - 100, t1 + 100)
		) {
			continue;
		}
		// His steps with it, counted up from when he has it - as his feet are
		// drawn stepping (see footsteps.ts): squared up to the rim, as a man
		// with it is, going across that he slides (out and close, a step
		// each), going away from it he backpedals.
		const inches = tl.gaits?.get(pid)?.inches ?? inchesOf(undefined);
		const rim = {
			x: withBaskets(switchedAt(tl, s.t0), () => rimX(tr.team)),
			y: COURT_H / 2,
		};
		const T: number[] = [s.t0];
		const S: number[] = [0];
		const P: Pt[] = [where(tr, s.t0)];
		for (let t = s.t0 + EVERY; t < t1 + EVERY; t += EVERY) {
			const tt = Math.min(t, t1);
			const q = where(tr, tt);
			const p = P.at(-1)!;
			const dt = (tt - T.at(-1)!) / 1000;
			const v = dt > 0 ? Math.hypot(q.x - p.x, q.y - p.y) / dt : 0;
			let rate = 0;
			if (v >= MOVING) {
				const off = Math.abs(
					wrapAngle(
						Math.atan2(q.y - p.y, q.x - p.x) -
							Math.atan2(rim.y - p.y, rim.x - p.x),
					),
				);
				const mode = goingMode(v, off, false);
				rate =
					mode === "slide"
						? slidesPerSecond(v)
						: stepsPerSecond(
								mode === "walk"
									? "walk"
									: mode === "back"
										? "backpedal"
										: "run",
								v,
								inches,
							);
			}
			S.push(S.at(-1)! + rate * dt);
			T.push(tt);
			P.push(q);
		}
		// (How fast he goes from each count to the next, and which way.)
		const N = T.length;
		const VX = T.map((_, i) => {
			const a = Math.min(i, N - 2);
			return (P[a + 1]!.x - P[a]!.x) / ((T[a + 1]! - T[a]!) / 1000 || 1);
		});
		const VY = T.map((_, i) => {
			const a = Math.min(i, N - 2);
			return (P[a + 1]!.y - P[a]!.y) / ((T[a + 1]! - T[a]!) / 1000 || 1);
		});
		const V = VX.map((x, i) => Math.hypot(x, VY[i]!));
		const idx = (t: number) =>
			Math.max(0, Math.min(N - 1, Math.floor((t - s.t0) / EVERY + 1e-6)));
		const reach = (PIVOT_REACH * inches) / REACH_INCHES;
		const k0 = Math.ceil(SETTLE / EVERY);
		// With it in his hands from the count i on: when he is set with it -
		// stood when he has it, or once he stands (or turns back) after the
		// steps he gathers it on - and the count he first goes further with it
		// than the rule has it, with the last he could still have it in his
		// hands for that (as he sets off).
		const travel = (
			i: number,
			caught = false,
		): { set?: number; at?: number; go?: number; lands: number } => {
			const j0 = Math.min(N - 1, i + k0);
			const gx = P[j0]!.x - P[i]!.x;
			const gy = P[j0]!.y - P[i]!.y;
			const pace = j0 > i ? Math.hypot(gx, gy) / ((T[j0]! - T[i]!) / 1000) : 0;
			const moving = pace >= MOVING;
			const lands = caught && pace < PROGRESSING ? 1 : GATHER_LANDS;
			let set = -1;
			// (On his first step with it: the last he can still put it down.)
			let first = i;
			while (moving && first < N - 1 && S[first]! - S[i]! < 1) {
				first++;
			}
			for (let j = i; j < N; j++) {
				if (moving && S[j]! - S[i]! > lands + GATHER_STEPS - GATHER_LANDS) {
					return { at: j, go: first, lands };
				}
				// (His gather steps down: set on his pivot foot then, as his feet
				// are drawn (see footsteps.ts HIS PIVOT FOOT) - his hips no
				// further on from there than a stride over it, not let come to
				// rest wherever they do, a slide or two on.)
				if (moving && S[j]! - S[i]! >= lands) {
					set = j;
					break;
				}
				let stood = !moving && j === i;
				for (let q = j; !stood && q < N && V[q]! < MOVING; q++) {
					stood = T[q]! - T[j]! >= SET_FOR || q === N - 1;
				}
				// (Going back the way he came: he stopped to.)
				if (stood || (moving && j > i && VX[j]! * gx + VY[j]! * gy < 0)) {
					set = j;
					break;
				}
			}
			if (set < 0) {
				return { lands };
			}
			for (let j = set + 1; j < N; j++) {
				if (Math.hypot(P[j]!.x - P[set]!.x, P[j]!.y - P[set]!.y) > reach) {
					let g = j - 1;
					while (g > set && V[g]! >= MOVING) {
						g--;
					}
					// (Never stood on it - gone on through his gather: down as he
					// first stepped with it.)
					return {
						set,
						at: j,
						go: g === set && V[set]! >= MOVING ? Math.min(first, g) : g,
						lands,
					};
				}
			}
			return { set, lands };
		};
		// His hands on it from t0 (till `by`), set on his pivot foot from when
		// the rule has him set - as the picture draws his feet (see
		// footsteps.ts).
		const holdOf = (
			t0: number,
			c: { set?: number; lands: number },
			by: number,
		): BallSeg => {
			const at = c.set === undefined ? Infinity : Math.max(T[c.set]!, t0);
			const { set: _was, ...rest } = s;
			return {
				...rest,
				t0,
				steps: c.lands,
				...(at < by ? { set: at } : {}),
			};
		};
		const prev = out.at(-2);
		const picked =
			prev?.kind === "hold" && prev.pid === pid && prev.style !== "hold";
		const gone = travel(0, !picked);
		// (The rule his: his feet drawn to it, whatever comes of the ball.)
		if (s.steps === undefined) {
			out[out.length - 1] = { ...s, steps: gone.lands };
			changed = true;
		}
		if (offFloor(P[0]!) || offFloor(P.at(-1)!)) {
			continue;
		}
		if (gone.at === undefined) {
			out[out.length - 1] = holdOf(s.t0, gone, t1);
			changed = true;
			continue;
		}
		// (Off the boards with it: in his hands till he is down and through
		// it.)
		let held = s.t0;
		for (const a of tr.acts) {
			if (CHINNED.test(a.anim) && a.t0 <= s.t0 + SETTLE && a.t1 > held) {
				held = a.t1;
			}
		}
		// Out of his hands by then: as he sets off.
		const go = Math.max(T[gone.go!]!, s.t0 + SETTLE, held);
		// (And no later than he goes into what he does with it - see intoAt.)
		const latest = intoAt(tr, s.t0, t1);
		// (Up into his hands again at the first of these the rest of his way is
		// his to take with it from - or the last before he must have it.)
		const pickUp = (tops: number[]): number | undefined => {
			const ok = tops.filter((x) => x <= latest);
			return ok.find((x) => travel(idx(x)).at === undefined) ?? ok.at(-1);
		};
		// (Picked up at t.)
		const picking = (t: number): BallSeg => holdOf(t, travel(idx(t)), t1);
		if (end === "dribble") {
			// Caught and away on the dribble - into it as he sets off, not
			// walked with first: on a beat that comes round to where his dribble
			// had it.
			if (n.kind !== "hold") {
				continue;
			}
			const ms = 1000 / rateOf(n);
			const a = Math.min(go, t1 - BOUNCE_LEAST);
			if (a < s.t0 + SETTLE) {
				continue;
			}
			const k = Math.max(1, Math.round((t1 - a) / ms));
			out[out.length - 1] = holdOf(s.t0, gone, a);
			out.push({
				kind: "hold",
				t0: a,
				pid,
				style: "dribble",
				...(n.hand ? { hand: n.hand } : {}),
				rate: (k * 1000) / (t1 - a),
			});
			changed = true;
			continue;
		}
		if (picked) {
			// Off his own dribble: kept on till it comes up into his hands where
			// the rest is his to take (on its beat), not picked up and walked
			// with.
			const r0 = dribbleStart(out, out.length - 2);
			const first = Math.ceil(beatsAt(out, r0, s.t0) - 1e-6);
			const last = Math.floor(beatsAt(out, r0, latest) + 1e-6);
			const tops: number[] = [];
			for (let b = first; b <= last; b++) {
				tops.push(beatTime(out, r0, b));
			}
			const at = pickUp(tops);
			if (at !== undefined && at > s.t0) {
				out[out.length - 1] = picking(at);
				changed = true;
			}
			continue;
		}
		// Caught (or off the floor, off the boards): into his dribble as he
		// sets off - at his pace and with the room he has, as NBA handlers'
		// go (see dribbleBeat) - and up into his hands again on its beat.
		const pace = pathOf(P, T, s.t0, t1) / ((t1 - s.t0) / 1000);
		let room = 12;
		const tm = (s.t0 + t1) / 2;
		const mid = where(tr, tm);
		for (const o of tl.tracks.values()) {
			if (o.team !== tr.team) {
				const q = floorSpotOf(o, tm);
				if (q) {
					room = Math.min(room, Math.hypot(q.x - mid.x, q.y - mid.y));
				}
			}
		}
		let rate = dribbleBeat(room, pace);
		let ms = 1000 / rate;
		// (No sooner than it has settled in his hands: with less time than a
		// bounce of his beat before what he does with it, the one bounce,
		// quicker - caught and gone, put down once on his way into a pull-up
		// - rather than none, carried all the way.)
		const a = Math.max(Math.min(go, latest - ms), held, s.t0 + SETTLE);
		if (a + ms > latest) {
			// (Only just through chinning it, or only just time for it: the
			// one bounce, quick.)
			ms = latest - a;
			rate = 1000 / ms;
			if (ms < BOUNCE_LEAST) {
				continue;
			}
		}
		const tops: number[] = [];
		for (let k = 1; a + k * ms <= latest + 1e-6; k++) {
			tops.push(a + k * ms);
		}
		out[out.length - 1] = holdOf(s.t0, gone, a);
		out.push(
			{
				kind: "hold",
				t0: a,
				pid,
				style: "dribble",
				hand: handOf(out, pid),
				rate,
			},
			picking(pickUp(tops) ?? a + ms),
		);
		changed = true;
	}
	if (changed || out.length !== ball.length) {
		tl.ball = out;
	}
};

// The last he can have it in his hands by, picked up at t0 and let go of at
// t1: no later than he goes into what he does with it - up into his layup,
// his arm back to throw it, the gather the start of it - however soon after
// he has it that begins (a pump dunk 60 ms on: not bounced on into it, 12-20).
// Not what he does with it in his hands before - a fake, a pivot. (Into it
// already as he has it - picked up as his arms go up over his head with it
// for a pass over the top, say, as it takes them all of that to get there:
// then, and no later.)
const intoAt = (tr: Track, t0: number, t1: number): number => {
	let latest = t1 - LET_GO;
	for (const a of tr.acts) {
		if (a.t0 < latest && a.t1 >= t1 - 50) {
			latest = Math.max(a.t0, t0);
		}
	}
	return latest;
};

// How far he goes between t0 and t1 (feet).
const pathOf = (P: Pt[], T: number[], t0: number, t1: number): number => {
	let d = 0;
	for (let i = 1; i < T.length; i++) {
		if (T[i]! > t0 && T[i - 1]! < t1) {
			d += Math.hypot(P[i]!.x - P[i - 1]!.x, P[i]!.y - P[i - 1]!.y);
		}
	}
	return d;
};

// The hand his dribble had it in last - or his strong one.
const handOf = (ball: readonly BallSeg[], pid: number): Hand => {
	for (let j = ball.length - 1; j >= 0; j--) {
		const s = ball[j]!;
		if (s.kind === "hold" && s.pid === pid && s.hand) {
			return s.hand;
		}
	}
	return isLefty(pid) ? "L" : "R";
};
