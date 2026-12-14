import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { beatsAt, beatTime, dribbleStart } from "./dribbleClock.ts";
import { floorSpotOf, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { isLefty } from "./lefty.ts";
import type { Hand } from "./poses.ts";
import { inchesOf, stepsPerSecond } from "./possession/gait.ts";
import { dribbleBeat } from "./stepper.ts";

// NO WALKING WITH IT. A man with the ball in his hands, the ball live, gets
// the step he gathers it on and two more, as the rule has it. Going on
// further than that with it, he has it on the floor: caught on the move,
// he takes it into his dribble a step on from the catch, and picks it up
// again two steps from where it leaves his hands - off his own dribble, he
// picks it up no sooner than that. Whatever staged the trip (the director,
// the stepper, the learned engine's last seconds of it), this holds of what
// is drawn - the ball's timeline alone is changed, nobody's run.
const GATHER_STEPS = 2.5;
const STOOD_STEPS = 1.5;
// (Slower than this (feet a second), he is not stepping off anywhere - set,
// or round on his pivot foot.)
const MOVING = 1.5;
// (His steps counted every this often, ms.)
const EVERY = 50;
// (Faster than this, feet a second, his steps are a runner's - see gait.)
const WALK_TOP = 6.5;
// Caught, it is in his hands this long (ms) at least before it goes down;
// picked up, this long at least before it leaves them (the throw's wind).
const SETTLE = 150;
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
	// Thrown in from out of bounds: when each throw leaves his hands.
	const thrownIn: number[] = [];
	for (const s of ball) {
		if (s.kind === "fly" && "pid" in s.from) {
			const tr = tl.tracks.get(s.from.pid);
			if (tr && offFloor(where(tr, s.t0))) {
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
		if (!last || !DEAD.test(last.type)) {
			return false;
		}
		const at = last.actionStart;
		return !thrownIn.some((x) => x > at && x <= t);
	};
	const whistledIn = (t0: number, t1: number) =>
		tl.beats.some(
			(b) => b.actionStart > t0 && b.actionStart < t1 && WHISTLE.test(b.type),
		);
	const out: BallSeg[] = [];
	let changed = false;
	for (let j = 0; j < ball.length; j++) {
		const s = ball[j]!;
		out.push(s);
		const n = ball[j + 1];
		if (s.kind !== "hold" || s.style !== "hold" || s.t0 < from || !n) {
			continue;
		}
		const pid = s.pid;
		const t1 = n.t0;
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
		// His steps with it, counted up from when he has it.
		const inches = tl.gaits?.get(pid)?.inches ?? inchesOf(undefined);
		const T: number[] = [s.t0];
		const S: number[] = [0];
		const P: Pt[] = [where(tr, s.t0)];
		for (let t = s.t0 + EVERY; t < t1 + EVERY; t += EVERY) {
			const tt = Math.min(t, t1);
			const q = where(tr, tt);
			const dt = (tt - T.at(-1)!) / 1000;
			const v =
				dt > 0 ? Math.hypot(q.x - P.at(-1)!.x, q.y - P.at(-1)!.y) / dt : 0;
			S.push(
				S.at(-1)! +
					(v >= MOVING
						? stepsPerSecond(v < WALK_TOP ? "walk" : "run", v, inches) * dt
						: 0),
			);
			T.push(tt);
			P.push(q);
		}
		const total = S.at(-1)!;
		// (Caught on the move, he has the step he gathers it on and two
		// more; stood when he has it, the one off his pivot foot and the
		// next he goes up off it with.)
		const k0 = Math.min(T.length - 1, Math.ceil(SETTLE / EVERY));
		const moving =
			Math.hypot(P[k0]!.x - P[0]!.x, P[k0]!.y - P[0]!.y) /
				Math.max(0.001, (T[k0]! - T[0]!) / 1000) >=
			MOVING;
		const allow = moving ? GATHER_STEPS : STOOD_STEPS;
		if (total <= allow || offFloor(P[0]!) || offFloor(P.at(-1)!)) {
			continue;
		}
		const whenSteps = (k: number) => T[S.findIndex((x) => x >= k)] ?? t1;
		// (Off the boards with it: in his hands till he is down and through
		// it.)
		let held = s.t0;
		for (const a of tr.acts) {
			if (CHINNED.test(a.anim) && a.t0 <= s.t0 + SETTLE && a.t1 > held) {
				held = a.t1;
			}
		}
		// No sooner than this does he pick it up for good: two steps (and the
		// gather) out from where it leaves his hands.
		const need = T[S.findIndex((x) => total - x <= GATHER_STEPS)] ?? t1;
		// (And no later than he goes into what he does with it - up into his
		// layup, his arm back to throw it: the gather is the start of it.
		// Not what he does with it in his hands before - a fake, a pivot.)
		let latest = t1 - LET_GO;
		for (const a of tr.acts) {
			if (a.t0 > s.t0 + SETTLE && a.t0 < latest && a.t1 >= t1 - 50) {
				latest = a.t0;
			}
		}
		const prev = out.at(-2);
		const picked =
			prev?.kind === "hold" && prev.pid === pid && prev.style !== "hold";
		if (end === "dribble") {
			// Caught and away on the dribble - into it a step on from the catch,
			// not walked with first: on the beat his dribble keeps from there.
			const ms = 1000 / ((n.kind === "hold" && n.rate) || 2.1);
			const want = Math.max(s.t0 + SETTLE, whenSteps(1), held);
			const m = Math.floor((t1 - want) / ms + 1e-6);
			if (m >= 1 && t1 - m * ms >= s.t0 + SETTLE && n.kind === "hold") {
				out.push({
					kind: "hold",
					t0: t1 - m * ms,
					pid,
					style: "dribble",
					...(n.hand ? { hand: n.hand } : {}),
					...(n.rate !== undefined ? { rate: n.rate } : {}),
				});
			}
			continue;
		}
		if (picked) {
			// Off his own dribble: kept on till it comes up into his hands two
			// steps out (on its beat), not picked up and walked with.
			const r0 = dribbleStart(out, out.length - 2);
			let at = beatTime(
				out,
				r0,
				Math.ceil(beatsAt(out, r0, Math.min(need, latest)) - 1e-6),
			);
			if (at > latest) {
				at = beatTime(out, r0, Math.floor(beatsAt(out, r0, latest) + 1e-6));
			}
			if (at > s.t0 && at <= latest) {
				out[out.length - 1] = { ...s, t0: at };
				changed = true;
			}
			continue;
		}
		// Caught (or off the floor, off the boards): into his dribble a step
		// on - at his pace and with the room he has, as NBA handlers' go (see
		// dribbleBeat) - and up into his hands again two steps out, on its
		// beat.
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
		const a = Math.max(Math.min(whenSteps(1), latest - ms), held);
		if (a < s.t0 + SETTLE) {
			continue;
		}
		if (a + ms > latest) {
			// (Only just through chinning it: the one bounce, quick.)
			ms = latest - a;
			rate = 1000 / ms;
			if (ms < BOUNCE_LEAST) {
				continue;
			}
		}
		const k = Math.max(
			1,
			Math.min(
				Math.ceil((need - a) / ms - 1e-6),
				Math.floor((latest - a) / ms + 1e-6),
			),
		);
		out.push(
			{
				kind: "hold",
				t0: a,
				pid,
				style: "dribble",
				hand: handOf(out, pid),
				rate,
			},
			{ kind: "hold", t0: a + k * ms, pid, style: "hold" },
		);
	}
	if (changed || out.length !== ball.length) {
		tl.ball = out;
	}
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
