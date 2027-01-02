import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import {
	beatsAt,
	beatTime,
	crossMs,
	dribbleStart,
	rateOf,
} from "./dribbleClock.ts";
import { airIn, floorSpotOf, runSpotOf, stepInchesOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, rimX, withEndsAt } from "./geometry.ts";
import { isLefty } from "./lefty.ts";
import { liveBall } from "./liveBall.ts";
import type { Hand } from "./poses.ts";
import {
	GATHER_LANDS,
	GATHER_WAIT,
	gatherRate,
	goingMode,
	holdsOver,
	PLANT_MOST,
	plantOver,
	type StepIn,
} from "./possession/footsteps.ts";
import { finishes } from "./mover/plays.ts";
import { inchesOf, stepKindOf, stepsPerSecond } from "./possession/gait.ts";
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
//
// Drawn, those two steps are his feet coming down twice after he has it
// (GATHER_LANDS), his feet timed to it so the first is as much as a beat of
// his going on (see footsteps.ts HE GATHERS IT ON HIS STEPS): this much of
// that counted on, at the most, and the end of the last of them.
const GATHER_FIRST = GATHER_WAIT - 0.2;
const STEP_SPARE = 0.1;
// (On his dribble, it is out of his hands only once it is a little of the
// way down: a little more. And caught slower than PROGRESSING, half a step.)
const LET_GO_SPARE = 0.2;
const SLOW_SPARE = 0.5;
// (A foot comes down this much of a step in front of him.)
const PLANT_AHEAD = 0.3;
// (Planted on the first of them till the ball leaves his hands: his hips no
// further from it than this, feet for a man 6 ft 6 in - a little inside what
// lets him plant it there, see PLANT_MOST.)
const PLANT_REACH = PLANT_MOST - 0.2;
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
// (His steps counted every this often, ms - and how fast he is going as it
// comes, over so long before.)
const EVERY = 50;
const COMES = 100;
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
export const BOUNCE_LEAST = 290;

type Hold = Extract<BallSeg, { kind: "hold" }>;
const offFloor = (P: Pt) =>
	P.x < 0 || P.x > COURT_W || P.y < 0 || P.y > COURT_H;

const where = (tr: Track, t: number): Pt =>
	floorSpotOf(tr, t) ?? runSpotOf(tr, t);

// The ball's timeline, from `from` on (the part just staged), with nobody
// walking with it. (And the dribbles laid in it: nobody has chosen yet what
// hand he has those in, with his man where he is - see handsThroughout.)
export const noCarry = (
	tl: CourtTimeline,
	from = -Infinity,
): ReadonlySet<BallSeg> => {
	const ball = tl.ball;
	const laid = new Set<BallSeg>();
	if (ball.length < 2) {
		return laid;
	}
	const { deadAt, whistledIn } = liveBall(tl);
	const out: BallSeg[] = [];
	let changed = false;
	const lay = (s: Hold): Hold => {
		laid.add(s);
		return s;
	};
	for (let j = 0; j < ball.length; j++) {
		let s = ball[j]!;
		out.push(s);
		// (Held on, piece after piece - staged a stretch at a time: the one
		// time he has it in his hands.)
		if (s.kind === "hold" && s.style === "hold" && s.t0 >= from) {
			for (;;) {
				const q = ball[j + 1];
				if (q?.kind !== "hold" || q.style !== "hold" || q.pid !== s.pid) {
					break;
				}
				j++;
				changed = true;
			}
		}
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
		if (p?.kind === "hold" && p.pid === pid && p.style !== "hold") {
			const tr = tl.tracks.get(pid);
			const later = tr && goesOnIntoIt(out, tr, p, s, n);
			if (later) {
				// (In place of all of that stretch of it, if they are all it was.)
				const all = later[0]!.t0 <= p.t0 + 1e-6 ? 1 : 0;
				out.splice(out.length - 1 - all, 1 + all, ...later);
				s = later.at(-1)!;
				changed = true;
			}
		}
		// (The game given up on, nobody counts his steps, and he doesn't either:
		// see letUp.ts.)
		if (tl.letUp && s.t0 >= tl.letUp.t0) {
			continue;
		}
		// (Picked up off his dribble and put straight back down on it: it never
		// came up into his hands - a dribble is his the once.)
		if (
			p?.kind === "hold" &&
			p.pid === pid &&
			p.style !== "hold" &&
			n.kind === "hold" &&
			n.pid === pid &&
			n.style !== "hold" &&
			t1 > s.t0
		) {
			// (Pulled round with him in a spin: in his hand all the way.)
			if (
				tl.tracks
					.get(pid)
					?.acts.some(
						(a) => a.anim === "spinMove" && a.t0 <= s.t0 && a.t1 > s.t0,
					)
			) {
				continue;
			}
			const k = Math.max(1, Math.round(((t1 - s.t0) * rateOf(n)) / 1000));
			out[out.length - 1] = lay({
				kind: "hold",
				t0: s.t0,
				pid,
				style: "dribble",
				hand: handAfter(p, s.t0),
				rate: (k * 1000) / (t1 - s.t0),
			});
			changed = true;
			continue;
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
		if (!end || !tr || deadAt(s.t0)) {
			continue;
		}
		// His steps with it, counted up from when he has it - as his feet are
		// drawn stepping (see footsteps.ts): squared up to the rim, as a man
		// with it is, going across that he slides (out and close, a step
		// each), going away from it he backpedals.
		const own = tl.gaits?.get(pid);
		const inches = own?.inches ?? inchesOf(undefined);
		const legs = stepInchesOf(inches);
		const cadence: StepIn["cadence"] = (mode, v) =>
			stepsPerSecond(stepKindOf(mode), v, legs, own?.sig);
		const rim = {
			x: withEndsAt(tl, s.t0, () => rimX(tr.team)),
			y: COURT_H / 2,
		};
		// (Up off the floor for it - a rebound, a pass he goes up for: no steps
		// till he comes down with it, on both, the first of them.)
		let lands0 = s.t0;
		for (const a of tr.acts) {
			if (a.t0 < s.t0 && a.t1 > s.t0) {
				const up = airIn(a);
				if (up && up[0] < s.t0 && up[1] > lands0) {
					lands0 = up[1];
				}
			}
		}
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
				rate = gatherRate(mode, v, cadence);
			}
			S.push(
				tt <= lands0
					? 0
					: Math.max(
							S.at(-1)!,
							lands0 > s.t0 && T.at(-1)! <= lands0 ? GATHER_FIRST : 0,
						) +
							rate * dt,
			);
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
		const PX = P.map((q) => q.x);
		const PY = P.map((q) => q.y);
		// (Up off the floor with it - a jumper, a layup: no more steps to
		// count.)
		let E = N - 1;
		let rises = false;
		for (const a of tr.acts) {
			if (a.t0 < t1 && a.t1 > t1) {
				const up = airIn(a);
				if (up && up[0] > s.t0 && up[0] < t1) {
					E = Math.min(E, idx(up[0]));
					rises = true;
				}
			}
		}
		const reach = (PIVOT_REACH * inches) / REACH_INCHES;
		// (How fast he is going as it comes to him.)
		const was = where(tr, s.t0 - COMES);
		const by = where(tr, s.t0 + EVERY);
		const comes =
			Math.hypot(by.x - was.x, by.y - was.y) / ((COMES + EVERY) / 1000);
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
			const after = j0 > i ? Math.hypot(gx, gy) / ((T[j0]! - T[i]!) / 1000) : 0;
			// (Stood as it comes to him, he has it stood, however soon he is off.)
			const pace = caught ? Math.min(after, comes) : after;
			const moving = pace >= MOVING;
			const lands = caught && pace < PROGRESSING ? 1 : GATHER_LANDS;
			let set = -1;
			// (On his first step with it: the last he can still put it down.)
			let first = i;
			while (moving && first < N - 1 && S[first]! - S[i]! < 1) {
				first++;
			}
			const goes = lands === GATHER_LANDS && moving;
			for (let j = i; j <= E; j++) {
				if (!goes && moving && S[j]! - S[i]! > lands + SLOW_SPARE) {
					return { at: j, go: first, lands };
				}
				if (!goes && moving && S[j]! - S[i]! >= lands) {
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
			if (goes) {
				const counted = (n: number, to: number) => {
					let j = i;
					while (j < to && S[j]! - S[i]! < n) {
						j++;
					}
					return j;
				};
				// Stopped on them: the first planted where he stays over it all
				// the time he has it - or till he stands, to set off again.
				// (Down on both out of the air with it, that is where he landed.)
				// (Stood before that is down, his feet come down under him there.)
				const by = set < 0 ? E : set;
				const j1 = counted(GATHER_FIRST, by);
				const at = P[counted(GATHER_FIRST + PLANT_AHEAD, by)]!;
				const down1 = caught && lands0 > s.t0 ? idx(lands0) : undefined;
				const over = (to: number, from: number) => {
					const L = P[from]!;
					for (let j = from + 1; j <= to; j++) {
						if (
							Math.hypot(P[j]!.x - L.x, P[j]!.y - L.y) >
							(PLANT_MOST * legs) / REACH_INCHES
						) {
							return false;
						}
					}
					return true;
				};
				const holds = (to: number) =>
					to <= j1 ||
					(down1 !== undefined
						? over(to, down1)
						: holdsOver(
								plantOver(
									PX,
									PY,
									j1,
									to,
									at,
									rises && to === E,
									legs / REACH_INCHES,
								),
								PLANT_REACH,
								rises && to === E,
								legs / REACH_INCHES,
							));
				// Or off again on them before the one he may not take comes down:
				// the third - or the second, put down on his dribble. (Not if he
				// stands first: his feet come down under him then, wherever he is
				// in his stride.)
				const down = end === "dribble" && caught;
				if (
					(set < 0 || holds(E)) &&
					S[E]! - S[i]! <=
						GATHER_FIRST + (down ? 1 - LET_GO_SPARE : lands - STEP_SPARE)
				) {
					return { ...(set < 0 ? {} : { set }), lands };
				}
				if (holds(E)) {
					return { set: set < 0 ? counted(lands, E) : set, lands };
				}
				if (set < 0 || !holds(set)) {
					return { at: E, go: first, lands };
				}
				if (set > j1) {
					// (Stood on it, then off again: down as he sets off.)
					let g = E;
					while (g > set && !holds(g)) {
						g--;
					}
					const at = g + 1;
					while (g > set && V[g]! >= MOVING) {
						g--;
					}
					return { set, at, go: g, lands };
				}
			}
			if (set < 0) {
				return { lands };
			}
			for (let j = set + 1; j <= E; j++) {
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
		if (
			whistledIn(s.t0 - 100, t1 + 100) ||
			offFloor(P[0]!) ||
			offFloor(P.at(-1)!)
		) {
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
			out.push(
				lay({
					kind: "hold",
					t0: a,
					pid,
					style: "dribble",
					...(n.hand ? { hand: n.hand } : {}),
					rate: (k * 1000) / (t1 - a),
				}),
			);
			changed = true;
			continue;
		}
		if (picked && prev) {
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
			if (at !== undefined && at > s.t0 && travel(idx(at)).at === undefined) {
				out[out.length - 1] = picking(at);
				changed = true;
				continue;
			}
			// (None of them does - his next too far off, or a long one: one more
			// bounce that does, no quicker than a handler's quickest, as near his
			// own beat as there is time for.)
			const beat = 1000 / rateOf(prev);
			let best: number | undefined;
			for (let x = s.t0 + BOUNCE_LEAST; x <= latest; x += EVERY) {
				if (travel(idx(x)).at === undefined) {
					best = x;
					if (x >= s.t0 + beat) {
						break;
					}
				}
			}
			best ??= at;
			if (best !== undefined && best > s.t0) {
				out[out.length - 1] =
					best === at
						? picking(at)
						: lay({
								kind: "hold",
								t0: s.t0,
								pid,
								style: "dribble",
								hand: handAfter(prev, s.t0),
								rate: 1000 / (best - s.t0),
							});
				if (best !== at) {
					out.push(picking(best));
				}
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
			lay({
				kind: "hold",
				t0: a,
				pid,
				style: "dribble",
				hand: handOf(out, pid),
				rate,
			}),
			picking(pickUp(tops) ?? a + ms),
		);
		changed = true;
	}
	if (changed || out.length !== ball.length) {
		tl.ball = out;
	}
	return laid;
};

// INTO HIS HANDS AS HE GOES UP WITH IT. On the go and off his own dribble into a shot, he
// bounces it till he goes into that: NBA men have it off the floor the last time 1.2 s
// before it is over their heads at the rim, .96 before a jumper (three SportVU games).
// Taken up at whichever top of his beat was the one before, ours had it a bounce too
// long in their hands on every third drive, and carried it. So the last of his bounces
// come as much slower or quicker as it takes for him to be there on the beat - or there
// is one more of them. (So many of them at the most, none quicker than BOUNCE_LEAST; off
// his beat by no more than that share of it; less than so much to go, ms, it is in time.)
const LAST_BOUNCES = 2;
const OFF_BEAT = 0.4;
const IN_TIME = 70;
const goesOnIntoIt = (
	ball: readonly BallSeg[],
	tr: Track,
	p: Hold,
	s: Hold,
	n: BallSeg,
): Hold[] | undefined => {
	if (n.kind !== "fly" || n.dead) {
		return undefined;
	}
	const into = intoAt(tr, s.t0, n.t0);
	const long = into - s.t0;
	if (
		long < IN_TIME ||
		tr.acts.some(
			(a) => !a.flash && !a.quiet && a.t0 < into - 1 && a.t1 > s.t0 + 1,
		)
	) {
		return undefined;
	}
	const a = where(tr, s.t0 - COMES);
	const b = where(tr, s.t0 + COMES);
	if (Math.hypot(b.x - a.x, b.y - a.y) < (PROGRESSING * 2 * COMES) / 1000) {
		return undefined;
	}
	// (On the beat of his dribble as it is, each of them from a top of it.)
	const beat = 1000 / rateOf(p);
	const r0 = dribbleStart(ball, ball.length - 2);
	const beats = beatsAt(ball, r0, s.t0);
	const n0 = Math.floor(beats + ON_TOP);
	for (let m = LAST_BOUNCES; m >= 0; m--) {
		const from = m === 0 ? s.t0 : beatTime(ball, r0, n0 - m);
		if (m === 0 ? beats - n0 > ON_TOP : n0 < m || from < p.t0 - 1) {
			continue;
		}
		const k = Math.max(1, Math.round((into - from) / beat));
		const each = (into - from) / k;
		if (each < BOUNCE_LEAST || Math.abs(each / beat - 1) > OFF_BEAT) {
			continue;
		}
		// (Those he was taking it across in still do: the ball is where that
		// was to have it, away from his man, as he goes up.)
		const hand = handAfter(p, from) ?? "R";
		const over = p.style === "cross" ? Math.min(m, k) : 0;
		const laid: Hold[] = [];
		if (over > 0) {
			laid.push({ ...p, t0: from, hand, rate: 1000 / each });
		}
		if (k > over) {
			const t0 = from + over * each;
			laid.push({
				kind: "hold",
				t0,
				pid: s.pid,
				style: "dribble",
				hand: over > 0 ? handAfter(laid[0]!, t0) : hand,
				rate: 1000 / each,
			});
		}
		laid.push({ ...s, t0: into });
		return laid;
	}
	return undefined;
};

// The last he can have it in his hands by, picked up at t0 and let go of at
// t1: no later than he goes into what he does with it - up into his layup,
// his arm back to throw it, the gather the start of it - however soon after
// he has it that begins (a pump dunk 60 ms on: not bounced on into it, 12-20).
// Not what he does with it in his hands before - a fake, a pivot. (Into it
// already as he has it - picked up as his arms go up over his head with it
// for a pass over the top, say, as it takes them all of that to get there:
// then, and no later. Going in to lay it up or throw it down, he is into the
// first of his two steps as it comes up off the floor to him, and has it that
// long after: see COMES_UP_TO_HIM.)
export const intoAt = (tr: Track, t0: number, t1: number): number => {
	let latest = t1 - LET_GO;
	for (const a of tr.acts) {
		if (a.t0 < latest && a.t1 >= t1 - 50) {
			latest = Math.min(t1 - LET_GO, Math.max(hasItFrom(a), t0));
		}
	}
	return latest;
};

// (NBA men going in on the run are into those steps 0.25 s after it was last on
// the floor, ours 0.45, it in both hands before the first of them: 21 games of
// tracking. A bounce takes 0.35 to 0.4 to come up. Ms.)
export const COMES_UP_TO_HIM = 140;
// (When he has it in his hands from by, going into this.)
export const hasItFrom = (a: Act): number =>
	a.t0 + (finishes({ ...a, knock: undefined }) ? COMES_UP_TO_HIM : 0);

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

// The hand it is in at t, the end of this stretch of his dribble (a
// crossover's in the other each bounce).
const handAfter = (
	s: Extract<BallSeg, { kind: "hold" }>,
	t: number,
): Hand | undefined => {
	const over =
		s.style === "cross" && Math.round((t - s.t0) / crossMs(s)) % 2 === 1;
	return over ? (s.hand === "L" ? "R" : "L") : s.hand;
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
