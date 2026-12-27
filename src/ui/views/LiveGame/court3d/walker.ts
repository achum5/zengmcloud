import type { CourtTimeline } from "./director.ts";
import {
	borneRide,
	cameraCuts,
	clockOf,
	footOn,
	type Goer,
	goingAs,
	lastCut,
	type PlayerState,
	stepInchesOf,
} from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { SAYS } from "./moves/bearing.ts";
import { stepKindOf, stepsPerSecond } from "./possession/gait.ts";
import { type FootPlanner, footPlanner } from "./possession/footsteps.ts";

// ANYBODY ON THE FLOOR WHO IS NO PLAYER, WALKING IT AS THE PLAYERS DO: given
// only where he is and which way he faces from moment to moment, his feet
// planned step by step (possession/footsteps.ts), each planted till he picks
// it up, and all of him going over them as people do - upright and easy at a
// walk (moves/stroll.ts), as men on film run at a run (moves/bearing.ts).
// The players' own: what is made better for them is for him.

export type Walker = Goer & {
	pid: number;
	inches: number;
	// His steps, planned as far as they are wanted, over [from, to].
	plan?: FootPlanner;
	from: number;
	to: number;
	// The last moment they were wanted for, and the picture's cuts either side
	// of it.
	at?: number;
	since: number;
	until: number;
	// How he carries himself at the two moments either side (see carriedAt).
	carried?: {
		plan: FootPlanner;
		g: [number, number];
		at: [Carried | undefined, Carried | undefined];
	};
};
// (Short of the picture's next cut, always: a step he is on as it comes is to
// where he was going - on the far side of it he is somewhere else. And past
// its last one: a step he was on already as it came began from where he is
// now, not from where he was before it, his leg all the way out to that.)
export const walkerOf = (
	who: Pick<Walker, "pid" | "inches" | "spot" | "yaw">,
): Walker => {
	const w: Walker = {
		...who,
		spot: (t, out) => who.spot(Math.max(w.since, Math.min(t, w.until)), out),
		yaw: (t) => who.yaw(Math.max(w.since, Math.min(t, w.until))),
		from: 0,
		to: -1,
		since: -Infinity,
		until: -1,
	};
	return w;
};
// Upright at a stroll up to this pace (feet a second), running as runners do
// from the other.
const STROLL_TO = [6.2, 8.8] as const;
// (Nobody to beat to a spot and no ball to get down to: up taller at a run
// than the players - see bearing.ts tellLow - and leant into it less.)
const UP_TALL = 0.7;
const UPRIGHT = 0.4;
// (His pace over so long either side, ms.)
const PACE_OVER = 120;
// His steps begun this far back from where they are first wanted, where that
// is well into the stretch (ms); and planned no further than so long at once
// - what is planned holds a grid of all of it. (The next lot begun the first
// time he is stood still, both feet down, once it is this long in: begun
// where one lot ran out, that was as likely as not at a run - one foot left
// behind him where it was, his legs all the way out to it.)
const STEPS_BACK = 2500;
const STEPS_LONG = 90_000;
const STEPS_FRESH = 30_000;
const STILL = 0.25;

const A: Pt = { x: 0, y: 0 };
const B: Pt = { x: 0, y: 0 };
// How fast he goes at t (feet a second), within [from, to].
export const paceOf = (w: Walker, t: number, from: number, to: number) => {
	const a = Math.max(from, t - PACE_OVER);
	const b = Math.min(to, t + PACE_OVER);
	if (b - a < 20) {
		return 0;
	}
	w.spot(a, A);
	w.spot(b, B);
	return (Math.hypot(B.x - A.x, B.y - A.y) * 1000) / (b - a);
};
const strolling = (pace: number) => {
	const u = Math.min(
		1,
		Math.max(0, (pace - STROLL_TO[0]) / (STROLL_TO[1] - STROLL_TO[0])),
	);
	return 1 - u * u * (3 - 2 * u);
};

// Where both his feet are as one stretch of his steps gives way to the next:
// the next begun on them.
const standing = (plan: FootPlanner, t: number): [Pt, Pt] | undefined => {
	const [r, l] = plan.feet.map((steps) => steps.findLast((s) => s.t0 <= t));
	return r && l ? [r, l] : undefined;
};
const still = (w: Walker, plan: FootPlanner, t: number): boolean =>
	paceOf(w, t, w.from, w.to) < STILL &&
	plan.feet.every((steps) => (steps.findLast((s) => s.t0 <= t)?.t1 ?? t) > t);
// Stood, his feet under him, about as far apart as his hips - his own way of
// it - and one a little ahead: whatever his last step left them at, he
// brings them in to there. (A player is ready to go: his stay where they
// land.)
const STOOD_APART = [0.36, 0.52] as const;
const STOOD_AHEAD = 0.22;
const stoodFeet = (w: Walker, t: number): [Pt, Pt] => {
	w.spot(t, STEP);
	const { x, y } = STEP;
	const yaw = w.yaw(t);
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const u = Math.abs(w.pid * 0.618) % 1;
	const out = STOOD_APART[0] + (STOOD_APART[1] - STOOD_APART[0]) * u;
	const on = STOOD_AHEAD * (u - 0.5);
	return [
		{ x: x - s * out + c * on, y: y + c * out + s * on },
		{ x: x + s * out - c * on, y: y - c * out - s * on },
	];
};
const cutAfter = (tl: CourtTimeline, t: number): number => {
	const next = cameraCuts(tl).find((c) => c > t);
	return next === undefined ? tl.end : next - 1;
};
// (Where his steps for t begin, none planned yet that have it.)
export const stepsFrom = (tl: CourtTimeline, t: number): number =>
	Math.max(0, lastCut(tl, t), t - STEPS_BACK);
const stepsOf = (tl: CourtTimeline, w: Walker, t: number): FootPlanner => {
	const last = w.plan;
	// (Not on through all of a jump ahead: begun again short of where it lands,
	// as after any other - what he did in between nobody saw, and where he was
	// is not all worked out.)
	const jumped = t - (w.at ?? t) > STEPS_BACK;
	if (t > w.until || t < (w.at ?? 0)) {
		w.since = lastCut(tl, t);
		w.until = cutAfter(tl, t);
	}
	w.at = t;
	let on = false;
	if (last && !jumped && t >= w.from && t <= w.to + 1) {
		last.through(t);
		on = t - w.from > STEPS_FRESH && w.to < w.until && still(w, last, t);
		if (!on) {
			return last;
		}
	}
	const cut = Math.max(0, lastCut(tl, t));
	const ranOut =
		last !== undefined && t > w.to && w.to > cut && t - w.to < 1000;
	const from = on ? t : ranOut ? w.to : stepsFrom(tl, t);
	const to = Math.max(from + 100, Math.min(w.until, from + STEPS_LONG));
	const legs = stepInchesOf(w.inches);
	const pace = (at: number) => paceOf(w, at, from, to);
	const plan = footPlanner({
		from,
		to,
		...(last && (on || ranOut) ? { feet: standing(last, from) } : {}),
		at: (at) => {
			w.spot(at, STEP);
			return STEP;
		},
		yaw: w.yaw,
		stance: () => false,
		own: (at) => stoodFeet(w, at),
		stroll: (at) => strolling(pace(at)),
		cadence: (mode, v) => stepsPerSecond(stepKindOf(mode), v, legs),
		height: legs / 12,
	});
	w.plan = plan;
	w.from = from;
	w.to = to;
	plan.through(t);
	return plan;
};
const STEP: Pt = { x: 0, y: 0 };

// How he carries himself over them, worked out at every so many ms of the game
// (his feet every frame): between two of those, part the way from one to the
// other. Nobody's back or arms change quicker than that shows - and it is
// most of the work.
const CARRY_MS = 80;
type Carried = NonNullable<ReturnType<typeof goingAs>>;
const carriedAt = (
	w: Walker,
	plan: FootPlanner,
	g: number,
): Carried | undefined => {
	const had = w.carried;
	if (had?.plan !== plan) {
		w.carried = {
			plan,
			g: [Number.NaN, Number.NaN],
			at: [undefined, undefined],
		};
	}
	const kept = w.carried!;
	const k = g & 1;
	if (kept.g[k] !== g) {
		const t = Math.max(w.from, Math.min(w.to, g * CARRY_MS));
		const easy = strolling(paceOf(w, t, w.from, w.to));
		const going = goingAs(
			w,
			t,
			w.from,
			w.to,
			(at) => {
				plan.through(at);
				return plan.feet;
			},
			w.pid,
			w.inches,
			easy,
			-UP_TALL,
			0,
		);
		if (going) {
			going.q.lean *= 1 - (1 - easy) * UPRIGHT;
		}
		kept.g[k] = g;
		kept.at[k] = going;
	}
	return kept.at[k];
};
// (All that is said of him but how high his hips are, the last of it.)
const SAID = SAYS.slice(0, -1) as (keyof Omit<Carried["q"], "trunk">)[];
const between = (a: Carried, b: Carried, u: number): Carried => {
	const q = { ...a.q };
	for (let i = 0; i < SAID.length; i++) {
		const k = SAID[i]!;
		q[k] += (b.q[k] - q[k]) * u;
	}
	return {
		q,
		hips: a.hips + (b.hips - a.hips) * u,
		onX: a.onX + (b.onX - a.onX) * u,
		onY: a.onY + (b.onY - a.onY) * u,
	};
};

// His feet at t and how he carries himself over them, for his state (see
// PlayerState feet, ride, goes); and how fast he goes.
export type Walking = Pick<PlayerState, "feet" | "ride" | "goes" | "clock"> & {
	pace: number;
};
export const walkingAt = (tl: CourtTimeline, w: Walker, t: number): Walking => {
	const plan = stepsOf(tl, w, t);
	const [R, L] = plan.feet;
	const pace = paceOf(w, t, w.from, w.to);
	const easy = strolling(pace);
	const r = footOn(R, t, w, L, 0, w.yaw, easy);
	const l = footOn(L, t, w, R, 1, w.yaw, easy);
	if (!r || !l) {
		return { pace };
	}
	const g = Math.floor(t / CARRY_MS);
	const a = carriedAt(w, plan, g);
	const b = carriedAt(w, plan, g + 1);
	if (!a || !b) {
		return { pace };
	}
	const goes = { ...between(a, b, t / CARRY_MS - g), w: 1, easy, waves: 0 };
	const feet = [r, l] as const;
	return {
		pace,
		feet,
		clock: clockOf(feet),
		ride: borneRide(goes, 1, undefined),
		goes,
	};
};
