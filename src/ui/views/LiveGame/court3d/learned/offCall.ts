// WHICH SCREEN OFF THE BALL IS RUN, IF ANY: who sets one for whom goes by how
// the ten stand and where the five are off to.
//
// The action planner chose it as one of everything they might do next, from
// where men stood off the ball and the rim, and never saw how near a mate's
// own man was to him. Ours guard a man off the ball from farther off now and
// then, or are on a mate of his; so 6 in 10 screens called came to nothing: the
// defender one was for was 9 ft and more off his man, and never came near it.
// NBA teams run them for a man guarded within 5 ft eight times as often as
// for one with his man 12 ft off; ours twice as often. And as one choice of
// many it gave way to every other: with ball screens asked for till as many
// were set as NBA teams', there were 61 off the ball per 100 trips, 27 of them
// by a man standing still (NBA 89, 55).
//
// So it is asked on its own: how likely each mate is to be screened for next
// by each other one, before the ball moves on, by how near his man is to him
// and to the man setting it, where the two and the ball are, how near their
// ways to the next spots come, how far each goes, who has it next, how long
// there is, and what was run already. Fitted on 18,784 moments of 21 SportVU
// games of 2015-16 (each touch, and just after each action in one), a third
// held out: 0.485 nats a moment against 0.805 for the rates alone; by tenths,
// said 1/3/5/8/13/22/36/62 in 100, ran 0/1/4/8/14/22/38/62.

// (Straight between the knots, flat past the ends.)
type Line = { at: readonly number[]; is: readonly number[] };
// By: ft from him to his own man, and from the man setting it to that one; the
// two apart; him to the ball, the other to the ball; him to the rim, the
// other to the rim; the other to his own man; how near their ways come, and
// his to where the other ends; how far he goes, and the other; how long before
// the ball moves on, s; how many actions were begun this touch; how long the
// trip has run, s; how far out the ball is.
// prettier-ignore
const BY = {
	his: { at: [1, 3, 5, 7, 9, 12, 16], is: [0.98, 0.9, 0.57, 0.31, -0.34, -1.03, -1.39] },
	on: { at: [2, 5, 8, 12, 16, 21, 28], is: [0.56, 0.84, 0.19, -0.18, -0.43, -0.44, -0.54] },
	apart: { at: [3, 7, 11, 15, 20, 28], is: [0.1, 0.22, 0.31, 0.16, -0.15, -0.64] },
	ball: { at: [6, 12, 18, 26, 36], is: [-0.48, -0.39, -0.16, 0.15, 0.87] },
	setBall: { at: [6, 12, 18, 26, 36], is: [0.01, 0.57, 0.42, -0.02, -0.98] },
	rim: { at: [4, 10, 16, 22, 27, 33], is: [-0.18, -0.38, -0.49, 0.06, 0.31, 0.68] },
	setRim: { at: [4, 10, 16, 22, 27, 33], is: [0.25, 0.08, 0.37, -0.07, -0.34, -0.29] },
	setHis: { at: [2, 5, 8, 12, 16], is: [0.48, 0.29, -0.12, -0.42, -0.24] },
	near: { at: [0, 3, 6, 9, 14], is: [1.07, 0.84, 0.3, -0.4, -1.8] },
	byEnd: { at: [0, 3, 6, 10, 15], is: [0.27, 0.23, 0.12, -0.2, -0.41] },
	goes: { at: [0, 3, 7, 12, 20], is: [-1.19, -0.52, 0.1, 0.61, 1] },
	setGoes: { at: [0, 3, 7, 12, 20], is: [0.05, 0.12, -0.04, -0.15, 0.02] },
	until: { at: [0.3, 0.8, 1.5, 2.5, 4, 6.5], is: [-0.94, -0.18, 0.08, 0.13, 0.51, 0.41] },
	ran: { at: [0, 1, 2, 3], is: [0.11, -0.08, -0.12, 0.09] },
	since: { at: [0, 2, 5, 9, 15], is: [0.48, 0.22, 0.02, -0.27, -0.46] },
	ballRim: { at: [8, 16, 22, 27, 32, 38], is: [-0.6, 0.19, 0.02, -0.17, 0.1, 0.45] },
} satisfies Record<string, Line>;
const BASE = -4.838;
// (He has it next; the man setting it does; nobody does, the man with it
// shoots it: more, and more again by how long there is, up to 6 s, and in the
// last 2.)
const NEXT = {
	his: [1.17, -0.14, -1.49],
	setter: [0.26, 0.13, -2.87],
	kept: [-0.65, 0.07, 0.13],
};

const read = ({ at, is }: Line, x: number): number => {
	const top = at.length - 1;
	if (x <= at[0]!) {
		return is[0]!;
	}
	for (let k = 1; k <= top; k++) {
		if (x < at[k]!) {
			const w = (x - at[k - 1]!) / (at[k]! - at[k - 1]!);
			return is[k - 1]! + (is[k]! - is[k - 1]!) * w;
		}
	}
	return is[top]!;
};

// (The share of dx, dy to go till x, y is as near 0 as it comes.)
const when = (x: number, y: number, dx: number, dy: number): number => {
	const L = dx * dx + dy * dy;
	return L < 1e-9 ? 0 : Math.min(1, Math.max(0, -(x * dx + y * dy) / L));
};
const between = (x: number, lo: number, hi: number): number =>
	Math.min(1, Math.max(0, (x - lo) / (hi - lo)));

// Where men are, x and y by turns, and where each of them ends.
type Spots = { [i: number]: number };
export type OffCallOn = {
	xy: Spots;
	ends: Spots;
	// The man with it, and the next to have it (-1: he shoots it).
	ball: number;
	next: number;
	until: number;
	ran: number;
	since: number;
	rimX: number;
	rimY: number;
};

// NOT BY THE BALL. The men and the ball are where they are headed when it is
// called, but ours come nearer the ball than that by when it is set: one
// screen in 8 was within 12 ft of the man with it, NBA ones one in 14, and two
// mates were that near him more of the time for it. So these odds come off,
// all of them this near and none that far: how far from where he will be then,
// or the next man is to catch it, the two come together; and how far off him
// the nearer of them is now.
const CLEAR = {
	set: { odds: 2.5, all: 9, none: 17 },
	now: { odds: 2.5, all: 12, none: 18 },
};
const byBall = (
	{ odds, all, none }: { odds: number; all: number; none: number },
	far: number,
): number => odds * (1 - between(far, all, none));

// The log odds of a screen by man s for man u, whose own men are g and h,
// against none off the ball next.
export const offCall = (
	{ xy, ends, ball, next, until, ran, since, rimX, rimY }: OffCallOn,
	u: number,
	s: number,
	g: number,
	h: number,
): number => {
	const apart = (a: number, b: number) =>
		Math.hypot(xy[2 * a]! - xy[2 * b]!, xy[2 * a + 1]! - xy[2 * b + 1]!);
	const rim = (a: number) =>
		Math.hypot(xy[2 * a]! - rimX, xy[2 * a + 1]! - rimY);
	const ux = xy[2 * u]!;
	const uy = xy[2 * u + 1]!;
	const sx = xy[2 * s]!;
	const sy = xy[2 * s + 1]!;
	const ex = ends[2 * s]!;
	const ey = ends[2 * s + 1]!;
	const dx = ends[2 * u]! - ux;
	const dy = ends[2 * u + 1]! - uy;
	const long = Math.min(until, 6) / 2;
	// (As near as the two come, each straight there; and the ball then.)
	const w = when(ux - sx, uy - sy, dx - ex + sx, dy - ey + sy);
	const x1 = ux + dx * w;
	const y1 = uy + dy * w;
	const x2 = sx + (ex - sx) * w;
	const y2 = sy + (ey - sy) * w;
	const mx = (x1 + x2) / 2;
	const my = (y1 + y2) / 2;
	const bx = xy[2 * ball]!;
	const by = xy[2 * ball + 1]!;
	const far = Math.min(
		Math.hypot(
			mx - bx - (ends[2 * ball]! - bx) * w,
			my - by - (ends[2 * ball + 1]! - by) * w,
		),
		next < 0 || next === u || next === s
			? Infinity
			: Math.hypot(mx - ends[2 * next]!, my - ends[2 * next + 1]!),
	);
	const off = Math.min(apart(u, ball), apart(s, ball));
	const at = when(ux - ex, uy - ey, dx, dy);
	const [a, b, c] = next < 0 ? NEXT.kept : next === u ? NEXT.his : NEXT.setter;
	return (
		BASE -
		byBall(CLEAR.set, far) -
		byBall(CLEAR.now, off) +
		read(BY.his, apart(u, g)) +
		read(BY.on, apart(s, g)) +
		read(BY.apart, apart(u, s)) +
		read(BY.ball, apart(u, ball)) +
		read(BY.setBall, apart(s, ball)) +
		read(BY.rim, rim(u)) +
		read(BY.setRim, rim(s)) +
		read(BY.setHis, apart(s, h)) +
		read(BY.near, Math.hypot(x1 - x2, y1 - y2)) +
		read(BY.byEnd, Math.hypot(ux - ex + dx * at, uy - ey + dy * at)) +
		read(BY.goes, Math.hypot(dx, dy)) +
		read(BY.setGoes, Math.hypot(ex - sx, ey - sy)) +
		read(BY.until, until) +
		read(BY.ran, ran) +
		read(BY.since, since) +
		read(BY.ballRim, rim(ball)) +
		(next < 0 || next === u || next === s
			? a! + b! * long + c! * Math.max(0, 1 - long)
			: 0)
	);
};

// NO SOONER THAN THEY CAN BE THERE: tenths till a screen by man s for man u,
// his own man g, can start. Nine in ten NBA ones were as it starts within 7 ft
// of each other, and the defender within 3.3 of the man setting it, and each
// tenth before no more than a foot farther. Drawn from when screens start
// alone, one in four of ours was due with the men 10 ft and more too far.
const SOON = { apart: 7, on: 3.3, pace: 0.9 };
export const offSoonest = (
	xy: Spots,
	u: number,
	s: number,
	g: number,
): number => {
	const to = (a: number) =>
		Math.hypot(xy[2 * a]! - xy[2 * s]!, xy[2 * a + 1]! - xy[2 * s + 1]!);
	return Math.max(0, to(u) - SOON.apart, to(g) - SOON.on) / SOON.pace;
};

// (One carried on past a catch - see carryOn - is one this far off it.)
export const OFF_CLEAR = 16;
