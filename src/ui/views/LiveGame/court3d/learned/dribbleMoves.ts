// WHICH HAND, AND WHICH MOVE. At the top of every bounce a handler has the
// ball in one hand or the other, and from one top to the next he keeps it
// there or takes it across. Which, as NBA handlers did (SportVU 2015-16, 32
// games at 25 a second: 22,096 bounces in the half court, the side of him
// the ball came up on, in his own frame - see facingOf), from where he is
// as it comes up: his man - the nearest of theirs - over to one side of him
// or the other, how near and how quick he goes; which way he is moving
// across himself; his strong hand; and, less than any of those, the hand it
// was in. So his man decides it: over on the ball's side and close, it goes
// across (going at 8 ft/s or more, 96 times in 100), over on the other, it
// stays (99); square in front of him and all but stood, he works him, across
// on 47 bounces in 100. Fit, games held out: logloss 0.421, against 0.629
// from the hand before and his strong one; said and was within a few in a
// hundred at every pace, distance and side. (Ours were across on 23 to 25
// in 100 at any pace, 30 to 39 theirs, and driving with a man within 4 ft
// had it on his side of them one time in three, theirs one in 50.)
//
// And how he takes it across, where the ball went over the middle of him in
// 2,358 of theirs (15 ft out or more, not backing up): in front of him,
// under him - between his legs, off the floor as it goes over - or behind
// his back. Between his legs working a man close in front of him (half of
// them, all but stood), behind his back with him right up on him, in front
// of him going past at a run (nine in ten). (Ours went between his legs or
// behind his back only stood dead still, which on the floor he never is.)

import type { Pt } from "../geometry.ts";
import { pow } from "../sameMath.ts";

const RAD = Math.PI / 180;
// HIS OWN FRAME: square to the rim, turned part of the way to the way he is
// going - next to none of it stood or walking (4 ft a second or less), all
// of it from 8 - by how far off the rim's way that is (degrees: off, turned).
const FACES: [number, number][] = [
	[0, 0],
	[30, 4],
	[45, 12],
	[75, 39],
	[105, 58],
	[135, 125],
	[165, 165],
	[180, 180],
];
const FACES_PACE: [number, number] = [4, 8];
// (Which way he faces, a unit vector, from the rim's way - one too - and his
// velocity, feet a second.)
export const facingOf = (rim: Pt, v: Pt): Pt => {
	const pace = Math.hypot(v.x, v.y);
	const w = Math.min(
		1,
		Math.max(0, (pace - FACES_PACE[0]) / (FACES_PACE[1] - FACES_PACE[0])),
	);
	if (w <= 0) {
		return rim;
	}
	const off = Math.atan2(rim.x * v.y - rim.y * v.x, rim.x * v.x + rim.y * v.y);
	const deg = Math.abs(off) / RAD;
	let k = 1;
	while (k < FACES.length - 1 && FACES[k]![0] < deg) {
		k++;
	}
	const [a0, f0] = FACES[k - 1]!;
	const [a1, f1] = FACES[k]!;
	const turn =
		Math.sign(off) * w * RAD * (f0 + ((f1 - f0) * (deg - a0)) / (a1 - a0));
	const c = Math.cos(turn);
	const s = Math.sin(turn);
	return { x: rim.x * c - rim.y * s, y: rim.x * s + rim.y * c };
};

export type HandlerAt = {
	// His men on him, each over to his left or his right (its across over how
	// far off, -1 to 1), as near as it is (see nearOf), all told: one on each
	// side of him evens out. And that times how far out in front of him.
	men: number;
	menAhead: number;
	// The nearest of them: across (+ to his left), and how far off, feet.
	across: number;
	far: number;
	// His pace, and how much of it is across himself (+ to his left), feet a
	// second.
	pace: number;
	going: number;
	// How far out he is, bringing it up: 0 in the half court, 1 out past
	// halfway.
	out: number;
};
const OUT: [number, number] = [35, 47];

// (1 with a man within 3 ft, less by e every 3 ft further off.)
const nearOf = (far: number): number => Math.exp(-Math.max(far - 3, 0) / 3);

// How it is for him, at `at`, going `v` (feet a second), the rim he goes at
// there, those `men` of theirs on the floor - his left as
// the floor has it, its y toward the camera (see bodyPoint).
export const handlerAt = (
	at: Pt,
	v: Pt,
	rim: Pt,
	men: readonly Pt[],
): HandlerAt => {
	const L = Math.hypot(rim.x - at.x, rim.y - at.y);
	const f = facingOf(
		L < 0.5 ? { x: 1, y: 0 } : { x: (rim.x - at.x) / L, y: (rim.y - at.y) / L },
		v,
	);
	const q: HandlerAt = {
		men: 0,
		menAhead: 0,
		across: 0,
		far: Infinity,
		pace: Math.hypot(v.x, v.y),
		going: v.x * f.y - v.y * f.x,
		out: Math.min(1, Math.max(0, (L - OUT[0]) / (OUT[1] - OUT[0]))),
	};
	for (const m of men) {
		const dx = m.x - at.x;
		const dy = m.y - at.y;
		const far = Math.hypot(dx, dy);
		const across = dx * f.y - dy * f.x;
		const side = (across / Math.max(far, 1.5)) * nearOf(far);
		q.men += side;
		q.menAhead += (side * (dx * f.x + dy * f.y)) / Math.max(far, 1.5);
		// (Two as near: the one over to his left, whichever is told of first.)
		if (far < q.far - 1e-6 || (far < q.far + 1e-6 && across > q.across)) {
			q.far = far;
			q.across = across;
		}
	}
	return q;
};

// HOW FAR OFF HIS MAN HE KEEPS IT. Alone, an NBA handler has the ball out in
// front of him at the top of each bounce; the nearer his man, the further back
// it comes: beside his hip going by him, behind it stood in front of him, him
// turned between the two (the same games: 18,500 bounces within 47 ft of the
// rim, a man 2 ft off to 30, at any pace: said and was within a tenth or two
// of a foot in every one of 40 such places). From the middle of him, feet, in
// his own frame (see facingOf): so far ahead, and so far to the hand it is in.
// (`front`: how much of the way to his man is ahead of him, -1 to 1.)
const OFF_HIM = 4;
const SLOW_BY = 10;
export const ballFrom = (
	far: number,
	front: number,
	pace: number,
): { ahead: number; side: number } => {
	const near = Math.exp(-Math.max(far - 2, 0) / OFF_HIM);
	const slow = Math.max(0, 1 - pace / SLOW_BY);
	return {
		ahead:
			0.61 - near * (0.66 + 0.78 * slow) - near * front * (0.97 + 0.08 * slow),
		side: 1.2 + near * (0.53 - 0.59 * slow),
	};
};

// Fitted (see above): a logistic, + for his left.
const SIDE = {
	// his strong hand (1 his left, -1 his right)
	strong: 0.462,
	// the men on him, to his left (see HandlerAt) - times his pace / 10 -
	// times how far out in front of him
	men: -1.291,
	menPace: -3.125,
	menAhead: -0.21,
	// moving to his left (ft/s, to 15) / 10
	going: 2.583,
	// (out bringing it up, next to nothing: which way he drifts then is the
	// way up the floor, not a move)
	goingOut: -2.17,
	// the hand before (1 left, -1 right, 0 none) - times his pace / 10 -
	// times how near his man is
	before: 0.635,
	beforePace: -0.157,
	beforeNear: -0.454,
};

// THE FINER HIS HANDLE, the more he works it from hand to hand, stood or
// driving - and one with little of it keeps it where it is. (Theirs barely
// differ - every NBA handler has a handle, the finest across on 41 in 100
// all but stood where the fit says 35 - but this league's men are rated
// apart, and are to look it: across on about one in seven for the poorest
// who bring it up, half for the finest. That much on the odds for the whole
// of it, 0 to 1, over HANDLE_MID and under it - about what the man dribbling
// has, bounce for bounce, so all told they go across as often as theirs
// did - and only as far as his man is not to one side of him: his man
// decides that, whoever he is, so the ball is no less away from him for it.)
const HANDLE_FINE = 4;
const HANDLE_POOR = 6;
const HANDLE_MID = 0.55;
const HANDLE_SIDE = 0.9;

// The odds (0 to 1) the ball comes up in his left hand.
export const leftOdds = (
	q: HandlerAt,
	strong: "L" | "R",
	before: "L" | "R" | undefined,
	handle: number,
): number => {
	const pace = Math.min(q.pace, 20) / 10;
	const was = before === undefined ? 0 : before === "L" ? 1 : -1;
	const x =
		SIDE.strong * (strong === "L" ? 1 : -1) +
		SIDE.men * q.men +
		SIDE.menPace * q.men * pace +
		SIDE.menAhead * q.menAhead +
		((SIDE.going + SIDE.goingOut * q.out) *
			Math.max(-15, Math.min(15, q.going))) /
			10 +
		SIDE.before * was +
		SIDE.beforePace * was * pace +
		SIDE.beforeNear * was * nearOf(q.far);
	const fine = handle - HANDLE_MID;
	const works =
		(fine > 0 ? HANDLE_FINE : HANDLE_POOR) *
		fine *
		Math.max(0, 1 - Math.abs(q.men) / HANDLE_SIDE);
	return 1 / (1 + Math.exp(-(x - was * works)));
};

// Fitted: how much likelier between his legs, and behind his back, than in
// front of him (logs): the rest; how near his man is; his pace / 10; the
// two together; his man over on the side it leaves, times how near; and his
// pace over 10 ft/s, / 10.
const LEGS = [-0.249, 2.175, -1.668, 0.03, -0.537, -1.776];
const BACK = [-2.148, 4.784, -1.765, -1.354, 0.54, -1.586];
// (A man closer than this counted as this far: chest to chest, theirs were
// mostly turned round, backing him down.)
const KIND_NEAR = 3.5;
// (A fine handler a little more between his legs: 35 in 100 of the finest,
// where the fit says 32 - and one with next to none keeps it in front of
// him.)
const LEGS_HANDLE = 0.42;
const LEGS_MID = 0.7;
const POOR_HANDLE = 0.3;

// GOING, HE GOES THROUGH HIS LEGS WHEN HIS STRIDE IS OPEN FOR IT - the foot
// on that side out in front as the ball goes down (see inStride in
// dribbleClock.ts) - and in front of him when it is not: so many of his
// bounces, from so quick (feet a second) on. Told to that much oftener, he
// does it as often as they did. (Stood, his feet go to it: see throughLegs
// in evaluate.ts.)
const IN_STRIDE = 0.25;
const IN_STRIDE_FROM = 1.5;

// How he takes it across, leaving his `from` hand (`u`, 0 to 1, his draw):
// between his legs if his stride lets him.
export const moveFor = (
	q: HandlerAt,
	from: "L" | "R",
	handle: number,
	u: number,
): "front" | "legs" | "back" => {
	const near = nearOf(Math.max(q.far, KIND_NEAR));
	const pace = Math.min(q.pace, 20) / 10;
	const on = ((from === "L" ? 1 : -1) * q.across) / Math.max(q.far, 1.5);
	const x = [1, near, pace, pace * near, on * near, Math.max(pace - 1, 0)];
	const dot = (w: readonly number[]) =>
		w.reduce((sum, v, i) => sum + v * x[i]!, 0);
	const able = Math.min(1, handle / POOR_HANDLE);
	const legs = able * Math.exp(dot(LEGS) + LEGS_HANDLE * (handle - LEGS_MID));
	const back = able * Math.exp(dot(BACK));
	const all = 1 + legs + back;
	const stride = q.pace < IN_STRIDE_FROM ? 1 : IN_STRIDE;
	return u < back / all
		? "back"
		: u < (back + legs / stride) / all
			? "legs"
			: "front";
};

// CUT OFF, HE SPINS; PULLING BACK OFF HIS MAN, HE SNATCHES IT BACK. Two ways
// across his path calls for, whatever his hands would have done: going at the
// rim, his man in his way on the side the ball is on, and off the other way
// still going at it - round him with his back to him, one time in four that a
// crossover would do; and in at his man, stopped, and back out off him - the
// ball back through his legs as he goes, the man up on him left leaning on
// his heels. (How he goes, feet a second: at the rim, and across, + to the
// hand it is in, at his quickest before the middle of the bounce he takes it
// across on, and back the other way after; and at the rim as he comes out of
// it.)
export type HandlerCut = {
	into: [number, number];
	across: [number, number];
	on: number;
};
const CUT_NEAR = 6;
const SPIN_INTO: [number, number] = [4, 3];
const SPIN_ACROSS = 2.5;
// (Nobody spins off a dead run: the quickest on film came into it at 15, most at 5 to 9.)
const SPIN_FASTEST = 15;
const SPIN_SHARE = 0.25;
// (Nobody gets right round quicker than this, ms: 850 degrees a second at his quickest,
// nine spins off film.)
export const SPIN_ROUND = 640;
// How far round a spin he is, `u` of the way through it: off his plant at once, the
// quick of it a little before the middle, and slowing as he comes out of it going, as
// men with the ball do on film.
export const spinTurned = (u: number): number => 1 - pow(1 - pow(u, 1.8), 2.2);
const SNATCH_INTO: [number, number] = [3, -2.5];
const SNATCH_SHARE = 0.8;
// (`u`, 0 to 1, his draw; `side`: how far over his man is to the hand it is
// in, feet. A man with next to no handle keeps to what he can do.)
export const calledFor = (
	{ into, across, on }: HandlerCut,
	far: number,
	side: number,
	handle: number,
	u: number,
): "spin" | "snatch" | undefined => {
	const able = Math.min(1, handle / POOR_HANDLE);
	// (Never over to his man's side.)
	if (far > CUT_NEAR || side <= -1) {
		return undefined;
	}
	if (
		into[0] >= SPIN_INTO[0] &&
		into[0] <= SPIN_FASTEST &&
		into[1] > 0 &&
		on >= SPIN_INTO[1] &&
		across[0] >= SPIN_ACROSS &&
		across[1] <= -SPIN_ACROSS
	) {
		return u < SPIN_SHARE * able ? "spin" : undefined;
	}
	return into[0] >= SNATCH_INTO[0] &&
		into[1] <= SNATCH_INTO[1] &&
		u < SNATCH_SHARE * able
		? "snatch"
		: undefined;
};
