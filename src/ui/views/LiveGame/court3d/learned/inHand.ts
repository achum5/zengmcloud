// THE BALL IN HIS HANDS. A man who has caught it and not yet bounced it has it
// in his hands: he squares up, jabs, looks, holds it for a cutter or a screen,
// and he stands there, on his pivot foot. On his dribble he goes. They are two
// different things to be doing, and the engine is told which he is at, tenth
// by tenth: when he goes with it (goOdds), and how he goes till
// then (heldStep) - on his dribble, nextStep.ts has him.
//
// It did not use to know. Every man with it went as NBA men with it went, all
// of them together, and which of his tenths were in his hands was settled
// after, from where he had gone. So a man holding it drifted about, was walking
// with it, and so had to be dribbling; and one on his dribble stood about in
// one spot, bouncing it, where NBA men stand with it in their hands. NBA men
// (81 SportVU games of 2015-16, 26,758 catches in the half court) with it 0.8
// to 1.2 s have it still in their hands 47 times in 100, 1.2 to 2 s 33, 2 to
// 3 s 22; ours did 31, 16 and 8.
//
// Fitted on 60 of those games, the 21 the game is measured against held out:
// 157,000 tenths of a man with it in his hands.

import { stepsPerSecond } from "../possession/gait.ts";

// A line through these points.
const along = (at: number[], v: number[], x: number): number => {
	if (x <= at[0]!) {
		return v[0]!;
	}
	for (let k = 1; k < at.length; k++) {
		if (x < at[k]!) {
			const u = (x - at[k - 1]!) / (at[k]! - at[k - 1]!);
			return v[k - 1]! + (v[k]! - v[k - 1]!) * u;
		}
	}
	return v.at(-1)!;
};

// WHEN HE GOES, the odds he sets off with it in the next tenth (logits, added
// up): how long he has had it (s) and how long till it leaves him, the two
// together; how fast he is going (ft/s) and how much faster than 0.2 s before;
// the rim and the nearest of theirs (ft); and where he is to let it go - how
// far off that is (ft), and how fast he would have to go from now to be there
// (ft/s). It is that last which says it: a man with somewhere to be goes, one
// who is to throw it from where he is mostly holds it. (Held out: log loss
// 0.155; without where he is going 0.175; knowing nothing 0.248.)
const REST = -4.59;
const SINCE_AT = [0, 0.1, 0.3, 0.5, 0.8, 1.2, 2, 3.5];
const SINCE = [0, -1.71, -1.75, -1.74, -1.83, -1.81, -1.79, -1.79];
const LEFT_AT = [0.2, 0.4, 0.7, 1.1, 1.6, 2.3, 3.2, 4.5, 7];
const LEFT = [0, -1.88, 0.85, 2.11, 1.77, 1.27, 0.75, 0.6, 0.7];
const WHOLE_AT = [0.5, 1, 1.5, 2, 3, 5];
const WHOLE = [0, -0.62, -0.31, -0.26, -0.12, 0.09];
const PACE_AT = [0, 1, 2, 3.5, 5.5, 8, 11, 15];
const PACE = [0, 0.36, 0.71, 0.87, 0.78, 0.72, 0.94, 1.52];
// (To 6 ft/s either way, / 10.)
const QUICKER = 1.43;
const RIM_AT = [3, 8, 14, 20, 26, 32];
const RIM = [0, -0.14, 0.01, 0.25, 0.27, 0.18];
const ROOM_AT = [1, 2.5, 4, 6, 9, 14];
const ROOM = [0, -0.32, -0.35, -0.54, -0.5, -0.41];
const NEED_AT = [0, 1.5, 3, 5, 8, 12, 18];
const NEED = [0, -0.45, -0.1, 0.25, 0.9, 1.52, -0.06];
const GO_AT = [0, 2, 4, 7, 12, 20];
const GO = [0, 0.53, 1.94, 2.5, 2.25, 2.19];
// It leaves him in a shot; that, with a second or more to go.
const SHOT = [-1.8, 1.98];
// And a screen on its way to his man, so many tenths till it is set (less than
// 0: set already). Far off yet, or by him, so much more than the rest has it.
// With SCREEN_SOON or less to go he puts it down for the screen, not for where
// he lets it go: this in place of how far that is. (4,574 catches.)
const SCREEN_AT = [-1, 0, 13, 17, 25, 40];
const SCREEN = [0.3, 0.5, -0.36, -0.1, -0.22, 0];
const SCREEN_SOON = 13;
const SOON_AT = [0, 2, 4, 6, 8, 10, 13];
const SOON = [2.77, 2.72, 3.21, 3.22, 3.39, 3.16, 2.3];
// And as he catches it, by how far it was thrown (ft): handed it, he was on his
// way already and runs on with it, 57 in 100 at once; one thrown it across the
// floor stops to see what he has, 22. (16,900 catches.)
const THROWN_AT = [2, 4.7, 6.2, 8, 10.5, 14, 19, 30];
const THROWN = [0.87, 0.36, 0.15, 0.18, -0.43, -0.5, -0.12, 0];
// (And down with an offensive board he is off with it sooner than a man thrown
// it: so much likelier. See throwFrom.ts BOARD_OUT.)
const BOARD = 1.6;

export type InHand = {
	// Had it (s), till it leaves him (s).
	since: number;
	left: number;
	// How fast he is going, and how fast 0.2 s before (ft/s).
	pace: number;
	was: number;
	// The rim, the nearest of theirs, and where he lets it go (ft).
	rim: number;
	room: number;
	go: number;
	shot: boolean;
	// Till a screen for him is set, tenths: none, undefined.
	screen?: number;
	// How far it was thrown to him (ft): not a pass, undefined.
	thrown?: number;
	// Down with an offensive board, his first pass still to come.
	board?: boolean;
};

export const goOdds = (a: InHand): number => {
	const left = Math.max(0.1, a.left);
	const soon =
		a.screen !== undefined && a.screen >= 0 && a.screen <= SCREEN_SOON;
	const z =
		REST +
		(a.board ? BOARD : 0) +
		along(SINCE_AT, SINCE, a.since) +
		along(LEFT_AT, LEFT, left) +
		along(WHOLE_AT, WHOLE, a.since + left) +
		along(PACE_AT, PACE, a.pace) +
		(QUICKER * Math.max(-6, Math.min(6, a.pace - a.was))) / 10 +
		along(RIM_AT, RIM, a.rim) +
		along(ROOM_AT, ROOM, a.room) +
		(soon
			? along(SOON_AT, SOON, a.screen!)
			: along(NEED_AT, NEED, a.go / left) +
				along(GO_AT, GO, a.go) +
				(a.screen === undefined ? 0 : along(SCREEN_AT, SCREEN, a.screen))) +
		(a.shot ? SHOT[0]! + (left >= 1 ? SHOT[1]! : 0) : 0) +
		(a.thrown === undefined || a.since > 0
			? 0
			: along(THROWN_AT, THROWN, a.thrown));
	return 1 / (1 + Math.exp(-z));
};

// He pushes off first, and it is down DOWN tenths after: NBA men were quickening
// from 0.3 s before their first bounce left their hands. One who goes as he
// catches it, so many of them each of the four (DOWN_SOON).
const DOWN = 3;
const DOWN_SOON = [0.5, 0.69, 0.86, 1];
export const tillDown = (since: number, u: number): number =>
	since > 0 ? DOWN : DOWN_SOON.findIndex((s) => u <= s);

// The shooter who caught it this long before his shot at the most (tenths), he
// shoots it off the catch, no bounce first. (4 in 100 NBA men put it down with
// 0.6 to 1 s to go; with 1 to 1.5 s, 50.)
export const CATCH_SHOOT = 10;

// HOW HE GOES WITH IT IN HIS HANDS, over his next 0.2 s: he keeps so much of
// how he goes, HELD_KEPT[k], and of how that is changing, HELD_TURN[k], so long
// after his catch, HELD_AT[k] tenths, and a little of the change before that
// and the one before that; and a little toward where he lets it go. So he comes
// to a stand off his catch, and then he shifts his feet about.
const HELD_AT = [1, 4, 7, 11, 20];
const HELD_KEPT = [0.745, 0.702, 0.679, 0.657, 0.636];
const HELD_TURN = [0.295, 0.388, 0.313, 0.371, 0.392];
const HELD_BEFORE = [0.108, -0.123];
// (By how long he still has it, s, of how fast he would have to go to be
// there, to TO_MOST ft/s.)
const TO_AT = [0.3, 0.8, 1.6, 3, 6];
const HELD_TO = [0.336, 0.353, 0.197, 0.046, 0.028];
const TO_MOST = 6;
// And how far off that they were, any way about: so many ft/s for how fast he
// is likeliest to go, times this, OFF_Q of them within it.
const LIKELY_AT = [0.15, 0.45, 0.8, 1.5, 3, 5.5, 12];
const HELD_OFF = [0.42, 0.47, 0.53, 0.63, 0.77, 0.9, 1.4];
const OFF_Q = [0, 0.25, 0.5, 0.75, 0.9, 0.97, 1];
const OFF_BY = [0, 0.54, 0.9, 1.45, 2.2, 3.15, 4.2];

export type HeldStep = {
	// How he has gone, ft/s (x, y), over each of his last four 0.2 s, the last
	// first.
	went: [number, number][];
	// Tenths since he caught it; how long he still has it, s; how far it is to
	// where he lets it go (x, y, ft).
	since: number;
	left: number;
	to: [number, number];
};

// (His draws, 0..1: how far off the likeliest, and which way.)
export const heldStep = (
	p: HeldStep,
	u: number,
	v: number,
): [number, number] => {
	const kept = along(HELD_AT, HELD_KEPT, p.since);
	const turn = along(HELD_AT, HELD_TURN, p.since);
	const left = Math.max(0.3, p.left);
	const need = Math.hypot(p.to[0], p.to[1]) / left;
	const by =
		(along(TO_AT, HELD_TO, left) *
			Math.min(1, TO_MOST / Math.max(need, 1e-6))) /
		left;
	const at = (c: 0 | 1): number => {
		const w = p.went;
		return (
			w[0]![c] * kept +
			(w[0]![c] - w[1]![c]) * turn +
			(w[1]![c] - w[2]![c]) * HELD_BEFORE[0]! +
			(w[2]![c] - w[3]![c]) * HELD_BEFORE[1]! +
			p.to[c] * by
		);
	};
	const x = at(0);
	const y = at(1);
	const off =
		along(LIKELY_AT, HELD_OFF, Math.hypot(x, y)) * along(OFF_Q, OFF_BY, u);
	const way = 2 * Math.PI * v;
	return [x + off * Math.cos(way), y + off * Math.sin(way)];
};

// OFF WITH IT. His first 0.2 s once he goes he pushes off: he keeps so much of
// how he was going, KEEPS, and goes PUSH ft/s more toward where he lets it go,
// by how fast he has to go to be there (PUSH_AT, ft/s) - off a hold, or as he
// catches it. (nextStep.ts has him from there, on with what he has begun: told
// only how he had been going, he set off from a stand at a walk, 2 ft/s behind
// an NBA man a second on.)
const PUSH_AT = [0, 2, 4, 7, 12, 18];
const PUSH = [
	[-0.17, 0.55, 1.07, 1.7, 2.7, 5.2],
	[-0.28, 0.98, 1.4, 2.17, 3.54, 4.5],
];
const KEEPS = [0.9, 0.84];
const PUSH_OFF = 1.27;

export const pushOff = (
	v: [number, number],
	left: number,
	to: [number, number],
	caught: boolean,
	u: number,
	w: number,
): [number, number] => {
	const k = caught ? 1 : 0;
	const far = Math.max(0.1, Math.hypot(to[0], to[1]));
	const by = along(PUSH_AT, PUSH[k]!, far / Math.max(0.2, left)) / far;
	const off = PUSH_OFF * along(OFF_Q, OFF_BY, u);
	const way = 2 * Math.PI * w;
	return [
		v[0] * KEEPS[k]! + to[0] * by + off * Math.cos(way),
		v[1] * KEEPS[k]! + to[1] * by + off * Math.sin(way),
	];
};

// HIS PIVOT FOOT. Caught on the move, he has two steps with it, and the foot he
// takes the first on is his pivot foot (Rule 10 XIII): it stays there till the
// ball leaves his hands, and his hips get no farther than PIVOT_REACH ft from it.
// Stood, or once he goes slower than STOOD_PACE ft/s, it is down where he is.
// Going faster than he can pull up from over it (STOPS, ft/s2), he puts the ball
// on the floor before his other foot is down, PUT_SOON tenths - unless he is rid of it
// (or up with it) before a third step anyway, ON_TWO s.
// (Steps counted as noCarry.ts counts them, a foot down that much of one ahead of
// him.)
export const GATHER_STEPS = 2;
export const FIRST_STEP = 1.1;
export const STOOD_PACE = 1.5;
export const PIVOT_REACH = 2;
export const STOPS = 20;
export const ON_TWO = 0.6;
export const PUT_SOON = 1;
// (The steps in a tenth at v ft/s.)
export const stepsAt = (v: number, inches: number): number =>
	stepsPerSecond("walk", v, inches) / 10;
