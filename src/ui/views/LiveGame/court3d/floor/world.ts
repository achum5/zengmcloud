// THE TEST FLOOR: ten men who see, decide and move for themselves (see
// README.md). What the floor holds at a moment, and what each man makes of
// it from where he stands.

import { COURT_H, COURT_W } from "../geometry.ts";

export type V = { x: number; y: number };

export const add = (a: V, b: V): V => ({ x: a.x + b.x, y: a.y + b.y });
export const sub = (a: V, b: V): V => ({ x: a.x - b.x, y: a.y - b.y });
export const mul = (a: V, k: number): V => ({ x: a.x * k, y: a.y * k });
export const len = (a: V): number => Math.hypot(a.x, a.y);
export const dist = (a: V, b: V): number => Math.hypot(a.x - b.x, a.y - b.y);
export const dot = (a: V, b: V): number => a.x * b.x + a.y * b.y;
// (a across b: positive with b to a's left.)
export const cross = (a: V, b: V): number => a.x * b.y - a.y * b.x;
export const unit = (a: V): V => {
	const l = len(a);
	return l > 1e-9 ? { x: a.x / l, y: a.y / l } : { x: 0, y: 0 };
};
// A quarter turn to the left.
export const left = (a: V): V => ({ x: -a.y, y: a.x });
export const toward = (a: V, b: V): V => unit(sub(b, a));
export const lerp = (a: V, b: V, k: number): V => ({
	x: a.x + (b.x - a.x) * k,
	y: a.y + (b.y - a.y) * k,
});
export const heading = (a: V): number => Math.atan2(a.y, a.x);
export const turnOf = (from: number, to: number): number => {
	let d = to - from;
	while (d > Math.PI) {
		d -= 2 * Math.PI;
	}
	while (d < -Math.PI) {
		d += 2 * Math.PI;
	}
	return d;
};
export const onFloor = (p: V, inset = 1): V => ({
	x: Math.min(COURT_W - inset, Math.max(inset, p.x)),
	y: Math.min(COURT_H - inset, Math.max(inset, p.y)),
});

// What a man is set on doing, from his last look at the floor: where he is
// going, how fast at most, whether he pulls up there, what he faces.
export type Intent = {
	to: V;
	pace: number;
	arrive: boolean;
	face?: V;
	// Holding his ground (a screen set): he is not shoved off it.
	planted?: boolean;
	// The man he means to be right up against (setting a screen on him).
	on?: number;
	// What his legs are doing, for the drawing.
	anim: string;
};

export type Man = {
	pid: number;
	name: string;
	off: boolean;
	big: boolean;
	pos: V;
	vel: V;
	// Which way his chest faces (radians).
	face: number;
	// His legs: 1 for an ordinary NBA man.
	quick: number;
	// How long (s) before what happens is in his head.
	react: number;
	role: string;
	intent: Intent;
	// When he next looks and decides.
	next: number;
	// The last he saw of each man: when, where, how he was going.
	seen: Map<number, { at: number; pos: V; vel: V }>;
	// His part in the play, as far as he has got with it.
	mind: Record<string, number | string | boolean | V | undefined>;
};

export type Flight = {
	from: V;
	to: V;
	t0: number;
	t1: number;
	toPid?: number;
	shot?: boolean;
	// Who let it go.
	by: number;
	peak: number;
};

export type Snap = { t: number; pos: V[]; vel: V[] };

export type World = {
	t: number;
	men: Man[];
	byPid: Map<number, Man>;
	rim: V;
	holder?: number;
	flight?: Flight;
	// The shot, once one is up (it stays, for the rebound).
	shotUp?: Flight;
	ball: V;
	// Who guards whom: defender to his man.
	guards: Map<number, number>;
	// Every tick of the last second and a half, for what men saw a beat ago.
	hist: Snap[];
	coverage: string;
	over?: { t: number; why: string };
	notes: string[];
	rand: () => number;
};

export const DT = 1 / 60;
const HIST_S = 1.5;
// What he takes in out of the corner of his eye: men this far either side
// of the way he faces (radians), and anybody this near (feet).
const SIGHT = (105 * Math.PI) / 180;
const FELT = 6;
// Out of sight, a man is carried on the way he was last seen going for no
// longer than this (s).
const GUESS_MOST = 0.6;

export const man = (w: World, pid: number): Man => w.byPid.get(pid)!;

export const remember = (w: World) => {
	w.hist.push({
		t: w.t,
		pos: w.men.map((m) => ({ ...m.pos })),
		vel: w.men.map((m) => ({ ...m.vel })),
	});
	while (w.hist.length > 0 && w.hist[0]!.t < w.t - HIST_S) {
		w.hist.shift();
	}
};

// Where k was at time t, and how he was going.
const was = (w: World, k: Man, t: number): { pos: V; vel: V } => {
	const i = w.men.indexOf(k);
	const h = w.hist;
	if (h.length === 0 || t >= h.at(-1)!.t) {
		return { pos: { ...k.pos }, vel: { ...k.vel } };
	}
	let j = Math.max(0, Math.min(h.length - 1, Math.round((t - h[0]!.t) / DT)));
	while (j > 0 && h[j]!.t > t) {
		j--;
	}
	return { pos: h[j]!.pos[i]!, vel: h[j]!.vel[i]! };
};

// What m makes of k now. He sees men in front of him (and anybody right
// on him) as they were his reaction time ago, carried on the way they were
// going - so a man going steady is where he is, and one who changes is
// seen to a beat late. A man out of his sight is where he was last seen,
// carried on a little. (The man with the ball everybody watches.)
export const sees = (w: World, m: Man, k: Man): { pos: V; vel: V } => {
	if (k === m) {
		return { pos: m.pos, vel: m.vel };
	}
	const at = w.t - m.react;
	const s = was(w, k, at);
	const off = Math.abs(turnOf(m.face, heading(sub(s.pos, m.pos))));
	if (
		off <= SIGHT ||
		dist(s.pos, m.pos) < FELT ||
		k.pid === w.holder ||
		!m.seen.has(k.pid)
	) {
		m.seen.set(k.pid, { at, pos: s.pos, vel: s.vel });
	}
	const last = m.seen.get(k.pid)!;
	const ahead = Math.min(GUESS_MOST, w.t - last.at);
	return { pos: add(last.pos, mul(last.vel, ahead)), vel: last.vel };
};

// The ball as he sees it: everybody watches the ball.
export const seesBall = (w: World, m: Man): V => {
	if (w.holder !== undefined) {
		return sees(w, m, man(w, w.holder)).pos;
	}
	return w.ball;
};
