// THE TEST FLOOR: ten men who see, decide and move for themselves (see
// README.md). What the floor holds at a moment, and what each man makes of
// it from where he stands.

import { COURT_H, COURT_W } from "../geometry.ts";

export type V = { x: number; y: number };

export const add = (a: V, b: V): V => ({ x: a.x + b.x, y: a.y + b.y });
export const sub = (a: V, b: V): V => ({ x: a.x - b.x, y: a.y - b.y });
export const mul = (a: V, k: number): V => ({ x: a.x * k, y: a.y * k });
// (Square roots, not Math.hypot: as exact, and the floor asks millions of
// times a game.)
export const len = (a: V): number => Math.sqrt(a.x * a.x + a.y * a.y);
export const dist = (a: V, b: V): number => {
	const x = a.x - b.x;
	const y = a.y - b.y;
	return Math.sqrt(x * x + y * y);
};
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
	// A shot: in, or off the rim - and which way off it.
	made?: boolean;
	off?: V;
	// Who let it go.
	by: number;
	peak: number;
	// Poked off him, not thrown.
	strip?: boolean;
};

// THE ENGINE'S WORD on the possession (the play-by-play): who shoots, what
// kind of shot, when it goes up (s from the start), whether it goes in,
// and who gave him the ball for it. Nothing on the floor changes it.
export type Kind = "rim" | "post" | "mid" | "three";
export type Result = {
	t: number;
	shooter: number;
	kind: Kind;
	made: boolean;
	ast?: number;
	// Where he shoots it from, where the game has said (feet).
	at?: V;
	// Not a shot after all: a turnover, played up to like any other trip
	// (see offense.ts loseIt). As he would have let it go, his pass is
	// jumped by `thief` ("pick") or the ball poked off him ("strip"), caught
	// by `by` (s) - or he keeps it ("keep") till `by`, when the game's
	// whistle or throw away takes over - and `on`, a man of theirs who has
	// to be there for it at `by` (the man who pokes it loose, the man who
	// takes the charge), where the game has him.
	lose?: {
		how: "pick" | "strip" | "keep";
		thief?: number;
		by: number;
		on?: { pid: number; at: V };
	};
};

// How the coach has the play end in that result (see coach.ts).
export type Plan = {
	result: Result;
	// What the man with the ball looks to do coming off the screen.
	read: "pull" | "pull3" | "drive" | "float" | "pass";
	// What the screener does once it is used: rolls to the rim or pops out
	// - or no screen at all: the man with it takes his own man on, the
	// screener spacing like the rest.
	screen: "roll" | "pop" | "none";
	// A man off the ball cutting to the rim for it.
	cutter?: number;
	// The ball's way to the shooter, man to man (the man with it first).
	chain: number[];
	// When the screener sets off for the screen: the tempo, chosen so the
	// shot comes when it has to.
	goAt: number;
	// A dry run (the coach timing it): nobody waits on the clock.
	dry?: boolean;
	// Before the screen, the ball swung out to this man and back (time
	// to spare): the man with it lets it go once it is this late.
	swing?: { to: number; at: number };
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
	plan?: Plan;
	// A turnover (see Result.lose): the pass he means to throw and where it
	// is jumped, once the thief has read it.
	steal?: { to: number; at: V };
	// The last pass caught: by whom, when, and how far he was from where it
	// came (feet).
	landed?: { pid: number; t: number; gap: number };
	over?: { t: number; why: string };
	notes: string[];
	rand: () => number;
};

export const DT = 1 / 30;
const HIST_S = 1.5;
// What he takes in out of the corner of his eye: men this far either side
// of the way he faces (radians), and anybody this near (feet).
const SIGHT = (105 * Math.PI) / 180;
const FELT = 6;
// Out of sight, a man is carried on the way he was last seen going for no
// longer than this (s).
const GUESS_MOST = 0.6;

export const man = (w: World, pid: number): Man => w.byPid.get(pid)!;

// How far outside the three-point line a spot is (feet; inside, less than
// nothing): 23.75 ft round the rim, 22 straight along the corners.
export const ARC = 23.75;
const CORNER_LINE = 22;
export const outsideArc = (rim: V, p: V): number => {
	const lat = Math.abs(p.y - rim.y);
	// (Out from the rim toward half court; the straight part of the line
	// runs this far out, where it meets the arc.)
	const out = (p.x - rim.x) * (rim.x < 47 ? 1 : -1);
	const straight = Math.sqrt(ARC * ARC - CORNER_LINE * CORNER_LINE);
	return out < straight ? lat - CORNER_LINE : dist(p, rim) - ARC;
};

// Is a shot from here plainly the kind the engine says? At the rim within
// 5.5 ft; a short one 4 to 10; a jumper inside the line from 10 ft and a
// foot and a half in from it; a three a step behind it.
export const fits = (kind: Kind, rim: V, p: V): boolean => {
	const d = dist(p, rim);
	if (kind === "rim") {
		return d <= 5.5;
	}
	if (kind === "post") {
		return d >= 4 && d <= 10;
	}
	if (kind === "mid") {
		return d >= 10 && outsideArc(rim, p) <= -1.5;
	}
	return outsideArc(rim, p) >= 0.5;
};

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
// carried on a little. (The man with the ball everybody watches; and the
// man with it keeps his eyes on the men he means to give it to.)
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
		(m.pid === w.holder &&
			(w.plan?.chain.includes(k.pid) || w.plan?.swing?.to === k.pid)) ||
		!m.seen.has(k.pid)
	) {
		m.seen.set(k.pid, { at, pos: s.pos, vel: s.vel });
	}
	const last = m.seen.get(k.pid)!;
	const ahead = Math.min(GUESS_MOST, w.t - last.at);
	return { pos: add(last.pos, mul(last.vel, ahead)), vel: last.vel };
};

// The ball as he sees it: everybody watches the ball - a pass on its way
// too, each man a beat behind it (his own: not everybody at once).
export const seesBall = (w: World, m: Man): V => {
	if (w.holder !== undefined) {
		return sees(w, m, man(w, w.holder)).pos;
	}
	const f = w.flight;
	if (f && !f.shot && f.t1 > f.t0) {
		const k = Math.min(1, Math.max(0, (w.t - m.react - f.t0) / (f.t1 - f.t0)));
		return {
			x: f.from.x + (f.to.x - f.from.x) * k,
			y: f.from.y + (f.to.y - f.from.y) * k,
		};
	}
	return w.ball;
};

// Where men space the floor round a rim (feet): the corners, the wings and
// the slots up top a step behind the line, as they stand, and the dunker
// spots down low.
export const spotsOf = (rim: V): { p: V; kind: string }[] => {
	const out = rim.x < 47 ? 1 : -1;
	const at = (d: number, y: number, kind: string) => ({
		p: { x: rim.x + out * d, y: rim.y + y },
		kind,
	});
	return [
		at(1, -23.2, "corner"),
		at(1, 23.2, "corner"),
		at(17.5, -18.2, "wing"),
		at(17.5, 18.2, "wing"),
		at(23.5, -10, "slot"),
		at(23.5, 10, "slot"),
		at(1.5, -8.5, "dunker"),
		at(1.5, 8.5, "dunker"),
	];
};

// The lane (feet): 16 wide, 19 out from the baseline.
export const inPaint = (rim: V, p: V): boolean =>
	Math.abs(p.y - rim.y) < 8 && Math.abs(p.x - (rim.x < 47 ? 0 : 94)) < 19;
