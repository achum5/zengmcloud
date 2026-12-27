// HOW A MAN TAKES A PASS: where it gets to him, when he goes out to it, how
// he gives with it, and where he brings it for what he does with it next -
// each out of the pass, his pace and what comes after, not one catch played
// over for every ball. (Ours took every pass thrown at his chest a third of a
// foot over his shoulders, dead in front of him, his hands out at arm's
// length for it from the moment it was thrown, over in a fifth of a second.)
//
// As NBA men do (10,601 catches, 21 games of tracking; the ball as it first
// comes into his hands): thrown straight at him, it gets to him anywhere
// from his waist to over his head - 3.6 ft up for one in ten, 4.9 the middle
// one, 5.9 for the top one in ten - lower for one he shoots off (4.6), higher
// for one he moves on (5.1); off the floor, about his waist (3.1); over the
// top, up over his head (7). And how long he takes to bring it down goes with
// how high he took it: from his chest a quarter of a second, from over his
// head near half a second (7.2 ft up as he takes it, 6.5 a tenth of a second
// on, then 5.5, 4.7 and 4.5) - down to his chest if he keeps it or moves it
// on, down to his hip and straight back up if he shoots it.
//
// Plain numbers in and out: nothing here knows the game (see evaluate.ts
// takingAt), and nothing in it is staged - only how he is drawn.

import type { Pose } from "../poses.ts";

// Where his hands have the ball, from between his shoulders (feet: out in
// front of him, to his right, up).
type Hands = { f: number; s: number; u: number };
export type Pass = {
	// Thrown and in his hands (ms).
	thrown: number;
	caught: number;
	// How it was laid to come to him: at his chest, over the top, off the
	// floor, or reached for out to a side of him (1 his right, -1 his left).
	comes: "straight" | "high" | "low" | "side";
	side: number;
	// How far it goes (feet) and how he goes as he takes it (feet a second):
	// along the way he faces it, and to his right.
	far: number;
	on: number;
	across: number;
	// Which side of him it comes from (its share to his right, -1 to 1).
	from: number;
	// What he does with it, and how long after he has it his hands are wanted
	// for that (ms).
	next: "shot" | "pass" | "dribble" | "hold";
	within: number;
	// The throw's own luck: three draws, each about one either side of none.
	luck: readonly [number, number, number];
};
export type Catch = {
	// From when his hands are up for it (ms), when they go out to it, when it
	// is in them, when it is where he wants it, and when they are done.
	up: number;
	goes: number;
	caught: number;
	brought: number;
	done: number;
	// Where they wait for it, where they take it and where they bring it.
	wait: Hands;
	meet: Hands;
	home: Hands;
	// How fast they go back with it as it comes into them (feet a second).
	give: number;
};

// The middle of where a pass gets to him, over his shoulders (feet), and how
// far from it one in six goes - each the way it comes.
const COMES = {
	straight: { u: 0.12, by: 0.68, least: -1.5, most: 1.15 },
	side: { u: -0.1, by: 0.55, least: -1.3, most: 0.8 },
	low: { u: -1.35, by: 0.5, least: -2, most: -0.45 },
	// (Over a man's head to him: no lower than clears it.)
	high: { u: 1.9, by: 0.3, least: 1.6, most: 2.25 },
} as const;
// (Higher or lower for what he does with it; and a man going flat out has to
// go down for it a little.)
const FOR_NEXT = { shot: -0.22, pass: 0.16, dribble: 0, hold: 0 } as const;
const FLAT_OUT = 13;
// Out to a side of him: how far off his middle one in six gets there; how
// much of the way he is going it leads him by (feet, for each foot a
// second); reached right out to a side (see catchSide).
const ASIDE = 0.36;
const LEADS = 0.035;
const LEADS_MOST = 0.45;
// (And a little out to the side it comes from.)
const FROM_SIDE = 0.3;
const REACHED = 1.2;
const ASIDE_MOST = 0.85;
// How far out in front of him he takes it (feet): in by his chest off a soft
// one, out at more of his arms' length the harder it comes.
const OUT_LEAST = 1.35;
const OUT_MOST = 2.05;
const SOFT = 14;
const HARD = 40;
// His hands come up TO it, as it comes: from this long before he has it (ms) -
// on the run later, his arms his stride's till then - each time a little sooner
// or later (UP_OWN), over UP_OVER, and no sooner than UP_BEFORE before it is
// thrown. (29 catches off film, marked by eye: his hands a fifth of the way up
// 363 ms before it is in them, half of the men 297 to 462, and four fifths 132
// before. Ours were up 900 before, or as soon as it was thrown, and held out
// stiff in front of his chest till it came.)
const UP_BEFORE = 240;
const UP_STOOD = 540;
const UP_RUNNING = 380;
const UP_PACE = [4, 12] as const;
const UP_OWN = 45;
const UP_OVER = 320;
// He goes out to it over this long before he has it (ms), and more the
// further from where he waits it comes (for each foot).
const GOES_LEAST = 150;
const GOES_FAR = 80;
const GOES_MOST = 320;
// Brought where he wants it over this long (ms), and more the further that is
// (by its root: a long way down is gone quicker over).
const BRING = 115;
const BRING_FAR = 170;
// (Wanted for what is next before that, no quicker than this much of it: a
// ball taken over his head was at his hip two frames on.)
const HURRIED = 0.67;
// His hands back to whatever else he does over this much of that again.
const EASE = 0.35;
// And done with them no sooner than this after he has it, more the further
// they have to go (ms, and for each foot) - this long of it letting go.
const LET_GO = 100;
const LET_GO_FAR = 40;
const LET_GO_OVER = 130;

const clamp = (x: number, a: number, b: number): number =>
	x < a ? a : x > b ? b : x;
const smooth = (x: number): number => {
	const u = clamp(x, 0, 1);
	return u * u * (3 - 2 * u);
};
const along = (x: number, a: number, b: number): number =>
	clamp((x - a) / (b - a), 0, 1);

export const catchOf = (p: Pass): Catch => {
	const air = Math.max(60, p.caught - p.thrown);
	const quick = along((p.far * 1000) / air, SOFT, HARD);
	const pace = Math.hypot(p.on, p.across);
	const c = COMES[p.comes];
	const u = clamp(
		c.u +
			(p.comes === "straight" || p.comes === "side" ? FOR_NEXT[p.next] : 0) -
			0.2 * along(pace, FLAT_OUT - 3, FLAT_OUT + 3) +
			c.by * p.luck[0],
		c.least,
		c.most,
	);
	const lead =
		clamp(p.across * LEADS, -LEADS_MOST, LEADS_MOST) + FROM_SIDE * p.from;
	const s =
		p.comes === "side"
			? p.side * REACHED + 0.2 * p.luck[1]
			: clamp(lead + ASIDE * p.luck[1], -ASIDE_MOST, ASIDE_MOST);
	// (Up over him or down by his knees it is no further out than his arms
	// have left.)
	const f = clamp(
		OUT_LEAST +
			(OUT_MOST - OUT_LEAST) * (0.25 + 0.6 * quick) +
			clamp(p.on * 0.012, -0.12, 0.15) +
			0.14 * p.luck[2],
		OUT_LEAST - 0.1,
		Math.sqrt(Math.max(0.5, 2.15 * 2.15 - u * u)),
	);
	const meet = { f, s, u };
	// (On their way up his hands are in front of his belt, not held out at his
	// chest, half of the way to where it is coming - a man about to shoot it has
	// them lower, in where he will.)
	const wait = {
		f: 1.05 + 0.3 * quick,
		s: s * 0.25,
		u: (p.next === "shot" ? -0.95 : -0.75) + 0.3 * u,
	};
	const goes = Math.min(
		air * 0.75 + 40,
		clamp(
			GOES_LEAST + GOES_FAR * Math.hypot(f - wait.f, s - wait.s, u - wait.u),
			GOES_LEAST,
			GOES_MOST,
		),
	);
	const up = Math.max(
		p.thrown - UP_BEFORE,
		p.caught -
			UP_STOOD +
			(UP_STOOD - UP_RUNNING) * along(pace, ...UP_PACE) +
			UP_OWN * clamp(p.luck[1], -2, 2),
	);
	// Moved straight on, it hardly comes down at all.
	const kept = p.next === "pass" ? along(p.within, 60, 420) : 1;
	const to =
		p.next === "shot"
			? { f: 0.95, s: 0.12, u: -0.75 }
			: p.next === "dribble"
				? { f: 1.15, s: s * 0.4, u: -0.7 }
				: { f: 1.1, s: s * 0.15, u: -0.55 };
	const home = {
		f: f + (to.f - f) * (0.45 + 0.55 * kept),
		s: s + (to.s - s) * kept,
		u: u + (to.u - u) * kept,
	};
	const bring = BRING + BRING_FAR * Math.sqrt(Math.abs(u - home.u));
	const within = Math.max(50, p.within);
	const brought = Math.min(bring, Math.max(within, HURRIED * bring));
	return {
		up: Math.min(up, p.caught - goes),
		goes: p.caught - goes,
		caught: p.caught,
		brought: p.caught + brought,
		done:
			p.caught +
			Math.max(
				LET_GO + LET_GO_FAR * Math.hypot(f - 1, u + 0.9),
				Math.min(bring * (1 + EASE), within),
			),
		wait,
		meet,
		home,
		// (No further back than he has room for before it is where he wants it.)
		give: Math.min(
			4 + 7 * quick,
			(3.2 * Math.max(0, f - home.f)) / (brought / 1000),
		),
	};
};

// Where his hands are for it at t, and how much of his arms is this (0 to 1:
// none of it before they are up for it, nor once he is on to what is next).
// (`open`: his hands apart, waiting for it - closing on it as it comes.)
type Held = Hands & { w: number; open: number };
export const handsAt = (c: Catch, t: number): Held | null => {
	if (t <= c.up || t >= c.done) {
		return null;
	}
	if (t < c.caught) {
		const k = smooth((t - c.goes) / (c.caught - c.goes));
		return {
			f: c.wait.f + (c.meet.f - c.wait.f) * k,
			s: c.wait.s + (c.meet.s - c.wait.s) * k,
			u: c.wait.u + (c.meet.u - c.wait.u) * k,
			// (All of it by the time it is in them.)
			open: 1 - k,
			w: smooth((t - c.up) / Math.min(UP_OVER, 0.8 * (c.caught - c.up))),
		};
	}
	const D = c.brought - c.caught;
	const x = clamp((t - c.caught) / D, 0, 1);
	const k = smooth(x);
	const back = (c.give * D * x * (1 - x) * (1 - x)) / 1000;
	const from = Math.min(c.caught + 0.45 * D, c.done - LET_GO_OVER);
	return {
		f: c.meet.f + (c.home.f - c.meet.f) * k - back,
		s: c.meet.s + (c.home.s - c.meet.s) * k,
		u: c.meet.u + (c.home.u - c.meet.u) * k,
		open: 0,
		w: 1 - smooth((t - from) / (c.done - from)),
	};
};

// HIS ARMS, WITH HIS HANDS THERE: the angle of each at the shoulder and the
// elbow (degrees, as a pose has them) - his elbow down under the line from
// his shoulder to his hand - his shoulders turned to it as far as it is to a
// side of him, and what the rest of him does for it: over it and down in his
// knees for one down low, up and back for one up high.
export type Taking = {
	w: number;
	sh: number;
	el: number;
	wr: number;
	ab: number;
	twist: number;
	tilt: number;
	lean: number;
	knee: number;
	// His elbows out round it (see poses.ts Pose).
	flare?: number;
};
const UPPER = 1.02;
const FORE = 0.84;
// (From his wrist to the middle of a ball in his hands, feet.)
const PALM = 0.4;
const RAD = 180 / Math.PI;
export const armsFor = (h: Held): Taking => {
	// (To a side of him, his shoulders turn to it: as far out, that way.)
	const out = Math.hypot(h.f, h.s);
	const far = Math.hypot(out, h.u);
	const r = clamp(far - PALM, 0.55, UPPER + FORE - 0.02);
	const bent = Math.acos(
		clamp((r * r - UPPER * UPPER - FORE * FORE) / (2 * UPPER * FORE), -1, 1),
	);
	const way = Math.atan2(out, -h.u);
	const sh =
		way - Math.atan2(FORE * Math.sin(bent), UPPER + FORE * Math.cos(bent));
	const low = clamp(-h.u - 0.35, 0, 1.6);
	const high = clamp(h.u - 0.5, 0, 1.6);
	return {
		w: h.w,
		sh: sh * RAD,
		el: bent * RAD,
		// (Fingers up behind one at his chest or over it, down behind a low
		// one.)
		wr: clamp(24 + 16 * h.u, -14, 40),
		// (His hands a ball and a half apart, closing on it.)
		ab: 1 + 5 * h.open,
		twist: -Math.atan2(h.s, Math.max(0.6, h.f)) * RAD,
		tilt: 4 * h.s,
		lean: 7 * low - 4 * high,
		knee: 14 * low - 4 * high,
	};
};

// All of that on him, as much as it is his: over whatever else he is doing.
export const takenIn = (q: Pose, a: Taking): Pose => {
	const to = (v: number, x: number): number => v + (x - v) * a.w;
	return {
		...q,
		shN: to(q.shN, a.sh),
		elN: to(q.elN, a.el),
		abN: to(q.abN, a.ab),
		wrN: to(q.wrN, a.wr),
		shF: to(q.shF, a.sh),
		elF: to(q.elF, a.el),
		abF: to(q.abF, a.ab),
		wrF: to(q.wrF, a.wr),
		elbowN: to(q.elbowN, 0),
		elbowF: to(q.elbowF, 0),
		flare: to(q.flare, a.flare ?? 0),
		tuck: to(q.tuck, 0),
		free: to(q.free, 0),
		twist: to(q.twist, a.twist),
		tilt: q.tilt - a.tilt * a.w,
		lean: q.lean + a.lean * a.w,
	};
};
