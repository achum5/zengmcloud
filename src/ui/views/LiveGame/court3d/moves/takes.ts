// HOW A MAN TAKES A LOOSE BALL - a rebound out of the air, one off the floor
// on the hop, one lying there - and what he does with it: how soon his hands
// are up for it, how long he is bringing it in and where he brings it, each
// out of how high he took it, who is on him and what he does with it next.
// (Ours every rebound came down to his chin over the same third of a second,
// and every loose ball up to his chest over the same half: the same picture
// for the man with nobody near him, off on his dribble, as for the big man
// in a crowd.)
//
// As NBA men do (1,298 rebounds, 21 games of tracking, 25 frames a second):
// a ball taken 9 ft up is under 5.5 ft a quarter of a second to a half after
// it by a man who dribbles it away, and by one who passes it a quarter of a
// second to a whole one - some hold it up there, out of reach, till it goes.
// Then it is down by his hips if he is off with it (3.5 ft, 2.6 to 4.5),
// anywhere from his belt to over his head if he looks for a man (4.4, 2.8 to
// 7). Taken low, it stays low: 3.4 ft and still 3.3 half a second on for a
// man on his way with it; up to 4.2, in no hurry, for one who looks up first.
//
// Plain numbers in and out: nothing here knows the game (see evaluate.ts
// takeBy), and nothing in it is staged - only how he is drawn.

import type { Taking } from "./catch.ts";
import { armsFor } from "./catch.ts";

// Where his hands have the ball, from between his shoulders (feet: out in
// front of him, to his right, up).
type Hands = { f: number; s: number; u: number };
export type Loose = {
	// Up out of the air, off the floor on the hop, or lying on it.
	from: "air" | "hop" | "floor";
	// In his hands, and down on his feet with it (ms).
	caught: number;
	landed: number;
	// How high he went up for it (feet).
	peak: number;
	// Where his move has his hands as he takes it.
	meet: Hands;
	// In one hand: it stays in front of him.
	one: boolean;
	// How long he has been there under it, waiting on it (ms).
	waits: number;
	// How much there is a man on him (0 nobody, 1 right on him), and the side
	// of him that man is (1 his right, -1 his left).
	crowd: number;
	side: number;
	// How much of a big man he is (0 to 1).
	big: number;
	// The ball is dead: nobody is after it.
	dead: boolean;
	// What he does with it, and how long after he has it his hands are wanted
	// for that (ms).
	next: "shot" | "pass" | "dribble" | "hold";
	within: number;
	// How long after he has it it is out of his hands, or on the floor
	// (Infinity: he has it for good); and how long his move goes on (ms).
	goes: number;
	ends: number;
	// His own way of it (0 to 1), and three draws of this one's.
	own: number;
	draw: readonly [number, number, number];
};
export type Take = {
	caught: number;
	// His hands up for it before his move has them there: from, and there.
	up: number;
	there: number;
	wait: Hands;
	meet: Hands;
	home: Hands;
	// His elbows out round it (degrees), once it is there.
	flare: number;
	// Where he wants it, and done with (ms).
	brought: number;
	done: number;
	landed: number;
	// How deep he goes in his knees as he lands (degrees).
	sinks: number;
	// Bent down to it: up again as it comes up.
	low: boolean;
	// Up off the floor with it, his move bends him and brings him back up itself.
	floor: boolean;
};

// How long he is bringing it (ms), and more the further that is (by its
// root) - in no hurry for it, a dead ball, that much longer.
const BRING = { air: 240, hop: 150, floor: 190 } as const;
const BRING_FAR = 160;
const NO_HURRY = 1.75;
// (One man's quicker about it than the next, and one time than another.)
const BRING_BY = [0.66, 1.42] as const;
// Off on his dribble he is quicker, with a man on him quicker again.
const OFF_QUICK = 0.9;
const LOOKS_SLOW = 1.12;
const CROWD_QUICK = 0.85;
// The share who hold it up over their heads, looking for a man: anybody, and
// how many more of the big ones with somebody on them.
const HIGH = 0.16;
const HIGH_CROWD = 0.5;
const HIGH_LEAST = 420;
// (Up there no longer than this, in ms, before he brings it down after all.)
const HIGH_FOR = [700, 1500] as const;
// Out of a pass's or a shot's way in time for it (ms).
const WANTED = 60;
// Ripped away to the side away from the man on him, that far (feet).
const AWAY = 0.62;
// A man this long under it has his hands up for it this long before (ms).
const WAITS = 350;
const UP_BEFORE = [260, 620] as const;
const UP_OVER = 240;
// The first of it is his move's: his hands go over to this over so long (ms).
const OVER = 90;
// Off his feet's fall: so many degrees for the root of each foot, down over
// this long and up again over that (ms).
const SINKS = 15;
const SINK_IN = 110;
const SINK_OUT = 330;
const EASE = 240;
const INTO = 180;

const clamp = (x: number, a: number, b: number): number =>
	x < a ? a : x > b ? b : x;
const smooth = (x: number): number => {
	const u = clamp(x, 0, 1);
	return u * u * (3 - 2 * u);
};
const mix = (a: number, b: number, w: number): number => a + (b - a) * w;

const homeOf = (p: Loose, high: boolean): { home: Hands; flare: number } => {
	const [a, b] = p.draw;
	const by = (2 * a - 1) * (p.next === "pass" ? 0.42 : 0.28);
	// (To the side away from the man on him; nobody on him, whichever.)
	const away = p.one
		? 0
		: -Math.sign(p.side || 0.5 - b) * AWAY * mix(0.35, 1, p.crowd);
	if (p.next === "shot") {
		// (Straight back up with it: kept up.)
		return p.from === "air"
			? { home: { f: 0.95, s: 0, u: 0.25 + by }, flare: 0 }
			: { home: { f: 1, s: 0.1, u: -0.6 + by }, flare: 0 };
	}
	if (p.next === "dribble") {
		return {
			home: { f: 1.08, s: away * 0.8, u: -1.12 + by },
			flare: 0,
		};
	}
	if (high) {
		return { home: { f: 0.75, s: away * 0.3, u: 0.95 + by }, flare: 0 };
	}
	if (p.from === "air" && p.crowd > 0.25 + 0.4 * b) {
		// Chinned, his elbows out.
		return {
			home: { f: 0.98, s: away * 0.35, u: -0.3 + by * 0.6 },
			flare: 58 * p.crowd,
		};
	}
	// Nobody to keep it from: down in front of him, looking up the floor.
	return {
		home: { f: 1.12, s: away * 0.7, u: (p.dead ? -0.95 : -0.72) + by * 1.1 },
		flare: 0,
	};
};

export const takeOf = (p: Loose): Take => {
	const [a, b, c] = p.draw;
	const high =
		p.from === "air" &&
		!p.dead &&
		p.next === "pass" &&
		p.within > HIGH_LEAST &&
		c < HIGH + HIGH_CROWD * p.crowd * mix(0.4, 1, p.big);
	const { home, flare } = homeOf(p, high);
	const far = Math.hypot(
		home.f - p.meet.f,
		home.s - p.meet.s,
		home.u - p.meet.u,
	);
	const within = Math.max(80, p.within - (p.next === "dribble" ? 0 : WANTED));
	const bring = Math.min(
		(BRING[p.from] + BRING_FAR * Math.sqrt(far)) *
			mix(...BRING_BY, 0.5 * p.own + 0.5 * b) *
			(p.next === "dribble" ? OFF_QUICK : LOOKS_SLOW) *
			mix(1, CROWD_QUICK, p.crowd) *
			(p.dead ? NO_HURRY : 1),
		within,
	);
	const waits = p.from === "air" ? smooth((p.waits - WAITS) / WAITS) : 0;
	const before = waits * mix(...UP_BEFORE, 0.5 * p.own + 0.5 * a);
	return {
		caught: p.caught,
		up: p.caught - before - UP_OVER * waits,
		there: p.caught - before,
		wait: {
			f: mix(0.75, p.meet.f, 0.35),
			s: 0,
			u: mix(0.5, p.meet.u, 0.45 + 0.3 * c),
		},
		meet: p.meet,
		home,
		flare,
		brought: p.caught + bring,
		// (Into the next thing he does with it as that comes in.)
		done:
			p.caught +
			Math.min(
				Math.max(bring * 1.3, p.ends + EASE, high ? mix(...HIGH_FOR, a) : 0),
				within + INTO,
				p.goes,
			),
		landed: p.landed,
		sinks: p.peak > 0 ? SINKS * Math.sqrt(p.peak) * (0.7 + 0.6 * b) : 0,
		low: p.from !== "air",
		floor: p.from === "floor",
	};
};

// All of that at t: his arms, and what the rest of him does for it.
export const takesAt = (k: Take, t: number): Taking | null => {
	if (t <= k.up || t >= k.done) {
		return null;
	}
	if (t < k.caught) {
		// (Up there waiting on it, and up to it with the move that takes it.)
		if (k.up >= k.there) {
			return null;
		}
		const x = smooth((t - k.there) / (k.caught - k.there));
		return armsFor({
			f: mix(k.wait.f, k.meet.f, x),
			s: 0,
			u: mix(k.wait.u, k.meet.u, x),
			open: 1 - x,
			w: smooth((t - k.up) / (k.there - k.up)) * smooth((k.caught - t) / OVER),
		});
	}
	const since = t - k.caught;
	const x = smooth(since / (k.brought - k.caught));
	const ease = Math.min(EASE, 0.6 * (k.done - k.caught));
	const a = armsFor({
		f: mix(k.meet.f, k.home.f, x),
		s: mix(k.meet.s, k.home.s, x),
		u: mix(k.meet.u, k.home.u, x),
		open: 0,
		w: smooth(since / OVER) * smooth((k.done - t) / ease),
	});
	// (His move has him bent down to it already: only what keeps him there as
	// it would have him up.)
	const bent = k.floor ? 0 : k.low ? smooth(since / 260) : 1;
	const down = t - k.landed;
	const sink =
		down <= 0 || k.sinks <= 0
			? 0
			: k.sinks *
				(down < SINK_IN
					? smooth(down / SINK_IN)
					: 1 - smooth((down - SINK_IN) / SINK_OUT));
	a.lean = a.lean * bent + 0.35 * sink;
	a.knee = Math.max(0, down > 0 ? a.knee * bent : 0) + sink;
	a.flare = k.flare * x;
	return a;
};
