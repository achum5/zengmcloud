// HOW HE GOES UP FOR A LAYUP, A FLOATER OR A HOOK: how long he loads for it,
// how high he gets, when he lets it go and when he is down again - each out
// of the man, how he comes in to it and who is there with him, not one jump
// for everybody. (Ours every one gathered 0.24 s, was up 0.70 s, 1.95 ft
// high, and let it go half way through that, whoever he was and whatever was
// in his way.)
//
// NBA men, off film (16 layups a frame at a time, two games): up in the air
// 0.33 to 0.71 s, 0.57 the middle one, and gone out of the hand a sixth of
// the way through it to two-thirds, 0.43 the middle one - quick up off the
// glass before anybody is there, or held on to and hung in the air with a
// man up in front of him. From the last bounce to letting it go 1.08 s going
// in at 15 ft/s and over, 1.34 at 5 to 10 (tracking, 21 games).
//
// Only numbers and plain arithmetic, the draws passed in: every device
// stages the same one.

import { stepsPerSecond } from "./possession/gait.ts";

const GRAVITY = 32.2;

export type GoesUpIn = {
	kind: "layup" | "floater" | "hook";
	// Up off both feet; pulled down and reached back up in the air.
	two: boolean;
	clutch: boolean;
	// How fast he comes in to it (feet a second).
	pace: number;
	// How tall he is (inches), and how he gets up (0 to 1: see ratings.ts).
	inches: number;
	leap: number;
	// How much there is a man there with him (0 nobody, 1 right on him).
	met: number;
	// Three draws, 0 to 1.
	draw: readonly [number, number, number];
};
export type GoesUp = {
	// On the floor going into it, up in the air, and all of it (ms).
	loads: number;
	air: number;
	ms: number;
	// How high he gets up (feet), and how far through his time in the air he
	// lets it go.
	peak: number;
	gone: number;
};

const TALL = 79;
// How high each takes an ordinary man, nobody near him (feet) - a shorter
// man that much more an inch, as far as that goes. (A layup at 1.5 had ours
// up 0.68 s at the middle, a fifth longer than the men on film: floating. A
// floater at 1.25 the same, 0.67. And a floater off the one foot is hardly a
// jump at all: pushed up soft as he floats on, 3 to 17 inches off the floor
// on film, 9 the middle one, and let go 0.6 to 0.8 ft lower than a jumper over
// 381 tracked ones; at 0.85 ours were up 17, all but as high as a jumper.)
const TAKES = { layup: 0.9, floater: 0.2, hook: 0.2 } as const;
// A floater or a hook off both feet is a jump, though: 0.4 to 0.7 s in the air on
// film, 0.5 the middle one, against 0.2 to 0.35 off the one.
const TAKES_TWO = { layup: 0.9, floater: 1, hook: 0.9 } as const;
const AN_INCH = 0.065;
const INCHES_MOST = 0.45;
// Higher with a man there to get it over; and off the one foot, his pace in
// goes up with him some - from the one to the other (feet a second).
const OVER_HIM = 0.45;
const PACE_UP = 0.3;
const PACE = [4, 15] as const;
// Better legs take him up more, poorer ones less.
const SPRING = 0.25;
// Either side of that, one time to the next.
const BY = { layup: 0.6, floater: 0.6, hook: 0.35 } as const;
// No higher than his legs have in them, nor lower than gets him off the
// floor at all.
const LEGS = [1.5, 1.25] as const;
const LEAST = { layup: 0.5, floater: 0.25, hook: 0.2 } as const;
// How far through it he lets it go; before he is met, one in so many - the
// rest hang there with it till he has gone by; and either side of that.
const GONE = { layup: 0.42, floater: 0.4, hook: 0.33 } as const;
const BEFORE = 0.45;
const SOONER = 0.13;
const HANGS = 0.15;
const TWO_LATER = 0.06;
const CLUTCH_LATER = 0.12;
const GONE_BY = 0.07;
const GONE_IN = [0.27, 0.67] as const;
// How long he loads (ms): his last step in quicker the faster he comes, both
// feet down under him longer, turning his shoulder into a hook longer yet.
// (A layup at 285, a floater at 275 went from the last bounce to gone in 0.9 s, NBA men in 1.1
// to 1.3, and the ball was whipped up to get there.)
const LOADS = { layup: 365, floater: 365, hook: 350 } as const;
const LOADS_PACE = 85;
const LOADS_TWO = 45;
const LOADS_BY = 25;
// TWO STEPS IN. A man on the run takes the ball up off his last bounce, then two
// strides with it in his hands - rising out of his crouch as he does - and goes
// up off the second: from the last bounce to leaving the floor 0.84 s going in at
// 15 ft/s and over, 1.1 at 5 to 10, a quarter of a second of it the ball's way up
// to him (tracking, 21 games). Ours took it up and were gone off the next foot
// down, 0.3 s later, still bent over the dribble: no gather, no strides. So on the
// run he loads as long as two of his own steps take; stood, or off both feet,
// as above. (All of it from the second of these paces on, feet a second.)
const STRIDES = 2;
const STRIDES_PACE = [3.5, 7] as const;
// Down on his feet, this long till he is on to the rest of it (ms).
const DOWN = 70;

const along = (x: number, a: number, b: number): number =>
	Math.min(1, Math.max(0, (x - a) / (b - a)));

// OFF BOTH FEET, or the one. A man on the run pushes a floater, or a hook, up off the
// foot he comes down on; one who has all but stopped - turned round off a dribble, or
// stepped into it - brings the other in beside it and jumps (on film: all those at 3
// ft/s and under as they left the floor, none of those at 4.4 and over). So the slower
// he comes in, the likelier (between these, feet a second), a draw between them.
const OFF_BOTH = { floater: [4, 12], hook: [6, 13] } as const;
export const offBoth = (
	kind: "floater" | "hook",
	pace: number,
	draw: number,
): boolean => {
	const [both, one] = OFF_BOTH[kind];
	return draw >= along(pace, both, one);
};

export const goesUp = (g: GoesUpIn): GoesUp => {
	const [a, b, c] = g.draw;
	const quick = along(g.pace, ...PACE);
	const needs =
		(g.two ? TAKES_TWO : TAKES)[g.kind] +
		Math.min(INCHES_MOST, Math.max(-INCHES_MOST, (TALL - g.inches) * AN_INCH)) +
		OVER_HIM * g.met +
		(g.two ? 0 : PACE_UP * quick) +
		SPRING * (2 * g.leap - 1) +
		BY[g.kind] * (2 * a - 1);
	const peak = Math.max(
		LEAST[g.kind],
		Math.min(needs, LEGS[0] + LEGS[1] * g.leap),
	);
	const held =
		g.met *
		(b < BEFORE ? -SOONER : HANGS) *
		// (A floater is over him before he is there, not round him; a hook, over him
		// with the shoulder he has in him between them.)
		(g.kind !== "layup" && b >= BEFORE ? 0.4 : 1);
	const gone = Math.min(
		GONE_IN[1],
		Math.max(
			GONE_IN[0],
			GONE[g.kind] +
				held +
				(g.two && g.kind === "layup" ? TWO_LATER : 0) +
				(g.clutch ? CLUTCH_LATER : 0) +
				GONE_BY * (2 * c - 1),
		),
	);
	const strides = g.two ? 0 : along(g.pace, ...STRIDES_PACE);
	const stood = LOADS[g.kind] - (g.two ? -LOADS_TWO : LOADS_PACE * quick);
	const loads =
		stood +
		(strides > 0
			? strides *
				((STRIDES * 1000) / stepsPerSecond("run", g.pace, g.inches) - stood)
			: 0) +
		LOADS_BY * (a + c - 1) * 2;
	const air = 2000 * Math.sqrt((2 * peak) / GRAVITY);
	return { loads, air, ms: loads + air + DOWN, peak, gone };
};

// WHERE A MOVE TURNS, as its own keys have it: off the floor, the ball gone,
// down again (shares of it, see poses.ts) - and the clock that has it turn
// there as this one goes (see Act.clock).
export const TURNS = {
	layup: { off: 0.24, gone: 0.6, land: 0.93 },
	floater: { off: 0.24, gone: 0.5, land: 0.93 },
	hook: { off: 0.24, gone: 0.55, land: 0.93 },
} as const;
export const clockOf = (
	kind: GoesUpIn["kind"],
	g: GoesUp,
): [number, number][] => {
	const t = TURNS[kind];
	return [
		[0, 0],
		[g.loads / g.ms, t.off],
		[(g.loads + g.gone * g.air) / g.ms, t.gone],
		[(g.loads + g.air) / g.ms, t.land],
		[1, 1],
	];
};
