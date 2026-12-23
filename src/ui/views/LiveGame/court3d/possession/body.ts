// WHAT HIS BODY CAN DO ON THE FLOOR, from his own ratings (see README.md).
//
// Measured off real NBA player tracking (tools/court3d-tape/nba): braking and
// turning (sideways) top out at about 14-18 ft/s2 whatever the pace, speeding
// up at less the faster he goes (81 games, 1 moment in 100): 13.9 ft/s2 at a
// walk, 9.9 at 10 ft/s, 6.6 at 18 - a straight line that would run out at 33.
// So every man moves like an NBA player - the spread between the best and the
// rest is a fifth or so, not a different kind of mover - and his ratings say
// where in it he is.
//
// HOW FAST HE GOES (81 games, each man's quickest half second of each): 19.7
// ft/s at the 5th percentile, 22.6 at the median and 25.8 at the 95th - 3.6
// more from the slowest men to the quickest, 2.6 less from the shortest to
// the tallest - and 1 moment in 270 over 20. (Read off 17 games as 17.8 to
// 21.2, that was both the quickest he goes and where his push runs out: the
// nearer it, the less he had left, so he closed on it and never got there.
// All ten ran into a wall at 18 ft/s, 1 moment in 1,100 over 20.)

import { type CourtRatings, levelOf } from "../ratings.ts";

export type Body = {
	// The quickest he goes in a game (feet a second): what flat out is.
	run: number;
	// Where his push would run out (feet a second), never got to in a game:
	// how much of it he has left at any pace is by this.
	top: number;
	// Pushing off from a standstill (feet a second, a second) - less the
	// nearer he is to flat out.
	go: number;
	// The hardest he brakes.
	brake: number;
	// The hardest he turns, sideways, at any pace.
	side: number;
	// How quickly a push builds or lets go (feet a second, a second, a
	// second): a first step is a step, not a jolt.
	jerk: number;
	// Turning himself round, stood (radians a second).
	spin: number;
};

// Nothing to go by: the man in the middle.
const MID = 0.5;

// How quick he is off the mark (0 to 1): his speed, and a big man less so.
export const quicknessOf = (r: CourtRatings | undefined): number => {
	const spd = levelOf(r, ["spd"]) ?? MID;
	const hgt = levelOf(r, ["hgt"]) ?? MID;
	return Math.min(1, Math.max(0, 0.75 * spd + 0.25 * (1 - hgt)));
};

// (Where his push would run out, times the quickest he goes: 33 ft/s for the
// man in the middle, as above.)
const TOP_OVER = 1.45;

// `tired` (0 to 1): worn down, he has less of his top speed and less still
// of his burst.
export const bodyOf = (r: CourtRatings | undefined, tired = 0): Body =>
	bodyAt(levelOf(r, ["spd"]), levelOf(r, ["hgt"]), tired);

// The same from how much of each rating he has (0 to 1, see ratings.ts
// levelOf) - for whoever has only that.
export const bodyAt = (
	spdLevel: number | undefined,
	hgtLevel: number | undefined,
	tired = 0,
): Body => {
	const spd = spdLevel ?? MID;
	const hgt = hgtLevel ?? MID;
	const q = Math.min(1, Math.max(0, 0.75 * spd + 0.25 * (1 - hgt)));
	const t = Math.min(1, Math.max(0, tired));
	const run = (20.7 + 3.6 * spd + 2.6 * (0.5 - hgt)) * (1 - 0.06 * t);
	return {
		run,
		top: TOP_OVER * run,
		go: (12 + 6 * q) * (1 - 0.12 * t),
		brake: 15 + 5 * q,
		side: 14 + 4 * q,
		jerk: 100 + 60 * q,
		spin: 8 + 4 * q,
	};
};
