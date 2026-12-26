// THE WAY UP THE FLOOR WITH IT: where across the floor an NBA man brings the
// ball over half court, and where he takes the throw-in he brings up.
//
// SportVU 2015-16, 21 games: 3,272 trips the ball was brought over half court
// by the man who had it. They do not come up the middle: 12 ft off it at half
// court, at the median (a quarter within 6, a quarter past 17), and on up the
// same lane well past it - still 13 ft off 10 and 15 ft on. Ours, aimed
// straight at the top of the set, 4. The side is the one they got it on (eight
// in ten) and most of the way out is done early - six tenths of it by halfway.
//
// - THE LANE (LANE_HALF): feet off the middle as he takes it over half court,
//   on the side he got it on (less than nothing: over on the other), by how
//   far off it he got it and how far up the floor: the 5th to 95th
//   percentiles. The nearer his sideline, the more surely he stays on it; got
//   in the middle, he goes off to either side. What it started from (a
//   basket, a board, a throw-in from the side), where his teammates run, and
//   where theirs are add next to nothing. (Fitted on 15 games and checked on
//   the 6 held out - missed by 2.10 ft on average, by the middle of the floor
//   to the sideline alone 3.55 - then on all 21.)
// - AND HOW FAST (PACED): the slower he brings it, the nearer the middle he
//   does. 81 games, 10,980 men who had it from 58 ft and more to 38: at 5 to 7
//   ft/s all told two in three of them were within 8 ft of it, at 11 to 15 one
//   in five. (Ours were in it as often however fast they came: the man with all
//   day walked it up a sideline, and the one on the run up the middle.)
// - THE THROW-IN (IN_UP, IN_WIDE): from behind the baseline in their own end,
//   caught 13 ft up the floor and 9 off the middle at the median, the
//   farther up the farther out - on the side he was on a couple of seconds
//   before (eight in ten), whichever side it is thrown in from (five and a
//   half). From the sideline (SIDE_UP, SIDE_IN): 3 ft up the floor from it and
//   15 in. He comes back for it, turns, and is off up the floor again as it
//   gets to him (1 ft/s up the floor a second before the catch, 3 half a
//   second before, 5 at it).
//
// Measured with the tools in /mnt/project-files/threads/bring-lanes/.

import { readAt } from "./runOut.ts";

const LANE_AT = [
	0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95,
] as const;
// (Feet up the floor from their own baseline, and off the middle, he got it.)
const GOT_UP = [10, 20, 32] as const;
const GOT_WIDE = [0, 6, 12, 18] as const;
// [got it this far up][this far off the middle][percentile]
// prettier-ignore
const LANE_HALF = [
	[
		[-17.1, -14.9, -10.2, -5.6, -1.7, 0, 1.7, 5.6, 10.2, 14.9, 17.1],
		[-13.1, -8.5, -1.7, 0.8, 3.5, 7.6, 10.5, 13, 15.2, 17.5, 18.9],
		[-9.1, -2.3, 3, 7.5, 10.6, 12.9, 14.5, 16, 17.4, 19, 20.3],
		[-1.8, 3.5, 9.9, 13.1, 15.1, 16.4, 17.4, 18.6, 19.7, 20.8, 21.7],
	],
	[
		[-15.9, -13.5, -9.1, -4.7, -1.5, 0, 1.5, 4.7, 9.1, 13.5, 15.9],
		[-12.2, -7.5, -0.9, 1, 3.3, 6.8, 9.8, 12.1, 14.3, 16.7, 18.5],
		[-4.2, 0.3, 4.9, 9, 11.8, 13.6, 15, 16.3, 17.6, 19.2, 20.3],
		[2.5, 7.7, 12.8, 14.9, 16.2, 17.2, 18.2, 18.8, 19.8, 20.8, 21.4],
	],
	[
		[-13.9, -10.5, -6.1, -2.9, -1.1, 0, 1.1, 2.9, 6.1, 10.5, 13.9],
		[-6.9, -3.1, 0.5, 2.4, 4, 6.6, 8.8, 10.8, 12.9, 15.2, 17.1],
		[0.3, 3.6, 8.2, 11, 12.6, 14, 15.1, 16.3, 17.6, 18.9, 20],
		[8.2, 11.7, 14.7, 16.4, 17.3, 18.1, 18.7, 19.3, 19.9, 20.7, 21.2],
	],
] as const;

// How far off the middle [ft] so many in ten of them were, however fast they
// came, and by how fast [ft/s, all told].
const PACED_ALL = [0, 1.5, 3.7, 6.7, 9.5, 11.9, 13.9, 15.7, 17.3, 19.1, 24];
const PACED_AT = [5, 6.8, 8.2, 9.7, 11.3, 13, 15.8, 20] as const;
const PACED = [
	[0, 0.7, 1.3, 2.2, 3.3, 4.6, 6.7, 8.7, 11.8, 14.8, 21],
	[0, 0.6, 1.3, 2.3, 3.6, 5.4, 7.7, 10.1, 12.8, 15.9, 22],
	[0, 0.8, 2.1, 3.8, 6.3, 8.6, 11, 13.1, 15, 17.4, 23],
	[0, 1.7, 4.3, 7.3, 9.8, 12.1, 13.8, 15.4, 17, 18.7, 23.5],
	[0, 3.7, 7.6, 10.5, 12.5, 14.1, 15.5, 16.9, 18, 19.5, 24],
	[0, 4.5, 8.6, 11.3, 13.2, 14.8, 16.2, 17.4, 18.5, 20, 24],
	[0, 3.3, 7.4, 10.5, 12.8, 14.5, 16.1, 17.3, 18.6, 20, 24],
	[0, 2.5, 6, 8.5, 11.3, 13.7, 14.9, 16.3, 17.8, 19.3, 24],
] as const;

// THE MAN WHO THROWS IT AHEAD goes up the side he throws it to: 1,087 of them
// on quick trips, 81 games, had it 35 ft at the median, and four in five who got
// it on that side let go 8 ft off the middle or more. One across from it is in
// the middle for it as often as not.
// [got it this far toward the side it is caught on][percentile]
const AHEAD_GOT = [-14, -9, -3, 3, 9, 14] as const;
const AHEAD = [
	[-15.5, -13.2, -11.7, -9.6, -7.9, -5.8, -4, -0.1, 3.3, 8.5, 10.8],
	[-12.4, -9.4, -7.7, -4.2, -1.6, 2.5, 4.7, 7, 9.5, 11.7, 14.5],
	[-7, -3.8, -0.7, 2.1, 3.5, 5.2, 7.1, 8.9, 11.6, 14.1, 16],
	[-1.1, 2.7, 4.9, 7.2, 9.3, 10.6, 12.4, 13.8, 15.3, 17.2, 17.8],
	[1, 4.3, 8.4, 11, 12.4, 13.7, 14.9, 15.8, 16.7, 18.3, 19.4],
	[4.7, 8, 11.7, 14.2, 15.4, 16.3, 17.1, 18.1, 18.9, 19.9, 20.5],
] as const;

const IN_AT = [0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95] as const;
const IN_UP = [4.8, 6.4, 9.2, 13.3, 17.7, 22.3, 25.9] as const;
// [caught as far up as the nearest 0, 25, 50, 75, 100 % of them][percentile]
const IN_WIDE = [
	[0.3, 1.1, 2.9, 6.4, 9.3, 12.5, 14.2],
	[0.6, 1.6, 3.9, 7.2, 10.5, 13.3, 14.8],
	[0.9, 2, 4.6, 8.6, 11.8, 14.6, 16.1],
	[1.3, 2.6, 6.8, 10.9, 14.7, 17.4, 18.5],
	[1.4, 4, 8.7, 13.6, 16.8, 18.8, 19.9],
] as const;
const SIDE_UP = [-6.3, -4.8, -1.4, 2.7, 7.8, 14, 18] as const;
const SIDE_IN = [6, 7.4, 11, 15.1, 20.4, 24.4, 28] as const;

const inAt = (i: number) => IN_AT[i]!;

// Which two rows of a table `x` is between, and how far.
const between = (rows: readonly number[], x: number) => {
	const v = Math.min(rows.at(-1)!, Math.max(rows[0]!, x));
	let i = 0;
	while (i < rows.length - 2 && v > rows[i + 1]!) {
		i++;
	}
	return { i, f: (v - rows[i]!) / (rows[i + 1]! - rows[i]!) };
};

// Feet off the middle (either way) he takes it over half court, having got it
// `up` feet from their own baseline and `wide` off the middle (either way):
// `u` (0 to 1) of the way through the NBA men who got it there, from the one
// farthest out one way to the one farthest the other.
export const laneAtHalf = (up: number, wide: number, u: number): number => {
	const side = wide < 0 ? -1 : 1;
	const r = side < 0 ? 1 - u : u;
	const a = between(GOT_UP, up);
	const b = between(GOT_WIDE, Math.abs(wide));
	const of = (i: number, j: number) =>
		readAt(LANE_HALF[i]![j]!, (k) => LANE_AT[k]!, r);
	const row = (i: number) => of(i, b.i) * (1 - b.f) + of(i, b.i + 1) * b.f;
	return side * (row(a.i) * (1 - a.f) + row(a.i + 1) * a.f);
};

// Where across the floor he throws it ahead from, feet off the middle toward the
// side it is caught on, having got it `wide` that way (less than nothing: over
// on the other side): `u` (0 to 1) of the way through the NBA men who did.
export const laneAhead = (wide: number, u: number): number => {
	const { i, f } = between(AHEAD_GOT, wide);
	const of = (row: readonly number[]) => readAt(row, (k) => LANE_AT[k]!, u);
	return of(AHEAD[i]!) * (1 - f) + of(AHEAD[i + 1]!) * f;
};

// The lane `off` feet off the middle (either way) of a man who comes at any
// pace, for one who comes at `pace` ft/s all told: as far out among those who
// come as fast as he is.
export const lanePaced = (off: number, pace: number): number => {
	const { i, f } = between(PACED_AT, pace);
	const of = (row: readonly number[]) =>
		readAt(row, (k) => PACED_ALL[k]!, Math.abs(off));
	const wide = of(PACED[i]!) * (1 - f) + of(PACED[i + 1]!) * f;
	return off < 0 ? -wide : wide;
};

// How many of them were within MIDDLE ft of it, by PACED_AT, and all of them.
// (The quick ones, 21, 18, 22 and 27 in 100: said so to runFives.ts, whose
// fives have to fit the men as they are too, ours were 34. Said as here, as
// theirs.)
const MIDDLE = 8;
const IN_IT = [0.66, 0.61, 0.47, 0.28, 0.12, 0.08, 0.09, 0.12] as const;
const IN_IT_ALL = 0.32;
// How much likelier `off` feet off the middle is for one who comes at `pace`
// ft/s all told than for one at any, in log odds.
export const laneOdds = (off: number, pace: number): number => {
	const { i, f } = between(PACED_AT, pace);
	const p = IN_IT[i]! * (1 - f) + IN_IT[i + 1]! * f;
	return Math.abs(off) < MIDDLE
		? Math.log(p / IN_IT_ALL)
		: Math.log((1 - p) / (1 - IN_IT_ALL));
};

// How far off the middle a man who came up `lane` ft off it has the ball at the
// top of a set, `out` ft from the rim: as far, by so much at most, and clear of
// the others where they start it ([across, out from the rim] ft each).
const TOP_MOST = 13;
const TOP_CLEAR = 11;
export const topOff = (
	lane: number,
	out: number,
	others: (readonly [number, number])[],
): number => {
	const side = lane < 0 ? -1 : 1;
	for (let off = Math.min(TOP_MOST, Math.abs(lane)); off > 1; off -= 1) {
		const down = Math.sqrt(out * out - off * off);
		if (
			others.every(
				([x, y]) => Math.hypot(x - side * off, y - down) >= TOP_CLEAR,
			)
		) {
			return side * off;
		}
	}
	return 0;
};

// Where a throw-in from behind their own baseline is caught, by two draws:
// feet up the floor from it, and off the middle.
export const throwInCatch = (
	u: number,
	v: number,
): { up: number; wide: number } => {
	const { i, f } = between([0, 0.25, 0.5, 0.75, 1], u);
	return {
		up: readAt(IN_UP, inAt, u),
		wide:
			readAt(IN_WIDE[i]!, inAt, v) * (1 - f) +
			readAt(IN_WIDE[i + 1]!, inAt, v) * f,
	};
};

// The same from the sideline: feet up the floor from where it is thrown in,
// and in from the line.
export const sideInCatch = (
	u: number,
	v: number,
): { up: number; inFrom: number } => ({
	up: readAt(SIDE_UP, inAt, u),
	inFrom: readAt(SIDE_IN, inAt, v),
});
