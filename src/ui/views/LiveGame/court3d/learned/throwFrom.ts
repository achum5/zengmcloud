// WHERE THE MAN THROWING IT IS BY THE CATCH. Of the five he is laid first
// (engine.ts lay), by where it is to be caught: the engine's own odds of each
// place, and three things of it NBA men went by that those don't know well -
// how long a pass that makes it, how far out he throws it from, and how far
// that is from where he got it. In logits, by how long till the catch
// (THROW_AT, s) and whether it is into a catch and shoot:
// - PASS_LEN, by how far from the catch (PASS_FT, ft). Under 8 ft all one: the
//   nearer ones are mostly handoffs, and those are the action plan's to call
//   (handoff.ts).
// - THROW_FROM, by how far from the rim (THROW_FT, ft).
// - THROW_GONE, by how far from where he got it (GONE_FT, ft).
// - THROW_PAST, inside PAST_IN ft: how far along his way in from where he got
//   it that is, the rim at 0, short of it more (PAST_FT, ft). A man who drove
//   in and threw it back out to a shooter was past the rim by the catch half
//   the time.
// They go together. Fitted one by one, each right by itself, they told
// him to stay about where he was (within 4 ft of it 36 times in 100, NBA men
// 25) - and one who stays doesn't close on the man he throws it to: NBA men
// come 6 ft his way before the first pass of a trip, ours came 4, and threw it
// 30 ft and more 8.9 times in 100 trips, NBA men 3.1. So here they are fitted
// at once: 12,850 passes of 81 SportVU games of 2015-16, each man's place by
// the catch out of all he could have been laid at (a third of the games held
// out: .13 a pass likelier than the three before) - and then a round at a time
// on 2,102 of their trips played on from their starts, till the passes ours
// threw were as long as theirs.
import { between } from "./screenUse.ts";

export type Into = 0 | 1 | 2;
const THROW_AT = [0.5, 1.5, 2.5, 3.7, 6];
const PASS_FT = [0, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44];
// prettier-ignore
const PASS_LEN: number[][][] = [
	[
		[0.57, 0.57, 0.71, 1.42, 2.19, 2.21, 1.21, -0.7, -1.72, -2.35, -2.47, -1.65],
		[0.92, 0.92, 1.06, 1.68, 2, 1.94, 0.84, -0.5, -1.54, -2.61, -2.75, -1.97],
		[0.6, 0.6, 0.75, 1.23, 1.47, 1.4, 0.9, 0.14, -0.85, -1.93, -2.31, -2],
		[0.05, 0.05, 0.19, 0.83, 0.98, 0.76, 0.66, 0.22, -0.32, -0.61, -1.49, -1.29],
		[0.26, 0.26, 0.4, 0.86, 0.72, 0.52, 0.21, -0.06, -0.47, -0.53, -1.16, -0.99],
	],
	[
		[-2.48, -2.48, -2.27, -0.12, 2.36, 4.26, 4.08, 1.08, -0.56, -0.73, -1.05, -2.11],
		[-1.35, -1.35, -1.16, 0.76, 2.03, 2.49, 2.04, -0.05, -0.61, -0.53, -0.78, -1.48],
		[-0.65, -0.65, -0.46, 1.12, 1.54, 1.21, 0.71, -0.07, 0.13, -0.48, -1.22, -1.15],
		[-0.73, -0.73, -0.53, 0.85, 1.32, 1.12, 0.63, 0.28, 0.28, -0.58, -1.19, -0.72],
		[-0.4, -0.4, -0.2, 1.12, 1.64, 1.37, 0.91, 0.24, -0.52, -1.36, -1.06, -1.37],
	],
	[
		[-2.13, -2.13, -1.92, 0.06, 2.07, 4.18, 4.19, 1.73, -0.31, -0.95, -1.74, -3.07],
		[-1.23, -1.23, -1.04, 0.63, 1.67, 2.5, 2.46, 0.7, -0.24, -0.49, -1.34, -2.4],
		[-0.88, -0.88, -0.69, 0.52, 1.04, 1.27, 1.15, 0.47, 0.37, -0.02, -1.05, -1.31],
		[-1.26, -1.26, -1.06, -0.03, 0.66, 1.09, 0.93, 0.65, 0.5, 0.16, -0.28, -0.1],
		[-1.02, -1.02, -0.82, 0.2, 0.71, 0.96, 1.04, 0.76, 0.02, -0.4, 0.14, -0.55],
	],
];
const THROW_FT = [2, 6, 10, 14, 18, 22, 26, 30, 34];
// prettier-ignore
const THROW_FROM: number[][][] = [
	[
		[1.25, 0.66, -0.22, -0.59, -0.43, 0.21, 0.32, -0.37, -0.84],
		[0.65, 0.55, 0.09, -0.2, -0.35, -0.16, 0.03, -0.47, -0.14],
		[0.1, -0.07, -0.12, -0.16, -0.27, -0.12, 0, 0.1, 0.55],
		[-0.6, -0.55, -0.49, -0.37, -0.31, 0.02, 0.36, 0.53, 1.41],
		[-1.11, -0.82, -0.73, -0.56, -0.39, -0.18, 0.38, 1.12, 2.29],
	],
	[
		[-1.56, -0.26, 0.66, 1.34, 0.4, 0.19, 0.71, -0.4, -1.09],
		[-0.5, 0.19, 1, 1.21, 0.4, -0.15, -0.02, -0.79, -1.34],
		[-0.3, 0.22, 0.67, 0.58, 0.19, -0.15, -0.09, -0.42, -0.69],
		[-0.86, -0.35, 0.18, 0.45, 0.4, 0.08, 0.25, 0.32, -0.47],
		[-0.36, -0.51, -0.24, 0.24, 0.33, 0.18, 0, 0.34, 0.03],
	],
	[
		[-1.7, -0.55, 0.64, 1.16, 0.34, 0.08, 0.66, -0.17, -0.47],
		[-0.57, 0.13, 0.85, 1.05, 0.18, -0.25, 0.06, -0.58, -0.87],
		[0.25, 0.62, 0.66, 0.39, -0.17, -0.42, -0.07, -0.42, -0.85],
		[0.15, 0.44, 0.48, 0.26, -0.08, -0.55, -0.07, 0.18, -0.82],
		[0.24, 0.26, 0.27, 0.2, -0.13, -0.6, -0.65, 0.11, 0.31],
	],
];
const GONE_FT = [0, 3, 6, 10, 14, 19, 25, 32];
// prettier-ignore
const THROW_GONE: number[][][] = [
	[
		[0.51, -0.92, -0.69, -0.3, -0.46, -0.1, 0.77, 1.18],
		[2.14, 0.51, -0.38, -0.63, -0.42, -0.22, -0.5, -0.51],
		[2.17, 0.99, -0.11, -0.58, -0.5, -0.71, -0.73, -0.52],
		[1.93, 0.85, -0.14, -0.44, -0.39, -0.79, -0.71, -0.3],
		[1.26, 0.69, 0.12, -0.21, -0.22, -0.53, -0.79, -0.33],
	],
	[
		[1.91, 0.12, -0.11, 0.25, -0.37, -0.99, -0.79, -0.02],
		[2.39, 0.74, -0.14, -0.28, -0.35, -0.44, -0.96, -0.94],
		[2.59, 1.19, -0.2, -0.59, -0.52, -0.6, -0.78, -1.08],
		[2.04, 1.2, 0.19, -0.19, -0.41, -0.77, -0.98, -1.08],
		[1.18, 1.43, 0.77, 0.18, -0.17, -0.76, -1.26, -1.37],
	],
	[
		[2.49, 0.33, -0.22, -0.2, -0.56, -1.06, -0.79, 0.01],
		[2.52, 0.77, -0.07, -0.19, -0.29, -0.61, -1.16, -0.98],
		[2.22, 0.93, -0.09, -0.41, -0.49, -0.67, -0.71, -0.77],
		[1.8, 0.88, 0.22, -0.23, -0.69, -0.76, -0.67, -0.55],
		[1.33, 1.25, 0.82, 0.12, -0.69, -0.9, -1, -0.92],
	],
];

export const PAST_IN = 14;
const PAST_FT = [-10, -6, -3, 0, 3, 6, 9, 12];
// prettier-ignore
const THROW_PAST: number[][][] = [
	[
		[0.87, 0.23, -0.2, -0.25, -0.27, -0.24, -0.13, -0.01],
	],
	[
		[-0.19, -0.25, -0.06, 0.16, 0.22, 0.31, 0.09, -0.28],
	],
	[
		[1.05, 0.52, 0.14, 0.06, -0.35, -0.46, -0.44, -0.51],
	],
];

// (As long till the catch as dt, s.)
const rowAt = (by: number[][], dt: number): number[] => {
	const [i, a] = between(THROW_AT, dt);
	const row = by[i]!;
	return a > 0 ? row.map((v, k) => v + (by[i + 1]![k]! - v) * a) : row;
};
const at = (points: number[], row: number[], ft: number): number => {
	const [j, e] = between(points, ft);
	return e > 0 ? row[j]! + (row[j + 1]! - row[j]!) * e : row[j]!;
};
export const passLenRow = (dt: number, into: Into): number[] =>
	rowAt(PASS_LEN[into]!, dt);
export const passLenOf = (row: number[], ft: number): number =>
	at(PASS_FT, row, ft);
export const throwFromRow = (dt: number, into: Into): number[] =>
	rowAt(THROW_FROM[into]!, dt);
export const throwFromOf = (row: number[], ft: number): number =>
	at(THROW_FT, row, ft);
export const throwGoneRow = (dt: number, into: Into): number[] =>
	rowAt(THROW_GONE[into]!, dt);
export const throwGoneOf = (row: number[], ft: number): number =>
	at(GONE_FT, row, ft);
export const throwPastOf = (into: Into, past: number): number =>
	at(PAST_FT, THROW_PAST[into]![0]!, past);

// AND NEAR ENOUGH. Due to throw it and still well further from the catch than
// he was to be by then, he threw it all the same, the ball let go sooner for the
// longer way: 6 ft and more further 6.1 times in 100, NBA men 2.7. They come on
// first. So each tenth he is due he lets it go as often as NEAR_OK has it, by
// how much further off he is than he is laid, ft (theirs over ours).
const NEAR_FT = [4, 7, 10, 13];
const NEAR_OK = [1, 0.45, 0.12, 0.03];
export const nearEnough = (further: number): number =>
	further <= NEAR_FT[0]! ? 1 : at(NEAR_FT, NEAR_OK, further);

// AND OFF A SCREEN. The five are laid as he gets the ball, and the screen for
// him planned after: so he was to let it go 5 ft from where he stood with one
// on its way to him, NBA men 15. With nowhere to go he stood and held it, came
// at it late and was off it at a walk. So once one is planned he is laid again,
// alone, knowing of it: SCREEN_GONE[a][d], added to his odds of each place by
// how far off that is (SCREEN_FT, ft) and how long he has it after the screen
// is set (SCREEN_ON, s) - NBA men's share of each with one to come over all of
// theirs with it as long (the men of 60 games with a screen on its way, 35,000
// tenths).
// (How long a pass that makes it counts so many times over then: sent on past
// the screen by this alone, he was further from the man it is for each time.)
export const LONG_OFF = 1.6;
const SCREEN_ON = [0.3, 0.7, 1.1, 1.55, 2.2, 3.3];
const SCREEN_FT = [1, 3, 5, 7, 9, 11.5, 14.5, 18, 22.5, 30];
// prettier-ignore
const SCREEN_GONE: number[][] = [
	[-1.08, -0.37, 0.04, 0.34, 0.5, 0.6, 0.2, -0.38, -0.71, -1.32],
	[-1.42, -0.79, -0.37, -0.01, 0.48, 0.53, 0.43, 0.24, -0.06, -0.59],
	[-2.05, -1.74, -1.04, -0.51, -0.07, 0.31, 0.55, 0.7, 0.45, -0.02],
	[-2.12, -1.84, -1.25, -1.01, -0.82, -0.38, 0.25, 0.6, 0.69, 0.89],
	[-2.64, -1.64, -0.97, -1.07, -1.1, -0.7, -0.12, 0.23, 0.7, 1.0],
	[-1.56, -1.34, -0.56, -0.58, -0.48, -0.35, -0.33, 0.33, 0.22, 0.55],
];
export const screenGoneRow = (after: number): number[] => {
	const [i, a] = between(SCREEN_ON, after);
	const row = SCREEN_GONE[i]!;
	return a > 0 ? row.map((v, k) => v + (SCREEN_GONE[i + 1]![k]! - v) * a) : row;
};
export const screenGoneOf = (row: number[], ft: number): number =>
	at(SCREEN_FT, row, ft);

// AND HOW MUCH FARTHER OUT. The three above know how far from where he got it,
// not which way: caught 20 to 26 ft from the baseline ours threw it from 8 ft and
// more farther out 7 times in 100, NBA men 2, caught inside 14 ft 24 to 9. He was
// laid out there and walked back out to it. THROW_OUT[x][d]: by how far out he
// is as he is laid (HAD_FT, ft from the baseline) and how much farther out this
// is (OUT_FT, ft), theirs over ours, two rounds on 2,102 of their trips.
const HAD_FT = [8, 14, 20, 26, 32, 38];
const OUT_FT = [-14, -10, -6, -3, 0, 3, 6, 9, 13, 18];
// prettier-ignore
const THROW_OUT: number[][] = [
	[-2.16, -1.79, -1.31, -0.89, 0.0, -0.58, -2.59, -2.52, -2.48, -2.75],
	[0.5, 0.09, 0.91, 0.56, 0.0, -0.82, -1.22, -1.97, -2.12, -2.17],
	[0.14, 1.44, 0.13, -0.81, 0.0, -0.43, -1.89, -2.47, -1.26, -1.21],
	[-1.8, -1.55, -1.71, -0.95, 0.0, -1.51, -2.56, -1.31, -0.44, -0.98],
	[-0.87, -1.09, -1.55, -0.44, 0.0, -1.1, -1.86, -2.27, -2.01, -0.79],
	[-1.61, -0.71, -0.77, -0.28, 0.0, -1.68, -2.56, -1.24, -1.13, -1.03],
];
export const throwOutRow = (x: number): number[] => {
	const [i, a] = between(HAD_FT, x);
	return THROW_OUT[i]!.map((v, k) =>
		a > 0 ? v + a * (THROW_OUT[i + 1]![k]! - v) : v,
	);
};
export const throwOutOf = (row: number[], ft: number): number =>
	at(OUT_FT, row, ft);
