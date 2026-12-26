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
// The three go together. Fitted one by one, each right by itself, they told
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

const THROW_AT = [0.5, 1.5, 2.5, 3.7, 6];
const PASS_FT = [0, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44];
// prettier-ignore
const PASS_LEN: number[][][] = [
	[
		[0.47, 0.47, 0.5, 0.78, 1.39, 1.55, 0.83, -0.75, -1.54, -1.56, -1.2, -0.93],
		[0.82, 0.82, 0.85, 1.13, 1.4, 1.49, 0.51, -0.65, -1.41, -1.96, -1.75, -1.25],
		[0.59, 0.59, 0.62, 0.91, 1.21, 1.27, 0.78, -0.01, -0.83, -1.63, -1.88, -1.63],
		[0.09, 0.09, 0.11, 0.69, 0.93, 0.77, 0.69, 0.21, -0.41, -0.6, -1.35, -1.24],
		[0.22, 0.22, 0.25, 0.74, 0.68, 0.44, 0.24, 0.02, -0.59, -0.5, -0.89, -0.82],
	],
	[
		[-2.01, -2.01, -1.95, -0.44, 1.51, 3.23, 3.02, 1.08, 0.12, 0.04, -0.64, -1.96],
		[-1.19, -1.19, -1.14, 0.21, 1.25, 1.91, 1.63, 0.18, -0.01, 0.15, -0.47, -1.33],
		[-0.61, -0.61, -0.56, 0.49, 0.92, 1, 0.76, 0.21, 0.34, -0.16, -0.94, -0.84],
		[-0.77, -0.77, -0.71, 0.26, 0.82, 0.93, 0.74, 0.56, 0.4, -0.39, -0.79, -0.27],
		[-0.64, -0.64, -0.59, 0.44, 1.02, 0.98, 0.97, 0.74, -0.02, -0.84, -0.5, -0.93],
	],
];
const THROW_FT = [2, 6, 10, 14, 18, 22, 26, 30, 34];
// prettier-ignore
const THROW_FROM: number[][][] = [
	[
		[0.67, 0.54, -0.05, -0.47, -0.31, 0.29, 0.4, -0.21, -0.85],
		[0.44, 0.47, 0.17, -0.15, -0.3, -0.08, 0.11, -0.41, -0.27],
		[0.27, -0.03, -0.1, -0.11, -0.19, -0.04, 0.03, 0.02, 0.14],
		[-0.28, -0.43, -0.55, -0.36, -0.18, 0.15, 0.43, 0.41, 0.79],
		[-0.76, -0.63, -0.84, -0.6, -0.28, -0.02, 0.52, 1.01, 1.6],
	],
	[
		[-1.15, -0.18, 0.42, 0.83, 0.24, -0.07, 0.32, -0.11, -0.29],
		[-0.45, 0.25, 0.85, 0.96, 0.17, -0.29, -0.16, -0.58, -0.75],
		[-0.02, 0.55, 0.77, 0.52, -0.04, -0.32, -0.21, -0.52, -0.75],
		[-0.3, 0.31, 0.53, 0.36, 0.06, -0.29, -0.03, 0.04, -0.68],
		[-0.2, 0.16, 0.25, 0.11, -0.16, -0.3, -0.31, 0.15, 0.29],
	],
];
const GONE_FT = [0, 3, 6, 10, 14, 19, 25, 32];
// prettier-ignore
const THROW_GONE: number[][][] = [
	[
		[1.29, 0, 0.25, 0.55, 0, -0.68, -0.85, -0.56],
		[2.36, 0.85, 0.06, -0.22, -0.2, -0.37, -1.09, -1.39],
		[2.12, 1.01, 0.04, -0.45, -0.41, -0.68, -0.84, -0.79],
		[1.95, 0.95, 0.07, -0.31, -0.33, -0.85, -0.92, -0.56],
		[1.34, 0.92, 0.43, 0.01, -0.19, -0.73, -1.09, -0.68],
	],
	[
		[1.83, 0.2, -0.29, -0.26, -0.44, -0.66, -0.5, 0.12],
		[2.15, 0.68, -0.12, -0.37, -0.42, -0.43, -0.81, -0.69],
		[2.17, 0.96, -0.09, -0.5, -0.52, -0.59, -0.66, -0.77],
		[1.81, 0.94, 0.13, -0.22, -0.39, -0.63, -0.85, -0.79],
		[1.4, 1.27, 0.55, 0.09, -0.2, -0.67, -1.21, -1.22],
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
export const passLenRow = (dt: number, toShoot: boolean): number[] =>
	rowAt(PASS_LEN[toShoot ? 1 : 0]!, dt);
export const passLenOf = (row: number[], ft: number): number =>
	at(PASS_FT, row, ft);
export const throwFromRow = (dt: number, toShoot: boolean): number[] =>
	rowAt(THROW_FROM[toShoot ? 1 : 0]!, dt);
export const throwFromOf = (row: number[], ft: number): number =>
	at(THROW_FT, row, ft);
export const throwGoneRow = (dt: number, toShoot: boolean): number[] =>
	rowAt(THROW_GONE[toShoot ? 1 : 0]!, dt);
export const throwGoneOf = (row: number[], ft: number): number =>
	at(GONE_FT, row, ft);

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
