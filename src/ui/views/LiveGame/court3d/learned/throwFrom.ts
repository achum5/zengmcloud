// WHERE THE MAN THROWING IT IS BY THE CATCH. Of the five he is laid first
// (engine.ts lay), and the longer he was to have it the nearer the rim: a pass
// 3 to 4.5 s off, 20 in 100 were laid inside 12 ft, NBA men there 10; one
// farther off, 30 and 11. His place is what he goes to, so he walked in
// through all of his hold - got out top and thrown 3-5 s on, let go of a
// median 22 ft out, NBA 27 - and a screen for him came to a man already in at
// the elbow. NBA men with it that long are out there still, waiting on one.
//
// THROW_FROM[into a shot][t][d]: added to his odds (logits) of each place, by
// how far it is from the rim (THROW_FT, ft) and how long till the catch
// (THROW_AT, s) - and whether it is into a catch and shoot. NBA men threw one
// of those from inside 16 ft 31 to 43 times in 100 with 1.5 s and more to go,
// any other 13 to 23: a drive that draws the help makes that shot. Their share
// of each place over ours, as many starting as far out: the passes of 113
// SportVU games of 2015-16, against 4,000 of our trips. (Who has it is read
// off the ball's flight. By who was nearest it, the man closing in on a drive
// was taken to have it, and a third of the drives thrown out of were lost.)
import { between } from "./screenUse.ts";

const THROW_AT = [0.5, 1.5, 2.5, 3.7, 6];
const THROW_FT = [2, 6, 10, 14, 18, 22, 26, 30, 34];
// prettier-ignore
const THROW_FROM: number[][][] = [
	[
		[1.9, -0.38, -2.09, -2.0, -1.56, -1.36, -0.73, 0.41, 1.31],
		[0.36, 0.32, 0.18, 0.14, 0.02, -0.21, -0.32, -0.04, 0.46],
		[0.03, -0.04, -0.2, -0.12, 0.08, 0.05, -0.09, -0.01, 0.26],
		[0.42, 0.04, -0.23, -0.18, 0.16, 0.2, -0.01, -0.01, -0.08],
		[-0.05, -0.22, -0.23, -0.13, 0.21, 0.24, -0.0, -0.02, -0.07],
	],
	[
		[0.17, -0.21, -0.74, -1.22, -1.56, -1.35, -0.59, 0.14, 0.9],
		[0.43, -0.06, 0.41, 0.56, -0.16, -0.82, -0.86, -0.22, 0.75],
		[-0.12, -0.18, 0.18, 0.11, -0.28, -0.42, -0.39, -0.3, 0.06],
		[-0.05, 0.05, 0.16, 0.09, -0.12, -0.27, -0.2, -0.4, -0.8],
		[0.37, 0.12, -0.06, 0.15, 0.14, -0.21, -0.12, -0.49, -1.72],
	],
];

// AND HOW FAR FROM WHERE HE GOT IT. The five were laid as at any catch: a man
// throwing it 2 to 3 s on was laid 14.5 ft from where he had it, NBA men had
// gone 10.7 (one 3 to 4.5 s on, 18.3 and 13.0). THROW_GONE: the same, by that
// (GONE_FT, ft).
const GONE_FT = [0, 3, 6, 10, 14, 19, 25, 32];
// prettier-ignore
const THROW_GONE: number[][][] = [
	[
		[2.04, -0.17, -2.62, -3.79, -4.0, -3.92, -3.65, -3.32],
		[2.06, 0.66, -0.3, -0.49, -0.76, -1.22, -2.12, -3.09],
		[2.27, 0.84, -0.1, -0.27, -0.4, -0.57, -1.2, -2.17],
		[2.63, 1.14, 0.16, -0.1, -0.26, -0.4, -0.84, -1.5],
		[2.58, 1.19, 0.38, 0.11, -0.22, -0.38, -0.64, -1.05],
	],
	[
		[1.68, -0.51, -2.8, -3.83, -4.0, -3.92, -3.65, -3.32],
		[2.04, 0.37, -0.77, -0.71, -0.37, -0.71, -1.74, -2.78],
		[2.05, 0.67, -0.31, -0.35, -0.08, -0.36, -1.31, -2.27],
		[1.96, 1.0, 0.15, 0.11, 0.13, -0.31, -1.11, -2.11],
		[1.97, 1.18, 0.38, 0.34, 0.2, -0.34, -0.97, -1.96],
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
export const throwFromRow = (dt: number, toShoot: boolean): number[] =>
	rowAt(THROW_FROM[toShoot ? 1 : 0]!, dt);
export const throwFromOf = (row: number[], ft: number): number =>
	at(THROW_FT, row, ft);
export const throwGoneRow = (dt: number, toShoot: boolean): number[] =>
	rowAt(THROW_GONE[toShoot ? 1 : 0]!, dt);
export const throwGoneOf = (row: number[], ft: number): number =>
	at(GONE_FT, row, ft);

// AND OFF A SCREEN. The five are laid as he gets the ball, and the screen for
// him planned after: so he was to let it go 5 ft from where he stood with one
// on its way to him, NBA men 15. With nowhere to go he stood and held it, came
// at it late and was off it at a walk. So once one is planned he is laid again,
// alone, knowing of it: SCREEN_GONE[a][d], added to his odds of each place by
// how far off that is (SCREEN_FT, ft) and how long he has it after the screen
// is set (SCREEN_ON, s) - NBA men's share of each with one to come over all of
// theirs with it as long (the men of 60 games with a screen on its way, 35,000
// tenths).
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
