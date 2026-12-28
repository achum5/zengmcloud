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
		[1.26, 1.54, 0.34, 1.04, 2.07, 1.81, 0.82, -2.3, -2.96, -3.6, -2.14, -3.26],
		[2.17, 1.64, 0.62, 1.62, 2.18, 2.01, 0.42, -1.8, -2.45, -4.03, -3.57, -2.48],
		[1.46, 0.9, 0.44, 1.72, 1.98, 1.85, 0.42, -0.6, -1.42, -2.69, -4.47, -1.58],
		[-0.12, -1.06, -0.44, 1.81, 2.05, 1.2, 0.66, -0.21, -0.9, -2.08, -4.04, -1.61],
		[-0.52, -1.44, -0.62, 1.65, 2.12, 0.63, 0.55, 0.18, -1, -1.53, -2.15, -0.42],
	],
	[
		[-1.94, -2.22, -3.96, -0.68, 2.36, 4.85, 4.74, 1.58, 0.35, -2.34, -1.98, -1.58],
		[-1.24, -1.66, -2.31, 1, 2.22, 2.52, 2.28, 0.07, 0.15, -1.62, -2.97, -3.18],
		[-1.76, -0.26, -1.06, 1.25, 1.12, 1.62, 1.38, 0.72, 0.04, -1.2, -3.46, -2.93],
		[-1.65, -2.7, -1.56, 0.9, 1.36, 1.73, 1.14, 0.89, 0.46, -0.98, -2.7, -0.38],
		[-1.02, -2.42, -2.41, 0.78, 1.42, 1.62, 2, 1.8, -0.44, -2.96, -0.45, -1.6],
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
// at it late and was off it at a walk. So once one is set for him he is laid
// again, alone, knowing of it (the action plan itself has him go somewhere off
// most of them): SCREEN_GONE[a][d], added to his odds of each place by
// how far off that is (SCREEN_FT, ft) and how long he has it after the screen
// is set (SCREEN_ON, s) - NBA men's share of each with one to come over all of
// theirs with it as long (the men of 60 games with a screen on its way, 35,000
// tenths). (Not as one is planned: seven in ten of the men it sent in had none
// set for them after all, and threw it from 5 ft deeper than NBA men.)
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

// AND HOW FAR ACROSS THE FLOOR, by the man who has brought it up. NBA men who
// kept it 3 s and more from there threw it from the middle third 37 times in
// 100, the same man on the same way, ours was laid there 53: with nowhere else
// to be, he came straight on up the middle, or in to it off his side. An NBA man
// goes off to a side with it, the one he is on or going to, or across to the
// other. THROW_ACROSS[so long till the catch, ACROSS_AT, s][so far off the
// middle, ACROSS_OFF, ft, where he is going to be in ACROSS_ON s]: added to his
// odds of each place by how far across it is toward that side, ACROSS_FT ft.
// (NBA men's share of each over ours, 118,807 tenths of the ball brought up in
// 81 SportVU games of 2015-16, till 16 games' trips laid over and over came out
// at 38. Which way he goes is his own step's: nextStep.ts, right as it was once
// he has the right place to go to.)
// (Tools: /mnt/project-files/threads/bring-middle-2/.)
const ACROSS_AT = [1, 2.2, 4.5];
const ACROSS_OFF = [3, 11, 17];
const ACROSS_FT = [-20, -15, -10, -5, 0, 5, 10, 15, 20];
const ACROSS_ON = 0.6;
// prettier-ignore
const THROW_ACROSS = [
	[
		[0, -0.35, -0.9, 0.7, -0.05, -0.25, 0.25, 0.65, 0.7],
		[-0.1, -0.55, -1.2, 0.75, 0.8, -0.45, -0.15, 0.1, 1.05],
		[-0.05, -0.25, -0.4, -1.2, -1.35, -0.75, -0.2, 0.1, -0.05],
	],
	[
		[0.8, 0.65, 0.25, -0.35, -0.5, -0.25, 0.05, 0.8, 1.6],
		[0.3, 0.45, 0.4, 0.25, -0.55, -0.5, -0.3, 0.05, 1.3],
		[0.05, 0.5, -1.1, -1.15, -1.45, -1.3, -0.35, 0.1, 0.6],
	],
	[
		[0.45, 0.3, 0.2, -0.55, -0.55, -0.45, -0.1, 0.5, 1.35],
		[-0.15, 0.7, 0.45, -0.5, -0.55, -0.6, -0.3, 0.2, 0.85],
		[-0.3, 0.4, -0.45, -1.2, -0.7, -0.75, 0.1, 0.45, 0.55],
	],
];
// (For a man y ft across from the middle, going vy ft/s across: his odds of a
// place so far across.)
export const throwAcross = (
	dt: number,
	y: number,
	vy: number,
): ((y: number) => number) => {
	const on = y + vy * ACROSS_ON;
	const side = on < 0 ? -1 : 1;
	const [i, a] = between(ACROSS_AT, dt);
	const [j, b] = between(ACROSS_OFF, Math.abs(on));
	const mix = (u: number[], v: number[] | undefined, w: number) =>
		w > 0 && v ? u.map((x, k) => x + (v[k]! - x) * w) : u;
	const by = (rows: number[][]) => mix(rows[j]!, rows[j + 1], b);
	const row = mix(
		by(THROW_ACROSS[i]!),
		THROW_ACROSS[i + 1] && by(THROW_ACROSS[i + 1]!),
		a,
	);
	return (to) => at(ACROSS_FT, row, to * side);
};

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

// AND OFF THE GLASS. The man down with an offensive board goes out from the rim
// with it: NBA men who had it .8 to 1.4 s passed it on from 4.4 ft farther out
// than they got it, 1.4 to 3 s, 7.4 ft. Laid like a man thrown the ball in
// there, ours stayed: .4 and 2.7 ft, the ball and two of the five with him
// still under the rim. So his first pass off a board is thrown from so much
// likelier a place, by how much farther from the rim than he got it (BOARD_FT,
// ft) and how long till the catch (BOARD_AT, s). (256 boards of 81 SportVU
// games over ours, from where our own games have him down with it, not from
// where NBA men were: from there the engine takes him out as they went. Three
// rounds more since the misses come off the rim as theirs do and he is in there
// as they are: 2.2 and 4.9 ft were left of it, now 3 and 7.)
const BOARD_AT = [0.6, 1.1, 1.7, 2.8];
const BOARD_FT = [-5, -2.5, 0, 2.5, 5, 8, 12, 17];
// prettier-ignore
const BOARD_OUT: number[][] = [
	[-1.4, -0.8, 0, 3, -0.6, -1.4, -1.4, -1.4],
	[-0.9, -2.2, -1.1, 3.2, 5.5, 5, 0.1, -1.2],
	[-2.4, -3.3, -0.1, 2.3, 4.2, 7, 7, 5.9],
	[-0.2, -2.7, -0.4, -0.5, 1.1, 1.3, 5.1, 6.2],
];
export const boardOutRow = (dt: number): number[] => {
	const [i, a] = between(BOARD_AT, dt);
	const row = BOARD_OUT[i]!;
	return a > 0 ? row.map((v, k) => v + (BOARD_OUT[i + 1]![k]! - v) * a) : row;
};
export const boardOutOf = (row: number[], further: number): number =>
	at(BOARD_FT, row, further);

// AND BY HOW LONG HE HAS HAD IT. A man who brings it up and keeps it stays up
// there with it: NBA men who got it 30 ft out and more, had it 3.5 to 6 s and
// threw it with no screen set for them threw it from 29 ft, one in ten from
// inside 15. Ours, told only how long it was till the catch, from 23 and 13:
// laid a little deeper each time he looked again, he was in among them seconds
// before he had to be, and had no room left to go at anybody. So by where he
// got it (HAD_AT, ft from the rim), how long he will have had it by then
// (HAD_FOR, s) and how far from the rim he throws it (HAD_TO, ft), in logits:
// with no ball screen for him yet; one set for him since he got it; and into a
// catch and shoot, where the drive and kick is. (Fitted with PASS_LEN again, a
// round at a time on half of the 2,102 trips played on: how far ours were off
// theirs, each start and time, a mean .24 of a logit before, .10 now. On the
// other half, had 3.5 to 6 s: 10/25/50/75/90 in 100 from inside 13, 21, 25, 29 and
// 31 ft, NBA men 13, 20, 27, 30 and 32.)
const HAD_AT = [16, 21, 27, 33];
const HAD_FOR = [0.7, 1.4, 2.6, 4.5, 7];
const HAD_TO = [6, 11, 15, 19, 23, 27, 31, 36];
// prettier-ignore
export const THROW_HAD: number[][][][] = [
	[
		[
			[4, 0.5, -4, -3.8, -3, -4, -4, -4],
			[3.3, -0.1, -1, -1.5, -1, -2.1, -4, -4],
			[-0.2, 0.3, -0.4, 0.2, 0, -0.7, -4, -4],
			[-1, 0.9, -1.6, 0.6, -0.8, 1.8, -2.4, -3.7],
			[-1.9, 2.5, -2.8, -0.9, -3.7, 2.2, -0.1, -3.7],
		],
		[
			[4, 4, -0.1, -1, 0.4, -0.2, -3.8, -4],
			[3.8, 1.5, -1.2, -1, -0.1, 0.6, -1.9, -4],
			[1.2, -0.5, -2.6, -0.1, 0, 1, 0.5, -3.4],
			[-2.8, -4, -4, 0.8, 0.1, 1.5, 1.9, -3.1],
			[-1.3, -3.3, -4, 0.9, -1.3, 2.5, 2.7, 1.3],
		],
		[
			[2.7, 4, 1, -2.8, 0.1, 0.4, -1.1, -2.2],
			[3.8, 2.2, -1.5, -3.3, -0.7, 0.8, 0.2, -0.4],
			[1.7, 0.8, -2.9, -4, -1.2, 1.1, 2, 1.2],
			[-3.3, -3.9, -4, -4, -2.6, 2, 4, 2],
			[0.1, -4, -4, -4, -3.7, 2.3, 3.2, 1.6],
		],
		[
			[3.4, -1.4, -3, -4, -1.2, -1.3, 0.5, 0.1],
			[1.8, -3.9, -4, -4, -2.2, -0.7, 0.7, 0.9],
			[1.8, -3.1, -4, -4, -3.4, -0.1, 1.6, 0.7],
			[-1, -4, -4, -4, -4, 0.2, 2.5, -0.2],
			[0.4, -4, -4, -4, -4, 0.7, 2.7, -0.9],
		],
	],
	[
		[
			[-4, -1.6, -1.9, -0.9, -0.5, -4, 4, -3.2],
			[-4, -4, -0.7, 1.6, -4, -3.9, 1.4, -4],
			[-4, -4, 2.3, 0, -1.2, -4, -2.2, -4],
			[-1.9, -4, 0.5, 1.1, -0.5, 0.5, -1.4, -3.2],
			[2.8, -4, 2.2, 0.4, -2.6, -3.1, -4, -1],
		],
		[
			[1, 2.3, 1.9, 4, -1.8, -3.9, -3.9, -4],
			[-0.2, -2, 3, 2.5, -3.9, -4, -4, -4],
			[-1.7, -2.4, 3.4, 0.8, -1.8, -4, -4, 3.9],
			[2, -4, 3.1, -0.4, -1.2, -1.5, -1.7, 1.4],
			[1.9, -4, 1, -2.5, -1.7, 2.3, -4, -4],
		],
		[
			[4, -1.5, 4, 4, -1.1, -2.8, -4, -4],
			[3.7, 2.7, 4, 3.1, -2.7, -4, -4, -2.4],
			[2.6, -1.7, 3.2, -0.2, -1.6, -2.1, -2.2, 4],
			[1.3, -3.3, 2.1, -1, -1, -0.5, -0.6, 4],
			[2.4, -4, -0.2, -2.7, -1.1, 3.8, 0.5, 0.3],
		],
		[
			[-3.7, 3.1, 1, 4, -1.5, -0.9, -4, -4],
			[4, 2.2, 1.2, 1.4, -1.6, 0.5, -2.2, -1.8],
			[1.3, -0.1, 1, -0.9, -1.3, 0.7, -0.2, 3.7],
			[1.7, -3.4, -0.2, -1.7, -1.1, 3.1, 2.1, 4],
			[0, -4, -2.2, -2.8, -1.5, 4, 1.5, 1.2],
		],
	],
	[
		[
			[0.5, 1.2, -0.6, -2.2, -4, -4, -4, -4],
			[0.2, 0.8, 0.2, -2.1, -4, -4, -4, -4],
			[-1, 0.3, 1.1, -0.6, -3.6, -4, -4, -4],
			[-1.7, 0.1, 0.7, 0.2, -3, -2.4, -4, -4],
			[-1.1, 0.7, 0.3, -3.3, -4, -4, -4, -4],
		],
		[
			[3.1, 3.7, 0.4, 0.1, -0.5, -2.4, -4, -4],
			[0.7, 2, 0.7, -0.4, -1.2, -2.1, -4, -4],
			[-0.7, 1.2, 0.4, 0.5, -0.9, -2, -1.6, -4],
			[-0.9, -0.3, -0.2, 0.4, -0.3, 1.3, -0.1, -4],
			[0.2, -0.1, 0.4, -1, -2.5, 0.1, -1.5, -4],
		],
		[
			[-0.1, 2.4, 1.7, 1.8, 0.6, -1.2, -4, -4],
			[1.5, 1.6, 1, 1.1, -0.6, -1.8, -3.8, -3.2],
			[0.6, 1.3, 1, 0.1, -1, -1.4, -2.7, -4],
			[-0.4, -0.5, 0.1, 0.1, -1.2, 0.9, 0.8, -4],
			[0.7, -2.2, 0, -0.7, -2.3, 0.7, 2.1, 0.3],
		],
		[
			[-1.2, 0.1, 1.8, 2.6, 2.3, 0.8, -0.9, -2.3],
			[-0.2, 0.7, 2.2, 0.9, 0.5, 0.2, -2.6, -1.5],
			[-0.2, 1.1, 1.4, -0.6, -0.5, 0.5, -2.1, -1.7],
			[-1, -0.5, 0.7, -0.8, -1.2, 1.6, -0.1, -2.3],
			[0.1, -1.3, 0.8, -0.2, -2, 1.1, 1.4, -0.2],
		],
	],
];
// (`r` ft from the rim as he got it, `held` s of it by the catch.)
export const throwHadRow = (
	r: number,
	held: number,
	by: number[][][],
): number[] => {
	const [i, a] = between(HAD_AT, r);
	const [j, b] = between(HAD_FOR, held);
	const mix = (u: number[], v: number[] | undefined, w: number) =>
		w > 0 && v ? u.map((x, k) => x + (v[k]! - x) * w) : u;
	const row = (rows: number[][]) => mix(rows[j]!, rows[j + 1], b);
	return mix(row(by[i]!), by[i + 1] && row(by[i + 1]!), a);
};
export const throwHadOf = (row: number[], ft: number): number =>
	at(HAD_TO, row, ft);
