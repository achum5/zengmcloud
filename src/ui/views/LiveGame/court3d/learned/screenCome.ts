// THE SCREENER GETS THERE. A ball screen the action plan makes has a man, a
// moment and a place (engine.ts SCREEN_SPOT, on the hip of the man he
// screens). He was kept able to be there by then at the pace it asked as it
// was planned, from where that man stood then - and that man went on. By
// four tenths before it, 55 in 100 of those off their way had no move left
// that got them there; the rest were let drift, the mover's own idea of
// where he was going worth five times the pull to it. So 43 in 100 planned
// screens came due and were never set (1,699 replayed windows, 8 games; at
// its moment 36 in 100 were set, NBA 91), the screener 3.4 ft off the spot,
// and the man with it came off nobody's shoulder. One in four was set 0.4 s
// or more early, the man it was for not ready to go.
//
// NBA screeners close on the spot by how long is left and how far off it
// they are, and wait if there early. So he does: his way over the next 0.4 s
// (or till it, if sooner) nearer the spot by his own draw among NBA men with as
// long left and as far to go, looked up again each time he looks.
//
// TO A SPOT, NOT AFTER A MAN. The spot is the hip of the man on the ball, and
// he goes where it is as he looks. NBA screeners went no farther in 0.4 s with
// that man running at 10 ft/s than with him stood still (a median 1.5 ft and
// 1.9), 3-4 ft/s in the last half second: the man was run into them. Kept
// nearing the hip wherever it went, ours ran along beside him at 9 ft/s, never
// set, the man with it gone by: 4 in 10 of those that came due (366 in 2,078
// of the NBA's own trips played on; 178 since).
//
// 60 SportVU games of 2015-16 outside the 21 the 3D game is measured against:
// every ball screen the trigger sees (engine.ts SCR_ON), 127,877 tenths up to
// 3.4 s before it, the same man with the ball till it. By the clock the
// engine goes by, run beside each of them (as USE_PLAN, screenUse.ts). Cells
// seen fewer than 300 times: farther off than NBA men were with so little left, as fast as
// those who were that far off the soonest before one; else the nearest cell.
// The 21 held out: 0.09 ft off.

import { between } from "./screenUse.ts";

// (How hard he is kept to it; between his draw less and more this.)
export const WALK_W = 100;
export const WALK_BAND = 0.1;
// WALK[t][d][q]: WALK_TS[t] tenths before it, WALK_FT[d] ft off the spot -
// ft nearer it by min(4, WALK_TS[t]) tenths on, the 5th, 15th ... 95th
// percentiles.
const WALK_TS = [1, 2, 3, 4, 6, 8, 10, 13, 17, 22, 30];
const WALK_FT = [1, 2.5, 4, 6, 8.5, 12, 16, 22];
// prettier-ignore
const WALK: number[][][] = [
	[
		[-0.39,-0.2,-0.08,0.02,0.09,0.16,0.23,0.31,0.4,0.54],
		[-0.18,-0.04,0.03,0.1,0.16,0.23,0.29,0.37,0.45,0.58],
		[-0.16,-0.02,0.07,0.14,0.2,0.26,0.32,0.39,0.48,0.62],
		[-0.05,0.11,0.19,0.27,0.33,0.39,0.45,0.51,0.59,0.73],
		[0.06,0.2,0.28,0.36,0.45,0.53,0.6,0.7,0.79,0.9],
		[0.06,0.23,0.4,0.52,0.61,0.7,0.81,0.92,1.01,1.13],
		[0.17,0.38,0.52,0.66,0.83,0.95,1.07,1.15,1.24,1.36],
		[0.38,0.56,0.69,0.92,1.07,1.18,1.25,1.31,1.39,1.49],
	],
	[
		[-0.94,-0.54,-0.33,-0.18,-0.03,0.09,0.22,0.36,0.56,0.85],
		[-0.52,-0.14,0.04,0.18,0.3,0.41,0.55,0.69,0.87,1.15],
		[-0.33,-0.03,0.13,0.28,0.39,0.52,0.64,0.78,0.95,1.24],
		[-0.1,0.21,0.38,0.54,0.66,0.77,0.9,1.01,1.19,1.47],
		[0.12,0.4,0.57,0.73,0.9,1.06,1.21,1.4,1.57,1.81],
		[0.12,0.46,0.79,1.04,1.22,1.41,1.62,1.84,2.03,2.25],
		[0.33,0.76,1.05,1.33,1.66,1.9,2.14,2.3,2.48,2.73],
		[0.75,1.12,1.38,1.84,2.15,2.35,2.5,2.62,2.79,2.99],
	],
	[
		[-1.51,-0.97,-0.69,-0.44,-0.24,-0.06,0.15,0.38,0.63,1.05],
		[-0.88,-0.28,0.02,0.23,0.42,0.6,0.8,1.03,1.29,1.68],
		[-0.42,0.04,0.29,0.49,0.68,0.85,1.05,1.28,1.55,1.94],
		[-0.16,0.32,0.56,0.8,1,1.16,1.35,1.52,1.78,2.2],
		[0.17,0.6,0.85,1.09,1.35,1.59,1.81,2.09,2.36,2.71],
		[0.17,0.69,1.19,1.55,1.83,2.11,2.43,2.75,3.04,3.38],
		[0.5,1.15,1.57,1.99,2.5,2.85,3.21,3.45,3.72,4.09],
		[1.13,1.68,2.06,2.76,3.22,3.53,3.75,3.93,4.18,4.48],
	],
	[
		[-2.22,-1.4,-1.01,-0.76,-0.48,-0.21,0,0.26,0.47,0.86],
		[-1.37,-0.62,-0.17,0.14,0.4,0.64,0.87,1.13,1.46,1.95],
		[-0.65,-0.04,0.29,0.58,0.82,1.07,1.31,1.62,1.99,2.53],
		[-0.21,0.35,0.68,0.95,1.23,1.46,1.73,2.03,2.38,2.89],
		[0.23,0.8,1.13,1.45,1.81,2.12,2.41,2.79,3.14,3.61],
		[0.23,0.93,1.59,2.07,2.45,2.82,3.25,3.67,4.05,4.51],
		[0.67,1.53,2.09,2.65,3.33,3.8,4.28,4.6,4.95,5.45],
		[1.51,2.24,2.75,3.68,4.29,4.71,5,5.24,5.58,5.98],
	],
	[
		[-2.48,-1.62,-1.19,-0.72,-0.52,-0.23,0.02,0.23,0.58,0.97],
		[-1.6,-0.66,-0.24,0.05,0.31,0.56,0.81,1.04,1.42,1.94],
		[-0.68,-0.06,0.27,0.53,0.78,1.03,1.3,1.62,2.03,2.65],
		[-0.16,0.36,0.74,1.05,1.34,1.62,1.91,2.24,2.64,3.18],
		[0.23,0.8,1.13,1.45,1.81,2.12,2.41,2.79,3.14,3.61],
		[0.23,0.93,1.59,2.07,2.45,2.82,3.25,3.67,4.05,4.51],
		[0.67,1.53,2.09,2.65,3.33,3.8,4.28,4.6,4.95,5.45],
		[1.51,2.24,2.75,3.68,4.29,4.71,5,5.24,5.58,5.98],
	],
	[
		[-1.6,-0.69,-0.26,0.01,0.25,0.48,0.75,1.02,1.35,1.9],
		[-1.6,-0.69,-0.26,0.01,0.25,0.48,0.75,1.02,1.35,1.9],
		[-0.93,-0.15,0.21,0.49,0.73,0.97,1.25,1.59,1.99,2.57],
		[-0.24,0.31,0.68,1.02,1.32,1.62,1.95,2.29,2.76,3.42],
		[0.12,0.74,1.21,1.62,1.97,2.34,2.68,3.02,3.45,4.06],
		[0.23,0.93,1.59,2.07,2.45,2.82,3.25,3.67,4.05,4.51],
		[0.67,1.53,2.09,2.65,3.33,3.8,4.28,4.6,4.95,5.45],
		[1.51,2.24,2.75,3.68,4.29,4.71,5,5.24,5.58,5.98],
	],
	[
		[-1.8,-0.89,-0.59,-0.3,0.01,0.24,0.42,0.75,1.16,1.63],
		[-1.8,-0.89,-0.59,-0.3,0.01,0.24,0.42,0.75,1.16,1.63],
		[-1.13,-0.38,-0.06,0.22,0.5,0.81,1.09,1.46,1.79,2.35],
		[-0.43,0.18,0.54,0.85,1.14,1.44,1.72,2.04,2.49,3.27],
		[-0.05,0.59,1.07,1.51,1.9,2.27,2.61,3,3.47,4.17],
		[0.28,1.11,1.71,2.26,2.74,3.16,3.51,3.93,4.36,4.93],
		[0.67,1.53,2.09,2.65,3.33,3.8,4.28,4.6,4.95,5.45],
		[1.51,2.24,2.75,3.68,4.29,4.71,5,5.24,5.58,5.98],
	],
	[
		[-2.31,-1.28,-0.88,-0.53,-0.22,0.01,0.24,0.49,0.96,1.72],
		[-2.31,-1.28,-0.88,-0.53,-0.22,0.01,0.24,0.49,0.96,1.72],
		[-1.77,-0.72,-0.25,0.05,0.29,0.58,0.89,1.23,1.55,2.34],
		[-0.98,-0.06,0.32,0.58,0.84,1.12,1.36,1.64,2.03,2.76],
		[-0.24,0.37,0.81,1.2,1.54,1.86,2.19,2.54,3.05,3.77],
		[0.15,1.02,1.66,2.15,2.58,2.96,3.39,3.77,4.24,4.91],
		[0.68,1.73,2.42,3.09,3.62,3.99,4.37,4.73,5.14,5.68],
		[1.51,2.24,2.75,3.68,4.29,4.71,5,5.24,5.58,5.98],
	],
	[
		[-2.87,-1.3,-0.87,-0.38,0.02,0.27,0.52,0.79,1.12,1.88],
		[-2.87,-1.3,-0.87,-0.38,0.02,0.27,0.52,0.79,1.12,1.88],
		[-2.87,-1.3,-0.87,-0.38,0.02,0.27,0.52,0.79,1.12,1.88],
		[-1.73,-0.58,-0.15,0.18,0.42,0.68,0.93,1.25,1.69,2.41],
		[-0.86,-0.08,0.27,0.57,0.9,1.23,1.54,1.89,2.37,3.14],
		[-0.19,0.49,0.98,1.37,1.75,2.14,2.48,2.94,3.52,4.39],
		[0.38,1.33,2.01,2.56,3.04,3.46,3.86,4.26,4.7,5.4],
		[0.89,2.36,3.31,3.86,4.2,4.53,4.85,5.18,5.48,6.04],
	],
	[
		[-2.69,-1.74,-1.31,-1.01,-0.71,-0.31,0.11,0.55,1.09,1.68],
		[-2.69,-1.74,-1.31,-1.01,-0.71,-0.31,0.11,0.55,1.09,1.68],
		[-2.69,-1.74,-1.31,-1.01,-0.71,-0.31,0.11,0.55,1.09,1.68],
		[-2.69,-1.74,-1.31,-1.01,-0.71,-0.31,0.11,0.55,1.09,1.68],
		[-1.79,-0.82,-0.4,-0.06,0.18,0.41,0.67,1,1.41,2.2],
		[-0.74,-0.14,0.23,0.5,0.87,1.2,1.55,1.98,2.42,3.68],
		[-0.23,0.4,0.89,1.33,1.65,2.02,2.39,2.92,3.52,4.39],
		[0.46,1.48,2.17,2.71,3.15,3.51,3.89,4.27,4.74,5.45],
	],
	[
		[-2.55,-1.91,-1.55,-1.19,-0.87,-0.61,-0.11,0.2,0.62,1.45],
		[-2.55,-1.91,-1.55,-1.19,-0.87,-0.61,-0.11,0.2,0.62,1.45],
		[-2.55,-1.91,-1.55,-1.19,-0.87,-0.61,-0.11,0.2,0.62,1.45],
		[-2.55,-1.91,-1.55,-1.19,-0.87,-0.61,-0.11,0.2,0.62,1.45],
		[-2.55,-1.91,-1.55,-1.19,-0.87,-0.61,-0.11,0.2,0.62,1.45],
		[-1.88,-1.16,-0.75,-0.4,-0.08,0.24,0.51,0.98,1.44,2.25],
		[-1.25,-0.56,-0.15,0.19,0.52,0.83,1.17,1.59,2.11,3.12],
		[-0.58,0.24,0.68,1.05,1.36,1.73,2.17,2.64,3.25,4.11],
	],
];

// (Ft nearer the spot he comes at his draw u, ts tenths before the screen
// and d ft off it.)
export const walkBy = (ts: number, d: number, u: number): number => {
	const [i, a] = between(WALK_TS, ts);
	const [j, e] = between(WALK_FT, d);
	const q = Math.min(9, Math.max(0, u * 10 - 0.5));
	const q0 = Math.min(8, Math.floor(q));
	const cell = (ii: number, jj: number) => {
		const r = WALK[ii]![jj]!;
		return r[q0]! + (r[q0 + 1]! - r[q0]!) * (q - q0);
	};
	const row = (ii: number) =>
		e > 0 ? cell(ii, j) * (1 - e) + cell(ii, j + 1) * e : cell(ii, j);
	return a > 0 ? row(i) * (1 - a) + row(i + 1) * a : row(i);
};

// A SCREEN NO SOONER THAN ITS SCREENER COULD BE THERE: the fewest tenths one
// NBA screener in ten had left till a ball screen from DUE_FT ft off its spot
// (60 SportVU games). Ours were often planned nearer than that: 46 in 100
// planned were never set, the time come and the screener still on his way.
const DUE_FT = [2.5, 4, 6, 8.5, 12, 16, 22, 28];
const DUE_IN = [1, 3, 5, 8, 11, 14, 18, 22];
export const dueIn = (ft: number): number => {
	const [b, a] = between(DUE_FT, ft);
	const lo = DUE_IN[b]!;
	return Math.round(a > 0 ? lo + (DUE_IN[b + 1]! - lo) * a : lo);
};

// WHEN A SCREEN COMES, READ OFF THE TWO MEN COMING TO IT. Its time was the
// plan's word, put back only while its screener could not yet be there: the
// two met when they met, three and four tenths sooner than the time the man
// with it was going by (one in three 0.4 s or more), so he was still waiting as
// it was set. How far the screener
// is from the spot and from the man it is for, and how fast each is closing,
// tell four fifths of how long was left till NBA ones were set (81,000 tenths
// before 7,811 screens, 60 games: the log of the tenths left; the 21 held out,
// 0.79 of its spread, a third off either way). So it is due when those say.
// The plan's own time is how much sooner or later than most the screen comes
// (comeZ, in spreads), and that wears off as they come to it, as it did in NBA
// ones (one of them 0.2 s on kept 0.82 of it, 1 s on 0.32).
// (Of log(1 + ft off the spot), log(1 + ft off the man), their squares and
// product, ft nearer each than 0.2 s ago, their squares, each by its own log,
// and their product.)
const COME_B = [
	-2.9, 2.507, 0.653, 0.127, 0.498, -1.007, -0.199, -0.003, 0.006, 0.013, 0.072,
	-0.088, 0.014,
];
// (What of it is left a tenth on; no screen is later or sooner than this; and
// the spread, wide near the end, narrow 2 s before.)
export const COME_KEEP = 0.9;
const COME_MOST = 1.65;
const comeSpread = (l: number): number =>
	Math.max(0.19, Math.min(0.6, 0.6 - 0.27 * (l - 1.5)));

// Where a screener is on his way: ft off the spot, ft off the man it is for,
// and how much nearer each than 0.2 s ago.
export type Coming = {
	spot: number;
	man: number;
	nearSpot: number;
	nearMan: number;
};
const comeLog = (c: Coming): number => {
	const s = Math.log(1 + c.spot);
	const m = Math.log(1 + c.man);
	const ns = Math.max(-2, Math.min(2.5, c.nearSpot));
	const nm = Math.max(-3, Math.min(4, c.nearMan));
	const x = [1, s, m, s * s, m * m, s * m, ns, nm, ns * ns, nm * nm, ns * s];
	x.push(nm * m, ns * nm);
	let l = 0;
	for (const [i, b] of COME_B.entries()) {
		l += b * x[i]!;
	}
	return l;
};
// Tenths till it is set, one so many spreads z later than most.
export const comeIn = (c: Coming, z: number): number => {
	const l = comeLog(c);
	return Math.exp(l + z * comeSpread(l));
};
// (And how late one planned `left` tenths on is.)
export const comeZ = (c: Coming, left: number): number => {
	const l = comeLog(c);
	const z = (Math.log(Math.max(1, left)) - l) / comeSpread(l);
	return Math.max(-COME_MOST, Math.min(COME_MOST, z));
};
