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
// 3.4 s before it, the same man with the ball till it. Cells seen fewer than
// 150 times: farther off than NBA men were with so little left, as fast as
// those who were that far off the soonest before one; else the nearest cell.
// The 21 held out: 0.09 ft off.

import { sameLog } from "../sameMath.ts";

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
		[-0.39,-0.2,-0.09,0,0.07,0.14,0.2,0.28,0.36,0.51],
		[-0.3,-0.1,0,0.07,0.13,0.2,0.26,0.33,0.41,0.55],
		[-0.26,-0.07,0.03,0.1,0.17,0.24,0.3,0.37,0.45,0.57],
		[-0.23,-0.07,0.03,0.11,0.18,0.27,0.35,0.41,0.47,0.62],
		[-0.1,0.09,0.2,0.26,0.34,0.4,0.46,0.53,0.61,0.69],
		[0.06,0.24,0.41,0.54,0.65,0.73,0.82,0.9,0.99,1.11],
		[0.18,0.41,0.54,0.67,0.84,0.95,1.06,1.13,1.24,1.38],
		[0.3,0.55,0.76,0.95,1.1,1.19,1.27,1.32,1.4,1.52],
	],
	[
		[-0.89,-0.56,-0.37,-0.22,-0.07,0.05,0.2,0.36,0.55,0.86],
		[-0.45,-0.12,0.05,0.18,0.3,0.43,0.55,0.69,0.86,1.11],
		[-0.33,-0.02,0.17,0.31,0.43,0.54,0.66,0.79,0.97,1.2],
		[-0.23,0.09,0.28,0.47,0.58,0.67,0.82,0.91,1.02,1.22],
		[-0.21,0.17,0.4,0.53,0.69,0.79,0.93,1.05,1.23,1.37],
		[0.12,0.49,0.81,1.08,1.29,1.47,1.64,1.8,1.99,2.23],
		[0.36,0.81,1.08,1.35,1.69,1.9,2.12,2.27,2.47,2.75],
		[0.6,1.1,1.51,1.9,2.2,2.38,2.54,2.65,2.8,3.05],
	],
	[
		[-1.51,-1.01,-0.65,-0.39,-0.21,0,0.2,0.45,0.66,1.01],
		[-0.76,-0.2,0.08,0.3,0.48,0.67,0.86,1.09,1.36,1.71],
		[-0.31,0.08,0.32,0.5,0.68,0.85,1.04,1.24,1.51,1.83],
		[-0.16,0.25,0.56,0.8,0.96,1.09,1.27,1.44,1.66,1.93],
		[-0.31,0.26,0.6,0.79,1.03,1.19,1.39,1.58,1.84,2.06],
		[0.17,0.73,1.22,1.61,1.94,2.2,2.46,2.7,2.98,3.34],
		[0.53,1.22,1.62,2.02,2.53,2.85,3.18,3.4,3.71,4.13],
		[0.9,1.65,2.27,2.85,3.3,3.57,3.8,3.97,4.21,4.57],
	],
	[
		[-2.18,-1.5,-1.07,-0.73,-0.46,-0.23,-0.03,0.18,0.47,1.02],
		[-1.06,-0.46,-0.05,0.25,0.54,0.78,1.01,1.29,1.62,2.15],
		[-0.5,0.04,0.35,0.61,0.84,1.11,1.36,1.65,2.01,2.49],
		[-0.05,0.42,0.8,1.08,1.31,1.51,1.75,2.01,2.33,2.67],
		[-0.42,0.35,0.8,1.05,1.37,1.59,1.86,2.1,2.45,2.74],
		[0.23,0.98,1.62,2.15,2.59,2.93,3.28,3.6,3.98,4.46],
		[0.71,1.62,2.16,2.69,3.37,3.81,4.24,4.54,4.95,5.5],
		[1.21,2.2,3.02,3.8,4.39,4.76,5.07,5.3,5.61,6.1],
	],
	[
		[-2.24,-1.63,-1.21,-0.9,-0.64,-0.37,-0.06,0.21,0.65,0.99],
		[-1.26,-0.52,-0.1,0.21,0.45,0.7,0.93,1.22,1.6,2.07],
		[-0.58,0,0.34,0.62,0.9,1.17,1.47,1.8,2.21,2.8],
		[-0.11,0.4,0.75,1.05,1.37,1.66,1.94,2.25,2.64,3.09],
		[0.23,0.87,1.2,1.56,1.86,2.14,2.4,2.69,3,3.4],
		[0.23,0.98,1.62,2.15,2.59,2.93,3.28,3.6,3.98,4.46],
		[0.71,1.62,2.16,2.69,3.37,3.81,4.24,4.54,4.95,5.5],
		[1.21,2.2,3.02,3.8,4.39,4.76,5.07,5.3,5.61,6.1],
	],
	[
		[-1.61,-0.67,-0.27,0.07,0.28,0.56,0.79,1.03,1.36,1.79],
		[-1.61,-0.67,-0.27,0.07,0.28,0.56,0.79,1.03,1.36,1.79],
		[-0.84,-0.14,0.21,0.49,0.78,1.05,1.37,1.72,2.11,2.89],
		[-0.2,0.32,0.72,1.05,1.34,1.66,2.03,2.36,2.88,3.54],
		[0.16,0.77,1.24,1.63,1.99,2.35,2.69,3.04,3.43,3.96],
		[0.23,0.98,1.62,2.15,2.59,2.93,3.28,3.6,3.98,4.46],
		[0.71,1.62,2.16,2.69,3.37,3.81,4.24,4.54,4.95,5.5],
		[1.21,2.2,3.02,3.8,4.39,4.76,5.07,5.3,5.61,6.1],
	],
	[
		[-1.98,-0.9,-0.52,-0.14,0.12,0.38,0.61,0.93,1.23,1.69],
		[-1.98,-0.9,-0.52,-0.14,0.12,0.38,0.61,0.93,1.23,1.69],
		[-0.95,-0.25,0.08,0.37,0.64,0.93,1.2,1.56,1.99,2.65],
		[-0.53,0.22,0.58,0.91,1.22,1.49,1.8,2.17,2.68,3.43],
		[-0.08,0.57,1.06,1.52,1.92,2.28,2.65,3.05,3.54,4.25],
		[0.42,1.24,1.85,2.32,2.77,3.17,3.52,3.9,4.32,4.88],
		[0.71,1.62,2.16,2.69,3.37,3.81,4.24,4.54,4.95,5.5],
		[1.21,2.2,3.02,3.8,4.39,4.76,5.07,5.3,5.61,6.1],
	],
	[
		[-2.37,-1.2,-0.76,-0.4,-0.11,0.14,0.35,0.76,1.19,1.84],
		[-2.37,-1.2,-0.76,-0.4,-0.11,0.14,0.35,0.76,1.19,1.84],
		[-1.56,-0.55,-0.14,0.12,0.38,0.61,0.87,1.26,1.61,2.33],
		[-0.88,0.02,0.36,0.64,0.91,1.15,1.43,1.76,2.19,2.93],
		[-0.29,0.34,0.78,1.17,1.51,1.87,2.24,2.6,3.12,3.9],
		[0.06,0.95,1.55,2.06,2.48,2.86,3.29,3.72,4.21,4.94],
		[0.67,1.71,2.37,3.1,3.59,3.95,4.36,4.7,5.09,5.65],
		[1.21,2.2,3.02,3.8,4.39,4.76,5.07,5.3,5.61,6.1],
	],
	[
		[-2.26,-1.31,-0.86,-0.54,-0.24,-0.05,0.18,0.52,0.85,1.54],
		[-2.26,-1.31,-0.86,-0.54,-0.24,-0.05,0.18,0.52,0.85,1.54],
		[-1.97,-1.07,-0.44,-0.1,0.16,0.38,0.63,0.89,1.22,1.98],
		[-1.73,-0.53,-0.03,0.27,0.49,0.73,1.03,1.39,1.75,2.47],
		[-1.08,-0.02,0.36,0.68,1,1.32,1.63,2,2.46,3.23],
		[-0.34,0.4,0.91,1.32,1.73,2.12,2.49,2.94,3.49,4.4],
		[0.21,1.16,1.81,2.31,2.8,3.24,3.67,4.1,4.57,5.35],
		[0.92,2.28,3.1,3.63,4.05,4.37,4.7,5.07,5.42,6.03],
	],
	[
		[-2.82,-1.53,-0.85,-0.43,-0.12,0.23,0.5,0.7,1.07,1.63],
		[-2.82,-1.53,-0.85,-0.43,-0.12,0.23,0.5,0.7,1.07,1.63],
		[-2.68,-1.53,-0.96,-0.53,-0.19,0.1,0.31,0.66,1.22,2.12],
		[-2.41,-1.23,-0.64,-0.22,0.07,0.35,0.6,0.96,1.35,2.29],
		[-1.9,-0.87,-0.29,0.08,0.36,0.67,1.03,1.46,1.92,2.86],
		[-0.89,-0.14,0.28,0.62,0.96,1.3,1.68,2.07,2.53,3.78],
		[-0.58,0.19,0.66,1.07,1.46,1.83,2.29,2.8,3.44,4.52],
		[0.23,1.12,1.72,2.27,2.76,3.21,3.64,4.11,4.61,5.41],
	],
	[
		[-3.09,-1.86,-1.2,-0.88,-0.55,-0.27,-0.13,0.1,0.31,0.71],
		[-3.24,-1.94,-1.08,-0.73,-0.2,0.18,0.38,0.59,1.01,1.6],
		[-2.79,-2.02,-1.34,-0.98,-0.53,-0.17,0.21,0.6,1.13,1.95],
		[-2.78,-1.48,-0.87,-0.45,-0.16,0.14,0.5,0.95,1.38,2.27],
		[-2.37,-1.21,-0.61,-0.21,0.07,0.35,0.64,1.03,1.66,2.79],
		[-1.81,-0.81,-0.34,0.04,0.3,0.59,0.96,1.4,1.98,3.15],
		[-1.64,-0.72,-0.21,0.14,0.48,0.83,1.24,1.7,2.29,3.44],
		[-1.02,-0.16,0.3,0.69,1.06,1.4,1.82,2.32,3.02,4.11],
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
	const s = sameLog(1 + c.spot);
	const m = sameLog(1 + c.man);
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
