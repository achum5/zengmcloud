// THE MAN COMING FOR A HANDOFF: he waits on it, then bursts at the ball.
//
// Where the two meet is handoff.ts. But told only where and when, he spread
// the way out evenly: 9 ft off a second before it, drifting over at 8 ft/s, he
// took it 5.4 ft from the giver with his own man 8 ft away, and nothing came of
// it. NBA men are 15 ft off a second before, come at 11 ft/s, and take it 3.8
// ft from the giver, their man run into him: 4 in 10 NBA handoffs are a ball
// screen by the giver the next moment, 1 in 7 of ours were.
//
// So, as at a ball screen (screenUse.ts), the ground he covers in his next
// 0.4 s goes by how long till he has it and how far off the giver he is, and so
// does how straight at the giver he goes - at his own place among NBA men, from
// how he is going as it is called. 60 SportVU games of 2015-16; on 21 others
// the ground is 0.16 ft off, the way 0.06.
import { normalCdf } from "./closeouts.ts";

//
// And which passes are one. A mate standing by got most of ours: 12 ft off as
// the giver caught it, NBA's 19, so there was no way to come. HAND_CALL[l][d]:
// the ball to go on CALL_T[l] tenths from now to a man CALL_D[d] ft off now -
// the log odds that it goes hand to hand - and HAND_CLOSE[l][v] more for the two
// of them coming together at CALL_V[v] ft/s (or going apart): a big man
// hands it over, a guard comes for it. Asked from the catch till it goes, not
// at the catch alone: 5 ft from each other and each on his way elsewhere, it was
// called and they were 13 ft apart by then, 3 in 10 of those called. (107,000
// tenths of 60 SportVU games; on 21 others, of the eighth it gives the best odds,
// 78 in 100, 81 did, and it tells them apart a quarter better than how far off
// he is alone.)
const CALL_T = [2.5, 5, 7.5, 12.5, 17.5, 25, 40];
const CALL_D = [3, 6, 9, 13, 17.5, 23, 31];
const CALL_V = [-14, -7, 0, 7, 14];
const HAND_CALL: readonly (readonly number[])[] = [
	[4.84, 2.29, -2.9, -6.6, -4.37, -2.76, -2.55],
	[1.56, -0.12, -1.6, -5.6, -8.69, -10.23, -6.17],
	[-0.27, -1.36, -1.44, -3.33, -5.25, -7.71, -9.86],
	[-3.01, -1.7, -1.87, -1.98, -2.55, -2.79, -4.75],
	[-2.41, -1.17, -1.45, -2.36, -2.54, -2.8, -3.11],
	[-2.16, -2.12, -2.07, -2.18, -2.47, -2.18, -2.68],
	[-1.34, -1.29, -1.44, -1.91, -1.88, -2, -2.21],
];
const HAND_CLOSE: readonly (readonly number[])[] = [
	[-0.69, -1.07, 0, 0.83, 3.45],
	[0.04, -1.64, 0, 2.14, 5.86],
	[0.05, -1.43, 0, 2.16, 5.39],
	[-1.03, -1.41, 0, 0.75, 2.84],
	[-0.82, -0.67, 0, 0.89, 1],
	[-0.94, 0.01, 0, 0.49, 0.2],
	[-0.84, -0.31, 0, -0.15, -0.29],
];
// (By how many of the five are taller: than the giver, than the man coming.)
const CALL_GIVER = [0.71, 0.46, -0.22, -0.25, -0.7];
const CALL_TAKER = [0.08, -0.54, -0.05, 0.35, 0.16];

// (Tenths before it that he starts to be held to it.)
export const HAND_USE_LEAD = 26;
// (Between his place less and more this.)
export const HAND_USE_BAND = 0.05;
export const HAND_TO_BAND = 0.1;
// (How much of his place he keeps 0.2 s on; and how well his pace as it starts
// tells it.)
export const HAND_USE_KEEP = 0.89;
export const HAND_USE_FROM = 0.8;
// (The percentiles, and so many spreads from the middle each is.)
const Q = [0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95];
const Z = [
	-1.645, -1.036, -0.674, -0.385, -0.126, 0.126, 0.385, 0.674, 1.036, 1.645,
];

// HAND_GO[t][d][q]: GO_T[t] tenths before he has it, GO_D[d] ft from where -
// ft covered in the next 0.4 s.
const GO_T = [1, 2, 3, 4, 6, 8, 10, 13, 17, 22, 30];
const GO_D = [1, 2.7, 4.5, 7, 10, 14, 20];
// prettier-ignore
const HAND_GO: readonly (readonly (readonly number[])[])[] = [
	[
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
		[0.81, 1.81, 2.6, 3.31, 3.88, 4.37, 4.8, 5.26, 5.73, 6.42],
	],
	[
		[0.56, 1.14, 1.58, 2, 2.36, 2.74, 3.05, 3.41, 3.67, 3.89],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
		[4.12, 4.4, 4.64, 4.86, 5.09, 5.31, 5.58, 5.8, 6.1, 6.52],
	],
	[
		[0.39, 0.79, 1.09, 1.37, 1.51, 1.74, 1.98, 2.19, 2.37, 2.58],
		[2.82, 3.06, 3.34, 3.54, 3.7, 3.89, 4.05, 4.23, 4.42, 4.57],
		[4.74, 4.89, 5.06, 5.25, 5.46, 5.61, 5.79, 6.02, 6.31, 6.66],
		[4.74, 4.89, 5.06, 5.25, 5.46, 5.61, 5.79, 6.02, 6.31, 6.66],
		[4.74, 4.89, 5.06, 5.25, 5.46, 5.61, 5.79, 6.02, 6.31, 6.66],
		[4.74, 4.89, 5.06, 5.25, 5.46, 5.61, 5.79, 6.02, 6.31, 6.66],
		[4.74, 4.89, 5.06, 5.25, 5.46, 5.61, 5.79, 6.02, 6.31, 6.66],
	],
	[
		[0.33, 0.64, 0.86, 1.01, 1.18, 1.31, 1.44, 1.58, 1.78, 1.92],
		[2.1, 2.24, 2.41, 2.58, 2.75, 2.9, 3.04, 3.19, 3.32, 3.45],
		[3.6, 3.82, 4.02, 4.25, 4.45, 4.65, 4.84, 4.99, 5.19, 5.4],
		[5.54, 5.63, 5.7, 5.83, 5.93, 6.08, 6.26, 6.37, 6.56, 7.05],
		[5.54, 5.63, 5.7, 5.83, 5.93, 6.08, 6.26, 6.37, 6.56, 7.05],
		[5.54, 5.63, 5.7, 5.83, 5.93, 6.08, 6.26, 6.37, 6.56, 7.05],
		[5.54, 5.63, 5.7, 5.83, 5.93, 6.08, 6.26, 6.37, 6.56, 7.05],
	],
	[
		[0.24, 0.42, 0.62, 0.76, 0.89, 1.01, 1.13, 1.23, 1.36, 1.57],
		[1.37, 1.64, 1.77, 1.89, 2.02, 2.13, 2.28, 2.38, 2.52, 2.72],
		[2.46, 2.85, 3.04, 3.24, 3.39, 3.52, 3.66, 3.82, 4, 4.27],
		[3.81, 4.28, 4.56, 4.73, 4.92, 5.12, 5.33, 5.55, 5.83, 6.34],
		[5.62, 5.82, 5.96, 6.07, 6.21, 6.4, 6.56, 6.74, 6.99, 7.34],
		[5.62, 5.82, 5.96, 6.07, 6.21, 6.4, 6.56, 6.74, 6.99, 7.34],
		[5.62, 5.82, 5.96, 6.07, 6.21, 6.4, 6.56, 6.74, 6.99, 7.34],
	],
	[
		[0.17, 0.35, 0.44, 0.57, 0.71, 0.83, 0.97, 1.12, 1.31, 1.75],
		[0.64, 0.95, 1.11, 1.28, 1.42, 1.56, 1.73, 1.91, 2.15, 2.53],
		[1.27, 1.66, 1.87, 2.05, 2.22, 2.4, 2.56, 2.71, 2.93, 3.31],
		[2.44, 2.93, 3.16, 3.38, 3.57, 3.78, 4.02, 4.22, 4.42, 4.82],
		[4, 4.42, 4.74, 4.94, 5.11, 5.29, 5.51, 5.75, 6.03, 6.5],
		[5.74, 6.09, 6.19, 6.34, 6.41, 6.5, 6.66, 6.92, 7.29, 7.78],
		[5.74, 6.09, 6.19, 6.34, 6.41, 6.5, 6.66, 6.92, 7.29, 7.78],
	],
	[
		[0.12, 0.31, 0.45, 0.66, 0.75, 0.94, 1.15, 1.39, 1.74, 2.83],
		[0.38, 0.71, 0.92, 1.05, 1.25, 1.41, 1.64, 1.85, 2.08, 2.61],
		[0.47, 0.82, 1.08, 1.28, 1.5, 1.72, 2.03, 2.38, 2.78, 3.38],
		[0.93, 1.39, 1.71, 1.98, 2.25, 2.53, 2.81, 3.09, 3.51, 4.1],
		[2.13, 2.7, 3.05, 3.35, 3.61, 3.86, 4.15, 4.42, 4.69, 5.14],
		[3.6, 4.19, 4.56, 4.9, 5.17, 5.4, 5.62, 5.84, 6.12, 6.5],
		[3.6, 4.19, 4.56, 4.9, 5.17, 5.4, 5.62, 5.84, 6.12, 6.5],
	],
	[
		[0.31, 0.53, 0.7, 0.81, 0.97, 1.15, 1.47, 1.96, 2.3, 2.89],
		[0.49, 0.73, 0.89, 1.12, 1.38, 1.6, 1.86, 2.16, 2.54, 3.64],
		[0.35, 0.82, 1.01, 1.25, 1.49, 1.67, 1.92, 2.23, 2.64, 3.42],
		[0.26, 0.59, 0.85, 1.13, 1.33, 1.61, 1.86, 2.34, 3.12, 4.11],
		[0.6, 1.07, 1.4, 1.72, 1.99, 2.3, 2.64, 3.02, 3.65, 4.61],
		[1.77, 2.38, 2.75, 3.06, 3.36, 3.66, 3.97, 4.28, 4.66, 5.22],
		[3.4, 4.04, 4.43, 4.65, 4.87, 5.14, 5.45, 5.8, 6.14, 6.64],
	],
	[
		[0.41, 0.66, 0.96, 1.11, 1.29, 1.47, 1.76, 2.02, 2.56, 3.6],
		[0.32, 0.61, 0.8, 1.03, 1.4, 1.73, 1.96, 2.26, 2.62, 3.46],
		[0.26, 0.72, 1.14, 1.44, 1.75, 2.03, 2.29, 2.53, 2.77, 3.61],
		[0.22, 0.53, 0.82, 1.03, 1.33, 1.61, 1.92, 2.35, 2.88, 3.99],
		[0.15, 0.36, 0.62, 0.91, 1.29, 1.71, 2.15, 2.6, 3.38, 4.5],
		[0.48, 0.88, 1.23, 1.53, 1.85, 2.18, 2.62, 3.16, 3.94, 4.82],
		[1.13, 1.88, 2.35, 2.79, 3.16, 3.59, 3.99, 4.51, 5.15, 5.91],
	],
	[
		[0.47, 0.76, 1.15, 1.5, 1.82, 1.96, 2.25, 2.65, 3.2, 3.75],
		[0.47, 0.76, 1.15, 1.5, 1.82, 1.96, 2.25, 2.65, 3.2, 3.75],
		[0.41, 0.89, 1.26, 1.62, 1.88, 2.1, 2.47, 2.82, 3.34, 4.08],
		[0.23, 0.53, 0.84, 1.24, 1.51, 1.93, 2.3, 2.69, 3.15, 4.15],
		[0.09, 0.31, 0.59, 0.98, 1.3, 1.68, 2.11, 2.49, 3.19, 4.63],
		[0.16, 0.51, 0.75, 1.12, 1.56, 1.96, 2.48, 3.03, 3.79, 4.99],
		[0.29, 0.73, 1.04, 1.41, 1.78, 2.22, 2.69, 3.44, 4.43, 5.37],
	],
	[
		[0.4, 0.8, 1.42, 2.05, 2.7, 2.97, 3.46, 3.73, 4.17, 4.81],
		[0.4, 0.8, 1.42, 2.05, 2.7, 2.97, 3.46, 3.73, 4.17, 4.81],
		[0.44, 0.88, 1.31, 1.6, 1.87, 2.2, 2.55, 2.86, 3.28, 4.37],
		[0.31, 0.73, 1.11, 1.46, 1.79, 2.22, 2.61, 3.05, 3.57, 4.78],
		[0.14, 0.47, 0.77, 1.11, 1.48, 1.92, 2.3, 3.03, 3.93, 4.9],
		[0.08, 0.3, 0.6, 0.99, 1.34, 1.84, 2.33, 2.95, 3.74, 5.16],
		[0.2, 0.51, 0.79, 1.14, 1.49, 1.98, 2.5, 3.09, 3.97, 4.98],
	],
];

// HAND_TO[t][d][g][q]: TO_T[t] tenths before, TO_D[d] ft from where, going
// TO_G[g] ft in it - how straight there that is, a cosine.
const TO_T = [1.5, 3.5, 6, 9.5, 14.5, 24];
const TO_D = [1.8, 5.5, 10, 17];
const TO_G = [0.8, 2.2, 4.5];
// prettier-ignore
const HAND_TO: readonly (readonly (readonly (readonly number[])[])[])[] = [
	[
		[
			[0.32, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.32, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.32, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.32, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
	],
	[
		[
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
			[1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
	],
	[
		[
			[0.13, 0.76, 0.89, 0.95, 0.97, 0.98, 0.99, 1, 1, 1],
			[0.9, 0.97, 0.99, 0.99, 1, 1, 1, 1, 1, 1],
			[0.99, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.13, 0.76, 0.89, 0.95, 0.97, 0.98, 0.99, 1, 1, 1],
			[0.97, 0.98, 0.99, 0.99, 1, 1, 1, 1, 1, 1],
			[0.99, 1, 1, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.13, 0.76, 0.89, 0.95, 0.97, 0.98, 0.99, 1, 1, 1],
			[0.97, 0.98, 0.99, 0.99, 1, 1, 1, 1, 1, 1],
			[0.99, 0.99, 0.99, 1, 1, 1, 1, 1, 1, 1],
		],
		[
			[0.13, 0.76, 0.89, 0.95, 0.97, 0.98, 0.99, 1, 1, 1],
			[0.97, 0.98, 0.99, 0.99, 1, 1, 1, 1, 1, 1],
			[0.99, 0.99, 0.99, 1, 1, 1, 1, 1, 1, 1],
		],
	],
	[
		[
			[-0.96, -0.43, 0.16, 0.52, 0.69, 0.82, 0.91, 0.96, 0.99, 1],
			[-0.8, 0.13, 0.73, 0.84, 0.91, 0.95, 0.98, 0.99, 0.99, 1],
			[0.83, 0.94, 0.97, 0.98, 0.99, 0.99, 0.99, 1, 1, 1],
		],
		[
			[-0.34, 0.41, 0.75, 0.87, 0.92, 0.95, 0.97, 0.99, 0.99, 1],
			[0.76, 0.91, 0.95, 0.97, 0.98, 0.99, 0.99, 1, 1, 1],
			[0.83, 0.94, 0.97, 0.98, 0.99, 0.99, 0.99, 1, 1, 1],
		],
		[
			[-0.34, 0.41, 0.75, 0.87, 0.92, 0.95, 0.97, 0.99, 0.99, 1],
			[0.89, 0.94, 0.96, 0.97, 0.98, 0.99, 0.99, 1, 1, 1],
			[0.93, 0.96, 0.98, 0.98, 0.99, 0.99, 0.99, 1, 1, 1],
		],
		[
			[-0.34, 0.41, 0.75, 0.87, 0.92, 0.95, 0.97, 0.99, 0.99, 1],
			[0.89, 0.94, 0.96, 0.97, 0.98, 0.99, 0.99, 1, 1, 1],
			[0.94, 0.96, 0.97, 0.97, 0.98, 0.98, 0.99, 0.99, 1, 1],
		],
	],
	[
		[
			[-0.97, -0.71, -0.12, 0.33, 0.58, 0.75, 0.85, 0.93, 0.97, 0.99],
			[-0.98, -0.8, -0.47, 0, 0.43, 0.75, 0.91, 0.97, 0.99, 1],
			[-0.2, 0.58, 0.77, 0.88, 0.93, 0.97, 0.99, 0.99, 1, 1],
		],
		[
			[-0.98, -0.79, -0.43, -0.01, 0.36, 0.68, 0.84, 0.93, 0.98, 1],
			[-0.94, -0.38, 0.13, 0.46, 0.79, 0.9, 0.94, 0.97, 0.99, 1],
			[-0.2, 0.58, 0.77, 0.88, 0.93, 0.97, 0.99, 0.99, 1, 1],
		],
		[
			[-0.9, -0.08, 0.49, 0.73, 0.85, 0.92, 0.96, 0.98, 0.99, 1],
			[0.18, 0.57, 0.78, 0.86, 0.91, 0.95, 0.97, 0.99, 1, 1],
			[0.48, 0.79, 0.87, 0.92, 0.95, 0.97, 0.98, 0.99, 1, 1],
		],
		[
			[-0.03, 0.54, 0.78, 0.89, 0.95, 0.97, 0.98, 0.99, 1, 1],
			[0.64, 0.85, 0.9, 0.94, 0.96, 0.98, 0.98, 0.99, 1, 1],
			[0.78, 0.87, 0.91, 0.93, 0.95, 0.97, 0.98, 0.99, 0.99, 1],
		],
	],
	[
		[
			[-0.98, -0.93, -0.69, -0.22, 0.31, 0.5, 0.68, 0.84, 0.9, 0.99],
			[-0.94, -0.83, -0.68, -0.38, -0.02, 0.44, 0.8, 0.91, 0.96, 0.99],
			[-0.98, -0.84, -0.6, -0.36, -0.03, 0.17, 0.5, 0.71, 0.88, 0.99],
		],
		[
			[-0.98, -0.85, -0.55, -0.12, 0.13, 0.46, 0.7, 0.85, 0.93, 0.99],
			[-1, -0.88, -0.69, -0.24, 0.27, 0.61, 0.81, 0.91, 0.97, 1],
			[-0.99, -0.87, -0.55, 0.12, 0.5, 0.7, 0.81, 0.86, 0.96, 0.99],
		],
		[
			[-0.99, -0.89, -0.68, -0.34, 0.03, 0.41, 0.67, 0.88, 0.95, 0.99],
			[-0.96, -0.69, -0.2, 0.3, 0.6, 0.79, 0.89, 0.95, 0.98, 1],
			[-0.96, -0.65, -0.15, 0.3, 0.69, 0.84, 0.93, 0.97, 0.99, 1],
		],
		[
			[-0.94, -0.51, 0.01, 0.43, 0.69, 0.84, 0.92, 0.96, 0.99, 1],
			[-0.76, 0.06, 0.49, 0.68, 0.8, 0.88, 0.93, 0.96, 0.99, 1],
			[0.09, 0.46, 0.62, 0.73, 0.83, 0.88, 0.94, 0.97, 0.99, 1],
		],
	],
];

// (Between which two of them x is, and how far on.)
const between = (xs: readonly number[], x: number): [number, number] => {
	let k = 0;
	while (k < xs.length - 2 && x >= xs[k + 1]!) {
		k++;
	}
	return [k, Math.min(1, Math.max(0, (x - xs[k]!) / (xs[k + 1]! - xs[k]!)))];
};

// (Where that much ground falls among a row of them.)
const placeIn = (row: (q: number) => number, ground: number): number => {
	let was = row(0);
	if (ground <= was) {
		return Z[0]!;
	}
	for (let k = 1; k < Z.length; k++) {
		const next = row(k);
		if (ground < next) {
			return Z[k - 1]! + ((ground - was) / (next - was)) * (Z[k]! - Z[k - 1]!);
		}
		was = next;
	}
	return Z.at(-1)!;
};

const goRow = (till: number, dist: number, q: number): number => {
	const [a, u] = between(GO_T, till);
	const [b, v] = between(GO_D, dist);
	const at = (i: number) =>
		(1 - v) * HAND_GO[i]![b]![q]! + v * HAND_GO[i]![b + 1]![q]!;
	return (1 - u) * at(a) + u * at(a + 1);
};

// (How far he goes in the next 0.4 s, ft: `till` tenths before he has it,
// `dist` ft from the giver, at place z among them.)
export const handGo = (till: number, dist: number, z: number): number => {
	const [k, u] = between(Z, z);
	return (1 - u) * goRow(till, dist, k) + u * goRow(till, dist, k + 1);
};

// (His place among them, of one who goes that far in it.)
export const handPlace = (till: number, dist: number, ground: number): number =>
	placeIn((q) => goRow(till, dist, q), ground);

// (How straight at the giver he goes: z is his place among them.)
export const handTo = (
	till: number,
	dist: number,
	ground: number,
	z: number,
): number => {
	const [a, u] = between(TO_T, till);
	const [b, v] = between(TO_D, dist);
	const [g, w] = between(TO_G, ground);
	const [k, x] = between(Q, normalCdf(z));
	const at = (q: number) => {
		const by = (i: number, j: number) =>
			(1 - w) * HAND_TO[i]![j]![g]![q]! + w * HAND_TO[i]![j]![g + 1]![q]!;
		const on = (i: number) => (1 - v) * by(i, b) + v * by(i, b + 1);
		return (1 - u) * on(a) + u * on(a + 1);
	};
	return (1 - x) * at(k) + x * at(k + 1);
};

// (The log odds that the pass to go in `till` tenths to a man `dist` ft off, the
// two coming together at `closing` ft/s, is a handoff; so many of the five
// taller than the giver, and than him.)
export const handCall = (
	till: number,
	dist: number,
	closing: number,
	giver: number,
	taker: number,
): number => {
	const [a, u] = between(CALL_T, till);
	const [b, v] = between(CALL_D, dist);
	const [e, w] = between(CALL_V, closing);
	const at = (i: number) =>
		(1 - v) * HAND_CALL[i]![b]! +
		v * HAND_CALL[i]![b + 1]! +
		(1 - w) * HAND_CLOSE[i]![e]! +
		w * HAND_CLOSE[i]![e + 1]!;
	return (
		(1 - u) * at(a) + u * at(a + 1) + CALL_GIVER[giver]! + CALL_TAKER[taker]!
	);
};

// GIVEN WHEN HE GETS THERE. The ball went at the time the ball plan had, the
// man coming for it 6.5 ft from his place or not: 4 in 10 handoffs called were
// caught 7 ft off and more. An NBA giver holds it till he is there. DUE[k]: a
// man coming quickly (3 in 4 slower) has it k tenths on from this far off, ft.
const DUE = [0.5, 1.4, 2.7, 4.1, 5.5, 6.7, 7.9, 9, 10.1, 11.2, 12.2];
// (So many tenths later than planned at most.)
export const HAND_LATE = 10;
// (And farther off than this nobody starts to hand it over, ft: 3 in 4 are
// nearer 0.3 s before.)
export const HAND_REACH = 7.3;
// (And with him this near it is his at once, ft: of the NBA's, half were let go
// within 0.2 s of when the two came that near, 9 in 10 within 0.4 s. Left to
// the time planned, the two ran on past each other.)
export const HAND_THERE = 4.5;
// (And this long to turn for it, tenths, before he is on his way at its pace.)
export const HAND_TURN = 2;
// (The fewest tenths till he can have it, `dist` ft from where.)
export const handDue = (dist: number): number => {
	const k = DUE.findIndex((d) => dist <= d);
	return k < 0 ? DUE.length : k;
};

// AND HIS MAN COMES WITH HIM, to be run into the giver: 5.5 ft off him all the
// way there, ours 6.8 and 8 ft clear of the giver. HAND_MAN[t][d][q]: MAN_T[t]
// tenths before he has it, his man MAN_D[d] ft off him - how much farther off
// 0.4 s on, ft. (0.16 ft off on the 21 games held out.)
const MAN_T = [1.5, 3.5, 6, 9.5, 14.5, 21];
const MAN_D = [1.9, 3.3, 4.7, 6.4, 8.5, 11.3, 15.6];
// prettier-ignore
const HAND_MAN: readonly (readonly (readonly number[])[])[] = [
	[
		[-0.67, -0.15, 0.18, 0.49, 0.77, 1.03, 1.34, 1.67, 2.21, 3.33],
		[-1.73, -0.95, -0.57, -0.17, 0.17, 0.51, 0.89, 1.31, 1.89, 2.77],
		[-1.96, -1.15, -0.53, -0.13, 0.19, 0.44, 0.72, 1.1, 1.58, 2.49],
		[-2.04, -0.92, -0.6, -0.28, 0.04, 0.36, 0.67, 1.06, 1.66, 2.72],
		[-2.27, -1.36, -0.85, -0.51, -0.11, 0.32, 0.73, 1.15, 1.76, 2.83],
		[-2.99, -1.8, -1, -0.57, -0.12, 0.27, 0.66, 1.23, 2.02, 4.15],
		[-3.71, -2.2, -1.01, -0.6, 0.24, 0.59, 1.4, 1.67, 2.13, 4.23],
	],
	[
		[-0.76, -0.2, 0.09, 0.36, 0.69, 1.04, 1.38, 1.81, 2.28, 3.53],
		[-1.53, -0.92, -0.5, -0.17, 0.22, 0.57, 0.9, 1.25, 1.68, 2.74],
		[-2.36, -1.29, -0.58, -0.14, 0.15, 0.46, 0.87, 1.23, 1.71, 2.79],
		[-2.15, -1.08, -0.56, -0.24, 0.05, 0.38, 0.71, 1.07, 1.6, 2.59],
		[-2.12, -1.22, -0.79, -0.44, -0.03, 0.37, 0.88, 1.31, 1.93, 3.26],
		[-3.34, -2.5, -1.62, -1.05, -0.68, -0.17, 0.3, 0.66, 1.2, 2.14],
		[-4.51, -3.8, -2.9, -2.61, -0.79, -0.29, 0.97, 1.83, 2.39, 3.63],
	],
	[
		[-0.67, -0.17, 0.13, 0.38, 0.66, 0.97, 1.28, 1.63, 2.1, 3.03],
		[-1.49, -0.8, -0.33, 0.1, 0.43, 0.77, 1.07, 1.49, 2.01, 2.98],
		[-2.1, -1.3, -0.66, -0.26, 0.09, 0.48, 0.78, 1.17, 1.71, 2.63],
		[-2.42, -1.49, -0.88, -0.5, -0.18, 0.13, 0.5, 0.92, 1.55, 2.53],
		[-2.58, -1.79, -1.21, -0.73, -0.33, 0.05, 0.36, 0.88, 1.54, 2.32],
		[-2.91, -2.08, -1.62, -1.24, -0.94, -0.64, -0.15, 0.44, 1.05, 2.13],
		[-4.69, -4.12, -3.36, -2.89, -2.33, -1.67, -1.07, 0.01, 1.91, 4.05],
	],
	[
		[-0.65, -0.15, 0.15, 0.42, 0.67, 0.94, 1.18, 1.52, 1.97, 2.62],
		[-1.52, -0.82, -0.42, -0.08, 0.25, 0.53, 0.86, 1.25, 1.8, 2.63],
		[-2.05, -1.34, -0.86, -0.47, -0.15, 0.14, 0.47, 0.85, 1.3, 2.34],
		[-2.52, -1.73, -1.29, -0.82, -0.49, -0.14, 0.2, 0.6, 1.11, 1.92],
		[-3.25, -2.24, -1.75, -1.39, -1.03, -0.6, -0.25, 0.26, 0.84, 2],
		[-4.08, -2.72, -2.07, -1.74, -1.42, -1, -0.55, -0.17, 0.3, 1.14],
		[-4.56, -4.05, -3.54, -3.14, -2.65, -2.38, -2.08, -1.5, -0.85, 1.44],
	],
	[
		[-0.7, -0.27, -0.07, 0.14, 0.31, 0.51, 0.77, 1.1, 1.59, 2.49],
		[-1.76, -1.1, -0.79, -0.52, -0.27, 0.06, 0.33, 0.76, 1.29, 2.33],
		[-2.48, -1.79, -1.24, -0.82, -0.37, -0.1, 0.23, 0.55, 0.95, 1.79],
		[-2.81, -2.01, -1.54, -1.12, -0.81, -0.49, -0.2, 0.13, 0.53, 1.32],
		[-3.19, -2.33, -1.81, -1.48, -1.16, -0.87, -0.62, -0.35, 0.11, 0.85],
		[-3.89, -3.09, -2.66, -2.27, -1.94, -1.48, -1.06, -0.64, -0.21, 0.79],
		[-5.04, -4.1, -3.66, -3.27, -2.82, -2.28, -1.9, -1.58, -1.23, -0.55],
	],
	[
		[-0.89, -0.5, -0.27, -0.12, 0.04, 0.16, 0.32, 0.56, 0.95, 1.89],
		[-1.6, -1.1, -0.76, -0.47, -0.17, 0.08, 0.35, 0.66, 0.98, 1.71],
		[-2.3, -1.57, -1.1, -0.73, -0.36, -0.13, 0.12, 0.4, 0.81, 1.32],
		[-2.93, -1.88, -1.34, -0.97, -0.67, -0.4, -0.15, 0.06, 0.38, 1.28],
		[-3.47, -2.38, -1.62, -1.1, -0.84, -0.57, -0.33, -0.13, 0.15, 0.96],
		[-4.17, -3.17, -2.56, -2.01, -1.66, -1.32, -0.97, -0.54, -0.17, 0.43],
		[-5.36, -4.48, -3.81, -3.19, -2.71, -2.24, -1.87, -1.47, -1.13, -0.39],
	],
];
export const HAND_MAN_LEAD = 24;
// (The share u of them who came nearer than this.)
export const handManBy = (till: number, dist: number, u: number): number => {
	const [a, v] = between(MAN_T, till);
	const [b, w] = between(MAN_D, dist);
	const [k, x] = between(Q, u);
	const at = (q: number) => {
		const on = (i: number) =>
			(1 - w) * HAND_MAN[i]![b]![q]! + w * HAND_MAN[i]![b + 1]![q]!;
		return (1 - v) * on(a) + v * on(a + 1);
	};
	return (1 - x) * at(k) + x * at(k + 1);
};

// AND HE RUNS ON WITH IT. The ball handed to him he had no more to go by than
// any man who has caught it: 8 ft/s as he took it, 5 0.6 s later, where NBA men
// go on at 10 and 9. The giver is a screen for him, set or not. So off it, as
// off a screen (screenUse.ts USE_OFF_TAU), he goes as fast as they did, at the
// place among them he came with: HAND_ON[k][q], ft in the next 0.4 s, ON_T[k]
// tenths after he has it, once he is on his dribble (1,500 of them, thrown
// HAND_NEAR ft or less).
const ON_T = [0, 1, 2, 4, 6, 8, 10, 12];
// prettier-ignore
const HAND_ON: readonly (readonly number[])[] = [
	[1.23,2.33,3.08,3.71,4.16,4.56,4.87,5.27,5.62,6.24],
	[1.14,2.11,2.99,3.63,4.1,4.47,4.8,5.15,5.61,6.25],
	[1.04,1.92,2.9,3.52,3.97,4.38,4.73,5.07,5.58,6.27],
	[0.86,1.86,2.64,3.28,3.75,4.23,4.63,5.02,5.52,6.27],
	[0.87,1.79,2.39,3.02,3.51,4.06,4.55,4.99,5.46,6.17],
	[0.76,1.63,2.23,2.76,3.32,3.89,4.39,4.84,5.39,6.19],
	[0.73,1.45,2.03,2.57,3.2,3.68,4.16,4.73,5.32,6.15],
	[0.58,1.24,1.81,2.37,2.95,3.56,4.06,4.58,5.21,6.05],
];
export const HAND_NEAR = 7;
export const HAND_ON_TAU = 8;
// (So much of his place is how he is going as he sets off with it.)
export const HAND_ON_FROM = 0.85;

const onRow = (since: number, q: number): number => {
	const [k, u] = between(ON_T, since);
	return (1 - u) * HAND_ON[k]![q]! + u * HAND_ON[k + 1]![q]!;
};

export const handOnGo = (since: number, z: number): number => {
	const [k, u] = between(Z, z);
	return (1 - u) * onRow(since, k) + u * onRow(since, k + 1);
};

export const handOnPlace = (since: number, ground: number): number =>
	placeIn((q) => onRow(since, q), ground);
