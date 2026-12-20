// THE SCREEN USED: the man a ball screen is set for comes into it and goes
// off it at the pace NBA men did. Off the mover alone he came at it at a
// walk and went off it no quicker: over the 0.3 s after the screen was set
// (engine.ts screenSet, the action labeller's geometry) 6.7 ft/s, NBA 10.4;
// 0.3 s before it 5.6, NBA 8.3 - and the screener still 6-8.5 ft from him
// 0.3-1.5 s after (NBA 7-13): a screen stood beside, never come off. The
// mover's step was NBA's for the pace he had; the pace itself was what was
// missing, as the mover sees no more of a screen to come than a hint of it.
// So with the ball, as a screen planned for him comes (the screener this
// far off the defender nearest him) and while one set for him plays, the
// ground he covers over the next 0.4 s is kept between his own draw less
// USE_BAND and more among NBA men at that point of a screen - which way he
// goes still the mover's. Not the man who shoots it at the end of the
// window: his way to his shot is beat.ts's and pullUp.ts's. 4 whole games:
// 7.9 ft/s over the 0.3 s after the set, the handler by the screen 39 ->
// 47 in 100 (NBA 53), the screener rolling 26 -> 30 (50), popping 14 -> 9.5
// (6).
//
// From the trigger the 3D game uses (SCR_ON), 60 SportVU games of 2015-16
// outside the 21 the 3D game is measured against (62,887 tenths after a
// set, 41,597 before one, the man it was for with it through the 0.4 s);
// the 21 held out: within 0.4 ft at every point.

// (How hard he is kept to it; between his draw less and more this; how
// long a draw of his holds.)
export const USE_W = 16;
export const USE_BAND = 0.1;
export const USE_KEEP = 0.97;
// (The percentiles.)
export const USE_Q = [
	0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95,
];
// USE_AFTER[tau][q]: tau tenths after the screen was set, ft covered in the
// next 0.4 s - the USE_Q-th percentiles.
// prettier-ignore
export const USE_AFTER: number[][] = [
	[0.74,1.81,2.73,3.33,3.78,4.2,4.5,4.86,5.26,5.91],
	[0.69,1.87,2.72,3.34,3.8,4.19,4.54,4.88,5.29,5.97],
	[0.71,1.85,2.7,3.33,3.78,4.18,4.54,4.9,5.28,6],
	[0.72,1.82,2.68,3.27,3.74,4.14,4.5,4.89,5.28,6],
	[0.72,1.72,2.59,3.2,3.67,4.09,4.48,4.85,5.3,6],
	[0.72,1.69,2.48,3.07,3.64,4.05,4.44,4.85,5.31,6.05],
	[0.68,1.62,2.33,2.98,3.54,3.98,4.4,4.8,5.32,6.1],
	[0.66,1.57,2.27,2.92,3.46,3.91,4.36,4.79,5.31,6.13],
	[0.63,1.46,2.16,2.8,3.34,3.86,4.3,4.76,5.29,6.15],
	[0.58,1.37,2.06,2.69,3.24,3.76,4.27,4.75,5.31,6.16],
	[0.59,1.34,1.95,2.6,3.16,3.71,4.22,4.74,5.31,6.17],
	[0.56,1.29,1.85,2.45,3.04,3.6,4.16,4.7,5.34,6.21],
	[0.54,1.22,1.78,2.35,2.92,3.51,4.11,4.66,5.33,6.21],
	[0.53,1.14,1.69,2.25,2.83,3.43,4.05,4.66,5.31,6.21],
	[0.52,1.08,1.58,2.09,2.68,3.28,3.95,4.58,5.29,6.18],
	[0.44,1.07,1.49,1.97,2.5,3.17,3.78,4.46,5.24,6.1],
	[0.44,0.97,1.4,1.9,2.42,3.08,3.76,4.43,5.22,6.1],
	[0.42,0.92,1.39,1.87,2.38,3.03,3.7,4.43,5.18,5.98],
	[0.38,0.86,1.39,1.84,2.28,2.88,3.58,4.34,5.06,5.95],
	[0.42,0.83,1.31,1.78,2.22,2.79,3.47,4.21,4.87,5.89],
];
// USE_BEFORE[b][q]: before it is set, the screener USE_KG[b] ft from the
// defender nearest him - ft covered in the next 0.4 s.
export const USE_KG = [1.5, 3.75, 5.25, 6.75, 8.25, 10, 12.5];
export const USE_KG_MAX = 14;
// prettier-ignore
export const USE_BEFORE: number[][] = [
	[0.57,1.28,2.01,2.71,3.33,3.8,4.24,4.64,5.07,5.8],
	[0.57,1.39,2.14,2.8,3.32,3.77,4.17,4.56,4.98,5.68],
	[0.43,1.03,1.58,2.17,2.71,3.23,3.72,4.2,4.74,5.44],
	[0.36,0.87,1.34,1.82,2.36,2.87,3.36,3.92,4.52,5.34],
	[0.35,0.72,1.11,1.54,1.97,2.44,2.99,3.59,4.32,5.15],
	[0.29,0.66,1,1.36,1.74,2.18,2.73,3.34,4.02,5.08],
	[0.22,0.49,0.79,1.11,1.42,1.82,2.26,2.88,3.78,5.05],
];

// (Where u falls among the percentiles: the two either side and how far
// between.)
const qAt = (T: number[], u: number): number => {
	if (u <= USE_Q[0]!) {
		return T[0]!;
	}
	for (let q = 1; q < USE_Q.length; q++) {
		if (u <= USE_Q[q]!) {
			const a = (u - USE_Q[q - 1]!) / (USE_Q[q]! - USE_Q[q - 1]!);
			return T[q - 1]! + (T[q]! - T[q - 1]!) * a;
		}
	}
	return T.at(-1)!;
};

// (Ground covered in 0.4 s at his draw u: tau tenths after the set.)
export const paceAfter = (tau: number, u: number): number =>
	qAt(USE_AFTER[Math.min(USE_AFTER.length - 1, Math.max(0, tau))]!, u);

// (Or before it, the screener kg ft off the defender nearest him.)
export const paceBefore = (kg: number, u: number): number => {
	if (kg <= USE_KG[0]!) {
		return qAt(USE_BEFORE[0]!, u);
	}
	for (let b = 1; b < USE_KG.length; b++) {
		if (kg <= USE_KG[b]!) {
			const a = (kg - USE_KG[b - 1]!) / (USE_KG[b]! - USE_KG[b - 1]!);
			const lo = qAt(USE_BEFORE[b - 1]!, u);
			return lo + (qAt(USE_BEFORE[b]!, u) - lo) * a;
		}
	}
	return qAt(USE_BEFORE.at(-1)!, u);
};
