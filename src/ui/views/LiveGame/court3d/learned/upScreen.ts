// THE SCREEN THAT COMES AS HE BRINGS IT UP. One in five NBA men who bring the
// ball up has a mate on his man within two seconds of getting it 38 ft from
// the rim - two in five with the shot 3 to 6 s off: the screener was on his
// way as they came over half court. Ours was picked once the half court had
// begun, set off then, and got there a second late: from the very places our
// men came up to, NBA fives set 12 in 100 trips in those two seconds, ours 7.
// All the ball screens our teams were short of were these.
//
// So whether one comes in the first two seconds, whose and when is settled as
// the half court begins: each mate's odds by how far he is from the man with
// it and how fast the two are coming together, whether he is ahead of him, his
// height among the five, and how long is left for it. (The action planner
// settles the rest, as after a pass: passScreen.ts.)
//
// 2,723 trips of 21 SportVU games of 2015-16, looked at every 0.3 s for as long
// as the man had it with no screen yet: 18,938 looks, a screen within 2 s at 21
// in 100. On games it had not seen (four fifths fitted, the rest asked): of the
// eighth it gave the best odds, 73 in 100, 74 had one; of the three eighths it
// gave the least, 1; and the mate it thought likeliest was the one 93 in 100.
import { between } from "./screenUse.ts";

// (So many times those odds: a third of ours come to nothing on the way, the
// screener too late or the man gone by him. At 2, 12.5 of our trips in 100 from
// 30 ft out and farther have one within 2 s, NBA 12.3; at 1, 10.6. 3 now that
// he comes up all over the floor, farther from the men who set it: at 2 the
// short trips of whole games had 40 ball screens in 100, at 3 42, NBA 55.)
export const UP_SCREEN = 3;
// (Settled at the start: one set by this many tenths on.)
export const UP_SCR_TILL = 20;
// (How far from the rim the ball is, ft: where it was fitted.)
export const UP_SCR_OUT = [21, 41] as const;
// (Logits. How far off he is, ft; how fast they come together, ft/s, and how
// much more that tells from farther off; how much farther from the rim than
// the ball he is, ft; how many of the five are taller.)
const FT = [5, 9, 13, 17, 22, 28, 36];
const MATE = [1.9, 0.99, 0.55, 0.08, -0.68, -2.1, -3.79];
const CLOSING = [-6, 0, 5, 10, 15];
const CLOSE = [-3.28, -1.13, -0.01, 0.85, 0.52];
const CLOSE_FAR = [-2.3, -2.73, -1.25, -0.97, 0.44];
const BEHIND = [-22, -12, -4, 4, 14];
const BACK = [0.28, 0.35, 0.23, -1.59, -2.33];
const RANK = [0.4, 0.2, -0.67, -1.53, -1.46];
// (The man with it: how far from the rim, ft; going at it, ft/s; how long
// till the shot, tenths; and it is his own.)
const OUT_FT = [21, 25, 29, 33, 38];
const OUT = [-1.44, -0.45, -0.72, -0.4, -0.05];
const PACE = [-2, 4, 9, 14];
const GOING = [-0.33, -0.41, -0.76, -1.55];
const LEFT_IN = [15, 25, 40, 60, 85, 120];
const LEFT = [-0.65, -0.13, 0.03, -0.46, -1.04, -0.8];
const HIS_SHOT = 0.5;

const at = (X: number[], Y: number[], x: number): number => {
	const [i, a] = between(X, x);
	return a > 0 ? Y[i]! * (1 - a) + Y[i + 1]! * a : Y[i]!;
};

export type UpMan = {
	out: number;
	going: number;
	left: number;
	shoots: boolean;
};
export type UpMate = {
	ft: number;
	closing: number;
	behind: number;
	taller: number;
};

// (A mate's odds, a logit against no screen at all.)
export const upScreenOdds = (man: UpMan, mate: UpMate): number =>
	at(OUT_FT, OUT, man.out) +
	at(PACE, GOING, man.going) +
	at(LEFT_IN, LEFT, man.left) +
	(man.shoots ? HIS_SHOT : 0) +
	at(FT, MATE, mate.ft) +
	at(CLOSING, CLOSE, mate.closing) +
	Math.min(1, Math.max(-0.3, (mate.ft - 9) / 15)) *
		at(CLOSING, CLOSE_FAR, mate.closing) +
	at(BEHIND, BACK, mate.behind) +
	RANK[mate.taller]!;

// WHEN: tenths on, by how far off he was - the 5th, 15th ... 95th percentiles.
const WHEN_FT = [5.8, 9.4, 12.4, 15.4, 18.3, 21.8, 26.1];
const WHEN = [
	[1, 1, 2, 3, 3, 4, 5, 6, 8, 12],
	[2, 5, 6, 6, 7, 8, 9, 10, 12, 16.8],
	[6, 8, 9, 10, 11, 12, 13, 15, 16, 19],
	[8, 10, 11, 12, 13, 14, 15, 16, 18, 19],
	[10, 12, 13, 14, 15, 16, 17, 18, 19, 20],
	[12, 14, 15, 16, 17, 17, 18, 19, 20, 20],
	[14, 16, 16, 17, 18, 18, 19, 19, 20, 20],
];
export const upScreenWhen = (ft: number, u: number): number => {
	const q = Math.min(9, Math.max(0, u * 10 - 0.5));
	const q0 = Math.min(8, Math.floor(q));
	const row = (k: number) =>
		WHEN[k]![q0]! + (WHEN[k]![q0 + 1]! - WHEN[k]![q0]!) * (q - q0);
	const [i, a] = between(WHEN_FT, ft);
	return Math.round(a > 0 ? row(i) * (1 - a) + row(i + 1) * a : row(i));
};
