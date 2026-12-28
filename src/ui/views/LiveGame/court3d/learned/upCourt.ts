import { between } from "./offRoom.ts";

// NOT BACK UP THE FLOOR. Once a man without the ball is up with the play he
// does not go back out toward half court. Ours were out past 44 ft for 0.8 s
// or more 12.8 times in 100 trips, NBA men 2.6, and back over half court 7.3
// to 1.3. Two things took them there. Told to keep off the man with the ball
// (mateRoom.ts, oneNear.ts), off where it goes next (clearOut.ts) or off each
// other (offRoom.ts), all any of it said was how far, not which way: a man out
// behind the ball with it coming back at him went on backing away from it. And
// a man on his way out ran on too far: going 8 ft/s at 31 ft he got a median
// 5.8 ft farther out, NBA men 4.4 - the smoothest way (oneWay.ts) to a place
// back the other way, with seconds to get there, glides on out first.
//
// So a mate off the ball goes no farther up the floor over the next 0.4 s than
// his own draw among NBA men as far out and going as he is (UP), and a run out
// ends where one of theirs did (PEAK), slowing to it. The room asked of him he
// makes to the side. Fitted on 81 SportVU games of 2015-16 (men past 28 ft who
// had been inside 36, the ball up with them).
//
// (Room asked of him cut down to what that leaves, instead: as few out there,
// but two mates near the ball 5.7% of the time, 4.8 before, 5.0 this way.)
//
// (The trips the rest is measured by end as a man steps back over half court,
// so none of it showed there.)

// (How hard he is kept to it; so much over his draw; how much of the draw he
// keeps 0.2 s on; asked of him from this far out, ft from the baseline.)
// (At 48 and 0.1, what else he was told outweighed it once men were held
// steadier (steady.ts): one in 19 trips had a mate past 42 ft for 2 s or more
// with the ball up 5 s, NBA teams one in 87. Now one in 88: eight whole games.)
export const UP_W = 250;
export const UP_BAND = -0.1;
export const UP_KEEP = 0.92;
export const UP_PAST = 30;
// (Held to it as to a circle round a spot this far behind him, ft: as good as
// a line across the floor.)
export const UP_LINE = 500;

// UP[x][v][q]: ft farther up the floor 0.4 s on - x FAR ft from the baseline,
// going up it at PACE ft/s, q every 10th percentile of them (2nd and 98th at the
// ends).
const FAR = [31, 35, 38, 41, 44, 48];
const PACE = [-5, -2, 0, 2, 4.5, 8, 13];
// prettier-ignore
const UP: number[][][] = [
	[
		[-3.5, -2.9, -2.5, -2.3, -2.1, -1.9, -1.8, -1.7, -1.5, -1.2, -0.6],
		[-2.4, -1.6, -1.3, -1.1, -0.9, -0.8, -0.7, -0.6, -0.4, -0.2, 0.3],
		[-1.4, -0.7, -0.4, -0.2, -0.1, 0.0, 0.0, 0.1, 0.2, 0.4, 0.9],
		[-0.8, -0.1, 0.2, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.2, 1.6],
		[0.0, 0.7, 1.0, 1.2, 1.3, 1.5, 1.6, 1.7, 1.8, 2.0, 2.5],
		[1.1, 1.8, 2.1, 2.3, 2.5, 2.6, 2.8, 2.9, 3.1, 3.4, 3.8],
		[2.8, 3.6, 3.9, 4.1, 4.3, 4.4, 4.6, 4.7, 5.0, 5.2, 5.8],
	],
	[
		[-3.4, -2.8, -2.4, -2.2, -2.0, -1.9, -1.8, -1.7, -1.6, -1.3, -0.8],
		[-2.2, -1.6, -1.3, -1.1, -1.0, -0.9, -0.8, -0.7, -0.5, -0.4, 0.0],
		[-1.2, -0.6, -0.4, -0.3, -0.2, -0.1, 0.0, 0.0, 0.1, 0.3, 0.7],
		[-0.7, -0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.8, 0.9, 1.1, 1.5],
		[0.1, 0.7, 1.0, 1.2, 1.3, 1.5, 1.6, 1.7, 1.9, 2.0, 2.5],
		[1.1, 1.8, 2.2, 2.4, 2.6, 2.7, 2.9, 3.0, 3.2, 3.4, 4.0],
		[2.7, 3.5, 3.8, 4.1, 4.3, 4.5, 4.7, 4.9, 5.1, 5.3, 5.8],
	],
	[
		[-3.5, -3.0, -2.7, -2.4, -2.3, -2.1, -2.0, -1.9, -1.8, -1.7, -1.2],
		[-2.3, -1.7, -1.4, -1.2, -1.1, -1.0, -0.9, -0.8, -0.7, -0.5, -0.1],
		[-1.5, -0.8, -0.6, -0.4, -0.3, -0.2, -0.1, 0.0, 0.1, 0.2, 0.5],
		[-0.8, -0.2, 0.1, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 1.0, 1.3],
		[0.1, 0.7, 1.0, 1.2, 1.4, 1.5, 1.6, 1.7, 1.8, 2.0, 2.3],
		[1.0, 1.8, 2.1, 2.4, 2.6, 2.7, 2.8, 3.0, 3.2, 3.4, 3.8],
		[2.4, 3.6, 3.9, 4.2, 4.5, 4.7, 4.8, 5.0, 5.1, 5.4, 5.6],
	],
	[
		[-3.4, -2.9, -2.6, -2.4, -2.2, -2.1, -2.1, -2.0, -1.9, -1.8, -1.5],
		[-2.4, -1.7, -1.4, -1.3, -1.1, -1.1, -1.0, -0.9, -0.8, -0.6, -0.3],
		[-1.7, -0.9, -0.6, -0.5, -0.3, -0.2, -0.1, 0.0, 0.0, 0.1, 0.4],
		[-1.1, -0.3, -0.1, 0.1, 0.3, 0.4, 0.5, 0.6, 0.7, 0.9, 1.2],
		[-0.2, 0.5, 0.8, 1.0, 1.2, 1.3, 1.4, 1.6, 1.7, 1.9, 2.1],
		[0.8, 1.7, 2.0, 2.2, 2.4, 2.6, 2.8, 3.0, 3.1, 3.3, 3.6],
		[2.3, 3.2, 4.1, 4.5, 4.7, 4.7, 4.9, 5.0, 5.1, 5.4, 5.8],
	],
	[
		[-3.3, -2.8, -2.5, -2.3, -2.2, -2.2, -2.1, -2.0, -1.9, -1.8, -1.4],
		[-2.4, -1.7, -1.6, -1.4, -1.3, -1.2, -1.1, -1.0, -0.9, -0.8, -0.3],
		[-1.5, -1.0, -0.8, -0.6, -0.4, -0.2, -0.1, -0.1, 0.0, 0.1, 0.2],
		[-1.1, -0.6, -0.4, -0.2, 0.0, 0.1, 0.3, 0.4, 0.6, 0.8, 1.2],
		[-0.2, 0.3, 0.6, 0.8, 1.0, 1.2, 1.4, 1.6, 1.7, 1.9, 2.1],
		[0.8, 1.5, 1.7, 2.1, 2.3, 2.6, 2.8, 2.9, 3.1, 3.3, 3.6],
		[2.8, 3.6, 4.1, 4.4, 4.5, 4.7, 4.8, 5.0, 5.2, 5.4, 5.7],
	],
	[
		[-3.7, -3.0, -2.7, -2.5, -2.3, -2.2, -2.1, -2.0, -1.9, -1.9, -1.7],
		[-2.8, -2.1, -1.8, -1.7, -1.5, -1.3, -1.2, -1.1, -1.0, -0.8, -0.4],
		[-2.0, -1.5, -1.3, -1.1, -0.9, -0.7, -0.6, -0.4, -0.1, 0.0, 0.3],
		[-1.7, -1.1, -0.8, -0.7, -0.5, -0.3, -0.1, 0.0, 0.2, 0.5, 0.8],
		[-0.5, 0.0, 0.4, 0.6, 0.9, 1.2, 1.5, 1.6, 1.7, 1.8, 1.9],
		[0.6, 1.1, 1.6, 1.9, 2.1, 2.3, 2.5, 2.8, 3.0, 3.2, 3.7],
		[2.7, 3.6, 4.1, 4.3, 4.5, 4.6, 4.8, 4.9, 5.0, 5.2, 5.3],
	],
];

const lookup = (
	table: number[][][],
	[i, a]: [number, number],
	[j, b]: [number, number],
	u: number,
): number => {
	const top = table[0]![0]!.length - 1;
	const q = Math.min(top, Math.max(0, u * top));
	const k = Math.min(top - 1, Math.floor(q));
	const at = (r: number[]) => r[k]! + (r[k + 1]! - r[k]!) * (q - k);
	const row = (r: number[][]) => at(r[j]!) * (1 - b) + at(r[j + 1]!) * b;
	return row(table[i]!) * (1 - a) + row(table[i + 1]!) * a;
};

// How much farther up the floor he may be 0.4 s on, ft, at draw u (0 to 1).
export const upCourt = (x: number, pace: number, u: number): number =>
	lookup(UP, between(FAR, x), between(PACE, pace), u);

// HOW FAR OUT A RUN TAKES HIM. PEAK[x][v][q]: the farthest out he got in the
// next 3 s, ft from where he was - x RUN_FAR ft from the baseline, going up it at
// RUN_PACE ft/s, q as in UP.
const RUN_FAR = [31, 35, 38, 41, 44];
const RUN_PACE = [2, 4.5, 8, 13];
// prettier-ignore
const PEAK: number[][][] = [
	[
		[0.0, 0.1, 0.3, 0.5, 0.9, 1.3, 1.8, 2.5, 3.5, 5.3, 10.1],
		[0.2, 0.6, 1.1, 1.6, 2.2, 2.7, 3.4, 4.3, 5.6, 8.0, 13.0],
		[0.9, 1.7, 2.4, 3.0, 3.7, 4.4, 5.2, 6.3, 7.8, 10.5, 16.4],
		[2.3, 3.7, 4.8, 5.6, 6.4, 7.3, 8.3, 9.4, 10.9, 13.5, 23.3],
	],
	[
		[0.0, 0.1, 0.2, 0.4, 0.6, 0.9, 1.3, 1.9, 2.8, 4.7, 9.0],
		[0.2, 0.6, 1.1, 1.5, 2.0, 2.7, 3.4, 4.4, 5.8, 7.8, 12.0],
		[0.9, 1.7, 2.4, 3.1, 3.9, 4.7, 5.7, 6.8, 8.1, 10.9, 17.7],
		[2.3, 3.8, 5.0, 5.8, 6.4, 7.2, 8.3, 9.9, 12.4, 16.5, 25.6],
	],
	[
		[0.0, 0.1, 0.1, 0.3, 0.5, 0.7, 1.1, 1.6, 2.4, 4.2, 8.7],
		[0.2, 0.6, 1.1, 1.6, 2.1, 2.8, 3.5, 4.3, 5.4, 7.4, 12.2],
		[0.9, 1.7, 2.4, 3.1, 3.7, 4.4, 5.1, 6.1, 7.6, 10.1, 18.9],
		[1.8, 3.6, 4.7, 5.5, 6.5, 7.9, 9.5, 11.4, 14.5, 19.0, 26.9],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.4, 0.5, 0.8, 1.2, 2.0, 3.5, 7.7],
		[0.2, 0.5, 0.8, 1.2, 1.6, 2.1, 2.8, 3.6, 4.8, 6.6, 10.7],
		[0.8, 1.5, 2.1, 2.7, 3.4, 4.2, 5.1, 6.1, 7.5, 11.1, 19.5],
		[1.8, 3.3, 5.3, 6.9, 7.9, 8.9, 10.2, 12.6, 15.3, 18.8, 32.3],
	],
	[
		[0.0, 0.0, 0.0, 0.1, 0.2, 0.3, 0.5, 0.9, 1.6, 2.8, 8.5],
		[0.2, 0.4, 0.7, 1.0, 1.5, 2.1, 2.8, 3.5, 4.5, 6.1, 12.7],
		[0.6, 1.3, 1.9, 2.6, 3.3, 4.0, 4.8, 6.1, 8.2, 12.9, 19.9],
		[2.4, 4.1, 5.3, 6.6, 7.6, 10.0, 11.4, 12.9, 14.9, 17.7, 31.0],
	],
];

// (He is out on one from this pace, and through with it under this one, ft/s.)
export const RUN_UP = 2;
export const RUN_DONE = 0.5;
// (The hardest he is asked to stop, ft/s/s.)
const STOPS = 15;

// How much farther out his run takes him, ft, at draw u (0 to 1).

export const runTo = (x: number, pace: number, u: number): number =>
	lookup(PEAK, between(RUN_FAR, x), between(RUN_PACE, pace), u);

// How far on he is 0.4 s on, slowing evenly from `pace` ft/s
// (over 0) to stop `left` ft on.
export const slowTo = (pace: number, left: number): number => {
	const by = Math.min(STOPS, (pace * pace) / 2 / Math.max(0.01, left));
	return pace <= 0.4 * by ? (pace * pace) / 2 / by : 0.4 * pace - 0.08 * by;
};

// AND THE MAN WITH THE BALL. He went back out more than 6 ft in one spell with
// it 35 times in 100 trips, NBA men 18.8 (eight whole games): where he was laid to
// throw it from was farther out than they threw it (throwFrom.ts), what he was
// told while a screen came for him kept him from going in and nothing from going
// out (awaitScreen.ts), and once he was going out he went on. So he goes no
// farther out either than his draw among theirs (UP_BALL, PEAK_BALL: as above, by
// HIS_FAR and RUN_HIS_FAR), and past HIS_IN_PAST in no faster than it. Kept from
// going out alone, he went in: drives 31 in 100 trips, NBA men 26, and kick-outs
// 24 to 18. Now 21 times, drives 27.
export const HIS_W = 1200;
export const HIS_BAND = 0.2;
export const HIS_PAST = 6;
export const HIS_IN_W = 400;
export const HIS_IN_PAST = 18;
// (Not the man who is to shoot it: held from going in till so many tenths
// before he does, and from going out till so many. Held out of his last second
// too, he missed his spot, and 1 play in 25 had to be made again.)
export const HIS_IN_TILL = 30;
export const HIS_SHOT = 10;
// (Nor one who brought it up from this far from the rim, ft, while he has it
// yet: with these on him he crossed 28 ft from it going 2.7 ft/s out from the
// middle, without 4.3, NBA men 5.5; and went back out 6 ft 1 time in 100, now 5,
// NBA men 4.)
export const BROUGHT_UP = 28;
const HIS_FAR = [10, 17, 22, 27, 32, 37, 42];
// prettier-ignore
const UP_BALL: number[][][] = [
	[
		[-3.0, -2.4, -2.0, -1.7, -1.4, -1.2, -1.0, -0.8, -0.5, -0.1, 0.7],
		[-2.1, -1.5, -1.1, -0.9, -0.7, -0.5, -0.4, -0.3, -0.1, 0.3, 0.9],
		[-1.3, -0.6, -0.4, -0.2, -0.1, 0.0, 0.1, 0.2, 0.4, 0.7, 1.4],
		[-0.9, -0.2, 0.1, 0.3, 0.5, 0.6, 0.8, 0.9, 1.2, 1.6, 2.4],
		[-0.3, 0.4, 0.8, 1.0, 1.2, 1.5, 1.7, 2.0, 2.3, 2.7, 3.3],
		[0.9, 1.6, 2.0, 2.4, 2.7, 2.9, 3.2, 3.4, 3.7, 4.0, 4.5],
		[2.8, 3.9, 4.3, 4.6, 4.8, 4.9, 5.1, 5.3, 5.4, 5.7, 6.1],
	],
	[
		[-3.7, -3.1, -2.6, -2.2, -1.9, -1.6, -1.3, -1.0, -0.7, -0.3, 0.3],
		[-2.6, -1.8, -1.2, -0.9, -0.7, -0.6, -0.4, -0.2, 0.0, 0.4, 1.1],
		[-1.7, -0.8, -0.4, -0.2, -0.1, 0.0, 0.1, 0.2, 0.4, 0.8, 1.5],
		[-1.2, -0.3, 0.0, 0.2, 0.4, 0.6, 0.8, 1.0, 1.3, 1.6, 2.3],
		[-0.4, 0.4, 0.7, 1.0, 1.2, 1.5, 1.7, 1.9, 2.2, 2.5, 3.1],
		[1.0, 1.6, 1.9, 2.2, 2.5, 2.7, 3.0, 3.2, 3.4, 3.7, 4.2],
		[2.8, 3.5, 3.9, 4.2, 4.4, 4.5, 4.7, 5.0, 5.2, 5.4, 5.9],
	],
	[
		[-3.9, -3.4, -2.9, -2.5, -2.1, -1.7, -1.5, -1.2, -0.9, -0.5, 0.2],
		[-2.8, -2.0, -1.4, -1.0, -0.7, -0.6, -0.4, -0.3, -0.1, 0.3, 0.9],
		[-1.8, -0.8, -0.4, -0.2, -0.1, 0.0, 0.1, 0.2, 0.3, 0.6, 1.3],
		[-1.3, -0.3, 0.0, 0.2, 0.4, 0.5, 0.6, 0.8, 1.1, 1.4, 2.0],
		[-0.5, 0.3, 0.6, 0.8, 1.0, 1.2, 1.4, 1.7, 1.9, 2.3, 2.8],
		[0.7, 1.3, 1.7, 1.9, 2.1, 2.3, 2.5, 2.8, 3.0, 3.3, 3.8],
		[2.8, 3.3, 3.7, 3.9, 4.0, 4.2, 4.4, 4.6, 4.8, 5.1, 5.7],
	],
	[
		[-4.0, -3.5, -3.1, -2.7, -2.3, -2.0, -1.7, -1.4, -1.1, -0.7, 0.0],
		[-2.8, -2.1, -1.5, -1.1, -0.9, -0.7, -0.5, -0.4, -0.2, 0.1, 0.7],
		[-1.8, -0.8, -0.4, -0.3, -0.1, -0.1, 0.0, 0.1, 0.3, 0.5, 1.1],
		[-1.3, -0.4, -0.1, 0.1, 0.3, 0.4, 0.6, 0.7, 0.9, 1.3, 1.8],
		[-0.4, 0.2, 0.6, 0.8, 1.0, 1.1, 1.3, 1.5, 1.8, 2.1, 2.6],
		[0.8, 1.4, 1.7, 1.9, 2.1, 2.3, 2.4, 2.6, 2.9, 3.1, 3.6],
		[2.7, 3.3, 3.6, 3.7, 3.9, 4.1, 4.2, 4.4, 4.6, 4.9, 5.5],
	],
	[
		[-3.9, -3.3, -2.9, -2.6, -2.2, -2.0, -1.8, -1.6, -1.3, -1.0, -0.4],
		[-2.7, -1.9, -1.5, -1.2, -1.0, -0.8, -0.7, -0.5, -0.4, -0.2, 0.4],
		[-1.7, -0.8, -0.5, -0.3, -0.2, -0.1, 0.0, 0.1, 0.2, 0.3, 0.8],
		[-1.2, -0.4, -0.1, 0.1, 0.3, 0.4, 0.5, 0.7, 0.8, 1.1, 1.6],
		[-0.3, 0.3, 0.6, 0.8, 0.9, 1.1, 1.3, 1.4, 1.6, 1.9, 2.3],
		[0.8, 1.4, 1.7, 1.8, 2.0, 2.1, 2.3, 2.4, 2.6, 2.9, 3.4],
		[2.7, 3.2, 3.5, 3.6, 3.8, 3.9, 4.1, 4.3, 4.5, 4.7, 5.3],
	],
	[
		[-3.6, -3.1, -2.6, -2.3, -2.1, -1.9, -1.8, -1.7, -1.5, -1.2, -0.7],
		[-2.3, -1.6, -1.3, -1.1, -0.9, -0.8, -0.7, -0.6, -0.5, -0.3, 0.1],
		[-1.4, -0.7, -0.4, -0.3, -0.2, -0.1, 0.0, 0.0, 0.1, 0.2, 0.6],
		[-1.0, -0.3, 0.0, 0.1, 0.3, 0.4, 0.5, 0.6, 0.8, 1.0, 1.4],
		[-0.3, 0.4, 0.6, 0.8, 0.9, 1.1, 1.3, 1.4, 1.6, 1.8, 2.2],
		[0.8, 1.4, 1.6, 1.8, 1.9, 2.0, 2.2, 2.3, 2.5, 2.7, 3.1],
		[2.3, 3.1, 3.4, 3.5, 3.6, 3.8, 4.0, 4.1, 4.3, 4.9, 5.3],
	],
	[
		[-3.8, -3.3, -3.0, -2.8, -2.5, -2.3, -2.2, -2.0, -1.8, -1.5, -1.0],
		[-2.3, -1.7, -1.4, -1.2, -1.1, -1.0, -0.9, -0.8, -0.7, -0.5, -0.2],
		[-1.1, -0.6, -0.4, -0.2, -0.2, -0.1, 0.0, 0.0, 0.0, 0.1, 0.4],
		[-0.8, -0.2, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 1.1],
		[-0.5, 0.2, 0.5, 0.7, 0.9, 1.0, 1.1, 1.2, 1.4, 1.5, 1.9],
		[0.4, 1.0, 1.2, 1.5, 1.7, 1.8, 2.0, 2.1, 2.3, 2.6, 3.4],
		[2.8, 3.1, 3.5, 3.8, 4.2, 4.8, 5.0, 5.2, 5.2, 5.3, 6.2],
	],
];
const RUN_HIS_FAR = [17, 22, 27, 32, 37, 42];
// prettier-ignore
const PEAK_BALL: number[][][] = [
	[
		[0.0, 0.0, 0.1, 0.2, 0.4, 0.7, 1.2, 1.9, 3.2, 6.5, 12.1],
		[0.0, 0.3, 0.6, 0.9, 1.4, 2.0, 2.9, 4.0, 5.6, 8.7, 15.6],
		[0.0, 1.1, 1.8, 2.5, 3.2, 4.0, 5.1, 6.6, 8.5, 11.5, 17.7],
		[0.0, 2.4, 3.7, 4.7, 5.5, 6.7, 7.8, 9.2, 10.7, 14.8, 22.0],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.4, 0.6, 1.0, 1.5, 2.5, 4.6, 10.2],
		[0.0, 0.3, 0.5, 0.9, 1.2, 1.7, 2.3, 3.1, 4.4, 7.0, 12.1],
		[0.0, 0.9, 1.5, 2.0, 2.6, 3.2, 3.9, 5.0, 6.5, 8.9, 14.2],
		[0.0, 2.3, 3.4, 4.3, 5.0, 5.8, 6.8, 8.1, 10.1, 13.4, 18.6],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.3, 0.5, 0.8, 1.2, 1.9, 3.5, 8.1],
		[0.0, 0.3, 0.5, 0.8, 1.1, 1.5, 2.0, 2.7, 3.8, 5.9, 10.1],
		[0.0, 0.9, 1.5, 1.9, 2.4, 2.9, 3.6, 4.5, 5.7, 7.7, 12.5],
		[0.9, 2.4, 3.3, 4.0, 4.8, 5.7, 6.7, 7.8, 9.5, 11.9, 16.1],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.3, 0.4, 0.6, 1.0, 1.6, 3.1, 6.8],
		[0.0, 0.3, 0.5, 0.7, 1.0, 1.3, 1.7, 2.3, 3.2, 5.1, 8.8],
		[0.4, 1.0, 1.5, 1.9, 2.2, 2.7, 3.2, 3.9, 4.9, 6.7, 10.1],
		[0.9, 2.7, 3.5, 4.1, 4.7, 5.3, 6.0, 6.8, 8.0, 9.9, 12.5],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.3, 0.4, 0.6, 1.0, 1.6, 2.7, 5.2],
		[0.1, 0.3, 0.6, 0.8, 1.0, 1.3, 1.7, 2.3, 3.1, 4.5, 6.7],
		[0.5, 1.0, 1.4, 1.7, 2.1, 2.4, 2.8, 3.3, 4.0, 5.1, 7.4],
		[1.0, 2.4, 3.0, 3.5, 4.0, 4.4, 4.9, 5.3, 6.1, 7.1, 9.4],
	],
	[
		[0.0, 0.0, 0.1, 0.2, 0.3, 0.5, 0.6, 0.9, 1.3, 1.9, 3.2],
		[0.0, 0.3, 0.5, 0.6, 0.8, 1.0, 1.3, 1.7, 2.1, 2.8, 4.2],
		[0.0, 0.6, 0.9, 1.2, 1.5, 1.7, 2.0, 2.4, 2.8, 3.5, 4.4],
		[1.1, 2.0, 2.3, 2.4, 2.7, 3.5, 3.9, 4.2, 4.5, 5.5, 7.7],
	],
];
export const upWithIt = (x: number, pace: number, u: number): number =>
	lookup(UP_BALL, between(HIS_FAR, x), between(PACE, pace), u);
export const runWithIt = (x: number, pace: number, u: number): number =>
	lookup(PEAK_BALL, between(RUN_HIS_FAR, x), between(RUN_PACE, pace), u);
