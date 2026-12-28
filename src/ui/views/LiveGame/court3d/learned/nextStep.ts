// HIS NEXT STEP, his own draw among NBA men: how fast the man with the ball
// goes over his next 0.2 s, and which way, from how he is going and how that
// is changing.
//
// An NBA man with it and a man on him goes hard one way across him and back
// the other (3 ft/s and more each way) 5.3 times a minute: his crossovers,
// his spins, his steps back over. Ours did it 1.7 times, and so his man hardly
// ever had to shift - when he did, he was shifted as far as theirs. What kept
// him from it: goOn.ts lets him no farther from the way he is going than a
// draw of his, and what set his pace knew he was slowing but not that he was
// slowing to come back the other way. A man who had braked was held to a
// stop, or sent on the way he had been going.
//
// 0.2 s at a time - as often as he decides - NBA men went on as they were,
// and on with nearly three quarters of the change they were making, and what
// was left told little of what was left the next 0.2 s (0.12 of how far, 0.09 of
// which way). Which way, where his man was said no more of (1.1384 ft/s of the
// spread across left with it, 1.1474 without). So a crossover, a brake, a burst
// and a step back are one thing: steps like these one after the other, each
// taken from where the last has left him, no two the same.
//
// But what little the rest told, it told every step, and it adds up: with no
// mate by his man he went 0.19 ft/s slower each 0.2 s than he was likeliest
// to, in the lane 0.5. (Left out, 30 in 100 of men went over 10 ft/s 6 s on,
// where NBA men with no mate by them did for 10 to 15.)
//
// How far and which way are drawn one after the other, not across and in: a
// man nearly still mostly stays so, and one going hard hardly turns. (Drawn
// across and in, of men under 2 ft/s 28 in 100 were a second on; so, 40;
// NBA men, 47.)
//
// Fitted on 60 SportVU games of 2015-16 (men on their dribble - with it in
// their hands inHand.ts has them - inside 33 ft, set half
// court), 21 more held out: as many of theirs under each share of ours as
// there should be, within 1.5 in 100.
//
// 8 games' plays staged again, twice over, before -> now (NBA), a minute with
// it: hard cuts across his man 1.7 -> 5.3 (5.3), from a stand to 10 ft/s
// within a second 2.5 -> 2.8 (2.9), from 10 to a stand 1.6 -> 2.2 (1.8); out
// over a line 0.8 -> 0.3% of the time. But under 2 ft/s with no screen near
// 24 -> 19% (25), and out and straight back 1.8 -> 2.6 times in 10 minutes
// (1.3).

import { roundHim } from "./roundHim.ts";

// (How hard he is kept to it, and to within so much of it, ft; so many tenths
// on; and turned so far in those, how much farther he may have turned by the
// end of the move, 0.4 s on: goOn.ts.)
export const STEP_W = 1600;
export const STEP_NEAR = 0.02;
export const STEP_ON = 2;
export const STEP_TURN = 4;
// (And a defender's own step keeps so much of how he was going: a net's goes at
// once where it should, legs do not. Seeing it sooner (reads.ts) had them push
// off hard 16.4% of the time, as they did 15.7 and with this 15.0; NBA 10.8.)
export const LEGS_KEEP = 0.2;
// (The moves he knows are a fixed set of them, the nearest to a step of his
// 0.05 ft off it and more: a quarter of a foot a second, and going on with it
// a man at a stand never quite stood. So the one he makes is put right to his
// step, by so much at most, ft. They lie thinner the faster he goes: put right by
// .15 at most, at 10 ft/s and more he fell .3 to .8 ft/s short of every step he
// took, and the next went on from there. He was over 10 ft/s 15 to 22 ft from
// the rim 24 times in 100, NBA men 29, and turned 60 degrees 6 times a minute,
// NBA men 8.)
export const STEP_PUT = 0.45;

// (How much of a draw of how far is left for the next: a man on his way
// somewhere, or waiting for something, knows it, and this does not.)
export const STEP_KEEP = 0.2;

// How he has gone, ft/s, over each of his last four 0.2 s, the last first:
// across (either way - its sign is the side) and in at the rim. How far he is
// from the rim, ft; how far off the nearest of theirs is, and the mate nearest
// that man, from that man.
export type HandlerStep = {
	went: [number, number][];
	r: number;
	far: number;
	mate: number;
	// (And how long he still has it, s, and how far it is from here to where he
	// lets it go, ft: across and in, as above. None, nowhere he has to be.)
	left: number;
	to?: [number, number];
	// (He throws it from there, or shoots it: THROW_NEAR.)
	throws?: boolean;
	// (The nearest of theirs from him, across and in, ft: roundHim.ts.)
	man?: [number, number];
	// (Off a hold: so many tenths since he set off - inHand.ts. Unsaid, long.)
	off?: number;
};

// The likeliest, fitted (see above): what he keeps of how he goes, his pace
// KEPT_PACE[p] ft/s, so long before he lets it go, KEPT_AT[l] s - a man at a
// walk or a jog slows, one on the run stays on it, and least of all with a
// while to go yet. (Kept alike at every pace, ours crept in a little at each
// step and were 2 ft nearer the rim than NBA men 2 s on.)
const KEPT_AT = [0.3, 1, 2, 3.5, 6];
const KEPT_PACE = [1.5, 4, 7, 10, 15];
const STEP_KEPT = [
	[0.892, 0.915, 0.907, 0.894, 0.87],
	[0.868, 0.896, 0.918, 0.936, 0.935],
	[0.898, 0.95, 0.969, 0.972, 0.964],
	[0.894, 0.939, 0.95, 0.959, 0.97],
	[0.831, 0.919, 0.925, 0.942, 0.967],
];
// (Going in, so much more or less of that part of it, IN_FT[r] ft from the
// rim: with 2 s and more to go he brakes there, not on in to wait under it.)
const IN_FT = [8, 13, 18, 24, 32];
const IN_KEPT = [
	[-0.02, -0.024, -0.032, -0.057, -0.034],
	[-0.045, -0.018, -0.013, -0.002, -0.053],
	[-0.066, -0.044, -0.024, -0.013, -0.058],
	[-0.054, -0.08, -0.081, -0.023, -0.038],
	[0.025, -0.052, -0.068, -0.026, -0.032],
];
// And how it is changing (to 9 either way), and that times his pace / 10; and
// how it was the 0.2 s before that, and before that. In at the rim, his pace
// / 10 too. (And STEP_GO_TO, STEP_RIM.)
const CHANGE_ACROSS = [0.514, -0.125, 0.146, -0.213];
const CHANGE_INTO = [0.368, 0.02, 0.136, -0.202, 0.297];

// How far, ft/s: at a stand; for the pace of the likeliest, his own, how much
// he is changing, and the first times the last / 10; and for what is over each
// of these, of the first,
const PACE_ON = [0.219, 0.614, 0.13, 0.143, -0.074];
const LIKELY_KNOTS = [1, 2, 4, 8, 12];
const LIKELY_ON = [0.263, 0.09, 0.104, -0.023, -0.03];
// of his own,
const OWN_KNOTS = [2, 5, 9];
const OWN_ON = [-0.144, -0.053, 0.056];
// and of how much he is changing.
const TURN_KNOTS = [1.5, 4];
const TURN_ON = [-0.095, -0.039];

// For where he is, at all and by the likeliest (to 12) / 10: under 10 ft from
// the rim, 14, 18, 22;
const RIM_FT = [10, 14, 18, 22];
const RIM_ON = [
	[-0.029, -0.027],
	[0.007, -0.07],
	[0.054, -0.089],
	[0.046, -0.091],
];
// a mate under 8 ft off his man, or none in 12; and his man under 2.5 ft off
// him.
const MATE_ON = [
	[0.116, -0.028],
	[-0.021, -0.028],
];
const MAN_ON = [0.032, -0.041];

// WHERE HE IS GOING WITH IT. A man with the ball is on his way to where he
// lets it go: his shot, or the spot he throws it from. NBA men who caught it,
// drove and kicked it within 2 s of the catch - a third of all who threw into
// a catch and shoot that soon threw it from inside 16 ft - went straight
// there from the catch. Ours took steps like theirs one after the other with
// nowhere to be: those men threw it from outside, 7 in 100 from inside 16 ft,
// and 1 in 100 had driven to 10 ft (NBA 13). Told only how long he still had
// it (as he was before), he stayed out as long as the average man, which no
// man is: some wait and go, most throw it from where they are.
//
// So how far he is off it says how he goes, the sooner he lets it go the
// more. MISS is what is left between how he goes and how he would have to
// go from now on to be there as he lets it go (ft/s, a vector): his next
// step turns that much toward making it up, STEP_GO_TO[l][m] ft/s, so long
// still in his hands, LEFT_AT[l] s, so much to make up, MISS_FT[m] ft/s.
// Early he does little about it, in the last half second the most. The same for a pass and a shot, across and in: one table, fitted
// on 97 SportVU games of 2015-16 (718,730 steps). On the 16 held out what is
// left over of a step half a second before is 0.6 of what it was, 0.9 at 2 s.
// (Off a screen as anywhere: it says how they went from there as well.)
const LEFT_AT = [0.2, 0.4, 0.7, 1.1, 1.6, 2.3, 3.2, 4.5, 7];
const MISS_FT = [0, 1.5, 3, 5, 8, 12, 18, 26];
const STEP_GO_TO = [
	[0, 0.78, 1.67, 2.93, 3.75, 3.79, 3.35, 2.71],
	[0, 0.58, 1.15, 2.08, 3.13, 3.34, 2.97, 2.34],
	[0, 0.39, 0.76, 1.32, 2.32, 2.82, 2.6, 2.06],
	[0, 0.22, 0.46, 0.81, 1.47, 2.17, 2.18, 1.88],
	[0, 0.15, 0.31, 0.52, 0.87, 1.4, 1.67, 1.7],
	[0, 0.12, 0.2, 0.28, 0.42, 0.75, 1.15, 1.46],
	[0, 0.05, 0.06, 0.08, 0.12, 0.35, 0.75, 1.15],
	[0, 0, -0.03, -0.07, -0.06, 0.1, 0.45, 0.81],
	[0, -0.06, -0.12, -0.22, -0.21, -0, 0.24, 0.47],
];
// (And toward it by how fast he has to go to be there in time, MISS_FT too:
// so far to go yet, they waited and then went.)
const STEP_NEED = [
	[0, 0.28, 0.33, 0.43, 0.83, 1.48, 2.12, 2.6],
	[0, 0.2, 0.36, 0.55, 0.88, 1.44, 1.97, 2.14],
	[0, 0.2, 0.41, 0.66, 0.96, 1.34, 1.74, 1.77],
	[0, 0.23, 0.48, 0.81, 1.15, 1.28, 1.5, 1.55],
	[0, 0.21, 0.42, 0.73, 1.08, 1.27, 1.44, 1.48],
	[0, 0.21, 0.39, 0.59, 0.82, 1.15, 1.36, 1.44],
	[0, 0.22, 0.35, 0.43, 0.56, 0.95, 1.17, 1.31],
	[0, 0.21, 0.32, 0.38, 0.49, 0.72, 0.92, 1.08],
	[0, 0.21, 0.29, 0.41, 0.48, 0.55, 0.66, 0.81],
];
// THROWN FROM ABOUT THERE. A shot is taken from its spot. A man throwing it
// lets it go in his stride when the man he throws it to is open, near where he
// was on his way to, not on it: told NBA men's to within 3 ft, not to the
// inch, THROW_NEAR[l] of the above is what told how they went, so long before
// they let it go, LEFT_AT[l] s. (Held to the inch, ours put the last of it
// right by braking and cutting back in the last second: at 7 ft/s and more, 1
// in 10 were 2.6 ft and more off where going on would have had them 0.4 s on;
// NBA men throwing it, 1.7.)
const THROW_NEAR = [0.04, 0.15, 0.37, 0.71, 0.93, 1, 1, 1, 1];
// (And in at the rim, ft/s, by how far from it he is, ft: one going nowhere
// drifts out, a little.)
const LEFT_FT = [10, 14, 18, 22, 26, 30, 34, 38, 42, 48];
const STEP_RIM = [
	-0.06, -0.04, -0.12, -0.15, -0.16, -0.14, -0.14, -0.18, -0.13, -0.13,
];
// AND HE WAITS FOR IT. Even so he was a little too eager, and it added up: told
// he is to let it go under the rim in 4 s he went in 0.25 ft/s more each 0.2 s
// than NBA men who did, crept to 20 ft and went from there at 9 ft/s, where
// they stood at 27 ft till 2 s before and went at 13. So in at the rim, ft/s,
// so much more or less: letting it go TO_FT ft from the rim, in TO_LEFT s. And
// a man throwing it goes on in as he does, more than one who shoots it:
// THROWN_IN. (59,129 steps of the 2,102 trips; nothing over .04 left after.)
const TO_FT = [4, 11, 16.5, 21.5, 26.5, 32];
const TO_LEFT = [0.35, 1, 1.65, 2.5, 3.7, 6];
const TO_IN = [
	[-0.04, -0.15, -0.04, -0.03, 0.01, 0.02],
	[0.08, 0.2, 0.06, -0.04, 0, -0.09],
	[-0.11, 0.06, 0.01, 0, -0.02, -0.02],
	[-0.28, 0.03, 0.04, -0.04, -0.01, 0.01],
	[-0.36, 0.07, 0, 0.08, 0.11, -0.05],
	[-0.21, -0.02, -0.05, -0.03, 0.01, -0.03],
];
const THROWN_IN = [0.34, 0.02, 0, 0, 0, 0];

// STEP_FAR[k][a][q]: him likeliest to go STEP_LIKELY[k] ft/s, his going lately
// changed by STEP_CHANGE[a] ft/s, how fast NBA men went, in 100 of that, at
// STEP_Q[q] of them.
const STEP_Q = [0.01, 0.04, 0.1, 0.2, 0.35, 0.5, 0.65, 0.8, 0.9, 0.96, 0.99];
const STEP_LIKELY = [0.6, 1.2, 2, 3, 4.5, 6.5, 9, 12, 15];
const STEP_CHANGE = [0.6, 1.6, 3, 5, 8];
// prettier-ignore
const STEP_FAR = [
	[
		[8, 17, 31, 44, 64, 82, 102, 132, 165, 209, 277],
		[9, 21, 34, 51, 72, 93, 118, 152, 194, 255, 352],
		[11, 22, 34, 50, 72, 97, 125, 167, 222, 292, 425],
		[16, 27, 36, 55, 79, 101, 128, 172, 225, 276, 450],
		[21, 45, 56, 74, 101, 110, 124, 174, 243, 356, 356],
	],
	[
		[17, 35, 51, 67, 85, 99, 114, 132, 155, 184, 228],
		[17, 30, 44, 61, 80, 95, 110, 133, 158, 195, 251],
		[13, 28, 41, 58, 76, 93, 111, 137, 168, 208, 268],
		[12, 24, 39, 56, 75, 93, 111, 139, 172, 217, 275],
		[10, 23, 43, 59, 81, 101, 123, 150, 183, 233, 293],
	],
	[
		[31, 56, 69, 83, 94, 102, 113, 125, 138, 155, 187],
		[30, 48, 63, 75, 88, 98, 109, 123, 140, 162, 199],
		[20, 37, 54, 69, 84, 96, 108, 125, 145, 171, 205],
		[18, 34, 50, 67, 83, 96, 109, 127, 147, 175, 214],
		[15, 31, 47, 64, 82, 99, 115, 135, 155, 185, 230],
	],
	[
		[60, 73, 82, 90, 97, 102, 108, 116, 124, 134, 149],
		[45, 63, 75, 85, 94, 101, 108, 117, 127, 142, 162],
		[34, 53, 66, 78, 89, 98, 107, 119, 133, 150, 172],
		[29, 48, 63, 76, 89, 99, 108, 121, 135, 152, 179],
		[25, 42, 58, 72, 86, 98, 110, 124, 140, 162, 187],
	],
	[
		[71, 80, 86, 91, 97, 101, 105, 110, 115, 123, 134],
		[62, 75, 83, 90, 95, 100, 105, 111, 118, 128, 141],
		[51, 66, 77, 86, 94, 100, 106, 114, 125, 136, 152],
		[44, 61, 73, 83, 92, 100, 107, 116, 126, 138, 153],
		[43, 58, 70, 80, 90, 98, 107, 117, 129, 141, 159],
	],
	[
		[74, 82, 87, 91, 96, 99, 102, 105, 110, 114, 123],
		[69, 80, 86, 91, 95, 99, 103, 107, 113, 120, 129],
		[63, 76, 84, 90, 95, 100, 104, 110, 116, 124, 135],
		[59, 72, 81, 89, 95, 101, 106, 112, 118, 126, 138],
		[53, 69, 79, 86, 94, 100, 106, 113, 120, 128, 140],
	],
	[
		[77, 84, 90, 93, 96, 99, 101, 104, 107, 112, 116],
		[76, 84, 89, 93, 97, 99, 102, 105, 109, 114, 121],
		[72, 82, 88, 93, 97, 100, 103, 107, 112, 117, 126],
		[71, 82, 88, 93, 97, 101, 104, 108, 113, 119, 127],
		[66, 79, 87, 92, 97, 101, 104, 109, 114, 120, 127],
	],
	[
		[79, 88, 92, 95, 97, 99, 100, 103, 105, 108, 114],
		[82, 88, 91, 94, 97, 99, 101, 104, 106, 110, 115],
		[79, 87, 92, 95, 98, 100, 102, 105, 108, 112, 118],
		[80, 88, 92, 95, 98, 100, 103, 106, 109, 113, 119],
		[77, 86, 91, 94, 98, 100, 102, 105, 109, 113, 119],
	],
	[
		[85, 91, 95, 96, 98, 100, 100, 103, 105, 107, 108],
		[86, 90, 93, 95, 98, 100, 101, 103, 106, 109, 113],
		[83, 90, 93, 96, 98, 100, 102, 104, 107, 110, 114],
		[84, 90, 93, 96, 98, 100, 102, 105, 107, 110, 115],
		[81, 89, 93, 96, 98, 100, 102, 104, 107, 110, 115],
	],
];
// STEP_WAY[k][a][q]: him likeliest to go STEP_AS[k] ft/s and going STEP_GO[a],
// how far off that way they went, radians / 100: less than 0, less across.
const STEP_AS = [0.4, 1, 2, 4, 7, 12];
const STEP_GO = [0.4, 1, 2, 4, 7, 12];
// prettier-ignore
const STEP_WAY = [
	[
		[-293, -235, -161, -93, -40, -7, 26, 77, 157, 237, 303],
		[-281, -202, -138, -85, -37, -4, 26, 70, 130, 218, 289],
		[-292, -220, -159, -98, -44, -2, 40, 82, 154, 207, 283],
		[-287, -271, -210, -116, -16, 4, 37, 109, 267, 267, 267],
		[-271, -154, -72, -72, -72, -72, -72, -72, 37, 154, 201],
		[-125, -50, -23, -11, -4, 0, 5, 12, 23, 45, 114],
	],
	[
		[-288, -205, -128, -74, -34, -4, 23, 64, 124, 205, 278],
		[-217, -125, -78, -46, -20, -3, 14, 38, 69, 118, 220],
		[-200, -112, -67, -37, -16, 1, 16, 38, 64, 102, 173],
		[-207, -121, -79, -47, -17, 4, 23, 50, 86, 136, 223],
		[-281, -281, -281, -81, -47, -39, 41, 63, 154, 154, 154],
		[-101, -47, -47, -47, -26, -8, 1, 6, 16, 41, 114],
	],
	[
		[-276, -219, -145, -89, -40, -7, 22, 68, 141, 218, 306],
		[-203, -107, -70, -42, -21, -5, 11, 33, 61, 99, 176],
		[-105, -63, -41, -25, -11, -2, 8, 22, 37, 58, 93],
		[-91, -58, -38, -20, -7, 4, 13, 27, 42, 60, 89],
		[-107, -87, -64, -43, -22, -3, 12, 32, 50, 97, 158],
		[-91, -43, -43, -43, -32, -32, -32, -8, 1, 17, 22],
	],
	[
		[-221, -221, -182, -89, -71, -17, 33, 47, 130, 233, 283],
		[-187, -130, -85, -56, -22, 2, 20, 48, 83, 133, 241],
		[-96, -63, -42, -27, -13, -2, 8, 22, 37, 55, 85],
		[-53, -33, -21, -13, -6, 0, 6, 14, 23, 35, 52],
		[-48, -30, -19, -10, -3, 3, 8, 16, 25, 35, 52],
		[-50, -43, -29, -15, -7, 2, 7, 22, 32, 50, 76],
	],
	[
		[-182, -182, -182, -182, -120, -52, -17, -17, -17, 49, 49],
		[-167, -116, -75, -52, -19, 9, 20, 27, 49, 99, 137],
		[-167, -93, -52, -31, -12, -1, 17, 34, 56, 73, 118],
		[-56, -36, -23, -14, -7, -1, 5, 13, 22, 34, 54],
		[-32, -21, -13, -8, -3, 1, 5, 10, 16, 23, 35],
		[-31, -18, -12, -7, -2, 1, 5, 10, 15, 21, 31],
	],
	[
		[-127, -49, -23, -11, -4, 0, 5, 12, 23, 45, 113],
		[-23, -19, 20, 20, 20, 20, 27, 137, 137, 137, 137],
		[-31, -23, -23, -22, -22, -22, -22, -22, 57, 109, 137],
		[-64, -53, -51, -27, -13, -1, 7, 22, 29, 46, 56],
		[-31, -20, -13, -8, -3, 0, 4, 8, 14, 21, 34],
		[-21, -14, -10, -6, -2, 0, 3, 6, 9, 13, 20],
	],
];

// SETTING OFF with it, out of a hold (inHand.ts), he pushes off: so much
// quicker each 0.2 s than a man who has been going at his pace, ft/s, going
// OFF_PACE ft/s; for OFF_FULL tenths, then less to OFF_LAST.
const OFF_PACE = [0, 3, 5, 8, 12];
const SET_OFF = [0.28, 0.2, 0.15, 0.1, 0.06];
const OFF_FULL = 6;
const OFF_LAST = 10;

const clamp = (x: number, a: number, b: number) => Math.max(a, Math.min(b, x));

// (Between a[k] and a[k + 1]: k, and how far on.)
const between = (a: number[], x: number): [number, number] => {
	let k = 0;
	while (k < a.length - 2 && x > a[k + 1]!) {
		k++;
	}
	return [k, clamp((x - a[k]!) / (a[k + 1]! - a[k]!), 0, 1)];
};

const drawn = (
	table: number[][][],
	[k, kw]: [number, number],
	[a, aw]: [number, number],
	[q, qw]: [number, number],
) => {
	const at = (row: number[]) => row[q]! + (row[q + 1]! - row[q]!) * qw;
	const by = (rows: number[][]) =>
		at(rows[a]!) * (1 - aw) + at(rows[a + 1]!) * aw;
	return (by(table[k]!) * (1 - kw) + by(table[k + 1]!) * kw) / 100;
};

const over = (x: number, knots: number[], on: number[]) => {
	let v = 0;
	for (const [k, knot] of knots.entries()) {
		v += on[k]! * Math.max(0, x - knot);
	}
	return v;
};

// How much his going changed, ft/s, from the k + 1st 0.2 s back to the kth.
const changed = (p: HandlerStep, k: number) => {
	const [a, b] = p.went[k]!;
	const [c, d] = p.went[k + 1]!;
	return Math.hypot(a - c, b - d);
};

const row = (of: number[], [k, w]: [number, number]) =>
	of[k]! * (1 - w) + of[k + 1]! * w;

// How much of what he is off his way to where he lets it go he makes up in
// this step, ft/s, across and in.
const goTo = (p: HandlerStep): [number, number] => {
	if (!p.to) {
		return [0, 0];
	}
	const left = Math.max(LEFT_AT[0]!, p.left);
	const [l, lw] = between(LEFT_AT, left);
	const need: [number, number] = [p.to[0] / left, p.to[1] / left];
	const by = (table: number[][], ft: number): number => {
		const m = between(MISS_FT, ft);
		return (
			(row(table[l]!, m) * (1 - lw) + row(table[l + 1]!, m) * lw) /
			Math.max(ft, 1e-6)
		);
	};
	const miss: [number, number] = [
		need[0] - p.went[0]![0],
		need[1] - p.went[0]![1],
	];
	const more = by(STEP_GO_TO, Math.hypot(...miss));
	const on = by(STEP_NEED, Math.hypot(...need));
	const near = p.throws ? row(THROW_NEAR, [l, lw]) : 1;
	return [
		(miss[0] * more + need[0] * on) * near,
		(miss[1] * more + need[1] * on) * near,
	];
};

// (And how much sooner or later in than that: TO_IN.)
const waits = (p: HandlerStep): number => {
	if (!p.to) {
		return 0;
	}
	const to = between(TO_FT, Math.hypot(p.to[0], p.r - p.to[1]));
	const [l, lw] = between(TO_LEFT, p.left);
	const by = (k: number): number =>
		row(TO_IN[k]!, to) + (p.throws ? THROWN_IN[k]! : 0);
	return by(l) * (1 - lw) + by(l + 1) * lw;
};

// The likeliest: across and in, ft/s, and how fast.
export const likeliestStep = (
	p: HandlerStep,
): { across: number; into: number; pace: number } => {
	const [across0, into0] = p.went[0]!;
	const own = Math.hypot(across0, into0);
	const tens = Math.min(own, 16) / 10;
	const by9 = (k: number, way: 0 | 1) =>
		clamp(p.went[k]![way] - p.went[k + 1]![way], -9, 9);
	const [toA, toI] = goTo(p);
	const [l, lw] = between(KEPT_AT, p.left);
	const atPace = between(KEPT_PACE, own);
	const rim = between(IN_FT, p.r);
	const kept =
		row(STEP_KEPT[l]!, atPace) * (1 - lw) + row(STEP_KEPT[l + 1]!, atPace) * lw;
	const turned = (by: number[], way: 0 | 1) =>
		by9(0, way) * (by[0]! + by[1]! * tens) +
		by9(1, way) * by[2]! +
		by9(2, way) * by[3]!;
	let across = across0 * kept + turned(CHANGE_ACROSS, 0) + toA;
	let into =
		into0 * kept +
		Math.max(0, into0) *
			(row(IN_KEPT[l]!, rim) * (1 - lw) + row(IN_KEPT[l + 1]!, rim) * lw) +
		turned(CHANGE_INTO, 1) +
		CHANGE_INTO[4]! * tens +
		row(STEP_RIM, between(LEFT_FT, p.r)) +
		toI +
		waits(p);
	if (p.man) {
		const [a, b] = roundHim(across, into, p.man[0], p.man[1]);
		across += a;
		into += b;
	}
	const as = Math.hypot(across, into);
	const change = changed(p, 0);
	const by = Math.min(as, 12) / 10;
	const at = (on: number[] | undefined) => (on ? on[0]! + on[1]! * by : 0);
	const pace =
		PACE_ON[0]! +
		PACE_ON[1]! * as +
		PACE_ON[2]! * own +
		PACE_ON[3]! * change +
		(PACE_ON[4]! * as * change) / 10 +
		over(as, LIKELY_KNOTS, LIKELY_ON) +
		over(own, OWN_KNOTS, OWN_ON) +
		over(change, TURN_KNOTS, TURN_ON) +
		at(RIM_ON[RIM_FT.findIndex((ft) => p.r < ft)]) +
		at(p.mate < 8 ? MATE_ON[0] : p.mate >= 12 ? MATE_ON[1] : undefined) +
		at(p.far < 2.5 ? MAN_ON : undefined);
	const [s, sw] = between(OFF_PACE, own);
	const off =
		row(SET_OFF, [s, sw]) *
		clamp((OFF_LAST - (p.off ?? OFF_LAST)) / (OFF_LAST - OFF_FULL), 0, 1);
	return { across, into, pace: Math.max(0.3, pace + off) };
};

// HOW FAR FROM THE LIKELIEST, BY WHERE HE IS. The tables are all of them
// together. In or out by the rim they went a little farther from it than that,
// and coming up the floor half as far: a man brings it up at a steady walk. As
// free out there as in the lane, step after step of it left 1 in 7 still over
// 38 ft out 2 s after 40 (NBA men 1 in 30; with this 1 in 17).
// So many times as far, STRAY_FT ft from the rim: NBA men's over the tables',
// the 21 games held out.
const STRAY_FT = [16, 24.5, 29.5, 34, 39];
const STRAY = {
	across: [0.96, 1.06, 1.05, 0.97, 0.86],
	into: [0.99, 0.98, 0.86, 0.74, 0.71],
};
// (And of that, so long before he lets it go, s: he knows where by then.)
const SURE_AT = [0.25, 0.65, 1, 1.5, 2.2, 3.2];
const SURE = [0.7, 0.73, 0.88, 1.07, 1.21, 1.27];
// (Throwing it, he knows it only so well: THROW_NEAR.)
const SURE_THROWN = [1.16, 1.06, 0.94, 0.99, 1.08, 1.15];

// AS HARD AS A MAN CAN. His pace off a screen is that of men off one, told him
// over again each time he looks: with his own way it asked now and then for a
// change no man makes, 10 ft/s in 0.2 s one time in 100. NBA men with it changed
// how they went by 5.4 one time in 100, at whatever pace, 6.5 one in 500. So
// from HARD on, ft/s, he makes only so much of what is asked over it.
const HARD = 4.5;
const HARD_ON = 0.35;
export const asHeCan = (
	was: [number, number],
	next: [number, number],
): [number, number] => {
	const a = next[0] - was[0];
	const b = next[1] - was[1];
	const by = Math.hypot(a, b);
	if (by <= HARD) {
		return next;
	}
	const k = (HARD + (by - HARD) * HARD_ON) / by;
	return [was[0] + a * k, was[1] + b * k];
};

// How he goes over his next 0.2 s, ft/s, across and in: his draws among them,
// 0..1, of how far (u) and which way (v).
export const stepTo = (
	p: HandlerStep,
	u: number,
	v: number,
): [number, number] => {
	const { across, into, pace } = likeliestStep(p);
	const lately = changed(p, 0) + (changed(p, 1) + changed(p, 2)) / 2;
	const go =
		pace *
		drawn(
			STEP_FAR,
			between(STEP_LIKELY, pace),
			between(STEP_CHANGE, lately),
			between(STEP_Q, u),
		);
	const off = drawn(
		STEP_WAY,
		between(STEP_AS, Math.hypot(across, into)),
		between(STEP_GO, go),
		between(STEP_Q, v),
	);
	const way = Math.atan2(across, into) + (across < 0 ? -off : off);
	const [k, w] = between(STRAY_FT, p.r);
	const sure = p.to
		? row(p.throws ? SURE_THROWN : SURE, between(SURE_AT, p.left))
		: 1;
	const stray = (by: number[]) => row(by, [k, w]) * sure;
	return [
		across + (go * Math.sin(way) - across) * stray(STRAY.across),
		into + (go * Math.cos(way) - into) * stray(STRAY.into),
	];
};
