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
// Fitted on 60 SportVU games of 2015-16 (men with it inside 33 ft, set half
// court), 21 more held out: as many of theirs under each share of ours as
// there should be, within 1.5 in 100.
//
// 8 games' plays staged again, twice over, before -> now (NBA), a minute with
// it: hard cuts across his man 1.7 -> 5.3 (5.3), from a stand to 10 ft/s
// within a second 2.5 -> 2.8 (2.9), from 10 to a stand 1.6 -> 2.2 (1.8); out
// over a line 0.8 -> 0.3% of the time. But under 2 ft/s with no screen near
// 24 -> 19% (25), and out and straight back 1.8 -> 2.6 times in 10 minutes
// (1.3).

// (How hard he is kept to it, and to within so much of it, ft; so many tenths
// on; and turned so far in those, how much farther he may have turned by the
// end of the move, 0.4 s on: goOn.ts.)
export const STEP_W = 1600;
export const STEP_NEAR = 0.02;
export const STEP_ON = 2;
export const STEP_TURN = 4;
// (The moves he knows are a fixed set of them, the nearest to a step of his
// 0.05 ft off it and more: a quarter of a foot a second, and going on with it
// a man at a stand never quite stood. So the one he makes is put right to his
// step, by so much at most, ft.)
export const STEP_PUT = 0.15;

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
};

// The likeliest, fitted (see above): what he keeps of how he goes, his pace
// KEPT_PACE[p] ft/s, so long before he lets it go, KEPT_AT[l] s - a man at a
// walk or a jog slows, one on the run stays on it, and least of all with a
// while to go yet. (Kept alike at every pace, ours crept in a little at each
// step and were 2 ft nearer the rim than NBA men 2 s on.)
const KEPT_AT = [0.3, 1, 2, 3.5, 6];
const KEPT_PACE = [1.5, 4, 7, 10, 15];
const STEP_KEPT = [
	[0.882, 0.918, 0.928, 0.93, 0.926],
	[0.861, 0.911, 0.929, 0.941, 0.953],
	[0.86, 0.946, 0.965, 0.966, 0.971],
	[0.84, 0.921, 0.93, 0.95, 0.963],
	[0.818, 0.92, 0.919, 0.943, 0.96],
];
// (Going in, so much more or less of that part of it, IN_FT[r] ft from the
// rim: with 2 s and more to go he brakes there, not on in to wait under it.)
const IN_FT = [8, 13, 18, 24, 32];
const IN_KEPT = [
	[-0.023, -0.059, -0.051, -0.059, -0.035],
	[0.027, -0.029, -0.031, -0.018, -0.065],
	[-0.015, -0.054, -0.025, -0.036, -0.074],
	[-0.065, -0.122, -0.109, -0.095, -0.056],
	[-0.081, -0.134, -0.122, -0.102, -0.057],
];
// And how it is changing (to 9 either way), and that times his pace / 10; and
// how it was the 0.2 s before that, and before that. In at the rim, his pace
// / 10 too. (And STEP_GO_TO, STEP_RIM.)
const CHANGE_ACROSS = [0.454, -0.045, 0.135, -0.2];
const CHANGE_INTO = [0.335, 0.068, 0.14, -0.189, 0.497];

// How far, ft/s: at a stand; for the pace of the likeliest, his own, how much
// he is changing, and the first times the last / 10; and for what is over each
// of these, of the first,
const PACE_ON = [0.246, 0.564, 0.111, 0.181, -0.222];
const LIKELY_KNOTS = [1, 2, 4, 8, 12];
const LIKELY_ON = [0.244, 0.217, 0.188, -0.099, -0.161];
// of his own,
const OWN_KNOTS = [2, 5, 9];
const OWN_ON = [-0.129, -0.127, 0.141];
// and of how much he is changing.
const TURN_KNOTS = [1.5, 4];
const TURN_ON = [-0.026, -0.316];

// For where he is, at all and by the likeliest (to 12) / 10: under 10 ft from
// the rim, 14, 18, 22;
const RIM_FT = [10, 14, 18, 22];
const RIM_ON = [
	[-0.0, -0.252],
	[0.031, -0.455],
	[0.035, -0.321],
	[0.013, -0.178],
];
// a mate under 8 ft off his man, or none in 12; and his man under 2.5 ft off
// him.
const MATE_ON = [
	[0.178, -0.076],
	[-0.02, -0.071],
];
const MAN_ON = [0.067, -0.193];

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
	[0, 0.85, 1.75, 2.91, 3.42, 3.27, 2.88, 2.44],
	[0, 0.66, 1.29, 2.22, 2.97, 2.94, 2.61, 2.21],
	[0, 0.4, 0.78, 1.39, 2.33, 2.63, 2.35, 1.99],
	[0, 0.27, 0.49, 0.82, 1.53, 2.13, 2.0, 1.73],
	[0, 0.19, 0.34, 0.54, 0.9, 1.4, 1.49, 1.44],
	[0, 0.09, 0.21, 0.28, 0.43, 0.73, 0.95, 1.11],
	[0, 0.02, 0.05, 0.08, 0.14, 0.32, 0.55, 0.78],
	[0, -0.02, -0.04, -0.05, -0.01, 0.08, 0.24, 0.42],
	[0, -0.08, -0.12, -0.15, -0.11, -0.04, 0.02, 0.08],
];
// (And toward it by how fast he has to go to be there in time, MISS_FT too:
// so far to go yet, they waited and then went.)
const STEP_NEED = [
	[0, 0.2, 0.22, 0.28, 0.46, 0.78, 1.24, 1.71],
	[0, 0.18, 0.3, 0.44, 0.62, 0.9, 1.33, 1.69],
	[0, 0.21, 0.4, 0.59, 0.8, 1.02, 1.35, 1.61],
	[0, 0.2, 0.41, 0.67, 0.99, 1.1, 1.29, 1.48],
	[0, 0.17, 0.28, 0.51, 1.01, 1.2, 1.27, 1.31],
	[0, 0.18, 0.26, 0.43, 0.81, 0.96, 1.06, 1.09],
	[0, 0.17, 0.27, 0.41, 0.57, 0.64, 0.74, 0.8],
	[0, 0.17, 0.28, 0.37, 0.38, 0.4, 0.43, 0.46],
	[0, 0.15, 0.25, 0.32, 0.29, 0.2, 0.14, 0.09],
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
	0.09, 0.05, -0.04, -0.07, -0.08, -0.07, -0.08, -0.12, -0.13, -0.06,
];

// STEP_FAR[k][a][q]: him likeliest to go STEP_LIKELY[k] ft/s, his going lately
// changed by STEP_CHANGE[a] ft/s, how fast NBA men went, in 100 of that, at
// STEP_Q[q] of them.
const STEP_Q = [0.01, 0.04, 0.1, 0.2, 0.35, 0.5, 0.65, 0.8, 0.9, 0.96, 0.99];
const STEP_LIKELY = [0.6, 1.2, 2, 3, 4.5, 6.5, 9, 12, 15];
const STEP_CHANGE = [0.6, 1.6, 3, 5, 8];
// prettier-ignore
const STEP_FAR = [
	[
		[10, 20, 31, 44, 60, 77, 98, 131, 174, 234, 334],
		[9, 19, 30, 45, 64, 85, 111, 153, 206, 273, 386],
		[8, 20, 31, 45, 66, 87, 115, 158, 210, 285, 413],
		[5, 16, 26, 44, 66, 84, 116, 159, 224, 335, 413],
		[12, 28, 43, 52, 71, 98, 129, 179, 222, 322, 406],
	],
	[
		[14, 30, 47, 64, 82, 98, 117, 144, 175, 224, 285],
		[14, 26, 40, 55, 73, 90, 110, 138, 172, 215, 277],
		[12, 23, 35, 51, 70, 88, 110, 140, 177, 220, 292],
		[13, 23, 35, 50, 68, 87, 109, 141, 179, 229, 295],
		[13, 26, 39, 53, 73, 97, 120, 164, 197, 262, 372],
	],
	[
		[25, 52, 64, 76, 90, 104, 119, 135, 158, 185, 226],
		[21, 38, 54, 69, 84, 97, 112, 132, 157, 187, 226],
		[15, 30, 46, 61, 77, 92, 108, 130, 155, 185, 224],
		[15, 29, 45, 61, 77, 92, 109, 133, 160, 190, 236],
		[15, 29, 43, 60, 80, 98, 117, 142, 164, 192, 261],
	],
	[
		[55, 69, 79, 88, 96, 103, 111, 122, 133, 153, 168],
		[33, 53, 67, 79, 91, 101, 111, 125, 140, 160, 184],
		[22, 41, 56, 71, 84, 96, 108, 125, 142, 161, 185],
		[19, 37, 54, 68, 83, 96, 109, 126, 144, 164, 191],
		[23, 38, 55, 70, 87, 102, 117, 134, 152, 169, 202],
	],
	[
		[65, 77, 83, 90, 96, 101, 107, 113, 119, 130, 146],
		[51, 67, 78, 86, 95, 101, 108, 117, 126, 138, 155],
		[39, 56, 69, 80, 92, 101, 109, 121, 132, 144, 162],
		[32, 51, 64, 76, 89, 98, 108, 120, 132, 145, 165],
		[29, 49, 64, 77, 91, 101, 111, 123, 134, 147, 171],
	],
	[
		[67, 78, 86, 91, 96, 99, 103, 109, 113, 120, 130],
		[60, 72, 81, 88, 94, 100, 105, 111, 118, 125, 137],
		[54, 68, 78, 86, 94, 101, 107, 114, 121, 129, 141],
		[47, 61, 74, 84, 94, 101, 107, 114, 122, 130, 143],
		[40, 60, 73, 84, 94, 101, 108, 115, 122, 132, 150],
	],
	[
		[72, 81, 86, 90, 94, 97, 100, 104, 109, 115, 121],
		[67, 78, 84, 90, 95, 99, 103, 107, 112, 118, 127],
		[65, 76, 84, 91, 97, 101, 105, 110, 115, 121, 130],
		[61, 76, 85, 92, 98, 102, 106, 110, 115, 121, 130],
		[54, 72, 82, 91, 97, 102, 106, 110, 115, 122, 132],
	],
	[
		[76, 83, 87, 91, 94, 96, 99, 103, 106, 109, 114],
		[73, 82, 87, 91, 95, 98, 101, 104, 108, 112, 118],
		[72, 82, 88, 93, 97, 100, 103, 107, 110, 115, 121],
		[73, 83, 90, 94, 98, 101, 104, 107, 111, 115, 121],
		[69, 81, 89, 94, 98, 101, 104, 107, 111, 115, 122],
	],
	[
		[83, 87, 89, 92, 95, 98, 100, 105, 106, 109, 119],
		[78, 84, 89, 93, 96, 98, 101, 104, 106, 110, 115],
		[78, 85, 90, 94, 97, 100, 102, 105, 108, 111, 117],
		[79, 87, 92, 95, 99, 101, 103, 106, 109, 112, 117],
		[73, 85, 91, 95, 99, 101, 104, 106, 109, 113, 118],
	],
];
// STEP_WAY[k][a][q]: him likeliest to go STEP_AS[k] ft/s and going STEP_GO[a],
// how far off that way they went, radians / 100: less than 0, less across.
const STEP_AS = [0.4, 1, 2, 4, 7, 12];
const STEP_GO = [0.4, 1, 2, 4, 7, 12];
// prettier-ignore
const STEP_WAY = [
	[
		[-297, -236, -154, -83, -22, 15, 49, 99, 169, 239, 296],
		[-294, -235, -164, -94, -31, 8, 43, 92, 157, 235, 296],
		[-305, -251, -183, -118, -40, 1, 44, 97, 163, 235, 294],
		[-305, -233, -165, -128, -67, -6, 35, 115, 178, 220, 306],
		[-303, -303, -303, -87, -68, 0, 282, 282, 282, 282, 282],
		[-303, -303, -303, -118, -47, -47, -15, 5, 30, 282, 282],
	],
	[
		[-287, -219, -137, -76, -26, 5, 32, 75, 139, 225, 290],
		[-255, -152, -87, -48, -17, 4, 23, 49, 85, 144, 259],
		[-241, -147, -92, -50, -18, 4, 24, 49, 82, 128, 231],
		[-277, -152, -109, -66, -25, -3, 23, 49, 80, 113, 229],
		[-255, -255, -255, -131, -57, -25, -12, 70, 94, 178, 245],
		[-255, -255, -255, -255, -255, -11, -11, -11, -11, -11, 12],
	],
	[
		[-300, -245, -173, -103, -43, -6, 34, 83, 145, 230, 284],
		[-229, -126, -77, -44, -18, 0, 17, 40, 72, 128, 226],
		[-141, -86, -52, -28, -10, 2, 14, 29, 47, 74, 125],
		[-114, -77, -48, -27, -8, 5, 17, 32, 49, 70, 108],
		[-180, -127, -68, -35, -11, 2, 15, 33, 48, 83, 156],
		[-152, -68, -14, -2, -2, 8, 9, 10, 10, 10, 33],
	],
	[
		[-270, -231, -169, -88, -28, 3, 43, 104, 172, 237, 293],
		[-254, -145, -95, -55, -26, -1, 21, 49, 85, 129, 202],
		[-116, -76, -49, -29, -13, -1, 10, 25, 43, 66, 103],
		[-70, -45, -28, -16, -6, 2, 9, 18, 29, 43, 64],
		[-56, -37, -24, -13, -4, 2, 9, 17, 27, 38, 57],
		[-101, -101, -45, -24, -10, 1, 12, 25, 35, 40, 72],
	],
	[
		[-242, -242, -166, -54, -14, -6, 92, 218, 218, 218, 294],
		[-245, -137, -124, -54, -41, -2, 31, 66, 108, 124, 294],
		[-270, -93, -56, -38, -18, -2, 15, 42, 72, 93, 223],
		[-68, -47, -31, -18, -8, 0, 8, 18, 28, 42, 63],
		[-42, -28, -18, -11, -4, 1, 6, 12, 19, 28, 41],
		[-37, -23, -15, -9, -4, 0, 4, 10, 16, 23, 34],
	],
	[
		[-78, -78, -78, -78, -78, -52, -6, 175, 176, 176, 176],
		[-78, -78, -78, -78, -24, 14, 14, 90, 90, 90, 90],
		[-99, -86, -52, -24, -16, -8, 16, 86, 90, 103, 113],
		[-94, -64, -43, -25, -11, 2, 12, 26, 42, 61, 76],
		[-43, -26, -18, -11, -4, 1, 6, 13, 19, 29, 46],
		[-26, -18, -13, -8, -4, -1, 2, 7, 11, 17, 25],
	],
];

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
	const across = across0 * kept + turned(CHANGE_ACROSS, 0) + toA;
	const into =
		into0 * kept +
		Math.max(0, into0) *
			(row(IN_KEPT[l]!, rim) * (1 - lw) + row(IN_KEPT[l + 1]!, rim) * lw) +
		turned(CHANGE_INTO, 1) +
		CHANGE_INTO[4]! * tens +
		row(STEP_RIM, between(LEFT_FT, p.r)) +
		toI;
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
	return { across, into, pace: Math.max(0.3, pace) };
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
	across: [1, 1, 0.98, 0.88, 0.73],
	into: [1.13, 0.98, 0.74, 0.62, 0.54],
};
// (And of that, so long before he lets it go, s: he knows where by then.)
const SURE_AT = [0.25, 0.65, 1, 1.5, 2.2, 3.2];
const SURE = [0.57, 0.63, 0.73, 0.83, 0.93, 1];
// (Throwing it, he knows it only so well: THROW_NEAR.)
const SURE_THROWN = [0.98, 0.9, 0.84, 0.83, 0.9, 1];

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
