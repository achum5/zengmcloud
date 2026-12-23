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
};

// The likeliest, fitted (see above). Across: for how he goes across, and that
// times his pace / 10; how it is changing (to 9 either way), and that times
// his pace / 10; and how it was the 0.2 s before that, and before that.
const ACROSS_ON = [0.935, -0.0, 0.709, -0.091, 0.155, -0.248];
// In at the rim: at a stand; for how he goes in, and that times his pace / 10;
// how it is changing, and that times his pace / 10; his pace; under 12 ft from
// the rim, and over 30; and how it was changing before, as above.
const INTO_ON = [
	0.159, 0.913, 0.017, 0.527, 0.156, 0.034, -0.238, 0.01, 0.131, -0.26,
];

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

// The likeliest: across and in, ft/s, and how fast.
export const likeliestStep = (
	p: HandlerStep,
): { across: number; into: number; pace: number } => {
	const [across0, into0] = p.went[0]!;
	const own = Math.hypot(across0, into0);
	const tens = Math.min(own, 16) / 10;
	const by9 = (k: number, way: 0 | 1) =>
		clamp(p.went[k]![way] - p.went[k + 1]![way], -9, 9);
	const across =
		across0 * (ACROSS_ON[0]! + ACROSS_ON[1]! * tens) +
		by9(0, 0) * (ACROSS_ON[2]! + ACROSS_ON[3]! * tens) +
		by9(1, 0) * ACROSS_ON[4]! +
		by9(2, 0) * ACROSS_ON[5]!;
	const into =
		INTO_ON[0]! +
		into0 * (INTO_ON[1]! + INTO_ON[2]! * tens) +
		by9(0, 1) * (INTO_ON[3]! + INTO_ON[4]! * tens) +
		INTO_ON[5]! * own +
		(p.r < 12 ? INTO_ON[6]! : p.r > 30 ? INTO_ON[7]! : 0) +
		by9(1, 1) * INTO_ON[8]! +
		by9(2, 1) * INTO_ON[9]!;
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
	return [go * Math.sin(way), go * Math.cos(way)];
};
