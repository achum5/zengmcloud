// THE MAN ON THE BALL, a step at a time (0.2 s), wherever it is: from how the
// two of them stand to the rim and to each other and how both have been going,
// how long the ball has been there or is still to come, and whether it goes up
// from there soon.
//
// Ours went where NBA men went on the average, each step off it by more than
// theirs (2.0 ft/s, theirs 1.25) and no one of them put right by the next: a
// second on, the way to the rim was open. Whoever had it 15 to 22 ft out had
// nobody between him and the rim 13% of the time, 6 to 15 ft out 20% (NBA 3.9
// and 5.5). So the step is learned by where a whole stretch of them ends up:
// all five of a defense run on from their own steps for 3 s against NBA
// offenses (SportVU 2015-16, 81 games, 171,000 stretches), and put right by
// where the NBA five were and by how far off the ball, off the line and off
// the shooter they are in all. Over whole possessions of theirs, nothing of
// the real defense but how it began, that has jumpers met from inside 2 ft, 4,
// 6 and more 4, 19, 35 and 42 in a hundred (NBA 3, 22, 35, 40).
//
// And against our own offenses as much as NBA ones. Learned on theirs alone
// the five kept NBA men out as NBA defenses do, and ours half as well: with our
// ball 6 to 15 ft out nobody was between it and the rim 13.6% of the time. Ours
// stand wider, go round a man more often and shoot sooner after, which a
// defense shown only the other had never been up against. So half of the
// stretches are ours, where there is no real defense to go by: there they are
// put right by how NBA fives are, all in all, with the ball as far out.
import {
	goes,
	looks,
	sees,
	seesWay,
	seesWide,
	type StepNet,
} from "./stepNet.ts";

type Way = [number, number];

// Where he is from the man with it and how both have gone.
export type Guarding = {
	// (From the man with it to the rim, ft: across the floor, along it.)
	toRim: Way;
	// (Him from the man with it.)
	at: Way;
	// (How the man with it has gone over each of his last two 0.2 s, and he
	// over each of his last three, ft/s, the last first.)
	ball: Way[];
	went: Way[];
	// (How long he has had it, s, and where he is across the floor, ft from
	// the middle.)
	held: number;
	air: number;
	// (He shoots off this hold, so soon: SHOT_SOON s less how long till then -
	// from SHOT_OUT ft out or more, or nearer.)
	jumps: number;
	inside: number;
	wide: number;
};

// (How far off the likeliest, ft/s, and how much of that he is still off it the
// next 0.2 s: from step to step; and his own way of guarding, in and across.)
export const GUARD_OFF = 0.3;
export const GUARD_KEEP = 0.3;
export const GUARD_OWN = [1, 1.6];
export const GUARD_OWN_KEEP = 0.95;

// (With the ball at a stand, so much of that; all of it at so many ft/s, and
// past it more, to so much.)
const CALM = 0.2;
const LOOSE_AT = 9;
const LOOSEST = 1.4;
export const strayAt = (pace: number): number =>
	Math.min(LOOSEST, CALM + ((1 - CALM) * pace) / LOOSE_AT);

export const SHOT_SOON = 2;
export const SHOT_OUT = 10;

// (As near him as this, and he as near the rim, ft.)
export const GUARD_NEAR = 16;
export const GUARD_OUT = 34;

// How he goes over his next 0.2 s, ft/s.
export const guardStep = (
	g: Guarding,
	offIn: number,
	offAcross: number,
): Way => {
	const { toRim, at, ball, went } = g;
	sees(looks(toRim[0], toRim[1], at[0], at[1]));
	seesWay(at[0], at[1]);
	for (const [x, y] of ball) {
		seesWay(x, y);
	}
	for (const [x, y] of went) {
		seesWay(x, y);
	}
	sees(Math.min(3, g.held));
	seesWide(g.wide);
	sees(g.air);
	sees(g.jumps);
	sees(g.inside);
	sees(Math.sqrt(at[0] * at[0] + at[1] * at[1]));
	return goes(GUARD, offIn, offAcross);
};

// prettier-ignore
const GUARD: StepNet = {
	on: [
		[0.0469, -0.123, 0.0648, 0.0199, -0.0514, -0.0389, 0.0157, 0.7075, 0.0595, 0.049, 0.0392, -0.0619, -0.0525, 0.176, -0.0169, 2.4505, -0.2686, -0.5358, -0.1089, -0.0563],
		[0.1153, -0.1278, -0.1988, -0.0399, 0.0908, 0.0445, -0.0704, 0.0387, 0.7589, -0.0402, 0.0997, -0.0828, -0.0991, 0.6013, 0.0365, 1.5792, 0.634, -0.1621, 0.0099, -4.2332],
	],
	sees: [
		[0.0043, -0.0349, -0.273, 0.0679, 0.0318, 0.0194, 0.036, -0.0499, -0.2105, -0.0005, -0.0626, -0.015, 0.0513, -0.0667, -0.0111, 0.455, 0.2675, 0.1068, 0.0051, 0.2883],
		[-0.0348, 0.0214, 0.1211, 0.0027, 0.0407, -0.0031, 0.0369, 0.0714, 0.042, 0.0046, -0.003, -0.0246, 0.016, -0.4261, -0.0371, -0.91, -0.4448, 0.7171, 0.0388, 0.3112],
		[-0.0046, -0.1276, -0.1906, 0.0266, -0.0537, -0.061, -0.0441, -0.1106, -0.0319, -0.0111, -0.0187, -0.0024, -0.0205, 0.0112, -0.0044, -1.6684, 0.1297, -0.2119, -0.0015, 0.7369],
		[-0.0274, -0.1918, -0.1049, 0.0988, -0.0133, 0.0341, 0.0038, 0.0189, 0.0741, 0.024, -0.0007, 0.0451, 0.0139, -0.1664, 0.0046, -1.1441, -0.3511, 0.0652, -0.0222, 1.2335],
		[0.0548, -0.0074, -0.0765, -0.0249, -0.0032, -0.0097, 0.0118, 0.0538, -0.0143, -0.0648, 0.0237, 0.0161, 0.0634, 0.055, -0.0454, 0.2373, 0.4016, -0.3453, -0.0068, -0.6924],
		[0.0437, 0.027, -0.1022, -0.0401, -0.0114, -0.0215, -0.0422, -0.0511, 0.0359, -0.0507, 0.0379, 0.0949, -0.0056, -0.4518, -0.0091, -1.3038, 0.0716, -0.0018, 0.0164, -0.6732],
		[0.0213, 0.027, 0.0866, -0.0062, -0.0552, -0.0196, -0.0414, 0.002, 0.0065, -0.0103, -0.0481, 0.0225, -0.0219, -0.0045, -0.0289, 0.0285, -0.1188, -0.0994, -0.0279, -0.311],
		[-0.0555, 0.0605, 0.0671, -0.0601, 0.0319, 0.013, -0.0126, -0.0367, -0.0537, -0.0366, 0.0132, 0.0393, 0.0044, -0.0489, -0.0071, 0.4346, -0.5741, -0.777, 0.0458, 0.6956],
		[-0.0527, 0.055, -0.341, 0.0186, -0.0162, -0.0134, 0.0058, -0.0291, 0.016, -0.0235, -0.0258, -0.0101, -0.0651, -0.0747, 0.0007, -0.109, 0.5012, 0.4668, 0.0347, 0.9165],
		[-0.0129, 0.0753, -0.0615, 0.005, 0.054, -0.0493, 0.006, -0.0152, 0.0108, -0.0748, -0.0788, -0.0171, -0.0177, 0.033, 0.0044, -2.4418, 0.2011, 0.3258, 0.0151, -0.422],
		[0.0356, -0.2865, -0.0455, 0.0367, 0.0418, 0.0385, 0.0405, -0.0353, 0.0029, -0.0268, 0.0179, 0.0064, 0.012, -0.1256, 0.0202, -0.3033, 0.1583, 0.2458, 0.0208, -0.6256],
		[0.0005, 0.0504, 0.1414, -0.0555, -0.0868, -0.0426, -0.0003, 0.0477, 0.0898, -0.0069, 0.022, -0.0761, -0.0246, 0.3795, 0.0017, -1.4978, -0.1269, 0.1129, 0.0467, -0.7992],
		[-0.0056, -0.0543, 0.0573, 0.0185, -0.0149, -0.0335, 0.0727, -0.0369, 0.0703, 0.0919, -0.0172, 0.0053, 0.0272, -0.3886, 0.005, -0.4059, -0.1966, 0.036, -0.0013, 1.0866],
		[-0.0397, -0.0842, -0.0258, 0.054, 0.0055, 0.0341, -0.024, -0.1582, 0.0255, 0.0176, -0.0238, 0.038, 0.0171, 0.1828, 0.0042, 1.0979, 0.0928, -0.1983, 0.0194, 1.2497],
		[0.0131, -0.003, 0.1155, 0.0102, -0.0225, -0.0458, 0.0038, 0.0217, 0.0235, 0.0265, 0.0015, 0.0863, 0.1488, -0.0935, -0.003, 0.0442, -0.8401, -0.3867, 0.0134, -0.1493],
		[0.0221, -0.0345, 0.2484, -0.0743, -0.1154, -0.0455, -0.0276, 0.046, 0.0148, 0.0352, 0.0093, -0.0293, 0.0027, 0.0988, 0.0235, 0.7287, -1.2015, -0.4217, 0.0063, -0.3816],
		[-0.0438, -0.319, 0.0103, 0.0659, 0.0037, -0.0101, 0.0526, -0.0419, -0.0592, -0.0527, -0.0104, 0.011, 0.006, -0.161, -0.0098, -0.8892, -0.9021, 0.1369, -0.0475, 2.2048],
		[-0.0791, -0.0912, -0.2774, 0.0202, -0.0376, -0.0323, 0.0472, -0.0531, 0.0111, 0.023, 0.002, 0.0913, -0.0262, -0.0146, -0.0163, 0.6387, -0.2946, -0.1653, -0.0317, 2.5762],
		[-0.0311, 0.0513, -0.429, -0.0391, 0.0117, -0.0209, 0.0506, 0.1532, -0.0842, -0.0189, -0.0622, -0.0734, -0.0271, -0.0049, -0.0023, 0.2339, -1.2505, -0.0168, 0.0507, 1.0277],
		[-0.0406, -0.0005, 0.0609, -0.0053, -0.0017, -0.0011, 0.0046, -0.0791, 0.0539, -0.0062, -0.0075, 0.062, -0.0513, 0.2322, 0.0046, -1.2461, 0.1151, -0.2045, 0.0014, 0.8711],
		[-0.0635, 0.02, -0.3691, -0.0955, 0.0207, 0.0133, 0.021, 0.0981, -0.0203, 0.0742, -0.0185, 0.006, 0.01, 0.2419, 0.0012, -2.7309, -0.4277, -0.0548, 0.0442, 1.2771],
		[0.05, -0.0076, -0.2579, 0.0891, 0.0089, -0.028, 0.028, -0.0439, 0.0141, 0.0285, 0.011, 0.0263, 0.0311, 0.2617, 0.0046, -0.4664, -0.0117, -0.0297, -0.0364, -0.5034],
		[0.025, -0.0288, 0.1433, -0.0348, -0.0304, 0.0592, 0.0185, 0.1683, 0.0143, 0.0001, -0.0213, -0.0817, -0.0017, -0.045, -0.0013, -2.8755, -0.2613, -0.4056, 0.0112, -0.7496],
		[-0.0168, 0.0873, -0.4276, -0.0151, 0.0337, 0.0201, 0.014, -0.094, -0.0843, 0.0222, 0.0356, 0.0298, 0.0328, -0.0204, -0.008, 0.2019, -0.2015, -0.0089, -0.0043, 0.8718],
	],
	does: [
		[0.6493, -0.9951, 1.0059, 1.3036, -1.147, -1.34, 0.1667, 0.5947, -0.3503, -0.7592, -4.0224, -0.3367, 1.3118, 1.3766, -0.3056, -0.1858, 2.5829, -1.3098, -1.5113, 0.7927, -1.8503, 0.9185, -1.8839, 0.4137],
		[3.0627, -1.1892, -0.18, -0.6952, 0.6441, -0.7697, -0.9226, 0.3016, 1.0847, -1.1459, -0.1783, -1.9306, -0.7301, -0.3282, -1.3192, -1.7555, 1.08, 0.6537, 1.7948, -1.1892, 0.501, 0.3527, -0.7567, 1.635],
	],
};
