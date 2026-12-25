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
		[0.0522, -0.133, -0.0836, 0.0095, -0.0406, -0.0405, 0.0281, 0.7113, 0.0895, 0.0306, 0.058, -0.0969, -0.0522, 0.1475, -0.015, 2.0405, -0.2184, -0.3684, -0.124, 0.1937],
		[0.0911, -0.0914, -0.0386, -0.0415, 0.0821, 0.0302, -0.0612, 0.0886, 0.7702, -0.0165, 0.1109, -0.0886, -0.0694, 0.458, 0.0372, 3.1299, 0.2309, -0.1459, 0.0457, -3.9076],
	],
	sees: [
		[0.0013, -0.021, -0.3031, 0.0642, 0.0271, 0.0128, 0.0333, -0.0448, -0.2102, -0.001, -0.0668, -0.0202, 0.0504, -0.0872, -0.014, 0.6969, 0.2344, 0.1124, 0.0135, 0.357],
		[-0.0356, 0.0328, 0.0705, 0.0094, 0.0378, 0.0054, 0.0354, 0.068, 0.0383, 0.0106, -0.0077, -0.01, 0.0173, -0.3798, -0.0393, -1.1531, -0.335, 0.6778, 0.0445, 0.2968],
		[0.0035, -0.1022, -0.2302, 0.0295, -0.0503, -0.0519, -0.0418, -0.1082, -0.0299, -0.0043, -0.0162, 0.003, -0.0198, -0.0389, -0.0093, -1.8158, 0.1661, -0.1356, 0.014, 0.5566],
		[-0.0271, -0.1838, -0.1477, 0.1007, -0.0187, 0.0357, -0.0019, 0.0231, 0.0609, 0.0296, -0.0108, 0.0522, 0.007, -0.1261, 0.0081, -1.3123, -0.2259, 0.0535, -0.024, 1.2077],
		[0.0505, -0.0078, -0.0487, -0.0217, -0.0084, -0.0147, 0.0054, 0.0547, -0.0287, -0.0687, 0.0138, 0.011, 0.0621, 0.0794, -0.0455, 0.3753, 0.3468, -0.4581, -0.0061, -0.6473],
		[0.0281, 0.0366, -0.0675, -0.0231, -0.0012, -0.0059, -0.0311, -0.0403, 0.0163, -0.0192, 0.0377, 0.1438, -0.0013, -0.4254, -0.0043, -1.0936, -0.0278, -0.0941, 0.0281, -0.5401],
		[0.0242, 0.0267, 0.0534, -0.004, -0.0486, -0.0154, -0.0375, -0.007, 0.0102, -0.0162, -0.0447, 0.0214, -0.0211, 0.0214, -0.029, -0.2722, -0.0758, -0.0235, -0.0315, -0.3392],
		[-0.0477, 0.0393, 0.0357, -0.0671, 0.0509, 0.0029, 0.0027, -0.0187, -0.0333, -0.0336, 0.0329, 0.0306, 0.013, -0.1157, -0.0092, 0.5589, -0.6593, -0.2576, 0.0262, 0.785],
		[-0.0531, 0.0536, -0.3169, 0.0237, -0.0217, -0.0136, 0.0032, -0.028, 0.0036, -0.0228, -0.0318, -0.0088, -0.064, -0.0404, -0.0005, -0.044, 0.4827, 0.4528, 0.0346, 0.8686],
		[-0.0226, 0.0751, -0.0016, 0.0153, 0.0476, -0.0446, -0.0036, -0.0118, -0.0011, -0.0748, -0.0937, -0.0132, -0.0316, 0.13, 0.0058, -2.0333, 0.224, 0.198, 0.0164, -0.4273],
		[0.0346, -0.2849, -0.0049, 0.0469, 0.0277, 0.0469, 0.0232, -0.0333, -0.0038, -0.0276, 0.0071, -0.0095, 0.0047, -0.1256, 0.0209, -0.371, 0.2907, 0.2652, 0.0333, -0.7451],
		[0.0062, 0.0586, 0.1301, -0.0478, -0.0817, -0.0283, -0.0013, 0.0483, 0.0886, 0.0012, 0.011, -0.068, -0.0386, 0.3953, -0.0008, -1.5519, -0.0466, 0.1017, 0.0535, -0.9688],
		[-0.0061, -0.0771, 0.0639, 0.009, -0.03, -0.0438, 0.0581, -0.0511, 0.055, 0.072, -0.0365, -0.0143, 0.0183, -0.3574, 0.0072, -0.5701, -0.1587, 0.1164, -0.0144, 1.1591],
		[-0.0384, -0.0744, -0.0265, 0.0514, 0.0072, 0.0339, -0.0221, -0.1545, 0.0289, 0.0207, -0.0226, 0.0401, 0.0161, 0.1773, 0.0021, 1.1641, 0.1151, -0.1716, 0.0283, 1.1553],
		[0.0044, 0.0028, 0.0615, 0.0107, -0.0324, -0.0433, -0.0052, -0.0007, 0.0076, 0.026, -0.0105, 0.0965, 0.1441, -0.0526, -0.0034, -0.2157, -0.8433, -0.6416, 0.0169, 0.0524],
		[0.0117, -0.0652, 0.175, -0.0788, -0.1071, -0.0498, -0.0239, 0.0359, 0.0115, 0.0356, 0.0062, -0.0255, -0.0071, 0.1404, 0.02, 0.4325, -1.2679, -0.4163, -0.0107, 0.0523],
		[-0.0323, -0.3225, 0.0017, 0.0729, 0.0026, -0.0067, 0.0515, -0.0371, -0.0621, -0.0523, -0.0096, 0.0073, 0.0075, -0.1693, 0.0009, -0.774, -0.7436, 0.1733, -0.0453, 1.9564],
		[-0.0791, -0.0917, -0.2422, 0.018, -0.0274, -0.0324, 0.0567, -0.0558, 0.0219, 0.0214, 0.0115, 0.0946, -0.0228, -0.0558, -0.0082, 0.5083, -0.5452, -0.1291, -0.0283, 2.5544],
		[-0.036, 0.0567, -0.4047, -0.0497, 0.0239, -0.0286, 0.0613, 0.1569, -0.0832, -0.0128, -0.0604, -0.0602, -0.0193, 0.0163, -0.0069, 0.375, -1.0035, -0.0273, 0.0523, 0.9841],
		[-0.0336, 0.0096, 0.0454, -0.0036, -0.0043, 0.0041, 0.0008, -0.0759, 0.0548, 0.0012, -0.0085, 0.0704, -0.0548, 0.215, 0.0017, -1.421, 0.2268, -0.1878, 0.0058, 0.7262],
		[-0.0675, 0.0029, -0.3252, -0.1013, 0.0242, 0.0082, 0.021, 0.0932, -0.0243, 0.0671, -0.0218, -0.0009, 0.004, 0.2023, 0.0094, -2.3069, -0.609, 0.0135, 0.0406, 1.3911],
		[0.0409, -0.0051, -0.2822, 0.0824, -0.0035, -0.0312, 0.0194, -0.0353, 0.0037, 0.0381, 0.0036, 0.0355, 0.021, 0.2905, 0.0088, -0.9296, -0.037, -0.0857, -0.0319, -0.3433],
		[0.035, -0.0416, 0.1575, -0.0393, -0.0269, 0.0554, 0.0212, 0.1579, 0.0194, -0.0127, -0.0193, -0.0976, 0.0, -0.0347, -0.0081, -2.6791, 0.02, -0.4339, -0.0011, -0.8829],
		[-0.0169, 0.0831, -0.4469, -0.0174, 0.042, 0.0131, 0.0248, -0.0884, -0.0802, 0.0208, 0.0387, 0.0232, 0.0446, 0.0127, -0.0158, 0.2056, -0.0753, 0.0617, -0.0129, 0.9268],
	],
	does: [
		[0.5347, -1.2664, 0.8591, 1.4131, -1.126, -1.5143, 0.1036, -0.0556, -0.2997, -0.9385, -4.0386, -0.3888, 1.2665, 1.3684, -0.7004, -0.2763, 2.4616, -1.3077, -1.5276, 0.8639, -1.7919, 0.9258, -1.8053, 0.4477],
		[3.1111, -0.7104, -0.073, -0.6119, 0.6012, -0.6838, -0.8553, 0.3857, 1.0285, -1.2274, -0.0243, -1.861, -0.6725, -0.2605, -1.0965, -1.4504, 1.1225, 0.7026, 1.7031, -1.2291, 0.6367, 0.1814, -0.8285, 1.6942],
	],
};
