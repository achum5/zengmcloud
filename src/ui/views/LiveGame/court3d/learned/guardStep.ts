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
//
// And told of a pass about to go or just gone (Passing): takesIn.ts.
import {
	goes,
	looks,
	sees,
	seesWay,
	seesWide,
	type StepNet,
} from "./stepNet.ts";

type Way = [number, number];

// A PASS, for what a man may know of it: that it is about to go, or has just
// gone, 0 to 1 (PASS_FROM s before it leaves the hand on, till PASS_TILL s
// after), and whether the man all is measured from is the one who threw it.
export type Passing = { soon: number; just: number; from: boolean };
export const PASS_FROM = 1;
export const PASS_TILL = 1.4;
export const seesPass = (pass: Passing | undefined): void => {
	sees(pass ? pass.soon : 0);
	sees(pass ? pass.just : 0);
	sees(pass?.from ? pass.just : 0);
};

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
	pass?: Passing;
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
	seesPass(g.pass);
	return goes(GUARD, offIn, offAcross);
};

// prettier-ignore
const GUARD: StepNet = {
	on: [
		[0.0361, -0.1276, 0.0388, 0.044, -0.0292, -0.0277, 0.043, 0.7127, 0.0939, 0.0584, 0.0658, -0.0529, -0.0325, 0.1793, -0.0147, 2.4507, -0.3244, -0.5543, -0.1117, -0.1084, -0.0704, 0.1085, -0.0703],
		[0.1073, -0.1248, -0.1462, -0.0543, 0.0953, 0.0137, -0.0661, 0.0337, 0.7074, -0.021, 0.1096, -0.0638, -0.063, 0.5994, 0.0466, 1.4975, 0.5741, -0.1291, 0.0309, -0.0494, -0.0502, -0.0272, -4.2592],
	],
	sees: [
		[0.0004, -0.0325, -0.2687, 0.0753, 0.0237, 0.0242, 0.0333, -0.045, -0.2246, 0.0175, -0.0472, 0.0069, 0.0675, -0.0099, -0.0136, 0.4002, 0.2064, 0.1137, 0.0109, -0.1072, -0.0617, 0.0771, 0.2755],
		[-0.0393, 0.0322, 0.1086, 0.0095, 0.0705, 0.023, 0.0576, 0.061, 0.0933, 0.0012, 0.0004, -0.0219, -0.0063, -0.5423, -0.0503, -0.8816, -0.4073, 0.7531, 0.0424, 0.0459, 0.0708, 0.0312, 0.3188],
		[0.0228, -0.1139, -0.2036, 0.0611, -0.0408, -0.0457, -0.0314, -0.1304, -0.0177, -0.0315, -0.0087, -0.0294, -0.0175, -0.0081, -0.0267, -1.7579, 0.0384, -0.1841, 0.014, -0.1276, -0.0063, 0.1264, 0.766],
		[-0.0098, -0.2124, -0.12, 0.0735, -0.023, 0.0051, -0.0022, -0.034, 0.0608, -0.0154, -0.0175, -0.0039, -0.0079, -0.1766, 0.0014, -1.2048, -0.2854, 0.0533, -0.0148, -0.1279, -0.0981, -0.09, 1.2437],
		[0.0626, -0.0079, -0.0566, -0.0396, -0.0064, -0.0196, 0.0079, 0.0607, -0.0597, -0.0585, 0.0033, 0.0263, 0.0581, 0.0858, -0.0618, 0.2092, 0.4574, -0.286, -0.0095, 0.0864, 0.06, -0.1193, -0.683],
		[0.0334, 0.0239, -0.0733, -0.0551, -0.0349, -0.0214, -0.0704, -0.0371, 0.0243, -0.0318, 0.0283, 0.1139, -0.0101, -0.5725, -0.0371, -1.2362, 0.1221, -0.084, 0.0133, 0.0459, 0.0433, -0.145, -0.6779],
		[0.0273, 0.0162, 0.0398, 0.0155, -0.0529, 0.0083, -0.0363, 0.001, 0.061, -0.0268, -0.0362, 0.0018, -0.0358, -0.063, -0.0246, 0.1664, -0.1362, -0.1164, -0.0515, -0.0588, 0.0294, 0.0326, -0.2985],
		[-0.0785, 0.0582, 0.0683, -0.0446, 0.0441, 0.019, 0.0055, -0.0002, -0.0407, 0.026, 0.0353, 0.1259, 0.0299, 0.0406, 0.0285, 0.4501, -0.5313, -0.7049, 0.0465, -0.0612, -0.0732, 0.1688, 0.6547],
		[-0.0549, 0.0551, -0.3189, -0.0022, 0.0247, -0.0365, 0.0382, -0.0509, 0.035, -0.0441, 0.0034, -0.0283, -0.0437, -0.1647, -0.0268, -0.2053, 0.5471, 0.5244, 0.0343, -0.0121, 0.0298, -0.1303, 0.9059],
		[-0.033, 0.0614, -0.0678, 0.0649, 0.0771, 0.0156, 0.0078, -0.0044, 0.0014, -0.0724, -0.0906, -0.0198, -0.0167, 0.0632, -0.0036, -2.4801, 0.2536, 0.2632, -0.0012, -0.0169, -0.0446, -0.0169, -0.4397],
		[0.0431, -0.2343, -0.0481, 0.0678, 0.0623, 0.0636, 0.0215, -0.0301, 0.0021, -0.0384, 0.0142, -0.0045, -0.0015, -0.236, 0.01, -0.171, 0.1005, 0.3058, 0.0265, 0.1573, 0.1645, 0.0868, -0.6025],
		[-0.0093, 0.0376, 0.1434, -0.0322, -0.0494, -0.0359, 0.0069, 0.0921, 0.1037, 0.0272, 0, -0.0412, -0.0494, 0.4283, -0.0064, -1.6052, -0.0552, 0.1525, 0.0266, -0.1294, -0.0359, -0.0267, -0.7974],
		[-0.0023, -0.0657, 0.0105, 0.069, -0.0479, -0.0056, 0.0566, -0.06, 0.0537, 0.0563, -0.0464, -0.0407, 0.0017, -0.2913, 0.0032, -0.5111, -0.2552, -0.016, -0.0107, -0.1615, -0.057, 0.0411, 1.0804],
		[-0.0518, -0.0845, -0.0203, 0.0385, 0.0028, 0.0113, -0.0305, -0.1569, 0.03, 0.0283, -0.0313, 0.0511, 0.0015, 0.2217, -0.0036, 1.1472, 0.0311, -0.228, 0.0248, -0.1004, -0.0683, 0.1518, 1.2432],
		[0.0131, -0.0101, 0.046, -0.024, -0.0562, -0.0549, -0.0155, 0.0136, 0.068, -0.0029, -0.0351, 0.0614, 0.0658, -0.0679, 0.0118, 0.0539, -0.8844, -0.4609, -0.0111, 0.0472, 0.0645, 0.0193, -0.132],
		[0.0279, -0.047, 0.1718, -0.1033, -0.1159, -0.06, -0.0221, 0.0598, 0.0719, 0.024, 0.0156, -0.0386, -0.018, 0.0582, 0.0308, 0.7787, -1.2647, -0.3931, -0.0264, 0.0504, 0.0743, -0.0227, -0.3613],
		[-0.0423, -0.33, -0.0094, 0.0828, -0.0055, 0.0032, 0.0533, -0.0389, -0.0541, -0.0448, -0.0024, 0.0039, 0.0137, -0.1688, 0.0049, -0.978, -0.7815, 0.129, -0.0459, -0.1382, -0.0681, 0.0091, 2.2035],
		[-0.0581, -0.0997, -0.2564, -0.0043, -0.0552, -0.0409, 0.0404, -0.0382, -0.0179, 0.0497, -0.0077, 0.1258, -0.0281, -0.0604, 0.0046, 0.6062, -0.2729, -0.1391, -0.0431, 0.1111, 0.0828, -0.1225, 2.5849],
		[-0.0402, 0.0361, -0.3989, -0.0595, 0.0201, -0.0272, 0.0643, 0.147, -0.1167, -0.0206, -0.0796, -0.0653, -0.04, -0.0044, 0.0045, 0.174, -1.3091, -0.026, 0.0354, 0.0794, 0.0553, -0.1189, 1.0152],
		[-0.0271, 0.0016, 0.0529, 0.0189, 0.0076, 0.0257, 0.0036, -0.082, 0.0745, -0.0017, -0.0115, 0.0636, -0.06, 0.2384, -0.002, -1.304, 0.0858, -0.1366, 0.0054, -0.0976, -0.0223, 0.1231, 0.8882],
		[-0.0592, -0.0023, -0.3735, -0.076, 0.011, -0.0098, 0.0414, 0.1532, 0.0014, 0.0669, 0.0125, -0.0207, 0.0388, 0.2598, -0.003, -2.6507, -0.4535, -0.2288, 0.018, 0.0412, 0.0237, -0.0494, 1.253],
		[0.0653, -0.0056, -0.2861, 0.1219, -0.0142, -0.0007, 0.0092, -0.0486, 0.0095, 0.0151, 0.0074, -0.0029, 0.0239, 0.2601, -0.0035, -0.5845, -0.1124, -0.0677, -0.0353, -0.101, -0.0428, 0.0778, -0.4831],
		[0.0287, 0.0013, 0.1218, -0.0617, -0.0393, 0.01, 0.0062, 0.1985, 0.0286, -0.001, -0.02, -0.0556, -0.0081, 0.0477, 0.0038, -2.9286, -0.2602, -0.4809, 0.0126, 0.0773, 0.0243, 0.024, -0.7595],
		[-0.0124, 0.0925, -0.4614, -0.0161, 0.0319, 0.0039, 0.0138, -0.108, -0.0591, 0.0066, 0.0636, 0.0079, 0.033, -0.0071, -0.0242, 0.1558, -0.2633, -0.001, -0.0004, -0.1203, -0.0452, 0.0437, 0.8649],
		[-0.0083, -0.0237, 0.0281, 0.0161, 0.0248, 0.0419, 0.114, 0.0719, -0.0178, -0.0444, -0.0217, 0.0233, -0.1042, -0.0137, -0.0742, -0.0655, 0.0213, 0.0113, -0.0004, 0.1582, 0.0529, -0.0389, -0.042],
		[-0.0145, 0.001, 0.0985, -0.0484, -0.0341, -0.0307, 0.0152, -0.0373, -0.0989, 0.0113, 0.0289, 0.0315, 0.0576, -0.0619, 0.0258, -0.1336, 0.0714, -0.0652, 0.0552, 0.0937, 0.0403, -0.1219, -0.0641],
		[0.0632, 0.0811, 0.0925, 0.0517, 0.0098, -0.0608, -0.01, 0.0425, -0.0844, 0.0224, 0.0135, 0.0347, -0.0634, -0.0467, -0.0006, -0.0893, 0.1322, -0.0062, -0.0033, 0.0917, 0.1373, -0.0736, 0.0252],
		[-0.0894, 0.0173, 0.057, 0.1045, 0.0194, 0.1437, -0.0269, -0.0543, 0.0489, -0.0464, 0.0871, -0.0491, -0.044, -0.053, -0.0905, -0.1079, 0.1028, 0.0888, 0.0759, -0.0041, 0.1978, -0.121, 0.118],
		[-0.0177, -0.0646, 0.0044, 0.0762, 0.0416, 0.0034, -0.034, -0.0586, 0.0556, 0.0557, -0.0251, -0.0357, 0.0087, -0.1056, -0.0567, 0.0981, -0.1118, -0.0191, -0.0645, 0.0963, 0.0847, -0.045, 0.043],
		[-0.0572, 0.055, 0.1054, 0.0427, 0.0913, 0.0325, 0.0678, -0.0056, -0.1609, -0.0269, -0.0517, -0.0968, 0.0468, -0.1358, -0.0326, -0.1547, 0.02, 0.0828, 0.0604, 0.0571, 0.1184, -0.0771, 0.0372],
	],
	does: [
		[0.6323, -1.0498, 1.0397, 1.2953, -1.1628, -1.3374, 0.1579, 0.6089, -0.3627, -0.7891, -3.9824, -0.3867, 1.3041, 1.3954, -0.3254, -0.22, 2.6107, -1.3345, -1.498, 0.8135, -1.797, 0.9566, -1.9132, 0.4257, -0.02, -0.0083, -0.0112, -0.0611, -0.0193, -0.0277],
		[3.0557, -1.0214, -0.1311, -0.662, 0.6421, -0.6689, -0.9173, 0.3172, 1.0705, -1.1063, -0.2162, -1.9718, -0.7233, -0.4362, -1.2338, -1.7394, 1.0547, 0.5229, 1.7394, -1.1669, 0.4501, 0.3876, -0.7219, 1.647, -0.0013, 0.0241, 0.0053, -0.013, -0.0426, 0.0458],
	],
};
