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
		[0.0519, -0.1431, 0.057, -0.004, -0.0307, -0.0451, 0.03, 0.712, 0.0823, 0.0437, 0.0634, -0.1051, -0.027, 0.13, -0.0149, 0.849, -0.3611, -0.1112, -0.1322, 0.0924],
		[0.0996, -0.0892, -0.0386, -0.0427, 0.0811, 0.0361, -0.0541, 0.1016, 0.7677, 0.0272, 0.1227, -0.0424, -0.0739, 0.5549, 0.0262, 1.354, 0.0187, -0.5156, 0.0378, -4.0938],
	],
	sees: [
		[0.0024, -0.0203, -0.3354, 0.0585, 0.0267, 0.008, 0.0339, -0.0518, -0.2123, 0.0013, -0.0668, -0.017, 0.0511, -0.0293, -0.0158, 0.2862, 0.1957, 0.0401, 0.0104, 0.3528],
		[-0.03, 0.0317, 0.0389, 0.0209, 0.0376, 0.0113, 0.0365, 0.065, 0.0416, -0.0042, -0.0134, -0.0168, 0.0201, -0.3838, -0.0363, -0.7226, -0.2475, 0.6497, 0.0371, 0.2596],
		[0.0068, -0.0853, -0.2127, 0.034, -0.0467, -0.0425, -0.0394, -0.11, -0.0332, -0.0056, -0.0179, -0.0013, -0.0163, -0.0595, -0.0122, -1.827, 0.136, -0.1223, 0.0087, 0.4868],
		[-0.0345, -0.2, -0.1346, 0.0974, -0.0246, 0.0331, -0.0078, 0.0242, 0.0531, 0.0316, -0.0172, 0.0519, 0.0046, -0.1104, 0.0112, -1.1375, -0.1111, 0.1196, -0.029, 1.3397],
		[0.0474, -0.0129, -0.0738, -0.0261, -0.0117, -0.0193, 0.004, 0.0543, -0.0313, -0.0659, 0.0126, 0.0163, 0.0561, 0.1088, -0.0458, 0.1735, 0.3146, -0.3929, -0.0044, -0.5768],
		[0.017, 0.0267, -0.0703, -0.022, 0.014, -0.0137, -0.0095, -0.0534, 0.0439, -0.0495, 0.0496, 0.1248, 0.0033, -0.4193, -0.0005, -0.5321, 0.0854, -0.2529, 0.0224, -0.3242],
		[0.0259, 0.0299, 0.0608, -0.0024, -0.045, -0.016, -0.0354, -0.0108, 0.0128, -0.0282, -0.0448, 0.0074, -0.0208, -0.0309, -0.0283, 0.1404, -0.0234, -0.0121, -0.0267, -0.3654],
		[-0.0511, 0.0363, 0.044, -0.0512, 0.0566, 0.0214, 0.0023, -0.0082, -0.0491, -0.0159, 0.0184, 0.0476, -0.0098, -0.1121, -0.0129, 0.2782, -0.7222, -0.352, 0.0224, 0.8819],
		[-0.0513, 0.0561, -0.287, 0.0224, -0.0271, -0.0167, -0.001, -0.0284, -0.0038, -0.0188, -0.0333, -0.0033, -0.0657, -0.0267, -0.0018, -0.3438, 0.4931, 0.3782, 0.0357, 0.7634],
		[-0.0377, 0.0585, -0.0469, 0.0262, 0.0545, -0.0407, 0.0059, -0.0035, 0.0155, -0.0717, -0.0852, -0.0072, -0.0218, 0.1706, 0.0109, -1.5886, 0.3856, 0.2731, 0.0012, -0.0528],
		[0.04, -0.2872, -0.0116, 0.0509, 0.0372, 0.052, 0.0305, -0.0331, 0.001, -0.0255, 0.0115, -0.0018, 0.0068, -0.0985, 0.0165, -0.4129, -0.0471, 0.2612, 0.0359, -0.7794],
		[-0.0012, 0.0525, 0.1037, -0.0451, -0.0783, -0.0263, -0.0003, 0.0473, 0.0952, -0.0075, 0.011, -0.0767, -0.0389, 0.3932, -0.0007, -1.0581, 0.0022, 0.1874, 0.0486, -0.7562],
		[-0.0068, -0.0742, 0.0905, 0.0128, -0.044, -0.0409, 0.0432, -0.0545, 0.0403, 0.0652, -0.0487, -0.0285, 0.0146, -0.3247, 0.0135, -0.4077, -0.0172, 0.2294, -0.0174, 1.0908],
		[-0.0389, -0.0738, -0.0017, 0.0487, 0.0075, 0.0319, -0.0232, -0.1561, 0.027, 0.0186, -0.0228, 0.0344, 0.0192, 0.1711, 0.002, 1.2563, 0.1517, -0.1088, 0.029, 1.1206],
		[0.0046, 0.002, 0.0575, 0.0069, -0.0177, -0.0513, 0.005, -0.0174, 0.0251, 0.0029, -0.004, 0.0813, 0.1487, -0.0806, -0.0008, 0.203, -0.7277, -0.6119, 0.0184, 0.0487],
		[0.0126, -0.066, 0.1386, -0.0722, -0.1028, -0.0476, -0.0218, 0.0338, 0.014, 0.0264, 0.0077, -0.0431, -0.0052, 0.1219, 0.0153, 0.7714, -1.3756, -0.318, -0.0137, 0.172],
		[-0.0405, -0.3169, -0.0027, 0.0676, 0.0104, -0.0107, 0.0581, -0.0387, -0.0594, -0.0502, -0.0073, 0.0096, 0.0113, -0.1855, 0.0024, -0.7487, -0.5631, 0.1502, -0.0487, 2.0939],
		[-0.077, -0.0912, -0.2179, 0.0233, -0.0251, -0.0272, 0.0588, -0.0515, 0.0211, 0.024, 0.0109, 0.0983, -0.03, -0.1013, -0.011, 0.5085, -0.4377, -0.2281, -0.0297, 2.5255],
		[-0.0343, 0.0532, -0.3387, -0.0471, 0.0259, -0.0253, 0.0623, 0.1588, -0.0888, -0.0102, -0.0627, -0.0563, -0.0255, -0.0141, -0.0123, 0.1027, -0.9271, -0.109, 0.0534, 0.8585],
		[-0.0374, -0.0027, 0.0182, -0.0048, 0.0024, 0.0046, 0.0051, -0.0727, 0.0628, 0.0035, -0.0047, 0.0725, -0.0476, 0.2375, 0.0043, -1.1317, 0.2512, -0.0837, -0.0008, 0.853],
		[-0.0673, 0.0036, -0.3079, -0.0968, 0.0275, 0.0135, 0.024, 0.1005, -0.0239, 0.0725, -0.0195, 0.0057, -0.0008, 0.1672, 0.0064, -2.2992, -0.2908, -0.0755, 0.0364, 1.3566],
		[0.043, 0.0125, -0.2636, 0.0688, -0.0032, -0.0429, 0.022, -0.0515, -0.0013, 0.0303, 0.0033, 0.0287, 0.0269, 0.2853, 0.0084, -1.3694, -0.3078, -0.2064, -0.0178, -0.4521],
		[0.0342, -0.0678, 0.1051, -0.0349, -0.0278, 0.0611, 0.0198, 0.159, 0.0184, -0.0146, -0.0216, -0.0958, -0.0026, -0.0282, -0.0064, -2.4451, -0.3675, -0.3513, -0.0154, -0.5902],
		[-0.014, 0.0787, -0.4058, -0.0092, 0.0474, 0.0238, 0.0218, -0.0863, -0.1047, 0.0302, 0.0303, 0.0303, 0.0332, 0.0067, -0.0186, -0.2245, -0.1386, -0.0172, -0.0137, 0.8361],
	],
	does: [
		[0.5644, -1.1609, 0.7706, 1.4295, -1.0578, -1.2968, 0.0769, -0.292, -0.5635, -1.1245, -4.1621, -0.3808, 1.3882, 1.3795, -0.3073, -0.3353, 2.4885, -1.2842, -1.3899, 0.8685, -1.7083, 0.8851, -1.9187, 0.5043],
		[3.1382, -0.4118, 0.0909, -0.7175, 0.5855, -0.467, -0.846, 0.4285, 0.9498, -1.2151, -0.199, -1.6615, -0.768, -0.3598, -1.0902, -1.4673, 1.0364, 0.7016, 1.6466, -1.2229, 0.5492, 0.2278, -0.8027, 1.6803],
	],
};
