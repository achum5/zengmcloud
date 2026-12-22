// THE COVERAGE CALLED, PLAYED. How a defense guards a ball screen is a call
// its two men in it play together: the screener's man switches onto the
// ball, traps it, shows on it, drops back or plays it level - the planner
// draws which by the team's own system (systems.ts). The mover knew the
// call, but the help's rooms (helpRoom.ts) and the man on the ball's
// (onBall.ts), fitted over every coverage together, pulled both men back to
// the league's middle: two teams whose real ones dropped on 45 and 76 in 100
// ball screens called 42 and 65 and played 55 and 58. And a mate nobody had
// planned a screen for set one with no call at all.
//
// So a ball screen or handoff on the man with the ball has its call - the
// plan's, or for one nobody planned, drawn as the mate comes from the same
// odds for a screen of his then, the team's system on them - and the
// screener's man is where NBA men playing that coverage were: each tenth
// from 1 s before it is set to 2.6 s after, his place from the man with it
// (along his way to the rim, and across it to the screener's side) by how far
// out the man with it is, where the screener is off him and how the two are
// going, with his own share of how NBA men differed. On a switch the man who
// was on the ball has the screener the same way (and the two trade men), in a
// trap he is on the ball with the other. (In the rest he fights over the
// screen or goes under it: screenRoute.ts.) Out of place, a man goes there no
// faster than nearly all of them went. Till the ball leaves the man the
// screen was for.
//
// COVER_TAB[c][knot]: c the coverage (switch, trap, show, drop, level: the
// screener's man; then the man on the ball in a switch, a trap); a knot each
// COVER_AT tenths from the trigger (engine.ts SCR_ON; a handoff's, the
// catch), between them straight. For each, hundredths of a foot along then
// across per [1, the man with it's distance from the rim /10 ft, the
// screener's place off him /10 ft (along, across), the man with it's pace
// /10 ft/s (along, across), the screener's (along, across)], then their
// spread about it along and across. Least squares on the 19,772 ball screens in
// 162 SportVU games of 2015-16, coverages as the action labeller has them.

// (How hard he is kept to it, as the man on the ball is to his: ON_BALL_W.)
export const COVER_W = 8;
// (Within this of his place, ft, as good as there.)
export const COVER_NEAR = 0.5;
// (His own share of how they differed: how much of the spread, and how much
// of his draw he keeps from one decision to the next, 0.2 s.)
export const COVER_OWN = 0.5;
export const COVER_KEEP = 0.9;
// (No faster there than this, ft/s, their 97th percentile: the screener's
// man, the man on the ball switched.)
export const COVER_PACE = [10.5, 11.7];
// (From this long before it is set, tenths: a defender's read of a planned
// one - engine.ts ACT_SEE; to this long after.)
export const COVER_FROM = 10;
export const COVER_TO = 26;
// (A switch's two men have traded men this long after it is set, tenths -
// till then each is on his own yet: NBA ones' median, the 3,861 switches in
// 200 games, by the matchup the nets were fitted with.)
export const COVER_TRADE = 10;
// (What is played is not all that was called, there or here: the ball goes
// early, the drive goes at the man dropping and he has it. So the odds of a
// call are such that what is PLAYED, as the labeller tells it, is each NBA
// team's own mix: this on the planner's, per coverage, and a team's system
// this much stronger. Fitted on 2,800 ball screens here - which call was played
// as what - to the 30 teams' mixes, 631 games: switch, trap, show, drop and
// level on 16, 5, 11, 60 and 8 in 100, drops on 45 to 77 by team.)
export const COVER_CALL = [-0.15, 1.4, -0.5, 1.3, -2.05];
export const COVER_LEAN = 2.7;
// (The knots, tenths from the trigger.)
export const COVER_AT = [-8, -4, 0, 3, 6, 9, 13, 18, 25];
// prettier-ignore
export const COVER_TAB: number[][][] = [
	// switch
	[
		[-151, 296, 740, 72, -38, -42, -65, -17, -21, 41, -100, 623, 10, 40, -66, -184, 277, 206],
		[-32, 233, 751, 157, 67, -33, -158, 18, -68, 33, -6, 562, -29, 109, -24, -257, 282, 200],
		[211, 177, 449, 14, 207, 68, -293, -50, 117, -47, 28, 473, -14, 141, 47, -361, 283, 197],
		[195, 167, 339, -62, 269, 62, -304, -68, 109, -51, 56, 320, -4, 148, 2, -328, 281, 199],
		[118, 189, 214, -90, 246, 23, -261, -18, 106, -42, 64, 91, 9, 33, -49, -162, 273, 191],
		[73, 206, 75, -74, 153, -3, -161, -4, 61, -18, 41, 16, 12, -69, -45, -81, 253, 170],
		[81, 194, -21, -45, -2, -21, -26, 18, 19, 1, 16, 18, 5, -115, -33, -52, 223, 149],
		[167, 147, -35, -15, -151, -8, 37, -2, -2, 7, 0, 21, -5, -146, 2, -16, 195, 142],
		[155, 139, 26, -10, -235, 13, 46, 2, 3, -9, 8, 42, 4, -193, 7, 10, 227, 175],
	],
	// trap
	[
		[-123, 195, 931, 107, -116, -26, 78, -54, -2, 54, -144, 676, 16, 77, -82, -179, 237, 196],
		[-13, 113, 1023, 235, 56, -58, 4, 17, -85, 47, -18, 560, -48, 215, -18, -235, 244, 185],
		[166, 46, 742, 200, 295, 75, -173, -67, 38, 1, -2, 396, -36, 249, 31, -256, 260, 173],
		[196, 28, 510, 141, 355, 88, -342, -176, -4, 7, 29, 274, -6, 217, -34, -185, 263, 180],
		[260, 47, 217, 44, 179, 56, -308, -133, -25, 4, 118, 80, 79, 81, -90, -96, 261, 205],
		[281, 71, 19, -42, -70, -19, -120, -23, -43, 9, 144, 26, 158, -31, -121, -31, 260, 247],
		[208, 100, 82, -29, -197, -52, -95, 28, 37, -25, 81, 94, 155, -88, -81, 43, 279, 305],
		[150, 110, 129, 21, -228, -4, 2, -20, 85, -19, 6, 168, -23, -158, -32, 32, 330, 372],
		[118, 115, 354, 29, -243, -10, -15, -7, -181, 82, 17, 335, 75, -20, -102, -71, 399, 391],
	],
	// show
	[
		[-101, 177, 844, 173, -36, -41, -51, -5, -113, 89, -127, 691, 1, 31, -107, -198, 260, 189],
		[91, 78, 818, 214, 72, 27, -215, -3, -182, 93, -41, 699, -49, 101, -58, -279, 268, 178],
		[364, 43, 429, -99, 233, 68, -223, 30, -1, -1, -8, 691, 20, 221, 1, -382, 279, 190],
		[329, 38, 291, -155, 231, 23, -74, -7, 33, -10, 4, 514, 47, 244, -74, -338, 276, 218],
		[319, 35, 144, -70, 29, 29, 50, -23, 74, -9, 41, 220, 100, 95, -154, -103, 270, 256],
		[354, 1, 194, -67, -122, 10, 72, 28, 62, 15, -17, 175, 106, -49, -123, 55, 271, 300],
		[259, 30, 304, -48, -182, -21, -30, 68, 60, 28, -107, 300, 19, -95, 3, 79, 287, 347],
		[62, 139, 320, -13, -151, -23, -112, 33, 85, -2, -93, 408, -55, -95, 88, -18, 336, 380],
		[111, 170, 317, -12, -150, -9, -190, 16, 1, -3, -7, 414, -47, -54, 58, -210, 442, 388],
	],
	// drop
	[
		[97, 307, 572, 34, -14, -34, -51, -40, -94, 41, -26, 530, -15, 66, -66, -191, 262, 223],
		[171, 253, 631, 118, 16, -35, -73, -20, -48, 27, -22, 452, -11, 77, -65, -224, 259, 215],
		[206, 254, 575, 67, 56, 32, -86, -54, 40, -23, 48, 486, -33, 66, 19, -232, 253, 217],
		[200, 281, 457, 32, 24, 47, -74, -78, 1, -16, 93, 422, -21, 60, -31, -213, 252, 234],
		[178, 304, 381, -3, -9, 35, -88, -50, -11, -14, 156, 275, 51, -4, -112, -125, 254, 251],
		[158, 326, 328, -21, -47, 16, -83, -34, -9, -6, 145, 209, 80, -73, -121, -38, 259, 271],
		[98, 360, 303, -29, -71, -7, -75, -25, -16, 4, 87, 241, 62, -73, -80, -16, 265, 297],
		[96, 365, 327, -28, -84, -13, -91, -8, -12, 1, 45, 299, 43, -15, -52, -36, 290, 328],
		[27, 365, 393, -24, -32, -23, -188, -2, 15, -12, 30, 321, 19, -8, -31, -92, 355, 350],
	],
	// level
	[
		[101, 122, 792, 91, -14, -9, -47, -27, -63, 71, -82, 663, -17, 10, -59, -227, 205, 197],
		[228, 37, 871, 39, 4, 24, -40, -47, -123, 68, -49, 781, 30, 23, -51, -321, 175, 226],
		[296, 3, 895, -49, -1, 18, -43, 11, 38, -3, -95, 1041, 34, 127, -71, -493, 158, 273],
		[307, -13, 881, -11, 17, 13, -145, 12, 74, 2, -106, 963, 53, 239, -120, -601, 162, 333],
		[257, 15, 825, 20, 42, 38, -222, -6, 154, 10, -174, 516, 67, 108, -82, -381, 176, 370],
		[242, 51, 726, 1, 7, 33, -263, -25, 249, -1, -217, 309, -3, -94, -20, -237, 202, 381],
		[201, 106, 599, -15, -44, 28, -215, -17, 205, 5, -179, 333, -22, -162, 62, -177, 255, 399],
		[154, 151, 531, -15, -65, 21, -225, -42, 83, 23, -96, 403, 4, -132, 71, -208, 332, 420],
		[140, 181, 442, -9, -102, 72, -151, -14, 30, 42, -64, 395, -31, -43, 63, -220, 435, 438],
	],
	// the man on the ball: switch
	[
		[-73, 77, 518, 80, -121, -61, 342, 1, -175, 12, 78, 170, -50, -181, 17, 55, 201, 144],
		[68, -15, 851, 30, -200, 15, 324, -2, -68, 2, 16, 482, 25, -292, -20, 122, 157, 133],
		[62, -4, 863, -45, -101, 11, 172, 35, -13, 7, -12, 577, 7, -178, -35, 84, 141, 129],
		[-9, 8, 884, 16, -81, 7, 31, 35, -14, 2, 24, 570, -3, -169, -39, 7, 169, 151],
		[18, 16, 842, 80, -116, 38, -121, 31, 16, 11, -4, 541, -50, -199, -64, -45, 200, 183],
		[39, 46, 763, 57, -156, 34, -183, 44, 5, 25, -14, 563, -70, -198, -50, -38, 224, 212],
		[-13, 111, 658, 54, -189, 39, -178, 56, -20, 23, 30, 596, -27, -178, -42, -11, 242, 231],
		[-116, 184, 622, 45, -126, 44, -175, 48, -33, 15, 32, 658, 2, -131, -27, -38, 266, 242],
		[-92, 221, 590, 29, -104, 10, -192, 15, -16, 21, 4, 631, -15, -48, -26, -219, 316, 260],
	],
	// trap
	[
		[-173, 80, 556, 103, -239, -99, 324, -46, -236, 18, 117, 164, -73, -194, 30, 40, 184, 134],
		[-89, 3, 851, 163, -181, -3, 284, -30, -106, 9, 30, 463, 5, -272, -47, 124, 136, 118],
		[-40, 6, 759, 13, -35, 41, 73, -2, 11, -3, -15, 470, 34, -144, 2, 25, 113, 109],
		[-132, 33, 639, 22, -4, 37, -137, -28, 7, -2, -19, 340, 16, -128, 25, -96, 124, 117],
		[-168, 68, 498, 29, -21, 38, -233, 4, -17, 15, -58, 223, -20, -175, 23, -125, 140, 129],
		[-187, 101, 344, 26, -54, 35, -213, 29, -24, 17, -49, 164, -37, -218, 26, -78, 159, 140],
		[-183, 133, 190, 14, -111, 21, -170, 15, -31, 8, -19, 139, -24, -225, 26, -79, 186, 150],
		[-217, 160, 99, 36, -143, 67, -51, -2, -72, 9, 38, 119, 19, -241, 11, -64, 222, 186],
		[-22, 123, 42, -9, -199, 37, -73, -41, -48, 15, 5, 92, 61, -260, -11, -67, 274, 231],
	],
];

// Where he is to be, into `out` (x, y): the coverage's row `c`, `tau` tenths
// from the trigger, the man with it at (hx, hy) going (hvx, hvy) ft/s, the
// screener at (kx, ky) going (kvx, kvy), the rim at (rx, ry); `side` the side
// of the way to the rim the screener is on (1 or -1), (u, v) his own draws.
export const coverPlace = (
	out: Float64Array,
	c: number,
	tau: number,
	hx: number,
	hy: number,
	hvx: number,
	hvy: number,
	kx: number,
	ky: number,
	kvx: number,
	kvy: number,
	rx: number,
	ry: number,
	side: number,
	u: number,
	v: number,
): void => {
	const r = Math.max(1e-3, Math.hypot(rx - hx, ry - hy));
	const ax = (rx - hx) / r;
	const ay = (ry - hy) / r;
	const bx = -ay * side;
	const by = ax * side;
	const n = COVER_AT.length;
	const q = Math.max(COVER_AT[0]!, Math.min(COVER_AT[n - 1]!, tau));
	let j = 0;
	while (j < n - 2 && q >= COVER_AT[j + 1]!) {
		j++;
	}
	const f = (q - COVER_AT[j]!) / (COVER_AT[j + 1]! - COVER_AT[j]!);
	const lo = COVER_TAB[c]![j]!;
	const hi = COVER_TAB[c]![j + 1]!;
	const at = (i: number) => (lo[i]! + (hi[i]! - lo[i]!) * f) / 100;
	const line = (i: number) =>
		at(i) +
		(at(i + 1) * r +
			at(i + 2) * ((kx - hx) * ax + (ky - hy) * ay) +
			at(i + 3) * ((kx - hx) * bx + (ky - hy) * by) +
			at(i + 4) * (hvx * ax + hvy * ay) +
			at(i + 5) * (hvx * bx + hvy * by) +
			at(i + 6) * (kvx * ax + kvy * ay) +
			at(i + 7) * (kvx * bx + kvy * by)) /
			10;
	const along = line(0) + at(16) * u;
	const across = line(8) + at(17) * v;
	out[0] = hx + along * ax + across * bx;
	out[1] = hy + along * ay + across * by;
};
