// HIS PULL-UP: the man with the ball who is to shoot a two off the rim - a
// jumper, a floater, a hook (the sim's mid-range and post shots) - is no
// farther out from the rim than where he shoots, each tenth of the last
// 1.5 s, than his place among NBA shooters of it allows (SportVU 2015-16,
// 75 training games: 3,650 such shots, the play-by-play's word on each, the
// shooter holding it). An NBA man has done his going in by then: from 16 ft
// out, half a second before the shot half of them are within 0.2 ft of the
// rim distance they shoot from and 95 in 100 within 1.8 ft - the last of it
// is the stop, the step to the side, the step back, with the man in front
// giving way. Ours took their spot at a run straight in at the rim, at the
// man in front of them, and went up with him on top: a long two let go
// still coming in 3 ft a second and more, half a second before, 26 in 100
// (NBA 7), and into a man within 4 ft in front 9 in 100 (NBA 0.1). See
// engine.ts (PULL) for how it is held: his place taken as he has it 1.5 s
// out (or at his catch, later), then no farther out than that place allows,
// as driveQ keeps his way in and spotIn keeps him from going inside it.

// PULL_TAB[c][k - 1][q]: where he shoots from (c: under PULL_RIM[0] ft from
// the rim, under PULL_RIM[1], farther), k tenths before the release (1..15),
// the 5th, 10th, .. 95th percentile of how much farther from the rim he is
// then than as he shoots, tenths of a foot (less than 0: in nearer; pooled
// over the tenths either side).
export const PULL_RIM = [10, 16];
export const pullClass = (r: number): number =>
	r < PULL_RIM[0]! ? 0 : r < PULL_RIM[1]! ? 1 : 2;
// prettier-ignore
export const PULL_TAB: number[][][] = [
	// under 10 ft
	[
		[-5, -3, -2, -2, -1, 0, 0, 1, 2, 2, 3, 4, 5, 6, 7, 9, 10, 13, 17],
		[-7, -4, -3, -2, -1, 0, 1, 1, 2, 3, 4, 5, 7, 8, 10, 12, 15, 19, 25],
		[-9, -6, -4, -2, -1, 0, 2, 3, 5, 6, 8, 10, 12, 14, 17, 20, 24, 28, 36],
		[-11, -7, -4, -2, 0, 1, 3, 6, 8, 10, 12, 15, 18, 21, 25, 29, 33, 39, 47],
		[-13, -8, -4, -2, 1, 3, 6, 9, 11, 14, 18, 21, 25, 30, 34, 39, 45, 51, 60],
		[-14, -8, -4, -1, 2, 6, 9, 12, 15, 19, 24, 28, 34, 39, 45, 50, 56, 63, 74],
		[-15, -7, -2, 2, 5, 9, 12, 16, 20, 25, 30, 37, 43, 50, 56, 62, 68, 76, 87],
		[-14, -5, 0, 5, 8, 12, 16, 20, 26, 31, 38, 46, 53, 60, 67, 74, 81, 89, 99],
		[-12, -3, 3, 7, 12, 16, 20, 26, 32, 38, 47, 56, 64, 71, 79, 86, 93, 101, 112],
		[-9, -1, 6, 10, 15, 20, 25, 31, 38, 46, 56, 66, 75, 83, 91, 98, 106, 113, 125],
		[-8, 2, 8, 13, 19, 24, 30, 37, 44, 54, 65, 76, 85, 94, 102, 109, 117, 126, 138],
		[-5, 5, 12, 17, 22, 28, 34, 42, 51, 63, 74, 86, 95, 106, 113, 121, 128, 137, 150],
		[-3, 7, 14, 20, 26, 32, 39, 47, 57, 70, 84, 95, 106, 115, 123, 131, 138, 148, 160],
		[-1, 10, 16, 23, 30, 36, 44, 53, 64, 77, 94, 104, 116, 125, 133, 140, 148, 157, 171],
		[2, 12, 19, 27, 33, 41, 50, 59, 71, 86, 103, 114, 125, 135, 142, 149, 157, 166, 182],
	],
	// 10-16 ft
	[
		[-9, -7, -5, -4, -3, -3, -2, -1, -1, 0, 0, 1, 1, 2, 3, 4, 6, 8, 11],
		[-11, -9, -7, -5, -4, -3, -2, -2, -1, 0, 0, 1, 2, 3, 4, 6, 8, 11, 17],
		[-15, -12, -10, -8, -7, -5, -4, -2, -1, 0, 1, 2, 4, 6, 8, 11, 14, 18, 25],
		[-19, -15, -13, -11, -8, -6, -5, -3, -1, 0, 2, 4, 7, 10, 13, 16, 21, 26, 34],
		[-23, -18, -15, -13, -10, -7, -5, -3, -1, 2, 5, 8, 11, 15, 19, 23, 28, 35, 44],
		[-27, -21, -17, -14, -11, -8, -5, -3, 1, 4, 8, 12, 16, 21, 25, 30, 38, 45, 55],
		[-30, -23, -18, -15, -12, -7, -4, -1, 4, 8, 13, 18, 23, 28, 33, 40, 48, 56, 68],
		[-32, -25, -19, -15, -11, -7, -3, 2, 7, 13, 20, 25, 31, 36, 43, 50, 59, 68, 79],
		[-34, -26, -18, -14, -9, -5, 0, 5, 11, 19, 26, 33, 39, 45, 52, 60, 69, 79, 91],
		[-34, -26, -17, -12, -8, -3, 3, 8, 16, 24, 33, 41, 47, 54, 62, 70, 80, 89, 102],
		[-34, -23, -16, -10, -5, 0, 6, 13, 21, 32, 41, 48, 56, 64, 72, 80, 89, 99, 113],
		[-34, -22, -14, -8, -3, 3, 10, 18, 27, 37, 48, 57, 65, 73, 81, 89, 98, 109, 122],
		[-33, -20, -12, -6, 0, 7, 15, 24, 34, 45, 56, 64, 73, 81, 89, 97, 107, 118, 130],
		[-32, -19, -10, -4, 2, 10, 19, 29, 40, 51, 63, 71, 80, 88, 97, 105, 114, 126, 138],
		[-31, -18, -9, -2, 5, 12, 23, 35, 47, 58, 69, 79, 87, 95, 103, 112, 121, 133, 145],
	],
	// 16 ft and out
	[
		[-4, -3, -2, -1, -1, -1, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 4],
		[-5, -3, -2, -2, -1, -1, -1, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 4, 6],
		[-7, -5, -4, -3, -2, -1, -1, 0, 0, 1, 1, 2, 2, 3, 3, 4, 5, 6, 9],
		[-10, -7, -5, -4, -3, -2, -1, 0, 0, 1, 2, 3, 3, 4, 5, 6, 7, 9, 13],
		[-13, -9, -7, -5, -4, -2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 9, 11, 14, 18],
		[-16, -11, -8, -6, -4, -3, -1, 0, 2, 3, 5, 6, 7, 9, 11, 13, 16, 19, 25],
		[-18, -13, -10, -7, -5, -3, -1, 2, 3, 5, 7, 9, 11, 13, 16, 19, 23, 27, 33],
		[-20, -15, -11, -8, -5, -3, 1, 3, 5, 8, 10, 13, 16, 19, 23, 26, 30, 35, 43],
		[-22, -16, -11, -8, -5, -1, 2, 5, 8, 12, 15, 19, 23, 27, 30, 34, 39, 45, 52],
		[-24, -16, -11, -7, -3, 1, 4, 7, 11, 16, 21, 25, 29, 33, 37, 42, 47, 53, 63],
		[-24, -15, -10, -5, -1, 2, 6, 11, 15, 21, 26, 31, 35, 40, 45, 50, 55, 61, 73],
		[-23, -14, -9, -3, 1, 5, 9, 14, 20, 26, 31, 36, 41, 46, 52, 57, 63, 70, 82],
		[-22, -13, -6, -1, 3, 7, 12, 18, 25, 31, 36, 42, 47, 53, 58, 63, 70, 78, 91],
		[-22, -11, -4, 1, 5, 10, 16, 24, 30, 35, 41, 47, 53, 59, 64, 70, 77, 86, 100],
		[-22, -10, -3, 2, 8, 14, 20, 27, 34, 40, 46, 52, 58, 63, 70, 76, 83, 93, 109],
	],
];

// (How hard he keeps to it: four times as hard as driveW keeps his way in -
// at that weight a long two let go still coming in, half a second out,
// fell 27 -> 16 in 100 in the engine's own frames, at 8 to 17.)
export const PULL_W = 32;
