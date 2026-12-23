// OFF HIS SCREEN: how the screener goes from where he set a ball screen to
// where he is 2 s after it was set (see engine.ts).
//
// NBA screeners were on their way before they were off it: 2 ft from where
// they set it they were going 6 ft a second already, at their quickest half
// way to the rim, and eased in there. Ours stood till then - how long he stays
// is how long he is within 2 ft of it, and he was held to the spot all of it -
// and set off from nothing: a second after it was set those going farthest had
// come 2.6 ft nearer the rim (NBA 4.0), after a second and a half 5.3 (7.7),
// at 14 ft a second with the time up and 2 ft short of where he was told. So a
// drive off a screen had half as many screeners running in behind it.
//
// Fitted on 60 SportVU games of 2015-16 (screens as the engine sees them set,
// with 2 s till the shot); on 21 held out his place 0.4 s on is within 0.4 ft
// of this half the time, 0.8 ft 8 in 10.
import { between } from "./screenUse.ts";

// (How long he stays, tenths; how far he is to go, ft.)
const STAY = [2, 4, 6, 8, 10, 12, 15, 18];
const WAY = [4, 9, 14, 18];
// ROLL_TAB[way][stay][tenth since it was set]: how much of the way he has come,
// in 100.
// prettier-ignore
const ROLL_TAB: number[][][] = [
	[
		[0, 9, 19, 28, 38, 46, 53, 63, 68, 74, 81, 88, 91, 95, 97, 99, 99, 98, 99, 99, 100],
		[0, 6, 14, 22, 30, 38, 46, 52, 61, 66, 70, 74, 79, 84, 88, 90, 92, 95, 97, 98, 100],
		[0, 4, 8, 13, 19, 24, 31, 37, 43, 50, 56, 61, 68, 73, 78, 82, 86, 90, 93, 97, 100],
		[0, 2, 5, 8, 12, 17, 22, 30, 36, 41, 49, 56, 62, 69, 74, 79, 84, 89, 93, 97, 100],
		[0, 1, 2, 4, 7, 9, 13, 18, 25, 30, 37, 45, 52, 59, 65, 72, 78, 84, 90, 95, 100],
		[0, 0, -1, 0, 0, 1, 4, 8, 12, 18, 25, 31, 39, 48, 56, 65, 73, 79, 86, 94, 100],
		[0, -3, -5, -7, -8, -7, -6, -4, -1, 4, 8, 14, 21, 30, 37, 46, 57, 67, 79, 90, 100],
		[0, -2, -5, -7, -10, -10, -12, -13, -9, -4, -3, 0, 6, 14, 23, 34, 46, 57, 72, 85, 100],
	],
	[
		[0, 6, 13, 21, 28, 34, 40, 46, 53, 59, 65, 71, 77, 82, 85, 88, 91, 94, 96, 98, 100],
		[0, 4, 9, 14, 19, 25, 30, 36, 42, 48, 55, 60, 66, 71, 76, 81, 85, 90, 93, 97, 100],
		[0, 2, 4, 7, 11, 15, 20, 25, 31, 37, 43, 49, 55, 61, 67, 73, 79, 85, 90, 95, 100],
		[0, 0, 1, 2, 5, 7, 11, 16, 20, 26, 32, 39, 46, 53, 60, 67, 74, 81, 88, 94, 100],
		[0, -1, -2, -2, -1, 1, 3, 7, 12, 18, 24, 30, 37, 44, 52, 60, 68, 76, 84, 92, 100],
		[0, -2, -4, -6, -6, -6, -4, -2, 1, 6, 11, 18, 25, 33, 42, 50, 60, 70, 80, 90, 100],
		[0, -3, -6, -10, -12, -14, -14, -13, -10, -6, -3, 2, 10, 17, 27, 37, 48, 60, 73, 87, 100],
		[0, -3, -6, -10, -11, -14, -15, -15, -14, -11, -9, -4, 2, 10, 19, 30, 43, 56, 70, 85, 100],
	],
	[
		[0, 4, 9, 14, 20, 25, 31, 37, 43, 49, 54, 61, 66, 71, 76, 82, 86, 90, 94, 97, 100],
		[0, 2, 6, 9, 14, 19, 24, 29, 35, 42, 48, 54, 60, 66, 72, 77, 82, 87, 92, 96, 100],
		[0, 1, 2, 4, 7, 10, 15, 20, 26, 32, 38, 45, 51, 58, 64, 71, 77, 83, 89, 95, 100],
		[0, -1, -1, 0, 1, 4, 7, 11, 16, 22, 28, 34, 42, 49, 57, 64, 72, 80, 87, 94, 100],
		[0, -2, -3, -3, -3, -1, 0, 4, 8, 13, 19, 26, 33, 41, 49, 58, 67, 75, 84, 92, 100],
		[0, -2, -4, -5, -6, -6, -5, -3, 0, 5, 11, 17, 25, 32, 42, 50, 61, 71, 81, 90, 100],
		[0, -3, -6, -9, -10, -11, -11, -10, -8, -4, 2, 8, 15, 22, 31, 41, 52, 64, 76, 88, 100],
		[0, -3, -7, -11, -14, -16, -18, -18, -16, -12, -9, -4, 2, 10, 19, 31, 43, 56, 71, 86, 100],
	],
	[
		[0, 3, 8, 12, 17, 23, 28, 33, 40, 45, 51, 57, 63, 69, 74, 79, 85, 89, 93, 97, 100],
		[0, 2, 4, 8, 12, 16, 22, 27, 33, 39, 45, 51, 57, 64, 70, 76, 81, 86, 91, 96, 100],
		[0, 0, 1, 3, 6, 9, 14, 19, 25, 30, 37, 43, 50, 57, 64, 70, 77, 83, 89, 95, 100],
		[0, -1, -1, 0, 1, 4, 7, 11, 15, 21, 27, 34, 41, 48, 56, 64, 72, 79, 86, 93, 100],
		[0, -2, -2, -3, -2, -1, 2, 5, 9, 14, 20, 26, 34, 41, 50, 58, 67, 75, 84, 92, 100],
		[0, -2, -3, -4, -5, -4, -2, 0, 3, 8, 14, 21, 29, 37, 46, 54, 64, 73, 82, 91, 100],
		[0, -3, -6, -8, -10, -10, -10, -8, -6, -2, 4, 10, 17, 25, 34, 45, 56, 66, 77, 89, 100],
		[0, -3, -6, -8, -10, -11, -11, -10, -8, -4, 0, 6, 12, 19, 28, 38, 50, 63, 75, 88, 100],
	],
];

// He goes on by as much of the way as they did in the time; and if he is off
// where they were by then he makes up this much of it, and keeps this much of
// any pace of his own.
export const ROLL_BACK = 0.8;
export const ROLL_PACE = 0.26;
// (Within this of it, ft.)
export const ROLL_NEAR = 0.3;
// (With this little of the way to go, ft, or a shot so soon that he is hardly
// off it by then: nothing asked.)
export const ROLL_LEAST = 2.5;
export const ROLL_SHARE = 0.25;
// (From this many tenths before he is off it; one the man with it has gone by
// sooner than he was to stay is off it this many on.)
export const ROLL_LEAD = 3;

const share = (way: number, stay: number, tenth: number): number => {
	const [i, a] = between(WAY, way);
	const [j, b] = between(STAY, stay);
	const at = (r: number[][]) =>
		r[j]![tenth]! * (1 - b) + r[Math.min(j + 1, STAY.length - 1)]![tenth]! * b;
	return (
		(at(ROLL_TAB[i]!) * (1 - a) +
			at(ROLL_TAB[Math.min(i + 1, WAY.length - 1)]!) * a) /
		100
	);
};

// How much of the way to where he is `by` tenths after it was set he has come
// at each tenth of `at` (none past `by`) - `far` ft off, having stayed `stay`
// tenths. Undefined: nothing asked of him.
export const rollShares = (
	far: number,
	stay: number,
	by: number,
	at: readonly number[],
): number[] | undefined => {
	if (far < ROLL_LEAST) {
		return;
	}
	const end = share(far, stay, by);
	if (end < ROLL_SHARE) {
		return;
	}
	// (Cut short by the shot, he was on his way farther.)
	const way = far / end;
	const all = share(way, stay, by);
	return at.map((q) => share(way, stay, Math.min(q, by)) / all);
};
