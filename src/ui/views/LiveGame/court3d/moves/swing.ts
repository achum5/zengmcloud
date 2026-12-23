// HOW A FOOT GOES THROUGH A STEP, as NBA men's do on film: up off the floor,
// over it and down to where it comes down next - how high its toes are and
// how far its heel is up over them, by how fast he goes and which way (227
// men, two games: 968 steps going on the way he faces, 654 across it or
// back). Running, his heel comes up behind him and his toes half a foot and
// more off the floor; walking, they clear it by an inch or two; and stepping
// across or back the foot is carried near flat, an inch off the floor - never
// popped up onto its toes. (Ours went along with its toes an inch or two up
// however fast he ran, and up on them 40 degrees and more at every little
// step to the side: tapping.)
//
// And A FOOT FOLLOWS THROUGH BEHIND HIM. Off the floor it goes on back from
// under his hips for a tenth of a second and more - running, the best part
// of a foot further back than where he left the floor, his thigh well behind
// him and his shin folding up - and only then comes through, quickest under
// him, out a little past where it lands and back down onto it. (Ours came
// forward from the moment it was up, as far ahead of film's as 1.3 feet at
// a run: every man ran with his thighs out in front of him, sat down.)
//
// Each a pace (feet a second), then toes up (feet), heel over toes
// (degrees) and how far back it is of a plain easing from where it was off
// his hips to where it will be (a share of how far his hips go while it is
// up) at every tenth of the way through.
type Swing = {
	at: number;
	toe: readonly number[];
	heel: readonly number[];
	back: readonly number[];
};
const ON: readonly Swing[] = [
	{
		at: 1.5,
		toe: [0, 0.05, 0.08, 0.1, 0.11, 0.11, 0.1, 0.09, 0.07, 0.05, 0],
		heel: [20, 23, 25, 26, 24, 20, 16, 13, 10, 5, 0],
		back: [0, 0, 0, 0.01, 0.03, 0.05, 0.06, 0.06, 0.06, 0.04, 0],
	},
	{
		at: 3,
		toe: [0, 0.06, 0.09, 0.11, 0.12, 0.11, 0.1, 0.09, 0.08, 0.06, 0],
		heel: [26, 31, 36, 35, 31, 25, 18, 12, 8, 4, 0],
		back: [0, 0.01, 0.02, 0.04, 0.07, 0.08, 0.08, 0.08, 0.07, 0.03, 0],
	},
	{
		at: 5.5,
		toe: [0, 0.08, 0.14, 0.17, 0.17, 0.15, 0.13, 0.13, 0.12, 0.08, 0],
		heel: [32, 41, 46, 45, 38, 29, 19, 10, 3, 0, 0],
		back: [0, 0.03, 0.05, 0.06, 0.07, 0.06, 0.04, 0.03, 0.01, 0, 0],
	},
	{
		at: 8.5,
		toe: [0, 0.11, 0.2, 0.28, 0.3, 0.27, 0.22, 0.18, 0.14, 0.09, 0],
		heel: [31, 43, 52, 55, 53, 45, 32, 19, 8, 2, 0],
		back: [0, 0.055, 0.1, 0.13, 0.14, 0.13, 0.1, 0.04, 0, -0.02, 0],
	},
	{
		at: 11.5,
		toe: [0, 0.13, 0.3, 0.48, 0.55, 0.5, 0.37, 0.25, 0.17, 0.1, 0],
		heel: [30, 46, 57, 61, 59, 55, 43, 25, 9, 2, 0],
		back: [0, 0.065, 0.115, 0.135, 0.135, 0.13, 0.1, 0.045, 0, -0.02, 0],
	},
	{
		at: 15,
		toe: [0, 0.19, 0.47, 0.76, 0.87, 0.74, 0.51, 0.33, 0.2, 0.1, 0],
		heel: [28, 45, 57, 59, 57, 55, 46, 26, 9, 2, 0],
		back: [0, 0.06, 0.11, 0.12, 0.11, 0.1, 0.085, 0.04, -0.02, -0.04, 0],
	},
	{
		at: 19,
		toe: [0, 0.25, 0.59, 0.94, 1.11, 0.96, 0.63, 0.37, 0.25, 0.12, 0],
		heel: [28, 45, 57, 57, 54, 51, 42, 24, 7, 1, 0],
		back: [0, 0.06, 0.11, 0.12, 0.1, 0.08, 0.05, 0.01, -0.03, -0.035, 0],
	},
];
const OFF: readonly Swing[] = [
	{
		at: 1.5,
		toe: [0, 0.05, 0.07, 0.08, 0.08, 0.07, 0.07, 0.05, 0.04, 0.02, 0],
		heel: [4, 6, 8, 9, 11, 12, 13, 13, 11, 7, 0],
		back: [0, 0, 0, 0, 0, 0.01, 0.02, 0.02, 0.02, 0.01, 0],
	},
	{
		at: 3,
		toe: [0, 0.05, 0.07, 0.09, 0.09, 0.09, 0.08, 0.07, 0.06, 0.03, 0],
		heel: [4, 7, 9, 11, 13, 15, 16, 16, 14, 8, 0],
		back: [0, 0.01, 0.01, 0.02, 0.04, 0.05, 0.03, 0.02, 0.02, 0.01, 0],
	},
	{
		at: 5.5,
		toe: [0, 0.06, 0.09, 0.11, 0.11, 0.12, 0.12, 0.11, 0.09, 0.05, 0],
		heel: [6, 7, 8, 11, 15, 18, 20, 20, 17, 10, 0],
		back: [0, 0.02, 0.03, 0.02, 0.02, 0.01, -0.01, -0.02, -0.02, -0.02, 0],
	},
	{
		at: 8.5,
		toe: [0, 0.06, 0.1, 0.12, 0.12, 0.13, 0.13, 0.13, 0.1, 0.06, 0],
		heel: [7, 11, 14, 16, 17, 19, 20, 19, 16, 9, 0],
		back: [0, 0.04, 0.06, 0.06, 0.06, 0.04, 0.01, -0.02, -0.03, -0.02, 0],
	},
	{
		at: 11.5,
		toe: [0, 0.06, 0.11, 0.15, 0.17, 0.18, 0.18, 0.16, 0.12, 0.06, 0],
		heel: [6, 13, 18, 22, 24, 24, 23, 20, 15, 8, 0],
		back: [0, 0.05, 0.08, 0.09, 0.09, 0.07, 0.05, 0.01, -0.01, -0.02, 0],
	},
];
// (Which way: going on, up to the first of these off the way he faces;
// across or back, from the second. Radians.)
const WAY = [(30 * Math.PI) / 180, (60 * Math.PI) / 180] as const;

const read = (
	table: readonly Swing[],
	k: "toe" | "heel" | "back",
	pace: number,
	u: number,
	// (How it goes at its start and its end, a tenth of the way: not told, as
	// it goes on from there.)
	starts?: number,
	ends?: number,
): number => {
	let i = 1;
	while (i < table.length - 1 && pace > table[i]!.at) {
		i++;
	}
	const from = table[i - 1]!;
	const to = table[i]!;
	const w = Math.min(1, Math.max(0, (pace - from.at) / (to.at - from.at)));
	const a = from[k];
	const b = to[k];
	const x = Math.min(1, Math.max(0, u)) * 10;
	const j = Math.min(9, Math.floor(x));
	const h = j > 0 ? j - 1 : 0;
	const l = j < 9 ? j + 2 : 10;
	// (Round through the tenths, not cornered at each: Catmull-Rom.)
	const f = x - j;
	const p1 = a[j]! + (b[j]! - a[j]!) * w;
	const p2 = a[j + 1]! + (b[j + 1]! - a[j + 1]!) * w;
	const p0 =
		starts !== undefined && j === 0
			? p2 - 2 * starts
			: a[h]! + (b[h]! - a[h]!) * w;
	const p3 =
		ends !== undefined && j === 9 ? p1 + 2 * ends : a[l]! + (b[l]! - a[l]!) * w;
	return (
		p1 +
		0.5 *
			f *
			(p2 -
				p0 +
				f * (2 * p0 - 5 * p1 + 4 * p2 - p3 + f * (3 * (p1 - p2) + p3 - p0)))
	);
};
const either = (
	k: "toe" | "heel" | "back",
	pace: number,
	across: number,
	u: number,
	starts?: number,
	ends?: number,
): number =>
	across <= 0
		? read(ON, k, pace, u, starts, ends)
		: across >= 1
			? read(OFF, k, pace, u, starts, ends)
			: (1 - across) * read(ON, k, pace, u, starts, ends) +
				across * read(OFF, k, pace, u, starts, ends);

// How far his going, `off` radians round from the way he faces, is across
// or back rather than on: 0 to 1.
export const acrossOf = (off: number): number => {
	const x = Math.min(
		1,
		Math.max(0, (Math.abs(off) - WAY[0]) / (WAY[1] - WAY[0])),
	);
	return x * x * (3 - 2 * x);
};
// His toes off the floor (feet) `u` of the way through a step.
export const toesUp = (pace: number, across: number, u: number): number =>
	Math.max(0, either("toe", pace, across, u));
// And his heel up over them (degrees): as it leaves the floor, at none.
export const heelOver = (pace: number, across: number, u: number): number =>
	Math.max(0, either("heel", pace, across, u));
// And how far it is left behind him of a plain easing through (a share of
// how far his hips go meanwhile) - leaving the floor and landing on it, as
// still over it as it was and will be, his hips going on.
export const leftBehind = (pace: number, across: number, u: number): number =>
	either("back", pace, across, u, 0.07, 0.1);
