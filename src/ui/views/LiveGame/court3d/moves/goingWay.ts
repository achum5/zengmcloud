// HIS WEIGHT THE WAY HE IS GOING, on a jump shot. A man drifting to a side, off his man
// or on toward the hoop as he shoots goes up off feet left behind him, his chest over
// ahead of them, hangs, and brings his front foot out in front of the rest of him to come
// down on - or he would go over as he lands. Ours pulled their legs straight back under
// them and came down on the same two feet whichever way they were going.
//
// Nobody wrote these down. A man with real weight, a real man's joints and a man's
// strength learned to shoot by trying (NBA shooters' form his lesson): first a plain
// jumper, then the very same one drifting at the speeds tracked NBA shooters do, every
// way, till he stayed on his feet knocked about as he did it. This is what the drift
// changes in him, his plain jumper taken off: as little a network as says it, each moment
// of the shot its own, from which way he is going and how fast.
//
// Plain arithmetic (and a square root) only, the same to the bit on every device.

// (Each moment: how far over his chest is - ahead, to his left -, his right thigh ahead
// of straight down, that knee's bend, degrees, and that foot out to its side, feet. By how
// fast he goes, how much of it is on ahead and to his left, and each of those the other
// way round - see wayOf; his chest by those that can move it. His left leg is his right
// one's, going the other way.)
type Moment = readonly [
	ahead: readonly number[],
	left: readonly number[],
	hip: readonly number[],
	knee: readonly number[],
	out: readonly number[],
];
const MOMENTS: readonly Moment[] = [
	[
		[-0.1, 4, -1.5],
		[2.3, 3.6],
		[-1.9, -4.3, 1.6, 3.2, 1.1],
		[-0.5, -0.6, 0, 5.8, 1.6],
		[0.06, 0.05, 0.15, -0.04, -0.05],
	],
	[
		[-1.4, 5, -0.7],
		[1.8, 2.4],
		[-1.3, -9.7, 0.5, 3.2, 1.1],
		[-0.7, -6, -1.7, 4.7, 2.6],
		[0.05, 0.05, 0.33, -0.02, -0.06],
	],
	[
		[-2.2, 3.8, 1.4],
		[-0.3, 1.1],
		[4.2, -16.8, -1.3, -0.6, 8.1],
		[9.7, -11.6, -3.9, -3.1, 14.3],
		[0.05, 0.04, 0.68, -0.04, -0.02],
	],
	[
		[-3.1, 2.1, 1.9],
		[-2.8, 0.9],
		[2.3, -17.5, -0.7, -3, 9.5],
		[5.5, -5.6, -3.7, -5.9, 14.1],
		[0.03, 0.05, 0.9, -0.05, 0.01],
	],
	[
		[-2.4, 0.4, 1.6],
		[-4, 0.2],
		[-0.1, -17.9, -0.3, -2.2, 6.8],
		[-1.7, -3.6, -3.7, -3, 5],
		[0.04, 0.05, 0.97, -0.05, 0.06],
	],
	[
		[-0.6, -2.4, 0.3],
		[-4.6, -1.4],
		[0.2, -16.8, 1.1, -2.3, 4],
		[-0.4, 3.2, -5, 0, -4.6],
		[0.13, 0.04, 0.95, -0.15, 0.12],
	],
	[
		[-0.4, -1.1, 0.4],
		[-2.8, -2],
		[-0.8, -13.5, -0.5, -2.2, 1.9],
		[-0.8, -0.9, -3.5, 0.6, -2],
		[0.27, 0.01, 0.64, -0.28, 0.12],
	],
	[
		[0.3, 2.1, 0.5],
		[1, -1.6],
		[-1.2, -5.8, -2.4, -1.6, -1.1],
		[-0.4, -1.1, 1.5, 0.5, 2.2],
		[0.31, -0.04, 0.13, -0.35, 0.08],
	],
	[
		[1, 4.8, 0.5],
		[4.1, -1.1],
		[-1.2, 1.1, -4.1, -1.3, -3.2],
		[-0.1, 0, 2.5, 0.6, 3.3],
		[0.24, -0.14, -0.33, -0.36, -0.02],
	],
	[
		[1.4, 5.8, 0.5],
		[5.6, -0.8],
		[-1.7, 5.1, -3.9, -1.3, -5.5],
		[0.6, -0.5, 3.9, 0.2, 2.2],
		[0.14, -0.23, -0.64, -0.34, -0.1],
	],
	[
		[2.1, 5.4, 0.9],
		[4.6, -1.2],
		[-2, 8.2, -1.6, 0, -7.9],
		[1.5, 2.4, 8.6, 2.7, 0.5],
		[0.08, -0.29, -0.75, -0.33, -0.13],
	],
	[
		[3, 3.1, 0.9],
		[2, -1.4],
		[-1.1, 8, -2.6, 0.6, -9],
		[4.3, 3.9, 5.2, 3.7, 0.3],
		[0.06, -0.3, -0.68, -0.36, -0.13],
	],
	[
		[2.7, 0.8, 1.8],
		[0.7, -0.8],
		[-4.7, 5.5, -0.3, 1.8, -10.9],
		[-0.6, 3.6, 9.5, 3.5, -2.2],
		[0.09, -0.3, -0.52, -0.4, -0.15],
	],
	[
		[2.9, 0.9, 2.8],
		[-2.2, -1.5],
		[-6.4, 6, 2, 3, -9.9],
		[-2.7, 7.7, 14.3, 6.6, -2.7],
		[0.09, -0.25, -0.35, -0.4, -0.08],
	],
	[
		[3.5, 0.8, 3],
		[-4.4, -2.9],
		[-4.7, 5.8, 3.6, 0.5, -6.4],
		[4.7, 5.2, 18.7, 3.9, -3],
		[-0.01, -0.07, -0.46, -0.24, -0.03],
	],
	[
		[4.7, 2.1, 2.1],
		[-3.8, -1.9],
		[-4.4, 3.7, 2.1, -2.8, -1.7],
		[0.8, -0.9, 12.7, -1.6, -3],
		[-0.14, 0.05, -0.68, -0.02, -0.03],
	],
	[
		[4.6, 2.8, 0.1],
		[-2.3, 0],
		[-2.4, 1.7, -2.2, -2.9, -0.3],
		[3.4, 0.9, 0.9, -0.2, 1.9],
		[-0.16, 0.07, -0.53, 0.05, -0.02],
	],
];
// (When each is: ms before he leaves the floor, so far through his time off it, and ms
// after he is down.)
const BEFORE = [-250, -170, -90, -30, 0];
const UP = [0, 0.15, 0.3, 0.45, 0.6, 0.75, 0.9, 1];
const AFTER = [0, 50, 110, 180, 280, 400];
export const GOES_FROM = 340;
export const GOES_TILL = 620;
// (Where his right foot comes down, off where a plain jumper's would: on ahead and to
// his left, feet.)
const LANDS = [
	[-0.19, 0.34, -0.34, -0.04, -0.51],
	[-0.07, 0.3, 0.64, 0.36, 0.11],
] as const;

// How fast he drifts, feet a second: on ahead of him, and to his left. (No faster than
// the man who learned it did: further than that he goes as that one would.)
export type Drift = readonly [on: number, left: number];
const LEARNT = 4.5;
export type Way = readonly [number, number, number, number, number];
export const wayOf = ([on, left]: Drift): Way | undefined => {
	const v = Math.sqrt(on * on + left * left);
	if (v < 0.05) {
		return undefined;
	}
	const k = Math.min(1, LEARNT / v) / 4;
	return [
		v * k,
		on * k,
		left * k,
		((on * on - left * left) / v) * k,
		((2 * on * left) / v) * k,
	];
};
export const other = (w: Way): Way => [w[0], w[1], -w[2], w[3], -w[4]];
export const by5 = (c: readonly number[], w: Way): number =>
	c[0]! * w[0] + c[1]! * w[1] + c[2]! * w[2] + c[3]! * w[3] + c[4]! * w[4];

// (Round one moment and into the next, never a corner.)
export const between = (
	at: readonly number[],
	x: number,
): readonly [number, number] => {
	let i = 0;
	while (i < at.length - 2 && x >= at[i + 1]!) {
		i++;
	}
	return [i, Math.max(0, Math.min(1, (x - at[i]!) / (at[i + 1]! - at[i]!)))];
};
export const eased = (x: number) => x * x * (3 - 2 * x);
export const through = (
	p0: number,
	p1: number,
	p2: number,
	p3: number,
	f: number,
): number =>
	p1 +
	0.5 *
		f *
		(p2 -
			p0 +
			f * (2 * p0 - 5 * p1 + 4 * p2 - p3 + f * (3 * (p1 - p2) + p3 - p0)));

export type Goes = {
	lean: number;
	tilt: number;
	// (Right, left: thigh, knee, and out to its side.)
	legs: readonly [
		readonly [number, number, number],
		readonly [number, number, number],
	];
};
// What it changes in him `s` ms after he leaves the floor (before it under 0), off it
// for `air` ms.
export const goesAt = (
	going: Drift,
	s: number,
	air: number,
): Goes | undefined => {
	const way = s > -GOES_FROM && s < air + GOES_TILL ? wayOf(going) : undefined;
	if (!way) {
		return undefined;
	}
	let first: number;
	let i: number;
	let f: number;
	let all = 1;
	if (s < 0) {
		first = 0;
		[i, f] = between(BEFORE, s);
		all = eased(Math.min(1, (s + GOES_FROM) / (GOES_FROM + BEFORE[0]!)));
	} else if (s < air) {
		first = BEFORE.length - 1;
		[i, f] = between(UP, s / air);
	} else {
		first = BEFORE.length + UP.length - 2;
		[i, f] = between(AFTER, s - air);
		const last = AFTER.at(-1)!;
		all = 1 - eased(Math.max(0, (s - air - last) / (GOES_TILL - last)));
	}
	const back = other(way);
	const at = first + i;
	const m0 = MOMENTS[Math.max(0, at - 1)]!;
	const m1 = MOMENTS[at]!;
	const m2 = MOMENTS[at + 1]!;
	const m3 = MOMENTS[Math.min(MOMENTS.length - 1, at + 2)]!;
	const on = (of: (m: Moment) => number): number =>
		through(of(m0), of(m1), of(m2), of(m3), f) * all;
	const leg = (w: Way) =>
		[
			on((m) => by5(m[2], w)),
			on((m) => by5(m[3], w)),
			on((m) => by5(m[4], w)),
		] as const;
	return {
		lean: on(([a]) => a[0]! * way[0] + a[1]! * way[1] + a[2]! * way[3]),
		tilt: on(([, l]) => l[0]! * way[2] + l[1]! * way[4]),
		legs: [leg(way), leg(back)],
	};
};
// And where each foot comes down, off where it would on a plain one: right, left, each
// on ahead of him and to his left, feet.
export const landsOff = (
	going: Drift,
): readonly [readonly [number, number], readonly [number, number]] => {
	const way = wayOf(going);
	if (!way) {
		return [
			[0, 0],
			[0, 0],
		];
	}
	const back = other(way);
	return [
		[by5(LANDS[0], way), by5(LANDS[1], way)],
		[by5(LANDS[0], back), -by5(LANDS[1], back)],
	];
};
