// ROOM WHERE IT IS GOING: as the ball is on its way to a man, his mates off it
// clear the place he will catch it (see engine.ts). Each of them has a draw u,
// and over the next 0.4 s he is no nearer that place than the u-th share of NBA
// mates who stood as far from it, that long before the catch and going off it
// as fast, went.
//
// The room mates give a man was all measured from the man with it (mateRoom.ts),
// so nobody moved off for the pass until he had it. NBA mates within 10 ft of
// where it would be caught 2 s on were 17.5 ft off it by then, nine in ten of
// them gone. How fast a man is going off it already tells four fifths of how
// far he goes: a floor that left it out, and held him to no quicker about than
// most, had ours 14.6 ft off, three in four gone, and a mate in no play stood
// by the catch 13.6 times in 100 trips (NBA 4.6).
//
// Fitted on 21 SportVU games of 2015-16 (134,000 looks at a mate before a
// catch 6-40 ft from the rim, not the man throwing it, nor one with a screen
// to set). In every fourth game held out 1.6, 9.8, 20.0, 30.6 ... 90.7% went
// less than each tenth of it.

// (How hard he is kept to it: three times mateRoom.ts MATE_W. As hard as that,
// what else a mate was at won half the time, and he was still there. And at 48,
// once the five were held harder to the rest of what they do: a mate within 14
// ft of a man thrown it for a three 47 times in 100, NBA 25; now 36.)
export const CLEAR_W = 1000;
// (How far from the rim it is to be caught, ft: from the first to the last.
// Nearer in or farther out, nothing asked.)
export const CLEAR_RIM = [6, 40];
// (Till this long before the catch, tenths, from this long.)
export const CLEAR_FIRST = 1;
export const CLEAR_LAST = 32;
// (Farther off than this, ft, nothing either.)
export const CLEAR_FAR = 22;
// (How much of his draw is left 0.4 s on.)
export const CLEAR_KEEP = 0.39;

// CLEAR_START[t][d]: how much farther from it 0.4 s on, ft, stood still - t
// how long till the catch (CLEAR_AT, tenths), d how far off it (CLEAR_OFF, ft).
const CLEAR_AT = [4, 9, 16, 26];
const CLEAR_OFF = [2, 5, 8, 11, 15, 20];
const CLEAR_START = [
	[3.57, 1.07, 0.41, 0.22, 0.15, -0.06],
	[3.86, 1.44, 0.51, 0.34, 0.2, 0],
	[3.38, 1.37, 0.79, 0.39, 0.19, 0.03],
	[1.88, 0.53, 0.35, 0.25, 0.2, 0.04],
];
// ... and by how much more for each ft/s he goes off it already, and how far to
// either side of that, every 10th percentile of NBA mates (2nd and 98th at the
// ends), both by how far off it (CLEAR_NEAR, ft).
const CLEAR_NEAR = [3, 8, 14];
const CLEAR_GO = [0.18, 0.368, 0.349];
const CLEAR_LEFT = [
	[-2.9, -1.84, -1.23, -0.82, -0.47, -0.17, 0.2, 0.61, 1.11, 1.84, 3.18],
	[-1.84, -1.02, -0.67, -0.45, -0.27, -0.09, 0.11, 0.36, 0.67, 1.17, 2.21],
	[-1.22, -0.64, -0.39, -0.24, -0.13, -0.02, 0.09, 0.22, 0.39, 0.68, 1.33],
];

// (The step of `at` that x is on, and how far along it: 0..1.)
const between = (at: number[], x: number): [number, number] => {
	let k = 0;
	while (k < at.length - 2 && x >= at[k + 1]!) {
		k++;
	}
	return [k, Math.min(1, Math.max(0, (x - at[k]!) / (at[k + 1]! - at[k]!)))];
};

// The nearest a mate d ft from where it is to be caught, `soon` tenths on, may
// be to it 0.4 s on, going off it at `pace` ft/s, at draw u (0..1), ft.
export const clearFloor = (
	soon: number,
	d: number,
	pace: number,
	u: number,
): number => {
	const [a, fa] = between(CLEAR_AT, soon);
	const [b, fb] = between(CLEAR_OFF, d);
	const [c, fc] = between(CLEAR_NEAR, d);
	const start = (row: number[]) => row[b]! + (row[b + 1]! - row[b]!) * fb;
	const q = Math.min(1, Math.max(0, u)) * (CLEAR_LEFT[0]!.length - 1);
	const k = Math.min(CLEAR_LEFT[0]!.length - 2, Math.floor(q));
	const left = (row: number[]) => row[k]! + (row[k + 1]! - row[k]!) * (q - k);
	const near = start(CLEAR_START[a]!);
	const lo = left(CLEAR_LEFT[c]!);
	return Math.max(
		0,
		d +
			near +
			(start(CLEAR_START[a + 1]!) - near) * fa +
			(CLEAR_GO[c]! + (CLEAR_GO[c + 1]! - CLEAR_GO[c]!) * fc) * pace +
			lo +
			(left(CLEAR_LEFT[c + 1]!) - lo) * fc,
	);
};

// ALL THE MORE FOR ONE WHO KEEPS IT. A man thrown it 4-17 ft from the rim who
// was to work there found nobody by him: another mate within 10 ft of 14 in
// 100 NBA ones who had it under 0.8 s, 3 of those who had it 2.5 s or more.
// Ours cleared it the same whatever he was to do with it, 18 to 22 in 100 - and
// those mates, and the men guarding them, were by him as he backed his man
// down (sixteen whole games: a mate within 10 ft of him 16.5% of the time, NBA
// 11.6; a second defender within 8 ft 43%, NBA 35). So the longer he will keep
// it, the farther up his share of NBA mates a man near it goes: so many of its
// standard deviations, `pr` ft from the rim, had `kept` tenths, he `d` ft off.
const MORE = { rim: 18, kept: [10, 22], off: [10, 16], most: 2 };
export const clearMore = (pr: number, kept: number, d: number): number =>
	pr >= MORE.rim
		? 0
		: MORE.most *
			Math.min(
				1,
				Math.max(0, (kept - MORE.kept[0]!) / (MORE.kept[1]! - MORE.kept[0]!)),
			) *
			Math.min(
				1,
				Math.max(0, (MORE.off[1]! - d) / (MORE.off[1]! - MORE.off[0]!)),
			);

// WHERE THERE IS ROOM. And they threw it in to a man whose side was clear
// already: 2 s before a catch 6-18 ft from the rim, 17% of NBA mates were
// within 15 ft of where it would be (ours 25%), 50 more than 26 ft off (37).
// So a place to catch it is as likely as the planner has it times how much
// likelier NBA men were to be thrown it there with their other mates that far
// off: log odds for each of them, by how far out it is (CAUGHT_OUT, ft; 0 at
// the ends) and how far off it he will be, going on as he is (CAUGHT_OFF, ft;
// 0 past the last).
const CAUGHT_OUT = [3, 9, 15, 21, 27, 34];
const CAUGHT_OFF = [1.5, 4.5, 7.5, 10.5, 13.5, 16.5, 20, 24, 28];
// prettier-ignore
const CAUGHT_ROOM: number[][] = [
	[-3.73, -3.99, -3.62, -2.85, -1.91, -1.35, -0.74, -0.37, 0.0],
	[-1.82, -2.69, -2.94, -2.71, -2.3, -1.88, -1.07, -0.29, 0.0],
	[0.7, -0.42, -0.72, -0.78, -0.71, -0.58, -0.48, -0.17, 0.0],
	[0.83, -0.02, -0.33, -0.31, -0.26, -0.26, -0.13, -0.06, 0.0],
	[0.96, 0.51, 0.14, -0.2, -0.03, 0.19, 0.33, 0.16, 0.0],
];
// (The row of it a place `r` ft out is on, into `row`: false if none of it.)
export const caughtRow = (r: number, row: Float64Array): boolean => {
	const out = CAUGHT_OUT;
	if (r <= out[0]!) {
		return false;
	}
	let k = 0;
	while (k < out.length - 2 && r >= out[k + 1]!) {
		k++;
	}
	const a = Math.min(1, (r - out[k]!) / (out[k + 1]! - out[k]!));
	const lo = CAUGHT_ROOM[k - 1];
	const hi = CAUGHT_ROOM[k];
	for (let q = 0; q < row.length; q++) {
		row[q] = (lo ? lo[q]! * (1 - a) : 0) + (hi ? hi[q]! * a : 0);
	}
	return true;
};
export const CAUGHT_ROW = CAUGHT_OFF.length;
// (... and a mate `d` ft off it, on that row.)
export const caughtRoom = (row: Float64Array, d: number): number => {
	const far = CAUGHT_OFF.length - 1;
	if (d >= CAUGHT_OFF[far]!) {
		return 0;
	}
	let q = 0;
	while (q < far - 1 && d >= CAUGHT_OFF[q + 1]!) {
		q++;
	}
	const b = Math.max(
		0,
		(d - CAUGHT_OFF[q]!) / (CAUGHT_OFF[q + 1]! - CAUGHT_OFF[q]!),
	);
	return row[q]! + (row[q + 1]! - row[q]!) * b;
};

// AND WHAT IS RUN LEAVES IT. The action planner has where each man in a screen
// or a cut is 1.5 s after it starts from where the ten stand, not from where
// the ball is to be caught: four in ten of the mates within 10 ft of a catch
// 6-18 ft from the rim were in one, 43% of those in one by then (NBA mates 3,
// one who had screened for the man catching it 30). So an action is as likely
// as it has it times how likely NBA mates in its places were to be so far from
// that catch, and each man's place in it: log odds by how far (CAUGHT_OFF, ft),
// all of it 6-18 ft out, none at the rim or 24 ft from it.
const ACT_OUT = [3, 6, 18, 24];
const ACT_ROOM = [-2.6, -2.5, -2.2, -2.1, -1.8, -1, -0.7, -0.3, 0];
// (Called again without it this many times at the most, then none.)
export const ACT_TRIES = 4;
export const actRoom = (r: number, d: number): number => {
	const far = CAUGHT_OFF.length - 1;
	if (r <= ACT_OUT[0]! || r >= ACT_OUT[3]! || d >= CAUGHT_OFF[far]!) {
		return 0;
	}
	const all = Math.min(
		1,
		(r - ACT_OUT[0]!) / (ACT_OUT[1]! - ACT_OUT[0]!),
		(ACT_OUT[3]! - r) / (ACT_OUT[3]! - ACT_OUT[2]!),
	);
	let q = 0;
	while (q < far - 1 && d >= CAUGHT_OFF[q + 1]!) {
		q++;
	}
	const b = Math.max(
		0,
		(d - CAUGHT_OFF[q]!) / (CAUGHT_OFF[q + 1]! - CAUGHT_OFF[q]!),
	);
	return all * (ACT_ROOM[q]! + (ACT_ROOM[q + 1]! - ACT_ROOM[q]!) * b);
};
