// ROOM WHERE IT IS GOING: as the ball is on its way to a man, his mates off it
// clear the place he will catch it (see engine.ts). Each of them has his own
// draw u (kept a while, as roomFloor's is: mateRoom.ts), and over the next
// 0.4 s he is no nearer that place than the u-th share of NBA mates who stood
// as far from it, that long before the catch, went.
//
// The room mates give a man was all measured from the man with it (mateRoom.ts),
// so nobody moved off for the pass until he had it. Of mates within 10 ft of
// where a man was to catch it 6-17 ft from the rim, NBA ones 1 to 2 s before
// went 0.7 ft farther off it every 0.4 s, 3.5 ft one time in ten; ours 0.2,
// and 2.2. So 3 s before it 7.4% of NBA mates were within 10 ft of it (ours
// 10-12) and by the catch 3.2 (ours 9-11): the big caught it on the block with
// a mate or two still stood round him, and their men with them.
//
// Fitted on 81 SportVU games of 2015-16 (set half court; 290,000 looks at a
// mate before a catch). Not the man throwing it, nor one in a screen.

// (How hard he is kept to it: as mateRoom.ts MATE_W.)
export const CLEAR_W = 16;
// (How far from the rim it is to be caught, ft: from the first to the next, to
// the last. Nearer in, nothing asked.)
export const CLEAR_RIM = [6, 18, 31];
// (How long till the catch, tenths: the table's steps, and past the last of
// them nothing.)
const CLEAR_AT = [5, 10, 17, 26];
export const CLEAR_FIRST = 4;
export const CLEAR_LAST = 32;
// (Farther off than this, ft, nothing either.)
export const CLEAR_FAR = 22;

// CLEAR_MOVE[r][t][d][q]: how much farther from it 0.4 s on, ft - r how far out
// it is to be caught (CLEAR_RIM), t how soon (CLEAR_AT), d how far off it he is
// now (2 ft each, 1 ft first), q every 10th percentile of NBA mates (2nd and
// 98th at the ends).
// prettier-ignore
export const CLEAR_MOVE: number[][][][] = [
	[
		[[-1.4, -0.8, -0.6, -0.1, 0.1, 0.4, 0.7, 1.1, 1.5, 2.4, 4.4], [-1.5, -0.8, -0.5, -0.1, 0.1, 0.4, 0.7, 1, 1.4, 2.4, 4.4], [-2.1, -0.8, -0.4, -0.1, 0.2, 0.4, 0.7, 1.1, 1.5, 2.6, 4.5], [-2.7, -1, -0.4, -0.1, 0.2, 0.4, 0.8, 1.2, 1.8, 3, 4.6], [-3, -1.2, -0.4, -0.1, 0.2, 0.4, 0.8, 1.3, 1.8, 3, 4.6], [-3, -1.3, -0.6, -0.1, 0.1, 0.4, 0.8, 1.2, 1.8, 2.8, 4.6], [-3, -1.4, -0.6, -0.2, 0, 0.3, 0.6, 1.1, 1.6, 2.6, 4.3], [-3, -1.4, -0.7, -0.2, 0, 0.2, 0.5, 1, 1.5, 2.4, 3.9], [-3, -1.4, -0.7, -0.3, -0.1, 0.1, 0.4, 0.8, 1.3, 2.2, 3.8], [-2.9, -1.4, -0.8, -0.4, -0.2, 0, 0.3, 0.7, 1.2, 2, 3.8], [-2.9, -1.5, -0.9, -0.5, -0.2, 0, 0.2, 0.6, 1, 1.8, 3.5]],
		[[-1.3, -0.2, 0.5, 0.9, 1.3, 1.8, 2.6, 3, 3.7, 4.7, 5.7], [-1.5, -0.2, 0.2, 0.6, 1, 1.4, 1.8, 2.4, 3.1, 4.4, 5.7], [-1.8, -0.4, 0, 0.4, 0.6, 1, 1.3, 1.8, 2.5, 3.9, 5.4], [-2, -0.6, -0.1, 0.1, 0.4, 0.7, 1.1, 1.5, 2.2, 3.5, 5], [-2.3, -0.8, -0.2, 0, 0.3, 0.6, 1, 1.4, 2.1, 3.3, 4.8], [-2.7, -1, -0.4, 0, 0.3, 0.6, 1, 1.4, 2, 3.2, 4.6], [-2.9, -1.2, -0.5, -0.1, 0.2, 0.5, 0.8, 1.3, 1.8, 2.8, 4.5], [-2.9, -1.3, -0.6, -0.2, 0, 0.3, 0.6, 1, 1.5, 2.4, 4.3], [-3.1, -1.4, -0.7, -0.3, 0, 0.1, 0.4, 0.8, 1.3, 2.2, 3.9], [-3.3, -1.5, -0.8, -0.4, -0.1, 0.1, 0.3, 0.7, 1.2, 2.1, 3.6], [-3.4, -1.5, -0.9, -0.5, -0.1, 0, 0.3, 0.6, 1.1, 1.9, 3.4]],
		[[-0.9, 0, 1, 1.3, 1.7, 2, 2.4, 3, 3.4, 4.3, 5.2], [-2.4, -0.8, 0.2, 0.6, 1, 1.3, 1.8, 2.3, 2.8, 3.8, 5.1], [-3.5, -1.5, -0.3, 0.2, 0.6, 0.9, 1.4, 2, 2.7, 3.7, 5.2], [-4, -1.6, -0.4, 0, 0.4, 0.8, 1.3, 1.8, 2.6, 3.6, 5.1], [-4, -1.5, -0.5, 0, 0.3, 0.8, 1.2, 1.6, 2.3, 3.2, 5], [-3.8, -1.4, -0.5, -0.1, 0.2, 0.6, 0.9, 1.4, 1.9, 2.8, 4.7], [-3.4, -1.2, -0.5, -0.1, 0.2, 0.4, 0.7, 1.2, 1.8, 2.5, 4.5], [-3, -1.2, -0.6, -0.2, 0, 0.3, 0.6, 1.1, 1.6, 2.4, 4.2], [-3.1, -1.3, -0.7, -0.3, 0, 0.2, 0.5, 1, 1.5, 2.2, 4], [-3.2, -1.5, -0.8, -0.4, -0.1, 0.1, 0.4, 0.9, 1.3, 2, 3.8], [-3.2, -1.6, -0.9, -0.4, -0.2, 0.1, 0.3, 0.7, 1.1, 1.9, 3.7]],
		[[-1, -0.1, 0.2, 0.6, 1, 1.3, 1.8, 2.1, 2.7, 3.6, 5.1], [-2.5, -1.3, -0.6, 0, 0.4, 0.8, 1.3, 1.9, 2.6, 3.5, 5], [-3.6, -2.2, -1.2, -0.5, 0, 0.5, 1, 1.7, 2.4, 3.3, 4.9], [-4.3, -2.6, -1.4, -0.6, -0.1, 0.4, 0.8, 1.5, 2.2, 3.2, 4.8], [-4.6, -2.6, -1.3, -0.5, 0, 0.4, 0.9, 1.5, 2.2, 3.1, 4.8], [-4.6, -2.4, -1.1, -0.4, 0, 0.4, 0.8, 1.4, 2.1, 3, 4.7], [-4.5, -2.1, -0.9, -0.4, 0, 0.2, 0.6, 1.1, 1.8, 2.8, 4.5], [-4.3, -2, -0.8, -0.3, 0, 0.2, 0.6, 1, 1.5, 2.4, 4.2], [-4, -1.9, -0.8, -0.3, 0, 0.2, 0.5, 1, 1.4, 2.2, 4], [-3.9, -1.8, -0.8, -0.3, 0, 0.2, 0.4, 0.8, 1.3, 2.1, 3.8], [-3.9, -1.7, -0.9, -0.4, -0.2, 0, 0.3, 0.6, 1, 1.9, 3.3]],
	],
	[
		[[-1.1, -0.4, 0, 0.4, 0.9, 1.2, 1.7, 2.1, 3, 3.9, 5.9], [-1.3, -0.6, -0.1, 0.3, 0.7, 1, 1.5, 2, 2.8, 3.8, 5.7], [-1.7, -0.8, -0.2, 0.2, 0.5, 0.8, 1.2, 1.7, 2.4, 3.6, 5.4], [-2, -0.9, -0.3, 0.1, 0.4, 0.7, 1.1, 1.5, 2.2, 3.4, 5.2], [-2.2, -0.9, -0.3, 0, 0.4, 0.7, 1, 1.5, 2.2, 3.4, 5.2], [-2.3, -0.9, -0.4, -0.1, 0.2, 0.6, 1, 1.5, 2.3, 3.4, 5.1], [-2.4, -1, -0.4, -0.1, 0.2, 0.6, 1, 1.6, 2.3, 3.4, 5], [-2.6, -1.2, -0.5, -0.1, 0.1, 0.5, 0.9, 1.5, 2.2, 3.2, 4.8], [-2.9, -1.4, -0.6, -0.2, 0.1, 0.4, 0.8, 1.3, 1.9, 2.8, 4.6], [-3, -1.4, -0.8, -0.4, 0, 0.2, 0.6, 1.1, 1.6, 2.5, 4.4], [-3, -1.5, -0.8, -0.4, -0.1, 0.1, 0.4, 0.9, 1.5, 2.3, 4]],
		[[0.2, 1.2, 1.6, 2.1, 2.6, 3.1, 3.4, 3.9, 4.4, 5.1, 6.3], [-1.2, 0.2, 0.8, 1.2, 1.6, 2, 2.4, 3, 3.7, 4.7, 5.9], [-1.9, -0.3, 0.2, 0.6, 1, 1.4, 1.8, 2.4, 3.2, 4.4, 5.8], [-2.2, -0.5, 0, 0.4, 0.7, 1.1, 1.6, 2.1, 2.9, 4.2, 5.6], [-2.4, -0.6, -0.1, 0.2, 0.6, 0.9, 1.4, 1.9, 2.7, 4, 5.4], [-2.6, -0.8, -0.2, 0.1, 0.4, 0.8, 1.2, 1.8, 2.6, 3.8, 5.3], [-2.6, -0.9, -0.4, 0, 0.3, 0.7, 1.1, 1.7, 2.4, 3.5, 5.1], [-2.6, -1.1, -0.5, -0.1, 0.2, 0.5, 1, 1.5, 2.1, 3.2, 4.9], [-2.7, -1.2, -0.6, -0.2, 0.1, 0.4, 0.8, 1.3, 1.9, 2.9, 4.6], [-2.9, -1.3, -0.7, -0.3, 0, 0.3, 0.6, 1.1, 1.8, 2.6, 4.2], [-3, -1.4, -0.7, -0.3, 0, 0.2, 0.5, 1, 1.6, 2.4, 3.9]],
		[[-0.7, 0.1, 0.9, 1.5, 2, 2.4, 2.8, 3.3, 3.9, 4.6, 5.9], [-2.4, -1, -0.1, 0.5, 1, 1.5, 2, 2.6, 3.2, 4.2, 5.6], [-3.6, -1.8, -0.6, 0, 0.5, 1, 1.4, 2.1, 2.8, 3.9, 5.5], [-4.4, -2.1, -0.8, -0.2, 0.3, 0.8, 1.2, 1.9, 2.6, 3.7, 5.4], [-4.6, -1.9, -0.6, -0.1, 0.3, 0.7, 1.2, 1.8, 2.5, 3.6, 5.2], [-4.6, -1.7, -0.6, -0.1, 0.3, 0.7, 1.1, 1.7, 2.4, 3.4, 5.1], [-4.4, -1.6, -0.6, -0.1, 0.2, 0.6, 1, 1.6, 2.3, 3.3, 4.9], [-4, -1.5, -0.6, -0.2, 0.1, 0.5, 0.9, 1.4, 2.2, 3.1, 4.6], [-3.8, -1.5, -0.7, -0.2, 0, 0.4, 0.8, 1.2, 2, 2.8, 4.4], [-3.7, -1.6, -0.7, -0.2, 0, 0.4, 0.8, 1.2, 1.8, 2.7, 4.2], [-3.7, -1.5, -0.7, -0.3, 0, 0.3, 0.6, 1, 1.6, 2.5, 4]],
		[[-1, -0.2, 0.2, 0.7, 1.1, 1.5, 2, 2.5, 3.2, 4.2, 5.5], [-2.3, -1.2, -0.6, 0, 0.4, 0.8, 1.3, 1.9, 2.7, 3.7, 5.2], [-3.6, -2.1, -1.1, -0.4, 0, 0.4, 0.9, 1.5, 2.3, 3.4, 5.1], [-4.4, -2.6, -1.4, -0.6, -0.1, 0.2, 0.8, 1.3, 2.1, 3.2, 5], [-4.9, -2.8, -1.5, -0.7, -0.2, 0.2, 0.7, 1.2, 2, 3.2, 4.9], [-5.1, -2.9, -1.5, -0.6, -0.1, 0.3, 0.7, 1.3, 2, 3.1, 4.8], [-5.2, -2.9, -1.4, -0.6, -0.1, 0.3, 0.8, 1.3, 2, 3.1, 4.7], [-5.3, -2.8, -1.3, -0.5, 0, 0.3, 0.8, 1.3, 2, 2.9, 4.5], [-5.3, -2.7, -1.2, -0.5, 0, 0.3, 0.8, 1.3, 1.9, 2.8, 4.4], [-5.2, -2.6, -1.2, -0.5, 0, 0.3, 0.7, 1.2, 1.8, 2.6, 4.3], [-5.2, -2.4, -1.1, -0.5, -0.1, 0.2, 0.6, 1, 1.6, 2.4, 4.1]],
	],
];

// The nearest a mate d ft from where it is to be caught - r ft from the rim,
// `soon` tenths on - may be to it 0.4 s on, at draw u (0..1), ft.
export const clearFloor = (
	r: number,
	soon: number,
	d: number,
	u: number,
): number => {
	const tab = CLEAR_MOVE[r < CLEAR_RIM[1]! ? 0 : 1]!;
	const last = CLEAR_AT.length - 1;
	let b = 0;
	while (b < last - 1 && soon >= CLEAR_AT[b + 1]!) {
		b++;
	}
	const s = Math.min(
		1,
		Math.max(0, (soon - CLEAR_AT[b]!) / (CLEAR_AT[b + 1]! - CLEAR_AT[b]!)),
	);
	const rows = tab[0]!.length - 1;
	const x = Math.min(rows, Math.max(0, (d - 1) / 2));
	const d0 = Math.min(rows - 1, Math.floor(x));
	const top = tab[0]![0]!.length - 1;
	const q = Math.min(top, Math.max(0, u * top));
	const q0 = Math.min(top - 1, Math.floor(q));
	const at = (row: number[]) => row[q0]! + (row[q0 + 1]! - row[q0]!) * (q - q0);
	const by = (t: number[][]) => {
		const near = at(t[d0]!);
		return near + (at(t[d0 + 1]!) - near) * (x - d0);
	};
	const now = by(tab[b]!);
	return Math.max(0, d + now + (by(tab[b + 1]!) - now) * s);
};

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
