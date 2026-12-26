// THROWN AHEAD ON THE RUN: where the man out ahead of the ball catches it, on
// his way in to a shot of his own.
//
// Out on his side of the floor, and he takes it in himself: NBA men a quick
// ball was thrown ahead to, and who took it to the rim (81 SportVU games of
// 2015-16, 677 of them), caught it 24 ft from the rim and 16 off the middle at
// the median and had it 1.7 s on their way in - the farther back it is thrown
// from, the farther out: 16 ft out from 20, 24 from 30, 35 from 60. Ours ran
// straight to where they shot it and it was thrown there: 9 ft out, 4 off the
// middle, a second before the shot - every push up the middle of the floor.
//
// So he catches it where one of them did, thrown from about there.
// (Tools: /mnt/project-files/threads/bring-middle-2/.)

// Each: how far from the rim it is thrown from, along the floor, how far from
// it he caught it and how far off the middle (ft), and how long he had it till
// he was at the rim (tenths of a second). As many from each part of the floor.
// prettier-ignore
const CAUGHT = [
	"18 3 3 0", "18 10 9 24", "19 13 11 13", "19 22 22 20", "18 23 21 17", "21 3 0 0",
	"20 11 9 8", "20 13 2 7", "20 23 23 17", "20 24 22 17", "22 4 4 1", "21 10 9 11",
	"22 15 7 8", "22 16 2 11", "22 23 22 15", "23 4 1 1", "23 16 13 11",
	"23 22 21 21", "23 23 17 19", "22 27 22 25", "24 2 1 0", "24 18 17 8",
	"24 21 20 14", "24 25 16 16", "24 27 22 18", "25 6 5 3", "25 16 3 9",
	"25 20 20 13", "25 25 19 17", "25 27 21 19", "27 8 3 3", "26 14 6 7",
	"26 22 22 18", "27 26 17 15", "26 29 20 20", "28 10 10 8", "27 19 18 17",
	"29 25 23 17", "28 27 18 19", "28 28 20 18", "30 11 11 7", "29 18 12 15",
	"30 25 24 19", "29 26 15 17", "30 30 18 30", "31 3 3 0", "30 17 9 7",
	"31 23 11 23", "32 27 21 41", "30 30 15 20", "32 16 16 32", "34 23 19 30",
	"34 26 15 33", "33 27 18 25", "34 30 17 29", "35 21 20 13", "35 24 17 16",
	"35 25 16 14", "35 29 21 26", "36 32 17 19", "37 14 2 4", "38 24 15 41",
	"38 28 15 16", "38 29 20 40", "37 36 18 24", "38 4 3 0", "39 24 22 19",
	"39 27 18 17", "39 29 7 14", "38 32 20 23", "41 6 0 3", "42 21 21 19",
	"41 24 19 16", "42 32 11 16", "41 32 16 27", "43 7 6 10", "44 22 22 20",
	"45 25 18 10", "45 30 17 17", "43 36 22 18", "49 2 2 0", "46 26 5 12",
	"49 30 20 21", "47 33 14 16", "49 39 21 20", "53 7 4 3", "51 20 9 9",
	"53 33 18 19", "51 35 17 23", "50 42 8 30", "55 9 6 12", "55 17 5 10",
	"55 26 22 20", "55 31 19 28", "54 36 11 17", "57 8 8 5", "56 24 11 12",
	"57 33 16 29", "55 34 18 23", "55 41 13 17", "59 18 14 11", "59 22 10 11",
	"58 34 6 17", "61 34 19 16", "58 37 6 19", "62 10 7 4", "64 15 6 12",
	"64 30 8 18", "64 41 19 22", "63 44 9 20", "66 13 6 9", "68 21 11 12",
	"66 35 19 24", "64 41 19 28", "67 45 18 26", "74 17 1 9", "74 22 12 12",
	"71 34 12 15", "70 40 23 31", "75 45 18 19",
].map((s) => {
	const [from, out, wide, tenths] = s.split(" ").map(Number);
	return { from: from!, out: out!, wide: wide!, s: tenths! / 10 };
});
// One is e times less likely for each so many feet nearer or farther than this
// it was thrown from.
const NEAR = 4;
// He had it from there to this near the rim (ft): how fast he went, all told,
// between these (ft/s).
const AT_RIM = 4;
const PACES = [10, 19] as const;

export type AheadCatch = {
	// From the rim, and off the middle (ft).
	out: number;
	wide: number;
	// How fast he goes in with it (ft/s).
	pace: number;
};

// Where he catches it, thrown from `from` ft from the rim along the floor, no
// nearer the rim than `least`. `u`, 0 to 1: which of theirs, by their odds.
export const aheadCatch = (from: number, u: number, least = 0): AheadCatch => {
	const odds = CAUGHT.map((c) =>
		c.out < least ? 0 : Math.exp(-Math.abs(c.from - from) / NEAR),
	);
	let left = u * odds.reduce((sum, o) => sum + o, 0);
	let k = 0;
	while (k < CAUGHT.length - 1 && left >= odds[k]!) {
		left -= odds[k]!;
		k += 1;
	}
	const { out, wide, s } = CAUGHT[k]!;
	return {
		out,
		wide,
		pace: Math.min(
			PACES[1],
			Math.max(PACES[0], (out - AT_RIM) / Math.max(0.1, s)),
		),
	};
};
