// THROWN TO HIM ON THE WAY UP: where the man who shoots it only seconds after
// the ball was won gets it off the man pushing it, and where that man throws it
// from.
//
// Mostly not from way back: of 798 such NBA shots off a pass (81 SportVU games of
// 2015-16, up 4.5 to 9 s after the ball was won), half were passed from under 22
// ft from the rim - pushed in and given up there, to a man cutting in or spotting
// up - and one in four from over 40, ahead to a man on the run. Ours all were from
// as far back as could be, twice as many as theirs, and the more of them caught in
// the middle of the floor for it.
//
// So he gets it as one of them did, thrown from where that one was - of those
// there is time for: the man with it that far up by then.
// (Tools: /mnt/project-files/threads/passes-ahead/, mkahead.py.)

export type AheadKind = "rim" | "mid" | "three";

// Each: how far from the rim it is thrown from, along the floor, and how far off
// the middle; how far from it he caught it, and how far off the middle (ft); and
// how long he had it till he let it go (tenths of a second). By what he shot: in
// by the rim (under 10 ft), a two from farther out, a three. As many from each
// part of the floor as there were.
// prettier-ignore
const CAUGHT: Record<AheadKind, AheadCatch[]> = {
	rim: rows([
		"2 1 8 6 1", "2 3 6 0 2", "2 5 4 1 11", "2 8 1 0 6", "2 10 4 4 2",
		"2 10 9 0 4", "3 14 12 7 6", "4 11 9 1 4", "4 3 7 2 3", "5 3 7 7 12",
		"6 7 16 5 8", "7 3 11 10 6", "8 3 6 6 5", "9 12 10 1 4", "9 6 10 6 7",
		"9 3 8 5 5", "10 12 10 2 5", "10 3 6 6 3", "10 7 11 1 8", "11 23 8 3 5",
		"11 6 7 6 26", "12 13 2 0 6", "12 5 10 5 6", "12 3 17 16 8",
		"13 22 14 5 12", "13 2 10 3 13", "14 9 4 4 6", "14 6 4 4 20",
		"15 6 13 7 6", "15 19 8 7 40", "15 16 4 2 5", "15 21 22 22 20",
		"16 19 9 9 23", "16 12 8 7 16", "17 7 3 3 18", "17 5 9 3 10",
		"18 8 13 7 8", "18 20 9 9 20", "18 18 4 4 10", "19 7 19 14 14",
		"19 17 10 10 8", "19 6 27 11 19", "19 1 10 5 17", "20 11 3 3 9",
		"21 14 5 5 6", "21 7 4 4 5", "22 1 8 8 15", "22 16 7 4 7", "22 1 14 7 6",
		"23 12 12 11 6", "23 12 8 3 11", "24 2 19 8 12", "24 11 5 5 18",
		"25 1 17 9 34", "25 1 14 6 6", "25 18 4 4 7", "26 17 3 3 5",
		"26 9 15 10 12", "27 6 27 20 20", "27 5 5 4 10", "28 8 12 7 11",
		"28 18 16 15 8", "29 2 9 6 7", "30 7 8 4 5", "31 20 14 14 33",
		"32 0 29 18 20", "33 17 9 8 23", "34 12 1 1 8", "35 20 6 2 8",
		"37 12 22 22 18", "38 7 30 8 15", "39 6 23 7 11", "41 20 12 0 6",
		"43 19 10 8 11", "43 2 29 22 23", "44 14 26 22 15", "45 19 8 1 4",
		"47 6 18 6 9", "48 18 15 11 7", "49 7 18 12 14", "50 0 25 17 11",
		"52 10 10 6 5", "53 12 27 18 24", "54 7 33 15 22", "55 5 22 5 16",
		"56 15 41 20 23", "58 21 6 3 20", "59 11 9 8 13", "62 5 24 18 50",
		"65 5 13 8 7", "66 7 49 22 37", "68 12 36 18 17", "69 7 44 18 23",
		"70 13 17 5 10", "73 8 19 12 9", "75 8 49 20 36",
	]),
	mid: rows([
		"2 9 18 5 5", "2 17 20 13 7", "4 10 20 18 7", "5 16 20 2 8", "6 6 18 9 5",
		"8 2 20 19 9", "10 1 14 14 8", "11 13 13 2 3", "12 23 12 11 55",
		"13 5 26 20 21", "13 21 10 10 10", "14 13 14 4 3", "15 15 21 0 7",
		"16 11 8 7 32", "17 1 20 9 7", "19 22 17 17 13", "20 14 26 11 7",
		"21 2 21 12 5", "21 0 19 16 6", "23 7 12 6 6", "24 16 21 2 15",
		"25 19 15 13 10", "26 19 32 1 19", "27 3 21 18 6", "28 2 20 11 5",
		"30 0 21 17 6", "32 5 22 9 10", "37 8 30 16 18", "39 14 21 17 12",
		"42 3 36 4 10", "44 5 21 11 12", "49 19 23 23 11", "50 12 34 22 27",
		"51 22 48 9 33", "54 14 25 20 13", "58 3 25 18 13", "58 1 42 20 31",
		"59 20 23 20 10", "61 15 24 19 9", "63 13 25 22 15", "64 7 34 21 14",
		"71 3 35 19 19",
	]),
	three: rows([
		"2 1 22 22 6", "2 4 23 23 18", "2 22 25 20 5", "4 9 25 20 7",
		"6 17 26 16 7", "6 16 27 13 7", "7 12 27 12 5", "9 3 25 22 7",
		"9 7 27 16 9", "10 6 23 23 5", "11 8 23 23 7", "11 15 26 15 4",
		"12 17 27 6 8", "12 11 26 13 5", "13 20 22 22 9", "13 10 26 14 6",
		"14 21 28 3 5", "15 22 24 24 5", "15 19 26 6 5", "16 10 23 23 7",
		"16 9 27 23 1", "16 3 23 23 9", "17 17 27 23 6", "17 2 23 23 4",
		"17 18 23 23 8", "18 7 24 23 7", "18 12 23 23 6", "19 16 31 21 6",
		"19 6 30 3 8", "20 14 25 20 4", "20 5 26 18 8", "20 14 25 22 18",
		"21 16 23 23 8", "21 20 32 17 15", "21 4 24 23 6", "22 6 27 6 5",
		"22 9 26 18 9", "22 9 27 14 5", "22 9 23 23 6", "23 2 24 23 6",
		"23 12 23 22 14", "23 13 24 17 9", "24 13 27 21 7", "24 14 23 23 6",
		"24 3 27 13 7", "25 2 25 22 6", "25 9 24 23 3", "26 17 24 24 5",
		"26 17 22 22 6", "27 18 24 24 9", "27 0 26 21 8", "28 19 24 22 5",
		"28 6 27 18 5", "29 1 29 22 5", "29 15 29 20 9", "30 0 22 22 8",
		"31 5 32 18 8", "31 1 27 18 8", "32 4 24 23 10", "33 16 26 21 7",
		"35 19 22 22 9", "36 15 27 18 6", "39 18 26 23 13", "42 9 28 18 8",
		"43 3 25 23 7", "46 16 26 20 6", "49 3 34 19 12", "53 2 35 18 14",
		"55 2 37 20 13", "59 14 27 22 10", "64 25 36 18 32", "73 2 49 22 27",
	]),
};

export type AheadCatch = {
	// Where it is thrown from: from the rim along the floor, and off the middle.
	from: number;
	fromWide: number;
	// Where he catches it: from the rim, and off the middle (ft).
	out: number;
	wide: number;
	// How long he has it (s).
	had: number;
};

function rows(list: string[]): AheadCatch[] {
	return list.map((s) => {
		const [from, fromWide, out, wide, tenths] = s.split(" ").map(Number);
		return {
			from: from!,
			fromWide: fromWide!,
			out: out!,
			wide: Math.min(wide!, out! * 0.98),
			had: tenths! / 10,
		};
	});
}

// Up with it no later than the soonest of them by more than this is in time
// (ms). (Once told by where the ball was as soon as he could be there, however
// far behind him it still was: up ahead of a man bringing it out from under the
// other rim, he could be there at once, and it was thrown the length of the
// floor to him - two in three of those he missed, where theirs were two in five -
// for him to take in on his own, no sooner than off a pass from up close.)
const IN_TIME = 500;

// Where he gets it, for a shot of this `kind`, `u`, 0 to 1: which of theirs, of
// those there is time for. `late`: how long after he is to be up with it (ms) he
// would be, brought up to where it is thrown from first - none of them in time,
// the soonest there is.
export const aheadCatch = (
	kind: AheadKind,
	u: number,
	late: (c: AheadCatch) => number,
): AheadCatch => {
	const all = CAUGHT[kind];
	const after = all.map(late);
	const most = Math.max(0, Math.min(...after)) + IN_TIME;
	const fit = all.filter((_, i) => after[i]! <= most);
	return fit[Math.min(fit.length - 1, Math.floor(u * fit.length))]!;
};
