// THROWN TO HIM ON THE WAY UP: where the man who shoots it only seconds after
// the ball was won gets it off the man pushing it, and where that man throws it
// from.
//
// How far back it is thrown from goes with how quick the break is: in the NBA (81
// SportVU games of 2015-16) three in four of the layups off a pass let go within
// 3.5 s of the ball being won were thrown 35 ft or more from the rim, ahead to a man
// on the run - under half of those at 5 s, one in five at 7: the rest pushed in
// and given up there, to a man cutting in or spotting up. Ours were thrown the
// length of the floor however long there was, half again as many as theirs, and the
// more of them caught in the middle of the floor for it.
//
// So he gets it as one of them did who had about as long, thrown from where that
// one was - of those there is time for: the man with it that far up by then.
// (Tools: /mnt/project-files/threads/fast-breaks-nba-level/, mkahead2.py.)

export type AheadKind = "rim" | "mid" | "three";

// Each: how long after the ball was won he let the shot go (tenths of a second);
// how far from the rim it is thrown from, along the floor, and how far off
// the middle; how far from it he caught it, and how far off the middle (ft); and
// how long he had it till he let it go (tenths of a second). By what he shot: in
// by the rim (under 10 ft), a two from farther out, a three. As many from each
// part of the floor as there were.
// prettier-ignore
const CAUGHT: Record<AheadKind, AheadCatch[]> = {
	rim: rows([
		"26 11 14 9 6 3", "27 42 3 19 10 12", "27 67 6 13 5 6", "29 21 11 10 2 5",
		"29 66 1 11 1 7", "30 69 3 20 6 12", "31 18 5 13 9 7", "31 61 9 14 10 7",
		"31 69 11 18 0 10", "32 11 3 10 7 6", "32 59 9 35 8 17",
		"33 54 3 16 1 10", "33 61 27 13 2 14", "35 51 4 35 0 19",
		"35 69 6 23 0 11", "36 59 21 22 17 11", "37 18 5 13 8 6",
		"37 69 3 19 7 10", "38 43 19 31 4 14", "38 59 13 39 12 18",
		"39 8 6 8 6 4", "39 23 2 11 8 7", "39 36 8 16 11 12", "39 55 6 21 11 10",
		"39 65 5 13 8 7", "40 11 8 9 6 4", "40 25 4 11 6 6", "40 33 17 25 19 13",
		"40 39 5 20 10 15", "40 66 14 2 2 4", "41 3 5 4 4 3", "41 40 4 19 13 10",
		"42 20 13 5 2 11", "42 27 5 5 4 10", "42 43 19 10 8 11",
		"42 46 12 39 1 25", "42 72 10 48 19 27", "43 2 0 7 2 5",
		"43 26 3 18 11 10", "43 59 4 26 7 18", "44 28 8 12 7 11",
		"44 49 7 18 12 14", "44 73 0 44 17 24", "45 9 1 10 9 5",
		"45 50 6 28 10 14", "45 70 7 8 6 21", "46 9 12 10 1 4", "46 27 15 13 5 9",
		"46 32 18 6 4 4", "46 59 10 14 4 21", "46 75 5 29 1 19",
		"47 41 20 12 0 6", "47 61 8 22 3 13", "47 70 5 33 14 15",
		"48 30 1 19 12 13", "48 41 12 19 3 12", "48 53 19 14 3 23",
		"49 16 1 10 9 5", "49 21 0 12 12 7", "49 35 17 13 12 8",
		"49 66 5 35 21 17", "50 10 6 8 8 9", "50 20 3 21 17 13",
		"50 23 3 17 11 12", "50 51 18 16 4 23", "51 18 3 11 11 10",
		"51 22 12 5 4 9", "51 48 11 32 18 16", "52 9 3 8 5 5", "52 17 11 2 0 5",
		"52 52 11 20 16 13", "52 60 5 11 1 16", "53 5 13 10 5 4",
		"53 17 17 12 3 6", "53 37 6 29 16 15", "53 54 3 10 7 13", "54 11 2 0 0 1",
		"54 15 18 6 4 12", "54 22 4 9 7 6", "54 29 18 8 3 30", "54 50 0 25 17 11",
		"54 61 17 27 19 16", "55 6 7 16 5 8", "55 15 21 11 6 11",
		"55 21 14 5 5 6", "56 11 2 2 1 5", "56 15 8 10 4 6", "56 22 6 5 3 17",
		"56 28 18 16 15 8", "56 42 17 20 7 16", "56 69 12 21 16 15",
		"57 6 3 7 7 4", "57 12 6 5 2 5", "57 17 5 4 2 8", "57 40 1 30 17 16",
		"57 66 7 49 22 37", "58 20 11 3 3 9", "58 22 10 16 9 11",
		"58 44 14 26 22 15", "58 54 7 33 15 22", "59 4 11 9 1 4",
		"59 26 12 22 18 25", "59 35 20 6 2 8", "59 72 9 38 21 21",
		"61 11 6 7 6 26", "61 19 7 19 14 14", "61 26 14 3 2 7", "62 2 10 4 4 2",
		"62 26 4 27 18 20", "63 3 1 8 1 17", "63 18 19 2 1 2", "63 34 12 1 1 8",
		"64 11 1 6 6 13", "65 27 6 27 20 20", "65 58 21 6 3 20", "66 2 5 5 5 14",
		"66 5 13 5 4 16", "66 11 7 3 3 4", "66 25 12 7 1 5", "66 53 1 4 0 18",
		"67 3 3 1 0 15", "67 26 9 15 10 12", "68 2 3 4 4 19", "68 12 5 23 23 21",
		"68 22 17 6 4 5", "68 70 7 48 20 37", "69 13 22 14 5 12",
		"70 5 17 10 6 6", "70 7 9 15 8 6", "70 23 18 12 10 11",
		"70 44 8 15 12 17", "71 2 1 5 4 18", "71 19 4 23 16 16",
		"72 13 21 5 3 17", "72 22 15 12 9 14", "72 68 3 48 21 39",
		"73 15 14 24 19 19", "74 18 18 4 4 10", "74 22 14 6 6 3",
		"74 42 16 14 13 13", "75 12 5 10 5 6", "75 22 1 8 8 15", "76 4 11 9 2 12",
		"76 25 7 26 22 29", "76 37 12 22 22 18", "77 27 4 11 3 26",
		"78 10 5 24 21 46", "78 49 11 27 13 17", "79 24 8 8 3 11",
		"80 7 15 10 4 7", "81 8 6 6 3 3", "82 2 3 6 0 2", "83 10 6 9 3 27",
		"83 35 21 18 4 11", "84 15 4 9 9 4", "86 34 5 6 5 14", "88 4 6 10 0 7",
		"89 6 10 12 6 6", "89 19 1 10 5 17", "89 66 9 38 22 55",
	]),
	mid: rows([
		"33 42 3 36 4 10", "34 27 3 21 18 6", "36 38 6 23 18 10",
		"36 61 7 35 3 23", "41 27 8 21 18 9", "41 44 5 21 11 12",
		"41 64 7 34 21 14", "43 34 13 27 22 8", "43 59 4 30 15 13",
		"43 61 15 24 19 9", "44 40 6 30 19 13", "44 59 20 23 20 10",
		"48 61 3 48 10 22", "49 61 9 34 17 22", "50 20 5 27 10 7",
		"50 58 2 34 22 17", "50 71 3 35 19 19", "51 49 18 23 21 11",
		"53 23 7 12 6 6", "53 39 12 24 18 8", "54 17 17 10 10 7",
		"54 54 14 25 20 13", "55 21 2 21 12 5", "55 59 12 18 3 36",
		"56 20 14 26 11 7", "57 31 12 29 5 17", "58 63 13 25 22 15",
		"59 39 14 21 17 12", "59 50 12 34 22 27", "60 14 13 14 4 3",
		"61 20 10 24 10 8", "63 16 11 8 7 32", "63 19 22 17 17 13",
		"65 60 12 42 18 42", "67 4 9 15 14 6", "67 25 19 15 13 10",
		"68 24 11 32 16 23", "69 15 1 25 1 10", "69 32 5 22 9 10",
		"69 55 8 39 21 29", "70 64 4 24 17 19", "71 21 14 23 22 14",
		"72 5 3 15 0 5", "72 14 12 14 1 6", "73 13 21 10 10 10",
		"74 32 21 23 23 8", "75 2 9 18 5 5", "75 11 13 13 2 3",
		"77 27 20 17 15 39", "78 2 11 17 11 8", "79 12 17 25 1 10",
		"80 10 16 20 8 6", "80 13 4 23 8 9", "81 30 0 21 17 6",
		"81 58 1 42 20 31", "82 5 16 20 2 8", "84 17 19 13 13 7",
		"86 8 13 20 6 7", "86 24 7 19 16 14", "90 28 9 20 17 45",
	]),
	three: rows([
		"26 2 4 23 23 6", "31 55 12 30 20 9", "37 51 20 25 22 6",
		"39 61 9 41 21 15", "41 2 10 23 23 6", "42 49 7 35 21 12",
		"43 36 15 27 18 6", "44 10 0 23 23 8", "44 22 6 27 6 5",
		"44 35 14 27 21 7", "45 14 7 22 22 5", "45 42 9 28 18 8",
		"46 6 12 26 18 5", "46 28 1 25 18 7", "46 73 12 38 19 14",
		"47 16 3 25 20 5", "47 26 7 29 15 10", "48 27 5 28 21 5",
		"48 54 16 44 23 19", "49 21 1 27 14 7", "49 31 5 32 18 8",
		"49 54 4 27 21 8", "50 15 7 25 21 6", "50 24 13 27 21 7",
		"50 41 1 30 20 13", "51 11 12 24 24 6", "51 20 4 25 16 8",
		"51 26 5 24 22 7", "51 28 6 25 18 6", "51 32 10 27 21 7",
		"51 49 6 23 16 15", "52 17 5 25 23 5", "52 25 2 25 22 6",
		"52 29 17 23 23 6", "52 32 14 24 24 10", "53 14 2 25 22 5",
		"53 19 6 25 22 11", "53 27 3 25 22 7", "53 48 8 31 20 12",
		"54 16 3 24 22 14", "54 23 3 28 1 7", "55 9 3 25 22 7", "55 16 6 25 21 5",
		"55 22 10 22 22 7", "55 27 3 27 22 7", "55 39 20 24 23 10",
		"56 12 11 23 23 3", "56 23 8 31 20 4", "56 27 13 27 2 7",
		"56 32 11 25 22 4", "57 3 7 23 23 7", "57 18 2 23 23 6",
		"57 29 15 29 20 9", "57 58 9 35 17 12", "58 12 0 23 22 7",
		"58 16 2 25 2 6", "58 22 3 29 1 7", "58 26 10 24 23 3",
		"58 66 19 40 21 16", "59 14 13 27 20 7", "59 15 6 27 20 12",
		"59 22 5 29 5 5", "60 12 11 26 13 5", "60 20 3 23 23 9",
		"60 25 0 29 18 9", "61 18 12 23 23 6", "61 39 1 35 16 21",
		"62 13 10 26 14 6", "62 18 6 23 23 10", "62 23 5 27 22 4",
		"62 27 0 28 14 5", "63 2 0 22 22 4", "63 16 21 23 23 4",
		"63 18 5 26 22 12", "63 22 3 29 8 8", "63 23 12 23 22 14",
		"64 2 4 23 23 18", "64 8 20 30 19 9", "64 16 9 25 21 7",
		"64 30 5 28 20 16", "65 11 9 28 21 9", "65 24 14 23 23 6",
		"66 12 23 27 7 6", "66 25 9 24 23 3", "67 23 7 26 18 7",
		"67 27 18 24 24 9", "68 12 17 27 6 8", "68 15 21 26 22 7",
		"68 29 1 29 22 5", "69 19 14 27 2 6", "69 31 9 29 7 8", "70 8 16 26 1 4",
		"70 23 15 23 23 6", "71 2 22 29 12 8", "71 20 14 25 22 18",
		"72 11 15 26 1 6", "72 17 21 25 8 5", "73 15 22 24 24 5",
		"74 2 0 23 22 9", "74 10 12 23 23 4", "75 6 16 27 13 7",
		"77 2 10 24 22 4", "78 6 9 24 24 6", "79 10 6 24 23 5", "79 21 3 28 4 8",
		"79 44 17 22 22 8", "80 27 0 26 21 8", "82 2 5 23 23 5",
		"83 13 12 26 1 10", "86 20 0 27 10 13",
	]),
};

export type AheadCatch = {
	// How long after the ball was won he let it go (s).
	trip: number;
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
		const [trip, from, fromWide, out, wide, tenths] = s.split(" ").map(Number);
		return {
			trip: trip! / 10,
			from: from!,
			fromWide: fromWide!,
			out: out!,
			wide: Math.min(wide!, out! * 0.98),
			had: tenths! / 10,
		};
	});
}

// Up with it no later than the soonest of them by more than this is in time
// (ms). (At 2,200 he was up with it as much as two seconds after there was time
// for it, and the game's clock had to crawl for him; at 250 all of them in a
// hurry were thrown from way back, and NBA men's were 3 in 4.)
const IN_TIME = 900;

// Of those in time, one of this many of them, or of this much of them if that is
// more: the ones that took as long there as they would here.
const ALIKE = 12;
const ALIKE_PART = 0.35;
// (Late with it counts too, by this much of how late: he is in a hurry.)
const LATE = 0.5;

// WHO HE IS. A big man running the floor is thrown it by the rim and goes right
// up, a guard out on the wing and takes it in: of those quick twos off a mate's
// pass, half of the men rated 63 and up in height had it from inside 7 ft, .8 s
// before they shot it, of those under 45 from inside 19 ft, 1.4 s before (558 of
// them, each with his BBGM ratings that season). By the root of how far out, by
// how long before, sd .97 about it: so much nearer a rating point. Each of
// theirs counts for him as much more or less as a man of his height is found
// there.
const TALL = { at: 3.55, had: 1.07, sd: 0.97, hgt: -0.031, usual: 52 };
const likeHim = (c: AheadCatch, hgt: number): number => {
	const more = TALL.hgt * (hgt - TALL.usual);
	const off =
		Math.sqrt(c.out) - TALL.at - TALL.had * Math.log(Math.max(0.1, c.had));
	return Math.exp((more * (off - more / 2)) / (TALL.sd * TALL.sd));
};

// Where he gets it, for a shot of this `kind`, `u`, 0 to 1: which of theirs.
// `late`: how long after he is to be up with it (ms) he would be, brought up to
// where it is thrown from first; `due`: how long after the ball was won he is to
// be (ms); `ball`: how far from the rim the man with it is (ft).
//
// Thrown from way back is how NBA men are up with it in 3 or 4 seconds: 3 in 4 of
// those let go within 3.5 s of the ball being won came from over 35 ft, 1 in 4 of
// those at 6. So it is one that took them as long as it takes here - got out to
// the man who pushes it first, say, and not one thrown the length of the floor by
// a man who had it from the start - and none from behind where the ball is.
export const aheadCatch = (
	kind: AheadKind,
	u: number,
	late: (c: AheadCatch) => number,
	due: number,
	ball: number,
	// (His height rating, if known.)
	hgt?: number,
): AheadCatch => {
	const ahead = CAUGHT[kind].filter((c) => c.from <= ball);
	const all = (ahead.length > 0 ? ahead : CAUGHT[kind]).map((c) => {
		const after = Math.max(0, late(c));
		return {
			c,
			after,
			off: Math.abs((due + after) / 1000 - c.trip) + (LATE * after) / 1000,
		};
	});
	const most = Math.min(...all.map((a) => a.after)) + IN_TIME;
	const fit = all.filter((a) => a.after <= most);
	const n = Math.min(
		fit.length,
		Math.max(ALIKE, Math.round(fit.length * ALIKE_PART)),
	);
	fit.sort((a, b) => a.off - b.off);
	if (hgt === undefined || kind === "three") {
		return fit[Math.min(n - 1, Math.floor(u * n))]!.c;
	}
	const odds = fit.slice(0, n).map((a) => likeHim(a.c, hgt));
	let left = u * odds.reduce((a, b) => a + b, 0);
	for (const [k, w] of odds.entries()) {
		left -= w;
		if (left < 0) {
			return fit[k]!.c;
		}
	}
	return fit[n - 1]!.c;
};
