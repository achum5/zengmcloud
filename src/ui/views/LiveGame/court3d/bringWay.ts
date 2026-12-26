// NOT IN A STRAIGHT LINE: how far across the floor an NBA man goes with the
// ball on his way from half court into the half court.
//
// He keeps the lane he crossed half court in, on average (bringLane.ts), but he
// does not run dead straight up it: 1.7 ft/s across at the median 42 to 38 ft
// from the rim, over 4 on one trip in five, and by 30 ft, reading them and
// picking his side, 2.8 and two in five. Ours came up it at 0.5, on rails - so
// one who came up the middle was still in it, going nowhere, as the play
// began: two in five, where an NBA man has gone off to a side by then.
//
// So he comes up it the way one of them did: 212 trips of the 7,516 in 81
// SportVU games of 2015-16 one man had it from 50 ft to 26, picked, by how long
// he took over it and whether he came up the middle, to be as far across at
// each depth as all of those were - a man on the run goes straighter, one who
// came up the middle is off out of it from 34 ft on. (120 spread over them by
// where they crossed alone were 0.7 ft short of going out as theirs did.)
// (Tools: /mnt/project-files/threads/bring-middle-2/.)
import { COURT_H } from "./geometry.ts";

// How far from the rim along the floor (ft): the first of the places, and from
// each to the next.
export const BRING_FROM = 50;
const EVERY = 4;
// Between which two of them he is timed.
const FROM = 46;
const TILL = 34;
// Each: tenths of a second over that, then half feet off the middle at each of
// them, on the side he was on at the second (less than nothing: over on the
// other). By where he was.
// prettier-ignore
const WAYS = [
	"37 1 0 -2 -4 -5 -10 -22", "11 -3 0 4 8 13 18 24", "36 0 0 1 1 -1 6 11", "16 -3 0 2 2 1 -14 -19",
	"62 -2 1 3 5 5 0 -10", "28 0 1 1 1 -1 -2 8", "23 3 1 -1 -3 -4 1 10", "8 4 1 -3 -7 -10 -14 -15",
	"25 2 1 -2 -3 -19 -26 -30", "30 2 1 0 -3 -10 -3 2", "13 2 1 1 0 -4 -14 -23", "20 1 2 2 2 1 -1 -12",
	"9 2 2 2 3 3 5 5", "35 5 2 0 6 21 33 40", "19 3 2 1 -1 -3 -10 9", "24 5 2 0 0 10 21 25",
	"13 5 2 0 1 3 13 23", "18 0 2 3 4 3 -3 -11", "7 2 2 2 1 0 0 3", "11 2 2 2 1 -1 -2 -1",
	"10 4 2 -2 -8 -17 -23 -28", "17 6 2 0 0 3 10 19", "5 4 3 1 1 1 1 1", "19 3 3 3 3 7 13 22",
	"17 0 3 10 16 21 26 26", "12 4 3 3 2 -3 -8 -11", "25 4 3 2 2 4 8 14", "23 3 3 2 3 1 1 4",
	"7 7 3 -2 -5 -5 -5 -4", "11 -3 3 12 20 25 31 36", "13 3 4 4 8 14 19 22", "26 5 4 3 1 -2 -8 -14",
	"15 3 4 6 9 12 18 25", "14 5 4 5 7 10 13 15", "8 6 4 3 1 -1 -4 -8", "54 2 5 6 -1 0 -7 -11",
	"11 4 5 5 4 3 0 -6", "15 0 5 7 6 5 2 -5", "7 3 5 8 10 12 15 19", "37 6 5 3 0 -1 -16 -21",
	"55 7 5 3 -12 -13 -3 6", "27 6 5 3 0 -1 3 11", "26 7 5 3 1 -6 -17 -23", "19 6 5 4 5 6 10 26",
	"16 5 6 6 6 6 5 -3", "10 3 6 9 17 25 31 36", "8 2 6 10 15 20 26 31", "5 9 6 4 2 1 0 -1",
	"7 8 6 4 1 -5 -9 -12", "9 5 6 8 10 13 15 20", "57 9 7 6 4 2 16 21", "20 6 7 7 8 11 16 18",
	"10 13 7 2 -2 -7 -18 -23", "5 5 7 9 12 13 14 15", "24 8 7 6 5 3 -10 -16", "17 6 7 11 14 15 7 -18",
	"18 8 8 7 7 7 11 15", "6 6 8 9 10 12 14 15", "11 8 8 6 3 0 2 17", "17 -3 8 18 25 29 30 31",
	"9 9 8 5 1 -5 -15 -25", "9 11 8 6 3 2 2 0", "13 8 8 8 6 6 -6 -7", "6 10 9 6 4 0 -4 -8",
	"12 5 9 12 14 15 16 24", "9 8 9 10 13 16 20 25", "6 8 9 9 8 8 7 6", "35 11 9 7 5 2 8 5",
	"14 13 9 4 -4 -14 -24 -31", "22 8 9 11 13 15 22 15", "8 12 10 8 6 4 4 6", "9 8 10 14 18 23 27 31",
	"11 8 10 10 9 7 -2 -13", "6 7 10 13 15 16 18 18", "17 16 10 0 -12 -19 -27 -35", "12 11 10 12 16 21 24 29",
	"10 10 10 11 11 12 13 5", "14 10 10 10 9 11 15 18", "8 11 10 10 10 9 8 10", "10 11 10 10 10 11 15 18",
	"14 11 11 12 15 20 29 38", "11 19 11 5 1 0 5 11", "12 11 11 11 10 6 -4 -16", "22 12 12 9 6 2 2 11",
	"19 14 12 10 7 3 -3 -13", "15 5 12 20 25 28 32 35", "38 19 12 2 -4 -12 -18 -21", "15 9 12 15 17 16 9 -11",
	"45 14 12 10 8 6 14 19", "7 16 13 11 11 11 9 6", "23 15 13 11 9 5 2 -2", "28 16 14 12 9 5 0 -7",
	"24 16 14 11 6 0 -5 -9", "30 10 15 19 24 30 34 37", "5 15 15 14 14 14 13 13", "57 16 15 16 28 35 30 31",
	"11 13 15 20 24 31 35 39", "8 12 15 19 21 26 28 32", "28 14 16 15 11 22 27 30", "5 18 16 16 14 11 9 6",
	"90 18 17 14 9 0 -10 -13", "7 14 17 17 17 15 12 8", "20 22 17 9 1 -6 -18 -32", "8 17 17 16 14 11 3 -3",
	"23 14 17 16 9 1 11 17", "6 18 17 17 16 16 16 15", "12 21 19 15 9 1 -7 -10", "7 17 19 21 23 24 27 28",
	"21 19 19 17 13 3 -8 -15", "22 16 19 21 24 27 30 32", "12 16 20 24 27 29 30 25", "35 23 20 19 14 18 15 17",
	"7 18 20 22 24 27 28 29", "11 21 20 18 15 10 5 4", "5 19 20 21 22 22 22 22", "31 23 20 16 8 4 2 -4",
	"22 17 20 22 23 24 26 17", "9 22 20 19 17 16 14 12", "6 22 21 20 18 17 16 15", "14 24 21 18 21 25 30 35",
	"15 18 21 23 24 22 22 23", "10 19 21 24 27 32 36 40", "11 22 21 22 21 19 15 -13", "17 21 22 22 20 13 -4 -11",
	"93 23 22 22 23 2 -1 -12", "10 22 22 20 16 12 3 -10", "121 25 22 19 13 23 18 18", "8 22 23 24 24 25 25 26",
	"10 22 24 26 28 31 33 31", "53 22 24 27 23 12 15 17", "6 23 24 26 27 28 27 26", "15 22 24 28 30 34 37 40",
	"11 23 25 26 28 30 32 33", "8 24 25 26 28 30 31 31", "8 25 25 26 28 29 30 32", "10 25 26 28 29 29 30 33",
	"9 23 26 28 29 30 33 33", "16 25 26 27 27 24 21 18", "7 24 26 28 30 31 32 33", "20 27 27 27 26 23 8 -9",
	"68 25 27 28 22 -1 5 12", "30 26 27 30 33 33 31 30", "9 23 27 31 34 36 38 40", "18 27 27 27 25 24 25 30",
	"86 28 28 28 21 23 27 29", "8 29 28 27 27 29 30 31", "39 29 28 25 18 -11 -20 -23", "6 30 28 27 26 26 27 30",
	"7 26 28 32 34 36 38 39", "10 26 28 32 35 38 40 42", "7 29 29 28 26 23 21 19", "12 28 29 31 34 37 39 41",
	"10 26 30 33 36 39 41 42", "13 28 30 32 33 34 34 34", "9 31 30 30 31 33 35 37", "12 29 31 31 30 25 13 -2",
	"7 32 31 29 27 24 21 18", "20 29 31 34 36 37 40 41", "8 31 31 31 31 28 23 18", "11 31 31 31 31 29 29 32",
	"7 33 31 30 26 24 21 18", "21 30 31 30 28 28 30 32", "9 30 32 34 37 39 41 43", "9 34 32 32 32 33 35 36",
	"12 32 33 34 36 37 39 39", "8 33 33 32 31 30 30 28", "12 32 33 34 35 35 5 -8", "13 31 33 36 38 39 40 39",
	"10 33 33 34 34 35 36 16", "27 32 33 34 36 39 39 39", "7 34 34 33 31 29 25 22", "17 34 34 35 35 37 41 43",
	"13 35 34 32 28 23 23 24", "6 35 34 32 31 29 28 26", "11 33 34 33 29 27 29 31", "8 35 35 35 34 34 34 32",
	"9 34 35 35 31 26 19 9", "11 35 35 34 34 32 30 28", "8 32 35 37 38 40 40 39", "18 35 35 36 38 40 41 42",
	"9 34 35 37 39 40 42 43", "8 36 36 35 33 29 18 6", "8 35 36 36 37 38 40 42", "9 36 36 36 36 35 34 31",
	"7 39 36 35 34 32 31 29", "14 36 36 36 35 31 29 30", "9 38 37 35 33 32 32 33", "16 39 37 33 23 6 -5 -8",
	"8 37 37 37 37 36 35 33", "7 37 38 39 39 40 40 40", "8 39 38 35 34 31 29 26", "9 35 38 39 40 41 43 41",
	"10 38 38 37 35 33 33 33", "6 39 38 37 37 35 33 31", "52 39 38 38 33 25 21 11", "8 38 38 37 37 35 32 30",
	"11 39 38 38 37 36 33 28", "14 39 38 38 37 32 29 30", "24 39 39 39 37 35 30 32", "7 39 39 39 39 38 37 36",
	"10 39 39 39 40 40 41 39", "10 38 39 41 42 43 43 41", "7 40 40 39 38 36 34 32", "8 38 40 41 42 43 43 43",
	"13 39 40 41 41 39 39 41", "8 37 40 42 43 44 44 44", "12 40 40 41 41 41 42 40", "7 40 41 40 40 40 41 39",
	"9 41 41 41 41 41 41 41", "7 42 42 42 42 40 38 37", "6 45 45 44 42 39 31 25", "7 46 47 47 47 47 46 46",
].map((s) => {
	const [tenths, ...off] = s.split(" ").map(Number);
	return { s: tenths! / 10, off: off.map((y) => y / 2) };
});
// One is e times less likely for each so many feet he was from where this man is
// there, and for each time so many times as slow or as quick.
const NEAR = 2;
const PACE = 0.22314355131420976; // (ln 1.25)
const ACROSS_MOST = 12; // [ft/s]
// No nearer a sideline than this (ft), going there.
const LINE = 3;

// His way: where across the floor he is so far from the rim, up a lane `y`
// across it that he is to be in `at` ft from the rim, going at `pace` ft/s up
// the floor there. `u`, 0 to 1: which of theirs, by their odds.
export const bringWay = (
	y: number,
	at: number,
	pace: number,
	u: number,
): ((depth: number) => number) => {
	const mid = COURT_H / 2;
	const side = y < mid ? -1 : 1;
	const off = Math.abs(y - mid);
	const s = (FROM - TILL) / Math.max(1, pace);
	// (Where each of them was there.)
	const there = Math.max(
		0,
		Math.min(WAYS[0]!.off.length - 1, (BRING_FROM - at) / EVERY),
	);
	const i0 = Math.min(WAYS[0]!.off.length - 2, Math.floor(there));
	const wasAt = (w: (typeof WAYS)[number]) =>
		w.off[i0]! + (w.off[i0 + 1]! - w.off[i0]!) * (there - i0);
	const odds = WAYS.map((w) =>
		Math.exp(
			-Math.abs(Math.abs(wasAt(w)) - off) / NEAR -
				Math.abs(Math.log(w.s / s)) / PACE,
		),
	);
	let left = u * odds.reduce((sum, o) => sum + o, 0);
	let k = 0;
	while (k < WAYS.length - 1 && left >= odds[k]!) {
		left -= odds[k]!;
		k += 1;
	}
	// (Across it no quicker than ACROSS_MOST: theirs who went farther were stood
	// there a while on the way.)
	const most = (EVERY * ACROSS_MOST) / Math.max(1, pace);
	// (On his own side of the floor, whichever theirs was.)
	const his = wasAt(WAYS[k]!) < 0 ? -1 : 1;
	let was = WAYS[k]!.off[0]! * his;
	let now = 0;
	const way = WAYS[k]!.off.map((off) => {
		const y = off * his;
		now += Math.max(-most, Math.min(most, y - was));
		was = y;
		return now;
	});
	const wayAt = (i: number) => way[Math.max(0, Math.min(way.length - 1, i))]!;
	// (Round the corners: through each going the way from the one before it to
	// the one after.)
	const offAt = (depth: number) => {
		const v = Math.max(
			0,
			Math.min(way.length - 1, (BRING_FROM - depth) / EVERY),
		);
		const i = Math.min(way.length - 2, Math.floor(v));
		const f = v - i;
		const [a, b] = [wayAt(i), wayAt(i + 1)];
		const [da, db] = [(b - wayAt(i - 1)) / 2, (wayAt(i + 2) - a) / 2];
		return (
			a +
			f * (da + f * (3 * (b - a) - 2 * da - db + f * (da + db - 2 * (b - a))))
		);
	};
	const from = offAt(at);
	return (depth) => {
		const to = y + side * (offAt(depth) - from);
		// (Never in off a line he is by already.)
		return Math.max(
			Math.min(LINE, y),
			Math.min(Math.max(COURT_H - LINE, y), to),
		);
	};
};

// Only the places on a way, walked from P, it takes to go it: those a straight
// line past them would miss by more than this (ft), and `keep`.
const BENDS = 0.35;
export const atBends = <T extends { x: number; y: number }>(
	P: { x: number; y: number },
	way: T[],
	keep?: T,
): T[] => {
	const on: T[] = [];
	let from = P;
	let since = 0;
	for (let i = 0; i < way.length; i++) {
		const W = way[i]!;
		const next = way[i + 1];
		if (next && W !== keep) {
			const [x, y] = [next.x - from.x, next.y - from.y];
			const L = Math.max(0.01, Math.sqrt(x * x + y * y));
			let off = 0;
			for (let j = since; j <= i; j++) {
				const V = way[j]!;
				off = Math.max(
					off,
					Math.abs((V.x - from.x) * y - (V.y - from.y) * x) / L,
				);
			}
			if (off <= BENDS) {
				continue;
			}
		}
		on.push(W);
		from = W;
		since = i + 1;
	}
	return on;
};
