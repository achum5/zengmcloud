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
// So he comes up it the way one of them did: 120 trips of the 8,034 in 81
// SportVU games of 2015-16 one man had it from 50 ft to 26, spread over all of
// them by where he crossed and how long he took over it - a man on the run goes
// straighter (2.3 ft either way by 34 ft from the rim, one walking it up 6.8).
// (Tools: /mnt/project-files/threads/bring-middle/.)
import { COURT_H } from "./geometry.ts";

// How far from the rim along the floor (ft): the first of the places, and from
// each to the next.
export const BRING_FROM = 50;
const EVERY = 4;
// Between which two of them he is timed, and which of them says where he came.
const FROM = 46;
const TILL = 34;
const HERE = 1;
// Each: tenths of a second over that, then half feet off the middle at each of
// them, on the side he was on at the second (less than nothing: over on the
// other). By where he was.
// prettier-ignore
const WAYS = [
	"14 2 0 2 6 15 23 30", "24 1 1 0 -1 0 0 -4", "8 1 1 1 1 2 2 2", "20 0 1 2 3 3 -1 -10",
	"96 1 1 1 -3 -6 -6 -3", "7 3 2 0 -2 -3 -4 -6", "8 0 2 5 9 13 15 16", "109 1 2 3 4 2 -2 8",
	"21 3 2 2 1 0 -7 -16", "16 3 3 3 3 2 0 -14", "25 5 3 1 2 2 1 -3", "11 4 3 4 5 7 10 15",
	"15 11 4 -4 -12 -18 -21 -25", "9 7 4 -1 -7 -11 -15 -21", "7 4 4 5 7 9 11 13", "40 9 5 4 3 12 18 20",
	"13 7 6 4 3 -1 -8 -12", "21 7 6 4 3 2 4 4", "15 0 7 14 22 30 37 41", "14 4 7 11 15 19 22 26",
	"5 9 7 5 4 1 -3 -7", "23 7 8 8 7 10 20 26", "94 5 8 9 10 -1 -12 19", "10 4 9 10 8 0 -13 -23",
	"44 9 9 9 7 3 -4 -12", "10 10 10 9 7 5 0 -5", "8 11 10 10 10 9 8 10", "5 13 11 11 9 8 8 7",
	"14 14 11 8 8 9 12 16", "23 11 12 12 15 18 21 23", "22 9 13 17 23 30 39 43", "63 12 13 12 6 -19 -18 -16",
	"7 10 14 17 21 24 27 31", "6 17 15 13 12 12 12 13", "11 12 15 18 18 13 2 -9", "13 11 15 20 25 30 35 39",
	"7 17 16 15 14 12 12 12", "22 23 17 13 7 3 -2 -18", "9 14 18 21 24 26 30 33", "15 23 18 12 5 -2 -7 -10",
	"9 17 18 19 20 22 24 28", "12 18 18 18 19 20 22 25", "51 13 19 21 18 10 13 5", "13 21 19 15 11 5 3 17",
	"5 18 19 20 20 20 20 21", "15 17 20 23 26 27 22 4", "9 15 20 24 28 32 35 39", "8 24 21 19 20 22 26 28",
	"6 20 22 23 24 24 23 22", "39 23 22 16 2 1 7 11", "9 21 22 24 25 25 23 21", "8 20 22 23 22 20 18 16",
	"15 19 23 29 33 36 40 42", "11 23 23 21 19 14 9 4", "9 23 23 23 24 26 27 29", "12 20 24 25 26 25 24 22",
	"22 25 24 23 22 12 -17 -23", "8 22 24 27 29 32 34 35", "7 24 25 25 26 26 26 24", "11 22 25 26 22 17 11 5",
	"13 29 26 21 23 26 29 32", "45 24 26 27 30 38 31 24", "11 23 26 29 31 33 34 34", "5 27 26 25 25 24 23 21",
	"8 28 27 26 25 27 29 30", "9 26 27 27 27 26 26 26", "17 28 28 28 27 24 3 -15", "10 27 28 29 30 32 34 37",
	"12 27 29 31 33 34 36 38", "7 31 29 26 23 21 19 16", "8 25 29 32 36 39 42 39", "8 28 29 31 32 34 38 43",
	"9 27 29 32 34 35 37 39", "13 28 30 31 32 32 31 32", "8 28 30 32 33 34 34 33", "11 27 30 32 35 37 39 41",
	"6 32 30 28 25 24 22 21", "20 29 31 34 36 37 39 41", "10 29 31 34 35 37 39 41", "6 32 32 31 31 30 29 26",
	"15 33 32 29 25 17 -2 -17", "11 33 32 31 31 30 30 29", "8 31 32 32 32 32 29 -8", "7 33 32 32 29 27 19 11",
	"7 32 33 34 35 35 35 34", "8 38 33 28 25 24 25 26", "11 33 33 33 34 34 34 32", "7 32 34 34 34 34 34 35",
	"14 36 34 32 30 29 33 35", "10 32 34 37 38 39 41 42", "6 35 35 34 34 33 31 31", "8 35 35 35 35 35 35 34",
	"12 34 35 37 38 40 42 41", "23 35 35 35 30 14 9 18", "9 33 35 37 37 36 33 28", "10 35 35 35 35 34 34 33",
	"10 34 36 38 39 41 42 39", "7 38 36 34 32 28 25 25", "6 34 36 38 39 40 41 41", "9 35 36 37 38 38 38 37",
	"11 36 37 38 40 41 42 43", "17 38 37 36 35 33 29 9", "9 38 37 37 37 37 37 38", "7 37 38 39 40 41 42 42",
	"10 36 38 39 41 43 44 44", "8 34 38 40 41 42 43 43", "8 37 38 39 39 40 40 40", "13 39 38 37 34 28 15 0",
	"8 40 39 39 38 37 35 34", "7 39 40 39 37 35 32 27", "7 40 40 39 37 35 34 32", "14 40 40 39 37 35 33 31",
	"9 40 40 40 41 39 38 34", "11 40 41 41 42 42 43 44", "6 42 41 40 39 38 36 35", "9 42 42 42 41 39 38 36",
	"13 42 42 41 40 38 17 3", "9 42 42 42 42 42 42 41", "8 45 45 44 43 42 40 39", "7 47 47 46 45 43 40 33",
].map((s) => {
	const [tenths, ...off] = s.split(" ").map(Number);
	return { s: tenths! / 10, off: off.map((y) => y / 2) };
});
// One is e times less likely for each so many feet he crossed from where this
// man does, and for each time so many times as slow or as quick.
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
	const odds = WAYS.map((w) =>
		Math.exp(
			-Math.abs(w.off[HERE]! - off) / NEAR - Math.abs(Math.log(w.s / s)) / PACE,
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
	let was = WAYS[k]!.off[0]!;
	let now = 0;
	const way = WAYS[k]!.off.map((y) => {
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
