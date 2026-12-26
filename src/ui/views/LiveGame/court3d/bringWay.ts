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
// So he comes up it the way one of them did: 161 trips of the 7,516 in 81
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
// Between which two of them he is timed, and which of them says where he came.
const FROM = 46;
const TILL = 34;
const HERE = 1;
// Each: tenths of a second over that, then half feet off the middle at each of
// them, on the side he was on at the second (less than nothing: over on the
// other). By where he was.
// prettier-ignore
const WAYS = [
	"26 -1 0 1 1 3 -4 -10", "53 2 0 -1 -3 1 16 23", "30 -1 0 1 2 1 9 26", "22 -1 1 3 7 9 7 1",
	"24 1 1 2 4 6 20 24", "6 -1 1 4 7 10 13 16", "19 3 2 1 1 1 3 11", "55 -2 2 2 1 -7 -16 -20",
	"8 5 2 0 -2 -5 -8 -14", "24 2 2 2 0 -6 -16 -10", "36 2 2 1 0 0 -6 -14", "14 3 2 1 1 3 8 23",
	"11 0 2 5 7 9 8 5", "11 3 2 3 4 5 6 8", "19 3 3 3 2 1 0 -10", "14 11 4 -3 -9 -16 -22 -29",
	"79 3 4 5 5 7 8 4", "8 2 4 6 8 11 15 20", "16 5 5 3 3 4 3 2", "14 4 5 5 4 3 -1 -6",
	"7 5 5 3 2 2 1 2", "7 4 5 4 1 -4 -8 -12", "17 5 5 5 4 2 -4 -9", "20 1 5 5 8 7 12 22",
	"13 5 5 5 5 7 5 -17", "5 5 5 6 7 8 10 10", "57 6 6 5 5 2 7 13", "8 2 6 10 15 20 26 31",
	"12 7 7 4 1 -2 -4 2", "30 15 7 -2 -14 -25 -32 -35", "97 7 7 8 4 2 3 6", "18 8 8 7 7 7 11 15",
	"23 10 8 6 3 -2 -5 -12", "24 10 8 5 1 -1 -2 -20", "21 8 8 8 6 -5 -15 -22", "1 12 9 9 5 5 1 -2",
	"16 8 9 11 14 18 24 29", "5 11 10 8 7 7 6 5", "10 5 10 15 20 27 32 37", "26 9 11 12 13 15 18 20",
	"9 10 11 11 11 10 8 4", "11 9 11 13 15 18 21 24", "20 15 12 8 4 1 6 22", "6 13 12 10 8 7 6 6",
	"6 7 12 15 18 20 21 21", "14 7 12 18 24 31 36 39", "8 15 13 8 4 -1 -5 -10", "22 19 13 3 -6 -15 -23 -31",
	"28 17 13 7 3 -2 1 -5", "49 13 13 13 17 26 27 26", "29 14 13 11 9 6 1 -6", "10 16 14 11 7 0 -11 -19",
	"11 11 14 19 22 26 32 38", "16 9 15 20 25 30 32 33", "9 15 15 16 17 18 20 21", "7 17 15 14 13 12 12 11",
	"27 16 16 14 13 11 14 15", "11 20 17 11 5 -4 -10 -18", "5 19 17 17 15 14 14 14", "10 16 18 21 23 27 29 31",
	"20 21 18 15 13 12 17 20", "10 13 18 22 27 30 32 31", "15 20 18 17 17 17 20 30", "22 15 19 23 27 30 26 27",
	"6 17 19 20 22 23 24 25", "8 12 19 24 29 32 34 37", "38 19 19 19 18 20 21 20", "22 19 20 20 21 23 24 29",
	"8 19 20 21 23 26 29 32", "12 20 20 20 19 18 13 4", "7 21 20 20 21 22 23 24", "84 19 21 22 18 -13 -18 -19",
	"10 20 22 24 26 28 30 31", "10 19 22 24 26 30 32 34", "23 25 22 16 8 -6 -15 -22", "9 24 22 18 16 15 16 16",
	"7 21 22 23 23 23 23 20", "6 24 22 20 19 17 16 15", "17 20 22 25 28 28 32 32", "6 20 23 26 29 31 34 36",
	"13 22 23 23 21 16 9 -1", "17 22 23 23 23 21 -1 -12", "6 26 23 20 18 16 14 12", "19 22 24 26 30 33 35 38",
	"7 22 24 24 24 23 22 21", "11 24 24 24 23 22 17 -9", "117 24 25 27 30 10 4 13", "9 25 25 26 27 30 33 35",
	"10 21 25 31 35 39 42 43", "8 24 25 26 26 25 23 13", "6 28 26 24 23 21 19 17", "11 25 27 29 31 34 36 38",
	"8 26 27 28 29 29 29 28", "8 27 27 28 27 27 27 29", "10 24 28 30 31 30 30 30", "61 33 28 21 11 7 -2 -9",
	"13 29 28 27 24 20 18 22", "6 28 28 27 26 25 22 21", "7 29 28 27 25 24 23 22", "11 29 28 28 29 30 31 32",
	"22 29 29 28 25 9 -7 -7", "9 27 29 31 33 34 35 37", "8 29 30 30 30 29 24 -2", "8 31 30 29 28 27 26 26",
	"42 28 30 31 31 31 30 29", "13 30 30 30 30 30 30 32", "9 29 30 32 35 36 38 40", "13 29 31 32 33 35 36 38",
	"10 30 31 32 33 33 33 33", "9 30 31 33 34 36 37 39", "27 34 31 27 21 26 34 42", "7 34 31 28 24 20 16 9",
	"8 32 32 32 33 33 32 30", "8 33 32 30 27 26 24 24", "14 33 32 31 29 30 30 32", "11 33 33 32 32 30 28 27",
	"16 33 33 31 29 24 13 -5", "14 31 33 35 37 39 39 36", "8 33 33 33 33 32 32 33", "9 32 34 35 37 38 38 38",
	"8 35 34 32 28 21 14 7", "18 36 34 31 25 21 28 34", "6 36 34 32 30 28 25 23", "11 32 35 37 38 40 42 43",
	"6 33 35 36 38 39 38 38", "7 33 35 36 38 39 40 41", "11 33 35 36 38 39 40 42", "10 33 35 37 39 40 42 43",
	"14 36 36 35 34 30 7 2", "8 35 36 37 37 37 36 33", "9 37 36 35 33 32 29 25", "9 36 36 36 36 38 40 40",
	"7 34 36 37 38 37 36 31", "14 35 36 36 35 34 35 34", "11 36 36 37 37 37 36 36", "12 36 36 38 39 40 41 40",
	"6 37 37 36 34 33 31 29", "8 36 37 38 39 40 40 41", "7 37 37 37 37 37 37 36", "9 37 37 38 38 38 39 38",
	"10 36 37 38 39 41 41 41", "7 38 38 37 36 35 35 35", "8 34 38 39 41 43 44 45", "7 40 38 38 37 37 37 37",
	"9 39 39 39 39 38 38 39", "7 38 39 40 41 41 42 42", "6 37 39 41 41 41 41 40", "11 39 39 39 38 37 34 22",
	"8 42 40 38 36 33 29 31", "8 37 40 42 43 44 44 44", "5 40 40 40 39 37 33 29", "7 40 40 40 38 35 28 19",
	"8 40 40 41 41 40 41 42", "18 40 41 41 41 41 40 39", "11 40 41 41 42 42 43 44", "9 40 41 41 42 41 41 41",
	"13 41 42 42 43 44 44 44", "16 41 42 42 42 42 38 37", "9 42 43 43 43 41 39 34", "11 42 43 42 40 32 11 -1",
	"7 42 43 44 45 45 46 46",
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
