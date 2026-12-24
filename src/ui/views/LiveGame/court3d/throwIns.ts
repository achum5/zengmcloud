import type { CourtRatings } from "./ratings.ts";
import { deeper, isOut, standsOut, stepBack } from "./learned/spacing.ts";

// A THROW-IN IN THE FRONT COURT: where it is taken, where it is caught and
// where the other three are then. One trip in nine starts with one. Ours went
// in from wherever the whistle blew, down to the corner, to a man 9 ft inside
// the line and 7 ft nearer the rim: 13-17 ft from it at the median, the man
// throwing it 9-12 ft off him, half of them with another mate within 12 ft.
// NBA ones came out for it: caught 28 ft from the rim, 16 ft from the man
// throwing it, 21 in 100 with another mate that near (81 SportVU games of
// 2015-16, 835 from the sideline, 260 from the end line). So the five take
// up one of theirs.
//
// - No nearer the end line than the foul line extended (LINE_LEAST) on a
//   foul, as the rule has it: half of the NBA's from the sideline are there.
// - SIDE and END: fives as it was caught, picked to be spread as all of
//   theirs were. Each `line, the catch, the three others smallest to
//   biggest`: how far out from the end line it is thrown in from (END: how
//   far across, from the nearer sideline), then `depth across` for each man,
//   across from the line it is thrown in over (END: from the nearer
//   sideline).
export const LINE_LEAST = 19;
// prettier-ignore
const SIDE = [
	"15 28 6 8 17 14 36 16 30", "16 30 8 9 48 15 36 16 14", "16 25 5 7 29 16 35 13 13",
	"16 34 16 7 33 10 11 12 37", "18 25 14 9 14 24 42 27 38", "18 33 9 6 38 15 13 13 36",
	"18 27 8 16 44 16 44 16 16", "19 28 7 4 44 21 31 18 13", "19 28 17 18 13 3 44 22 29",
	"19 30 14 16 33 8 41 13 13", "19 26 16 2 48 9 13 17 21", "19 26 12 7 48 14 12 24 25",
	"19 26 17 20 10 6 47 21 29", "19 32 15 8 18 24 37 22 39", "19 25 7 15 39 11 15 21 32",
	"19 27 16 8 49 16 16 22 29", "20 22 14 7 12 3 48 21 36", "20 34 16 4 48 16 21 14 31",
	"20 30 13 7 46 10 17 23 29", "20 30 14 9 16 30 27 26 26", "20 31 14 9 36 12 14 25 29",
	"20 34 20 6 48 23 20 15 33", "20 35 9 25 22 21 16 17 34", "20 32 12 15 45 12 6 24 28",
	"20 28 12 7 17 29 28 23 30", "20 25 7 20 16 1 25 20 25", "20 39 16 5 3 5 12 15 37",
	"21 30 24 6 9 23 32 13 15", "21 24 13 8 11 7 49 20 35", "21 32 24 5 3 18 29 13 13",
	"21 24 20 12 8 20 44 11 19", "21 29 11 5 45 17 12 21 34", "21 9 4 11 37 18 35 19 15",
	"21 33 9 17 13 40 34 20 31", "21 36 17 14 6 4 36 12 37", "21 14 10 28 9 3 45 22 26",
	"22 25 7 12 42 17 17 21 32", "22 39 10 2 38 21 25 22 18", "22 28 9 5 36 11 28 16 16",
	"22 26 22 17 17 6 48 19 33", "22 29 6 9 45 12 12 19 32", "22 28 7 9 7 9 46 31 10",
	"22 36 15 12 10 13 14 20 22", "23 30 17 7 49 15 15 17 29", "23 29 15 9 14 30 30 22 33",
	"23 38 17 31 31 11 43 18 13", "23 31 10 7 47 7 17 19 30", "23 37 15 17 33 4 41 15 14",
	"23 6 8 5 48 25 34 15 14", "24 32 14 2 7 23 24 21 15", "24 26 8 18 10 7 43 21 34",
	"24 42 16 7 44 22 18 22 25", "24 35 11 7 47 19 35 19 14", "24 27 24 3 30 19 24 13 12",
	"25 25 12 20 34 6 2 13 38", "25 31 26 22 28 2 35 12 14", "25 32 18 10 37 18 34 13 13",
	"26 7 8 32 13 32 31 15 30", "26 23 36 12 9 7 38 16 14", "27 30 13 6 47 19 32 13 15",
	"27 33 12 6 49 18 36 20 18", "27 37 13 10 48 4 7 25 20", "27 31 16 12 6 9 49 27 29",
	"28 29 17 5 4 12 33 18 24", "29 32 12 4 48 24 28 10 16", "30 10 6 9 37 23 32 21 16",
	"30 36 12 35 31 21 42 14 29", "30 36 20 5 35 21 17 20 34", "32 42 9 5 4 6 48 21 31",
	"33 42 5 5 49 25 23 9 13", "33 35 12 22 27 12 11 20 34", "36 39 14 3 36 18 14 19 33",
];
// prettier-ignore
const END = [
	"6 14 4 2 19 19 12 14 13", "10 24 8 6 30 12 46 18 16", "10 6 3 6 47 23 27 21 9",
	"11 19 13 22 3 42 19 7 33", "11 6 10 33 25 7 30 19 27", "11 28 23 6 2 8 35 3 22",
	"12 13 8 4 48 20 14 21 27", "13 11 4 33 24 5 38 17 13", "13 23 13 5 3 3 33 34 33",
	"13 33 5 11 18 16 4 21 21", "14 12 10 12 10 7 48 8 39", "14 14 5 33 27 19 18 15 17",
	"15 10 8 7 47 20 19 15 15", "15 6 2 34 32 4 29 17 12", "15 10 11 31 27 5 28 20 29",
	"15 25 2 7 47 26 28 21 12", "15 24 13 21 23 6 1 11 29", "15 22 20 5 1 31 44 8 24",
	"16 6 38 18 29 18 24 16 7", "16 19 8 21 23 18 15 16 16", "16 32 15 4 36 8 10 20 16",
	"16 4 49 27 41 26 10 9 28", "19 4 25 22 11 11 48 35 34", "20 36 15 9 2 12 31 19 14",
	"22 6 26 21 4 17 44 6 33", "23 40 32 10 3 37 16 18 21", "23 33 26 21 21 20 47 13 35",
	"24 6 11 29 9 14 25 9 25",
];

type Spot = { depth: number; across: number };
const read = (sets: string[]) =>
	sets.map((s) => {
		const n = s.split(" ").map(Number);
		return {
			line: n[0]!,
			spots: [1, 3, 5, 7].map((k) => ({ depth: n[k]!, across: n[k + 1]! })),
		};
	});
const SIDES = read(SIDE);
const ENDS = read(END);

// Feet along the line from where one was thrown in, and of the way there for
// each man, that are worth a log unit of odds.
const ALONG = 3;
const WAY = 20;
// (How much of a mate's own way to stand off the ball counts, as in setUps.ts:
// the NBA's three by size.)
const MATE_OUT = [0.5, -0.2, -1.2];
const SUITS_MOST = 2;

// The catch and the three others' spots, for a throw-in over the sideline
// (`line` ft out from the end line) or the end line (`line` ft across from the
// nearer sideline): `men` the man it goes to and then the other three,
// smallest to biggest, where they are now, `across` from that line; `draw(k)` 0
// to 1, the trip's own for each set.
export const pickThrowIn = (
	end: boolean,
	line: number,
	men: (Spot & { ratings?: CourtRatings })[],
	draw: (k: number) => number,
	era = 1,
	// (Where he is to catch it, if that is settled.)
	gets?: Spot,
): Spot[] => {
	const out = men.map((m) => standsOut(m.ratings, era));
	let best: Spot[] = [];
	let most = -Infinity;
	for (const [k, set] of (end ? ENDS : SIDES).entries()) {
		let fits = -Infinity;
		let how = set.spots;
		// (The two smaller ones either way round.)
		for (const order of [
			[0, 1, 2, 3],
			[0, 2, 1, 3],
		]) {
			let sum = 0;
			for (let j = 0; j < men.length; j++) {
				const s = set.spots[order[j]!]!;
				const m = men[j]!;
				sum -= Math.hypot(m.depth - s.depth, m.across - s.across) / WAY;
				const his = out[j];
				if (j > 0 && his !== undefined) {
					const dy = Math.abs(s.across - 25);
					if (isOut(s.depth, dy, Math.hypot(s.depth - 5.25, dy))) {
						sum += Math.min(
							SUITS_MOST,
							Math.max(-SUITS_MOST, his - MATE_OUT[order[j]! - 1]!),
						);
					}
				}
			}
			if (sum > fits) {
				fits = sum;
				how = order.map((q) => set.spots[q]!);
			}
		}
		// (One of them by its odds: the most of odds and a draw each.)
		const u = Math.min(1 - 1e-6, Math.max(1e-6, draw(k)));
		const score =
			fits -
			Math.abs(set.line - line) / ALONG -
			(gets
				? Math.hypot(
						set.spots[0]!.depth - gets.depth,
						set.spots[0]!.across - gets.across,
					) / ALONG
				: 0) -
			Math.log(-Math.log(u));
		if (score > most) {
			most = score;
			best = how;
		}
	}
	const back = deeper(era);
	return best.map(({ depth, across }) => {
		const [x, y] = stepBack(depth, across, back);
		return { depth: x, across: y };
	});
};
