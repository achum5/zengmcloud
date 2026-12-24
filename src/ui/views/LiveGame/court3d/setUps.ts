import type { CourtRatings } from "./ratings.ts";
import { deeper, isOut, standsOut, stepBack } from "./learned/spacing.ts";

// WHERE THEY SET UP. Every trip up the floor came into the same five spots -
// the point at the top, two wings on the arc, one big on the block and one a
// step out along the baseline: 467 square feet of floor, and off the ball two
// of the four out at the arc. NBA fives never set up the same way twice. So a
// trip comes into one of theirs: 160 of the 2,610 that stood set two seconds
// after the ball got to 28 ft from the rim (81 SportVU games of 2015-16, the
// man with it 17 to 27 ft out, nobody past 28), picked to be spread as all of
// them were, each `depth across` for the man with it and then his four mates,
// smallest to biggest - the man with it on the low side of the floor.
//
// (Two seconds on, not as the ball gets there: some are still on their way up
// then, and pulling each of those in to where a man stops put him by the ball -
// two mates within 12 ft of it in 17 set-ups of 100. The NBA's have 4.)
//
// Which one: any of them, the likelier the less the five have to cross the
// floor for it, and the better it suits them - a big man who shoots threes
// sets up outside more often than the NBA's fours and fives did, one who
// doesn't, less (standsOut, learned/spacing.ts, by the league's own era).
// prettier-ignore
const SET_UPS = [
	"10 2 24 43 18 18 5 4 17 24", "16 2 19 16 17 42 20 29 19 13",
	"17 2 22 12 9 48 14 10 19 33", "6 3 29 37 18 25 12 45 11 18",
	"9 3 30 15 12 48 29 24 8 12", "19 3 30 36 11 43 17 5 12 34",
	"9 4 17 47 17 10 32 19 11 33", "18 4 7 23 26 20 12 39 16 37",
	"22 4 27 41 7 1 25 17 4 38", "22 4 4 48 25 41 20 32 19 9",
	"10 5 29 35 18 45 13 35 16 17", "13 5 26 42 4 48 19 9 8 33",
	"14 5 2 49 30 21 20 38 18 14", "17 5 9 5 17 45 5 36 19 16",
	"18 5 15 47 21 32 5 47 9 22", "21 5 12 40 11 47 21 39 22 15",
	"22 5 10 28 32 29 8 38 23 42", "23 5 19 47 20 28 7 28 11 25",
	"23 5 4 20 8 47 2 8 27 34", "11 6 6 46 13 47 31 23 11 17",
	"18 6 5 48 30 38 12 9 9 32", "20 6 32 31 7 43 14 37 11 13",
	"22 6 12 47 4 1 24 37 24 16", "23 6 8 19 26 17 22 32 22 35",
	"24 6 16 48 24 16 28 36 8 37", "13 7 6 49 15 3 29 38 18 22",
	"16 7 3 32 2 31 9 17 17 27", "20 7 4 28 13 48 30 20 6 39",
	"23 7 8 38 18 44 14 6 23 12", "24 7 10 47 21 37 13 25 4 34",
	"25 7 7 3 20 16 3 2 18 31", "25 7 6 26 17 44 14 36 24 29",
	"25 7 12 48 18 3 27 38 11 35", "6 8 30 37 4 48 17 19 15 48",
	"9 8 9 49 13 34 29 14 8 23", "25 8 28 34 3 24 25 26 8 34",
	"25 8 28 38 7 48 26 15 10 18", "26 8 31 31 9 48 20 33 21 13",
	"14 9 9 48 23 44 30 25 5 36", "17 9 6 6 16 3 10 35 22 15",
	"17 9 19 32 7 3 25 40 11 29", "21 9 5 20 25 43 24 26 10 32",
	"26 9 5 48 11 30 20 14 29 37", "26 9 6 2 10 47 16 37 22 14",
	"14 10 28 41 24 20 5 40 17 32", "15 10 24 20 8 49 28 39 24 35",
	"18 10 32 31 20 46 10 23 10 36", "19 10 4 35 16 47 10 31 4 38",
	"20 10 7 45 32 32 6 33 24 23", "22 10 17 24 7 49 26 30 17 11",
	"23 10 33 24 9 3 11 48 23 33", "24 10 3 16 7 27 6 27 27 26",
	"17 11 8 48 5 1 18 33 21 15", "21 11 11 47 28 39 8 15 16 26",
	"26 11 20 43 7 27 2 29 26 16", "28 11 9 31 14 47 14 26 25 22",
	"28 11 9 44 12 46 4 8 26 24", "17 12 6 48 26 41 5 2 21 19",
	"18 12 6 44 11 2 23 43 17 25", "20 12 10 2 31 33 13 32 17 44",
	"21 12 26 22 10 47 5 20 13 34", "23 12 12 9 12 5 10 48 26 33",
	"24 12 10 5 8 47 7 1 20 34", "26 12 11 6 5 49 12 4 21 29",
	"28 12 26 31 5 37 24 27 18 32", "18 13 22 45 6 48 7 5 27 21",
	"21 13 8 6 31 23 8 47 18 39", "21 13 4 30 22 46 6 49 21 20",
	"24 13 9 48 25 41 30 28 16 11", "24 13 8 48 24 28 7 2 25 27",
	"25 13 9 2 8 48 25 27 23 20", "25 13 11 39 7 46 7 2 19 33",
	"28 13 16 37 6 5 12 45 21 33", "19 14 13 2 8 49 20 24 9 38",
	"23 14 25 27 26 20 12 35 3 27", "29 14 27 37 5 2 3 14 17 39",
	"22 15 26 27 10 48 6 1 24 24", "22 15 9 43 5 18 4 3 14 36",
	"23 15 15 46 12 1 3 8 32 26", "23 15 9 2 27 38 4 48 5 26",
	"24 15 7 2 14 47 11 39 14 28", "26 15 5 48 7 2 1 16 28 26",
	"26 15 14 43 5 45 19 18 25 37", "26 15 2 27 24 20 10 48 27 42",
	"27 15 27 37 15 48 4 42 23 15", "28 15 28 39 8 49 11 2 14 26",
	"28 15 11 16 7 2 8 48 26 31", "29 15 17 44 16 47 22 15 24 17",
	"30 15 23 44 8 11 7 33 10 14", "22 16 4 47 3 34 29 38 14 13",
	"23 16 3 43 25 41 18 1 11 33", "24 16 4 48 16 12 23 11 1 17",
	"24 16 12 40 8 46 8 2 20 32", "25 16 11 35 8 7 5 45 17 30",
	"27 16 5 2 20 18 16 31 14 24", "27 16 20 6 9 18 18 40 8 45",
	"27 16 5 25 15 48 21 9 22 39", "29 16 16 5 17 47 2 4 13 26",
	"30 16 23 12 9 18 25 41 16 37", "21 17 8 2 17 48 1 33 22 23",
	"22 17 12 49 9 3 19 7 20 36", "22 17 31 27 8 4 16 7 20 32",
	"24 17 18 35 11 48 7 2 11 32", "25 17 22 33 5 3 7 47 11 37",
	"27 17 14 3 5 36 21 44 24 12", "29 17 24 36 8 48 6 4 28 28",
	"29 17 19 3 24 39 7 48 22 43", "29 17 14 44 11 2 14 12 13 32",
	"29 17 18 44 25 12 7 24 13 24", "30 17 22 7 15 14 16 47 9 26",
	"21 18 13 27 6 1 1 25 19 34", "25 18 8 47 7 2 13 34 27 31",
	"25 18 14 10 7 40 10 5 19 34", "25 18 20 4 2 24 15 38 6 32",
	"27 18 11 47 6 2 10 17 24 31", "27 18 18 46 18 4 20 36 18 8",
	"29 18 22 46 7 2 29 25 9 38", "29 18 12 13 12 9 7 46 27 36",
	"23 19 7 11 12 2 12 48 9 31", "23 19 14 2 3 8 10 46 28 26",
	"24 19 5 1 14 29 5 48 12 32", "28 19 9 12 32 32 13 48 3 42",
	"28 19 25 34 22 3 16 45 20 35", "30 19 21 43 24 36 11 27 10 15",
	"22 20 13 39 4 47 31 34 21 17", "24 20 15 4 5 36 7 29 13 34",
	"25 20 7 29 4 1 7 49 25 33", "26 20 6 48 4 1 20 47 20 23",
	"27 20 24 35 27 12 13 49 5 2", "27 20 6 49 22 7 10 33 20 34",
	"30 20 27 42 6 3 17 9 13 29", "24 21 6 2 6 49 30 33 12 26",
	"25 21 16 10 19 41 14 2 18 36", "26 21 28 39 14 31 10 3 8 14",
	"27 21 20 43 15 3 14 8 6 47", "30 21 22 46 9 2 14 41 25 19",
	"31 21 27 39 6 49 8 2 12 27", "24 22 24 44 18 12 8 1 8 48",
	"25 22 5 2 22 5 2 44 21 30", "26 22 17 3 6 45 9 33 25 25",
	"27 22 22 38 8 48 11 2 2 35", "28 22 22 40 5 22 4 36 11 5",
	"30 22 6 3 18 28 10 48 12 34", "24 23 14 48 14 35 19 5 8 28",
	"25 23 8 48 20 5 5 1 29 39", "26 23 12 43 13 4 15 48 19 16",
	"30 23 25 10 3 42 7 29 29 36", "30 23 11 49 14 7 12 31 16 11",
	"30 23 23 4 6 2 25 34 5 18", "32 23 6 49 10 2 17 27 28 22",
	"23 24 25 35 17 34 2 2 18 30", "23 24 29 39 10 48 11 2 23 20",
	"27 24 10 2 24 8 29 29 12 33", "29 24 17 47 8 1 6 35 10 28",
	"29 24 15 16 5 49 8 2 25 25", "30 24 7 1 8 46 9 30 6 14",
	"31 24 18 41 24 42 12 9 17 12", "32 24 9 15 4 31 12 16 16 36",
	"29 25 16 10 14 4 18 36 16 45", "32 25 19 8 6 7 22 30 12 16",
];
const FIVES: (readonly [depth: number, across: number])[][] = SET_UPS.map(
	(s) => {
		const n = s.split(" ").map(Number);
		return [0, 2, 4, 6, 8].map((k) => [n[k]!, n[k + 1]!] as const);
	},
);

// How much each of the four mates stood out at the arc, the NBA's by size
// (standsOut).
const MATE_OUT = [0.6, 0.18, -0.46, -1.44];
const SUITS_MOST = 2;
// Feet across the floor between them that are worth a log unit of odds.
const CROSS = 15;

// The ways round the five may take a set's spots: the man with it his own,
// the two smaller mates either way, the two bigger ones either way.
export const SPOT_ORDERS = [
	[0, 1, 2, 3, 4],
	[0, 2, 1, 3, 4],
	[0, 1, 2, 4, 3],
	[0, 2, 1, 4, 3],
];

export type SetUp = { depth: number; across: number }[];

// The set-up for five who are `across` the floor now (ft, from the same
// sideline as the spots are measured), the man with it first: `draw(k)` 0 to 1,
// the trip's own for each set-up.
export const pickSetUp = (
	men: { across: number; ratings: CourtRatings | undefined }[],
	draw: (k: number) => number,
	era = 1,
): SetUp => {
	const out = men.map((m) => standsOut(m.ratings, era));
	let best = 0;
	let most = -Infinity;
	for (const [k, five] of FIVES.entries()) {
		let fits = -Infinity;
		for (const flip of [false, true]) {
			for (const order of SPOT_ORDERS) {
				let sum = 0;
				for (let j = 0; j < men.length; j++) {
					const q = order[j]!;
					const [depth, a] = five[q]!;
					const across = flip ? 50 - a : a;
					sum -= Math.abs(men[j]!.across - across) / CROSS;
					const his = out[j];
					if (q > 0 && his !== undefined) {
						const dy = Math.abs(a - 25);
						if (isOut(depth, dy, Math.hypot(depth - 5.25, dy))) {
							sum += Math.min(
								SUITS_MOST,
								Math.max(-SUITS_MOST, his - MATE_OUT[q - 1]!),
							);
						}
					}
				}
				fits = Math.max(fits, sum);
			}
		}
		// (One of them by its odds: the most of odds and a draw each.)
		const u = Math.min(1 - 1e-6, Math.max(1e-6, draw(k)));
		const score = fits - Math.log(-Math.log(u));
		if (score > most) {
			most = score;
			best = k;
		}
	}
	const back = deeper(era);
	return FIVES[best]!.map(([depth, across]) => {
		const [x, y] = stepBack(depth, across, back);
		return { depth: x, across: y };
	});
};
