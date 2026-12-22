import type { CourtRatings } from "./ratings.ts";
import { deeper, isOut, standsOut, stepBack } from "./learned/spacing.ts";

// WHERE THEY SET UP. Every trip up the floor came into the same five spots -
// the point at the top, two wings on the arc, one big on the block and one a
// step out along the baseline: 467 square feet of floor, and off the ball two
// of the four out at the arc. NBA fives (1,918 trips brought up into the half
// court, 55 SportVU games of 2015-16) filled 582 as the ball got to 28 ft from
// the rim, never the same way twice. So a trip comes into one of theirs: 160
// of them, picked to be spread as all 1,918 were, each `depth across` for the
// man with it and then his four mates, smallest to biggest - the man with it
// on the low side of the floor.
//
// Which one: any of them, the likelier the less the five have to cross the
// floor for it, and the better it suits them - a big man who shoots threes
// sets up outside more often than the NBA's fours and fives did, one who
// doesn't, less (standsOut, learned/spacing.ts, by the league's own era).
// prettier-ignore
const SET_UPS = [
	"30 1 32 16 4 41 23 26 22 18", "40 1 43 14 5 3 6 48 22 37",
	"24 4 3 8 11 47 18 25 10 15", "24 4 9 48 25 25 29 42 20 21",
	"24 4 10 24 7 40 15 19 16 38", "25 4 12 47 7 4 25 16 23 34",
	"28 4 12 6 9 47 4 3 17 18", "24 4 17 33 3 48 18 38 24 17",
	"25 4 18 17 6 35 2 48 25 16", "30 4 33 34 12 48 8 4 36 25",
	"31 4 33 20 10 49 10 16 16 31", "24 5 5 4 8 38 22 18 20 34",
	"26 5 5 2 37 24 9 38 14 14", "26 5 5 49 33 32 9 2 29 19",
	"28 5 6 49 6 2 20 33 28 16", "31 5 6 3 16 31 40 24 14 16",
	"31 5 10 42 28 16 20 36 16 14", "25 5 17 38 13 24 20 36 15 25",
	"26 5 25 45 7 35 9 48 30 17", "33 5 26 46 11 12 40 25 12 33",
	"25 5 28 17 8 36 6 32 19 39", "28 5 34 20 9 48 18 15 25 28",
	"30 6 3 3 28 40 13 41 25 17", "26 6 6 3 10 38 37 24 11 16",
	"30 6 7 48 33 42 18 2 4 19", "26 6 23 33 10 34 32 20 13 11",
	"26 6 35 7 7 46 21 44 21 11", "26 6 40 23 14 7 6 41 17 19",
	"37 6 43 10 17 2 41 43 11 21", "26 7 4 49 22 20 39 41 5 36",
	"28 7 4 2 4 47 29 19 18 34", "27 7 8 46 38 37 25 18 4 16",
	"28 7 10 7 18 41 32 26 8 35", "26 7 24 42 8 48 23 7 32 31",
	"27 7 24 13 11 49 27 34 7 33", "26 7 28 41 9 47 28 13 19 9",
	"36 7 37 22 6 36 19 9 22 36", "27 8 4 1 2 38 28 43 22 14",
	"27 8 6 48 17 40 35 24 23 12", "35 8 6 48 6 2 34 31 22 8",
	"32 8 9 2 6 49 7 20 24 23", "27 8 11 41 19 2 13 17 32 25",
	"33 8 15 3 21 34 17 24 32 26", "35 8 20 43 13 2 4 13 16 29",
	"28 8 23 47 4 48 32 24 11 10", "30 9 8 49 5 2 30 41 29 26",
	"33 9 22 6 9 44 32 21 29 34", "28 9 23 45 4 2 17 36 28 18",
	"36 9 24 39 17 8 41 26 9 32", "33 9 35 7 30 36 34 25 20 12",
	"29 10 5 47 5 2 17 37 25 20", "29 10 6 2 27 20 11 47 28 29",
	"29 10 11 45 35 32 22 46 26 8", "29 10 14 38 12 6 28 35 34 24",
	"29 10 17 34 12 7 16 35 10 35", "38 10 24 10 8 48 37 21 30 28",
	"29 11 7 2 31 30 2 49 29 15", "38 11 8 2 31 45 10 19 38 25",
	"30 11 8 48 8 2 25 29 29 14", "38 11 11 2 7 46 41 28 11 20",
	"32 11 14 46 27 16 12 36 35 26", "28 11 27 45 25 16 7 48 5 2",
	"37 12 6 48 5 2 14 38 35 25", "30 12 7 48 6 1 27 23 27 22",
	"32 12 11 48 15 10 37 26 12 15", "39 12 12 1 42 33 11 21 12 32",
	"33 12 20 42 28 6 17 12 25 32", "37 12 21 6 35 46 26 13 35 26",
	"30 12 21 24 19 3 16 17 25 38", "38 12 41 7 29 42 44 25 9 18",
	"36 12 42 31 18 36 7 46 11 16", "31 13 5 2 7 48 8 41 26 22",
	"32 13 5 49 7 1 28 24 21 28", "30 13 6 48 9 2 6 20 38 30",
	"31 13 7 2 6 48 23 16 6 22", "35 13 13 48 8 9 10 12 32 29",
	"38 13 16 47 8 5 33 29 7 14", "31 13 20 48 6 3 2 32 29 21",
	"33 13 23 47 8 1 3 36 31 30", "40 14 8 1 16 48 38 29 20 22",
	"31 14 15 47 22 34 3 42 21 14", "31 14 34 42 9 47 11 2 18 19",
	"33 14 40 38 12 5 25 37 28 16", "43 14 42 18 2 26 4 16 31 20",
	"32 15 6 48 27 42 14 10 8 34", "31 15 13 23 11 31 25 19 33 30",
	"31 15 13 48 28 17 19 35 2 16", "31 15 13 47 26 45 28 20 2 37",
	"34 16 6 47 37 42 21 25 23 14", "31 16 20 11 33 11 3 48 27 30",
	"32 16 23 2 3 3 10 47 26 20", "32 16 24 37 18 12 2 47 18 14",
	"32 16 30 35 20 34 10 2 24 14", "36 16 43 28 23 5 18 42 27 12",
	"32 17 4 49 21 48 27 20 24 30", "36 17 4 27 28 5 25 35 9 27",
	"33 17 6 48 9 2 34 25 22 46", "33 17 12 30 24 8 5 36 34 23",
	"39 17 24 41 6 48 7 14 20 11", "32 18 1 25 8 2 8 49 28 24",
	"34 18 6 33 19 6 8 35 14 11", "33 18 8 48 6 3 24 29 28 11",
	"32 18 13 1 9 48 25 25 3 25", "38 18 20 8 15 44 13 14 14 37",
	"35 18 21 4 11 46 14 35 13 10", "33 18 29 43 11 48 25 19 18 12",
	"32 18 30 23 6 2 5 48 26 27", "33 19 8 48 8 34 34 43 12 38",
	"39 19 10 45 38 43 6 2 30 26", "33 19 12 49 26 42 1 14 24 15",
	"38 19 15 47 22 3 13 16 4 38", "32 19 18 6 9 48 7 2 31 20",
	"32 20 2 36 6 1 4 49 26 20", "33 20 4 2 6 49 25 18 23 31",
	"33 20 4 49 5 3 18 33 23 17", "33 20 6 49 5 2 19 20 22 16",
	"33 20 8 49 2 6 3 15 27 27", "34 20 14 45 23 3 15 37 20 17",
	"33 20 23 34 9 2 6 16 20 36", "35 20 24 40 10 1 12 34 21 19",
	"33 21 5 46 8 31 24 17 4 13", "33 21 7 35 5 1 25 26 13 41",
	"43 21 8 2 5 48 25 18 37 44", "35 21 11 1 10 48 27 40 14 16",
	"35 21 15 7 7 48 2 32 29 34", "33 21 16 2 10 48 6 2 30 25",
	"42 21 32 44 15 3 11 5 2 49", "33 22 5 1 7 47 18 15 18 30",
	"33 22 5 2 3 48 23 17 24 32", "35 22 6 44 17 13 10 10 9 16",
	"33 22 6 1 7 49 15 20 13 17", "36 22 6 2 9 48 24 3 35 21",
	"37 22 6 47 4 2 25 32 25 16", "41 22 10 42 5 42 10 22 27 16",
	"33 22 23 15 16 47 27 25 7 38", "37 22 29 4 7 41 20 42 24 16",
	"33 22 29 38 30 4 6 48 7 23", "33 23 4 2 19 17 17 46 11 40",
	"36 23 5 2 4 49 21 34 23 19", "34 23 6 46 8 34 24 8 27 33",
	"34 23 7 48 8 3 23 39 6 34", "36 23 8 2 3 48 18 25 21 36",
	"33 23 11 48 10 3 14 12 14 31", "35 23 32 43 24 8 8 47 20 18",
	"34 24 2 43 22 26 20 31 8 42", "38 24 4 48 8 3 25 16 24 26",
	"33 24 6 5 23 5 26 44 8 24", "40 24 6 3 23 4 32 43 16 39",
	"34 24 7 1 5 48 25 16 15 21", "36 24 10 7 22 8 9 37 18 15",
	"35 24 13 47 31 18 7 1 31 31", "33 24 13 16 20 13 9 34 13 36",
	"34 24 13 5 9 48 23 19 23 32", "38 24 26 16 5 48 20 31 20 15",
	"34 25 5 1 19 39 11 34 13 15", "34 25 6 47 4 4 29 33 22 19",
	"37 25 6 49 7 1 26 17 27 27", "35 25 24 31 14 9 27 15 24 30",
	"39 25 35 5 5 48 22 31 22 10", "34 25 43 41 38 8 27 39 10 48",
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
// Nobody sets up farther than this from the rim (ft; the man with it first,
// then his mates): theirs were taken down as the ball got to 28 ft, so he, and
// one mate in ten, was still on his way up to where he was going - he is a
// median 21 ft out two to four seconds on, and past 28 one time in seven.
const UP_FAR = [26, 28];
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
	return FIVES[best]!.map(([depth, across], q) => {
		const [x, y] = stepBack(depth, across, back);
		const r = Math.hypot(x - 5.25, y - 25);
		const k = Math.min(1, UP_FAR[q === 0 ? 0 : 1]! / r);
		return { depth: 5.25 + (x - 5.25) * k, across: 25 + (y - 25) * k };
	});
};
