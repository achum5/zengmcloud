import type { CourtRatings } from "./ratings.ts";
import { between } from "./learned/screenUse.ts";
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
// (And where the five were as the ball got to COMING ft from the rim,
// on their way there: ours, sent straight to where theirs stood three seconds
// later, were level with the ball by then or let it come by them - one within
// 12 ft of it at 38 ft out on 34 trips of 100, NBA 20. Where another man brought
// it up that far, the one who had it later is the mate in his place. They were
// spread for where the ball was, the side it came down cleared - and, set up as
// if it came up the middle, ours stood in his way.)
//
// Which one: any of them, the likelier the less the five have to cross the
// floor for it, and the better it suits them - a big man who shoots threes
// sets up outside more often than the NBA's fours and fives did, one who
// doesn't, less (standsOut, learned/spacing.ts, by the league's own era).
// prettier-ignore
const SET_UPS = [
	"10 2 24 43 18 18 5 4 17 24 40 32 14 47 13 1 20 11 39 25", "16 2 19 16 17 42 20 29 19 13 36 8 11 4 35 28 26 34 19 18",
	"17 2 22 12 9 48 14 10 19 33 36 8 11 1 27 45 23 19 24 33", "6 3 29 37 18 25 12 45 11 18 31 15 39 33 4 5 34 42 26 14",
	"9 3 30 15 12 48 29 24 8 12 36 11 25 2 12 46 46 33 20 15", "19 3 30 36 11 43 17 5 12 34 33 3 30 45 20 8 45 26 12 36",
	"9 4 17 47 17 10 32 19 11 33 27 7 8 48 16 14 37 9 10 34", "18 4 7 23 26 20 12 39 16 37 38 12 43 31 20 23 15 42 19 40",
	"22 4 27 41 7 1 25 17 4 38 39 15 21 48 17 4 32 24 13 36", "22 4 4 48 25 41 20 32 19 9 31 9 17 32 44 40 34 41 35 24",
	"10 5 29 35 18 45 13 35 16 17 37 37 42 34 3 2 18 38 18 13", "13 5 26 42 4 48 19 9 8 33 37 8 21 46 11 22 36 29 14 17",
	"14 5 2 49 30 21 20 38 18 14 38 11 2 49 19 15 38 29 18 34", "17 5 9 5 17 45 5 36 19 16 41 24 13 1 21 42 17 28 21 26",
	"18 5 15 47 21 32 5 47 9 22 36 40 18 49 12 8 27 22 19 34", "21 5 12 40 11 47 21 39 22 15 40 25 26 38 13 22 10 48 11 1",
	"22 5 10 28 32 29 8 38 23 42 41 20 21 3 29 38 8 49 28 29", "23 5 19 47 20 28 7 28 11 25 35 25 34 44 15 28 11 8 3 37",
	"23 5 4 20 8 47 2 8 27 34 37 42 7 12 10 49 2 34 35 40", "11 6 6 46 13 47 31 23 11 17 30 6 27 45 16 49 46 26 23 19",
	"18 6 5 48 30 38 12 9 9 32 39 38 12 48 19 2 38 14 22 33", "20 6 32 31 7 43 14 37 11 13 33 3 36 17 23 47 41 28 26 17",
	"22 6 12 47 4 1 24 37 24 16 41 29 11 48 24 18 22 8 3 18", "23 6 8 19 26 17 22 32 22 35 41 19 15 12 32 27 26 34 47 29",
	"24 6 16 48 24 16 28 36 8 37 39 13 21 49 18 4 40 35 15 34", "13 7 6 49 15 3 29 38 18 22 41 24 8 47 10 1 21 40 18 28",
	"16 7 3 32 2 31 9 17 17 27 41 21 5 47 21 18 15 13 13 39", "20 7 4 28 13 48 30 20 6 39 29 5 36 20 16 44 22 16 18 30",
	"23 7 8 38 18 44 14 6 23 12 35 26 34 42 27 46 39 14 8 2", "24 7 10 47 21 37 13 25 4 34 40 16 5 47 22 2 32 30 5 22",
	"25 7 7 3 20 16 3 2 18 31 41 24 8 38 20 24 6 6 27 15", "25 7 6 26 17 44 14 36 24 29 38 39 24 15 3 40 14 34 40 24",
	"25 7 12 48 18 3 27 38 11 35 34 40 10 48 13 2 46 9 12 29", "6 8 30 37 4 48 17 19 15 48 37 11 42 42 13 20 28 16 11 41",
	"9 8 9 49 13 34 29 14 8 23 38 10 8 49 26 40 41 39 19 14", "25 8 28 34 3 24 25 26 8 34 36 43 11 3 7 47 45 20 33 21",
	"25 8 28 38 7 48 26 15 10 18 38 14 32 39 7 49 42 26 18 15", "26 8 31 31 9 48 20 33 21 13 38 11 25 15 13 47 40 33 23 33",
	"14 9 9 48 23 44 30 25 5 36 34 4 9 47 32 43 45 24 18 35", "17 9 6 6 16 3 10 35 22 15 38 11 8 43 4 3 41 26 13 23",
	"17 9 19 32 7 3 25 40 11 29 17 9 8 47 30 12 37 39 13 32", "21 9 5 20 25 43 24 26 10 32 37 41 9 3 29 41 40 17 29 34",
	"26 9 5 48 11 30 20 14 29 37 41 24 9 48 16 17 34 29 14 2", "26 9 6 2 10 47 16 37 22 14 37 10 9 2 10 49 24 39 46 23",
	"14 10 28 41 24 20 5 40 17 32 31 4 36 29 14 20 9 2 46 26", "15 10 24 20 8 49 28 39 24 35 38 10 23 16 31 42 15 11 24 33",
	"18 10 32 31 20 46 10 23 10 36 32 6 43 20 37 44 14 13 33 30", "19 10 4 35 16 47 10 31 4 38 34 5 13 6 14 48 22 23 3 24",
	"20 10 7 45 32 32 6 33 24 23 35 45 7 35 13 11 25 33 20 18", "22 10 17 24 7 49 26 30 17 11 39 13 7 13 7 43 36 27 28 18",
	"23 10 33 24 9 3 11 48 23 33 36 32 37 16 16 4 20 46 46 29", "24 10 3 16 7 27 6 27 27 26 36 24 34 8 18 46 18 29 19 7",
	"17 11 8 48 5 1 18 33 21 15 41 26 3 48 7 3 26 36 18 17", "21 11 11 47 28 39 8 15 16 26 39 15 11 46 46 37 26 14 29 26",
	"26 11 20 43 7 27 2 29 26 16 37 42 12 28 16 5 8 37 40 27", "28 11 9 31 14 47 14 26 25 22 22 48 15 8 33 36 8 28 37 29",
	"28 11 9 44 12 46 4 8 26 24 35 43 19 3 11 47 18 6 37 25", "17 12 6 48 26 41 5 2 21 19 39 13 33 42 43 36 14 3 20 23",
	"18 12 6 44 11 2 23 43 17 25 41 28 21 29 11 3 27 47 26 27", "20 12 10 2 31 33 13 32 17 44 38 27 35 11 16 44 15 3 29 36",
	"21 12 26 22 10 47 5 20 13 34 33 42 46 20 8 47 16 2 32 29", "23 12 12 9 12 5 10 48 26 33 40 17 23 15 8 3 8 49 32 36",
	"24 12 10 5 8 47 7 1 20 34 40 18 23 18 25 45 16 1 30 34", "26 12 11 6 5 49 12 4 21 29 40 25 20 17 14 49 5 2 34 36",
	"28 12 26 31 5 37 24 27 18 32 25 46 37 39 12 11 32 19 21 34", "18 13 22 45 6 48 7 5 27 21 36 8 42 38 13 47 18 17 36 21",
	"21 13 8 6 31 23 8 47 18 39 41 25 7 46 17 13 9 4 25 37", "21 13 4 30 22 46 6 49 21 20 32 12 40 16 17 13 7 49 21 31",
	"24 13 9 48 25 41 30 28 16 11 24 8 3 35 40 23 24 22 25 28", "24 13 8 48 24 28 7 2 25 27 41 24 6 48 23 14 6 1 32 39",
	"25 13 9 2 8 48 25 27 23 20 39 14 19 2 10 46 37 28 32 26", "25 13 11 39 7 46 7 2 19 33 40 26 37 12 9 49 5 2 20 29",
	"28 13 16 37 6 5 12 45 21 33 41 24 19 32 12 7 25 44 20 23", "19 14 13 2 8 49 20 24 9 38 41 25 12 2 7 48 27 26 18 31",
	"23 14 25 27 26 20 12 35 3 27 40 15 21 17 42 32 14 38 20 3", "29 14 27 37 5 2 3 14 17 39 40 32 7 45 10 4 13 18 35 26",
	"22 15 26 27 10 48 6 1 24 24 41 22 18 18 7 49 9 1 37 29", "22 15 9 43 5 18 4 3 14 36 40 21 3 49 19 18 8 5 28 32",
	"23 15 15 46 12 1 3 8 32 26 41 23 21 31 19 10 19 14 12 43", "23 15 9 2 27 38 4 48 5 26 41 26 7 5 13 43 8 38 31 25",
	"24 15 7 2 14 47 11 39 14 28 35 19 13 2 10 48 25 42 46 27", "26 15 5 48 7 2 1 16 28 26 41 29 10 43 7 2 23 27 17 17",
	"26 15 14 43 5 45 19 18 25 37 40 25 34 8 29 45 10 2 22 19", "26 15 2 27 24 20 10 48 27 42 39 12 31 24 18 15 8 48 41 40",
	"27 15 27 37 15 48 4 42 23 15 41 20 10 14 4 48 18 36 31 18", "28 15 28 39 8 49 11 2 14 26 35 31 28 33 5 45 9 2 28 22",
	"28 15 11 16 7 2 8 48 26 31 41 29 45 9 28 3 14 48 42 24", "29 15 17 44 16 47 22 15 24 17 37 42 18 2 9 47 15 6 39 24",
	"30 15 23 44 8 11 7 33 10 14 41 29 24 48 3 4 43 21 25 18", "22 16 4 47 3 34 29 38 14 13 38 39 15 47 34 29 26 4 38 8",
	"23 16 3 43 25 41 18 1 11 33 38 40 30 29 10 49 22 6 18 17", "24 16 4 48 16 12 23 11 1 17 40 19 7 49 28 15 5 2 24 32",
	"24 16 12 40 8 46 8 2 20 32 41 25 25 22 8 48 23 2 21 25", "25 16 11 35 8 7 5 45 17 30 40 18 11 32 5 3 7 48 17 30",
	"27 16 5 2 20 18 16 31 14 24 40 35 3 1 33 11 19 18 42 32", "27 16 20 6 9 18 18 40 8 45 35 8 31 16 46 25 7 47 19 39",
	"27 16 5 25 15 48 21 9 22 39 40 18 28 8 29 45 34 27 41 40", "29 16 16 5 17 47 2 4 13 26 37 9 28 13 26 47 13 18 45 28",
	"30 16 23 12 9 18 25 41 16 37 36 6 11 6 24 17 33 45 33 31", "21 17 8 2 17 48 1 33 22 23 40 17 22 3 14 49 17 34 33 25",
	"22 17 12 49 9 3 19 7 20 36 37 15 13 48 19 4 26 24 47 32", "22 17 31 27 8 4 16 7 20 32 24 5 41 23 7 2 20 17 19 34",
	"24 17 18 35 11 48 7 2 11 32 41 27 18 32 29 28 2 28 22 19", "25 17 22 33 5 3 7 47 11 37 40 29 20 19 4 3 6 48 20 33",
	"27 17 14 3 5 36 21 44 24 12 37 9 21 3 30 48 39 37 38 22", "29 17 24 36 8 48 6 4 28 28 28 15 38 26 10 49 11 6 27 31",
	"29 17 19 3 24 39 7 48 22 43 34 10 30 6 47 44 9 45 32 46", "29 17 14 44 11 2 14 12 13 32 35 45 43 27 10 1 30 5 36 29",
	"29 17 18 44 25 12 7 24 13 24 40 22 13 47 8 6 20 37 28 29", "30 17 22 7 15 14 16 47 9 26 41 24 19 18 5 47 3 13 5 20",
	"21 18 13 27 6 1 1 25 19 34 41 24 17 20 26 1 6 48 18 34", "25 18 8 47 7 2 13 34 27 31 41 26 15 47 14 2 19 17 33 28",
	"25 18 14 10 7 40 10 5 19 34 41 25 24 22 9 48 23 2 19 24", "25 18 20 4 2 24 15 38 6 32 38 10 8 47 9 4 30 18 27 27",
	"27 18 11 47 6 2 10 17 24 31 37 42 10 48 9 1 32 4 37 29", "27 18 18 46 18 4 20 36 18 8 31 29 36 40 7 2 27 37 29 13",
	"29 18 22 46 7 2 29 25 9 38 34 46 29 39 21 4 7 14 38 27", "29 18 12 13 12 9 7 46 27 36 36 6 21 24 9 2 8 47 34 35",
	"23 19 7 11 12 2 12 48 9 31 34 9 46 13 18 2 21 48 37 31", "23 19 14 2 3 8 10 46 28 26 41 27 21 2 7 16 31 27 11 36",
	"24 19 5 1 14 29 5 48 12 32 40 24 5 2 17 17 5 48 19 36", "28 19 9 12 32 32 13 48 3 42 36 6 36 27 21 2 26 43 3 36",
	"28 19 25 34 22 3 16 45 20 35 41 25 20 18 7 9 8 33 24 34", "30 19 21 43 24 36 11 27 10 15 40 18 10 16 3 47 9 2 24 33",
	"22 20 13 39 4 47 31 34 21 17 32 10 40 44 14 49 47 30 24 19", "24 20 15 4 5 36 7 29 13 34 40 32 15 13 32 17 23 37 7 35",
	"25 20 7 29 4 1 7 49 25 33 41 28 24 20 5 2 7 48 17 34", "26 20 6 48 4 1 20 47 20 23 39 13 16 26 3 1 19 47 21 28",
	"27 20 24 35 27 12 13 49 5 2 41 26 23 19 29 35 19 49 5 2", "27 20 6 49 22 7 10 33 20 34 40 30 6 19 20 16 8 37 24 35",
	"30 20 27 42 6 3 17 9 13 29 36 43 35 15 5 3 13 16 22 33", "24 21 6 2 6 49 30 33 12 26 40 25 36 2 30 49 31 29 27 23",
	"25 21 16 10 19 41 14 2 18 36 37 9 19 19 11 48 6 2 30 22", "26 21 28 39 14 31 10 3 8 14 41 29 46 17 30 46 21 4 8 20",
	"27 21 20 43 15 3 14 8 6 47 34 46 40 29 6 1 41 8 5 48", "30 21 22 46 9 2 14 41 25 19 41 24 10 38 26 9 28 19 23 31",
	"31 21 27 39 6 49 8 2 12 27 41 25 24 17 5 49 7 2 24 36", "24 22 24 44 18 12 8 1 8 48 39 35 20 31 8 28 7 2 6 48",
	"25 22 5 2 22 5 2 44 21 30 38 37 12 3 24 7 15 44 45 23", "26 22 17 3 6 45 9 33 25 25 37 8 28 48 12 20 9 35 46 24",
	"27 22 22 38 8 48 11 2 2 35 41 22 21 29 8 48 8 2 15 29", "28 22 22 40 5 22 4 36 11 5 40 32 15 22 4 49 3 35 7 3",
	"30 22 6 3 18 28 10 48 12 34 40 32 4 20 9 38 9 35 17 38", "24 23 14 48 14 35 19 5 8 28 40 16 11 48 36 29 20 4 10 16",
	"25 23 8 48 20 5 5 1 29 39 34 5 3 49 46 24 7 2 26 36", "26 23 12 43 13 4 15 48 19 16 39 13 38 27 21 39 17 45 28 30",
	"30 23 25 10 3 42 7 29 29 36 32 37 39 25 4 11 7 39 21 15", "30 23 11 49 14 7 12 31 16 11 37 10 5 49 3 3 36 28 30 18",
	"30 23 23 4 6 2 25 34 5 18 40 33 29 48 8 2 33 21 4 36", "32 23 6 49 10 2 17 27 28 22 41 27 7 49 6 2 22 19 11 32",
	"23 24 25 35 17 34 2 2 18 30 41 28 6 48 18 24 2 1 26 20", "23 24 29 39 10 48 11 2 23 20 39 36 28 28 25 26 8 7 24 17",
	"27 24 10 2 24 8 29 29 12 33 41 22 5 1 12 18 10 34 25 35", "29 24 17 47 8 1 6 35 10 28 33 41 24 47 27 4 7 23 38 24",
	"29 24 15 16 5 49 8 2 25 25 40 35 37 7 5 49 11 15 16 20", "30 24 7 1 8 46 9 30 6 14 41 28 10 2 1 49 22 27 1 10",
	"31 24 18 41 24 42 12 9 17 12 37 42 44 23 12 15 24 12 43 8", "32 24 9 15 4 31 12 16 16 36 36 12 35 31 14 29 29 1 21 42",
	"29 25 16 10 14 4 18 36 16 45 31 6 40 24 8 1 38 29 28 47", "32 25 19 8 6 7 22 30 12 16 39 23 18 3 9 36 29 37 14 33",
];
const FIVES = SET_UPS.map((s) => {
	const n = s.split(" ").map(Number);
	return {
		five: [0, 2, 4, 6, 8].map((k) => [n[k]!, n[k + 1]!] as const),
		coming: [10, 12, 14, 16, 18].map((k) => [n[k]!, n[k + 1]!] as const),
	};
});

// How much each of the four mates stood out at the arc, the NBA's by size
// (standsOut).
const MATE_OUT = [0.6, 0.18, -0.46, -1.44];
const SUITS_MOST = 2;
// Feet across the floor between them that are worth a log unit of odds.
const CROSS = 15;
// (And up it, how far ahead of the other three or behind them each is and was.)
const ALONG = 15;
// (And between the lane the ball comes up in and the one it came up in then.)
const LANE = 4;

// The ways round the five may take a set's spots: the man with it his own,
// the two smaller mates either way, the two bigger ones either way.
export const SPOT_ORDERS = [
	[0, 1, 2, 3, 4],
	[0, 2, 1, 3, 4],
	[0, 1, 2, 4, 3],
	[0, 2, 1, 4, 3],
];

export type SetUp = { depth: number; across: number }[];

// THE MAN WHO IS TO SHOOT IT, WHERE HE WILL. The game says who takes the three
// this trip ends in, and from where, and none of that was in who stood where:
// as they set up he was as far off the place as any of his mates, 23 ft, and ran
// all the way there as the ball came to him - 15 ft of it in the last 2 s, his
// own man running with him, and so nobody to help and nobody to close out. NBA
// shooters were 8 ft off it by then, half of them stood there.
//
// So a man takes a spot as much the likelier as an NBA man that far from where he
// shot his three was to be the shooter, not one of the other mates off the ball
// (the log of it: 2,852 set-ups, 59 SportVU games) - by what the shot clock has
// as he does. With 15 s or more on it he is as good as there; with it nearly out
// they have run something first.
export type Shoots = {
	// (Of the five, the man with it first.)
	man: number;
	depth: number;
	across: number;
	clock: number;
};
const SHOOTS_OFF = [0, 4, 8, 13, 19, 26, 34, 44, 54];
const SHOOTS_CLOCK = [4, 9, 13, 17];
const SHOOTS = [
	[-0.09, -0.06, 0.24, 0.34, 0.04, -0.14, -0.07, -0.43, -0.46],
	[1.57, 1.21, 0.98, 0.45, 0.05, -0.23, -0.61, -1.06, -1.3],
	[2.54, 2.08, 0.98, 1.04, 0.15, -0.24, -1.03, -2.18, -2.26],
	[3.7, 3.22, 1.82, 1.4, 0.54, -1.03, -2.14, -2.53, -2.5],
];
// (And the same as the ball is on its way up, 38 ft from the rim: 1,414 trips.
// He was 20 ft off it by then, his mates 30.)
const COMES_OFF = [0, 5, 10, 16, 23, 31, 40, 50];
const COMES = [
	[0.72, 0.62, 0.33, -0.18, 0.04, -0.18, -0.23, -0.07],
	[0.75, 0.57, 0.37, 0.2, 0.17, -0.18, -0.69, -0.89],
	[0.8, 1.04, 0.79, 0.2, 0.25, -0.31, -1.07, -1.46],
	[1.67, 1.44, 1.28, 0.9, 0.31, -0.93, -1.74, -2.46],
];
// AND OUT AT THE ARC. As far off his spot as another, he is the likelier the man
// to shoot the three the farther out he stands: ours came up to stand in by the
// lane as often as his mates did, 34 times in 100 - NBA ones 21, their mates 28.
// (With how far off it he is, the two together: 1,223 set-ups and 1,232 trips
// up of 105 SportVU games; how far from the rim, ft.)
const SHOOTS_RIM_FT = [3, 8, 12, 16, 20, 24, 28, 34];
const SHOOTS_RIM = [
	[-0.89, -0.79, -0.1, -0.21, -0.07, 0.36, 0.38, 0.28],
	[0.28, 0.01, -0.5, -0.34, -0.2, 0.25, 0.34, 0.21],
	[0.34, -0.19, -0.72, -0.75, -0.4, 0.37, 0.78, 0.9],
	[-1, -1, -1.17, -1.12, -0.61, 0.74, 1.14, 0.9],
];
const COMES_RIM_FT = [8, 14, 20, 26, 32, 40];
const COMES_RIM = [
	[0.04, -0.21, 0.22, 0.01, -0.23, -0.01],
	[-0.18, -0.54, 0.04, 0.18, -0.01, 0.28],
	[-0.28, -0.4, -0.14, 0.12, 0.11, 0.64],
	[-0.46, -1.03, -0.41, 0.06, 0.26, 1.09],
];
export const SHOOTS_MOST = 2.76;
const likelier =
	(table: number[][], ft: number[]) =>
	(clock: number, x: number): number => {
		const [i, a] = between(SHOOTS_CLOCK, clock);
		const [j, b] = between(ft, x);
		const at = (row: number[]) =>
			b > 0 ? row[j]! + (row[j + 1]! - row[j]!) * b : row[j]!;
		return a > 0
			? at(table[i]!) + (at(table[i + 1]!) - at(table[i]!)) * a
			: at(table[i]!);
	};
const setOff = likelier(SHOOTS, SHOOTS_OFF);
const setRim = likelier(SHOOTS_RIM, SHOOTS_RIM_FT);
const comesOff = likelier(COMES, COMES_OFF);
const comesRim = likelier(COMES_RIM, COMES_RIM_FT);
const RIM_X = 5.25;
// How much likelier he is at a place, `depth` and `across` as his spot is: set up,
// and as they come up.
type At = Pick<Shoots, "depth" | "across">;
const offIt = (shoots: At, at: At): number =>
	Math.hypot(at.depth - shoots.depth, at.across - shoots.across);
const offRim = (at: At): number => Math.hypot(at.depth - RIM_X, at.across - 25);
export const shootsAt = (shoots: Shoots, at: At): number =>
	setOff(shoots.clock, offIt(shoots, at)) + setRim(shoots.clock, offRim(at));
export const shootsComing = (shoots: Shoots, at: At): number =>
	comesOff(shoots.clock, offIt(shoots, at)) +
	comesRim(shoots.clock, offRim(at));
// How far from the rim the ball is as the five are at `coming` (ft).
export const COMING = 36;

// (Of each man in each place: how far across the floor it is from him, and up it;
// his own spot, and how it suits him.)
const WORTHS = 4;
const worth = new Float64Array(5 * 5 * WORTHS);
// (The places each of them may be in, any of the orders.)
const PLACES = [0, 1, 2, 3, 4].map((j) => [
	...new Set(SPOT_ORDERS.map((order) => order[j]!)),
]);
// (How far up the floor the four are, each set-up, as they come.)
const LASTS = FIVES.map(
	({ coming }) => coming.slice(1).reduce((sum, [depth]) => sum + depth, 0) / 4,
);

// The set-up for five who are `across` the floor now (ft, from the same
// sideline as the spots are measured), the man with it first: `draw(k)` 0 to 1,
// the trip's own for each set-up. `lane`: where across the floor he brings it
// up, if he does - NBA men are where they came over half court still as they
// get to COMING ft, 1.5 ft from it at the median, so that is where he is then,
// whichever set-up it is. `shoots`: who of them takes a three this trip, from
// where. And `comes`: the five as the ball got there.
export const pickSetUp = (
	men: { across: number; up?: number; ratings: CourtRatings | undefined }[],
	draw: (k: number) => number,
	era = 1,
	lane?: number,
	shoots?: Shoots,
): { spots: SetUp; comes: SetUp } => {
	const out = men.map((m) => standsOut(m.ratings, era));
	const mates = men.slice(1);
	const mean = mates.reduce((sum, m) => sum + (m.up ?? 0), 0) / mates.length;
	let best = 0;
	let most = -Infinity;
	for (const [k, { five, coming }] of FIVES.entries()) {
		const ball = coming[0]![1];
		const last = LASTS[k]!;
		let fits = -Infinity;
		for (const flip of [false, true]) {
			// (What each man in each of the places is worth, once: the same few
			// asked over in every order they might be in.)
			for (let j = 0; j < men.length; j++) {
				for (const q of PLACES[j]!) {
					const at = (j * five.length + q) * WORTHS;
					worth.fill(0, at, at + WORTHS);
					const [depth, a] = five[q]!;
					const across = flip ? 50 - a : a;
					if (j === 0 && lane !== undefined) {
						worth[at] = Math.abs(lane - (flip ? 50 - ball : ball)) / LANE;
						continue;
					}
					worth[at] = Math.abs(men[j]!.across - across) / CROSS;
					// (The men last off up the floor in the places of the last there.)
					const up = men[j]!.up;
					if (q > 0 && up !== undefined) {
						worth[at + 1] = Math.abs(up - mean + coming[q]![0] - last) / ALONG;
					}
					if (shoots && j === shoots.man) {
						worth[at + 2] = shootsAt(shoots, { depth, across });
					}
					const his = out[j];
					if (q > 0 && his !== undefined) {
						const dy = Math.abs(a - 25);
						if (isOut(depth, dy, Math.hypot(depth - 5.25, dy))) {
							worth[at + 3] = Math.min(
								SUITS_MOST,
								Math.max(-SUITS_MOST, his - MATE_OUT[q - 1]!),
							);
						}
					}
				}
			}
			for (const order of SPOT_ORDERS) {
				let sum = 0;
				for (let j = 0; j < men.length; j++) {
					const at = (j * five.length + order[j]!) * WORTHS;
					sum =
						sum - worth[at]! - worth[at + 1]! + worth[at + 2]! + worth[at + 3]!;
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
	return {
		spots: FIVES[best]!.five.map(([depth, across]) => {
			const [x, y] = stepBack(depth, across, back);
			return { depth: x, across: y };
		}),
		comes: FIVES[best]!.coming.map(([depth, across]) => ({ depth, across })),
	};
};
