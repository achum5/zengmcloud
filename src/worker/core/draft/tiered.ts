import type { TeamFiltered } from "../../../common/types.ts";
import { g } from "../../util/index.ts";

// Tiered lottery (Dominic's proposal): every team that doesn't reach the
// final four of the playoffs is in a draw for the top 7 picks. Balls per team
// go by how far it got, then by record inside that:
// - non-playoff teams: worse half 10, better half 7
// - first round losers: worse half 4, better half 2
// - losers in any later round before the final four: 1
// Everybody not drawn picks in the order going into the lottery: non-playoff
// teams by record, then first round losers by record, and so on.
//
// With 30 teams and 16 in the playoffs that is 26 teams in groups of 7/7/4/4/4
// with 10/7/4/2/1 balls each, 147 in all.

export const TIERED_NUM_TO_PICK = 7;

const NON_PLAYOFF_BALLS = [10, 7] as const;
const FIRST_ROUND_BALLS = [4, 2] as const;
const LATER_ROUND_BALLS = 1;

const splitInHalf = (numTeams: number, [worse, better]: readonly number[]) => {
	const numWorse = Math.ceil(numTeams / 2);
	return [
		...new Array<number>(numWorse).fill(worse!),
		...new Array<number>(numTeams - numWorse).fill(better!),
	];
};

// Balls for each slot in the order going into the lottery (worst team first),
// and the sizes of the groups that order is made of, so ties are only shared
// inside a group. Teams after the last slot are not in the lottery.
export const getTieredChances = ({
	numNonPlayoffTeams,
	numPlayoffTeams,
	numRounds,
}: {
	numNonPlayoffTeams: number;
	numPlayoffTeams: number;
	numRounds: number;
}) => {
	const groups: number[][] = [];

	groups.push(splitInHalf(Math.max(0, numNonPlayoffTeams), NON_PLAYOFF_BALLS));

	// The final four (the last 2 rounds) are out, so the first round only counts
	// when there are at least 3 rounds
	if (numRounds >= 3) {
		const numByes = Math.max(0, 2 ** numRounds - numPlayoffTeams);
		const numFirstRoundLosers = Math.max(0, 2 ** (numRounds - 1) - numByes);
		groups.push(splitInHalf(numFirstRoundLosers, FIRST_ROUND_BALLS));

		for (let round = 1; round <= numRounds - 3; round++) {
			groups.push(
				new Array<number>(2 ** (numRounds - 1 - round)).fill(LATER_ROUND_BALLS),
			);
		}
	}

	return {
		chances: groups.flat(),
		groupSizes: groups.map((group) => group.length),
	};
};

// Teams tied on record inside a group share that group's balls evenly, like
// the NBA does. Any leftover ball goes to whoever won the tiebreaker (earlier
// in the order). Ties across groups don't matter, a group is earned by
// playoff results.
export const shareTiedChances = (
	chances: number[],
	teams: TeamFiltered<[], ["pts", "winp"], any, number>[],
	groupSizes: number[],
) => {
	const usePts = g.get("pointsFormula", "current") !== "";

	let start = 0;
	for (const groupSize of groupSizes) {
		const end = Math.min(start + groupSize, chances.length, teams.length);

		const indexesByRecord = new Map<number, number[]>();
		for (let i = start; i < end; i++) {
			const t = teams[i]!;
			const record = usePts ? t.seasonAttrs.pts : t.seasonAttrs.winp;
			const indexes = indexesByRecord.get(record);
			if (indexes) {
				indexes.push(i);
			} else {
				indexesByRecord.set(record, [i]);
			}
		}

		for (const indexes of indexesByRecord.values()) {
			if (indexes.length > 1) {
				const total = Math.sumPrecise(indexes.map((i) => chances[i]!));
				let remainder = total % indexes.length;
				const each = (total - remainder) / indexes.length;
				for (const i of indexes) {
					chances[i] = each;
					if (remainder > 0) {
						chances[i] += 1;
						remainder -= 1;
					}
				}
			}
		}

		start += groupSize;
		if (start >= chances.length) {
			break;
		}
	}
};
