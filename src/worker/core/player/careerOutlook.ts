import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { MinimalPlayerRatings } from "../../../common/types.ts";
import { type DailyProgYear, yearEndSampler } from "./dailyProgs.ts";
import { randomProgDice, YEAR_KEYS } from "./developSeason.basketball.ts";
import {
	developSeasonValuesSync,
	getRealPlayerDeterminismInfo,
} from "./developSeason.ts";
import { ovrOfValues } from "./ovr.basketball.ts";

// HOW A PROSPECT'S CAREER MAY GO: his ratings run on by the game's own progs,
// many times over, as pot is worked out (develop.ts monteCarloPot) - but every
// ending kept, not one number out of them, so a page can say how likely each
// is. The same draws for the same ratings and seed.

const ovrOfYear = ovrOfValues(YEAR_KEYS);

// The best season counted is one before this age, as pot's is.
const LAST_AGE = 29;

export const careerOutlook = async ({
	ratings,
	age,
	rookieAge,
	srID,
	dailyYear,
	seed,
	sims = 400,
}: {
	ratings: MinimalPlayerRatings;
	// As of these ratings, and in his first pro season.
	age: number;
	rookieAge: number;
	srID?: string;
	dailyYear?: DailyProgYear;
	seed: number;
	sims?: number;
}): Promise<{ rookie: number[]; best: number[] }> => {
	const real = await getRealPlayerDeterminismInfo(srID, true);
	const random = makeSeededRandom(seed);
	const dice = randomProgDice(random);
	const start = Float64Array.from(
		YEAR_KEYS,
		(key) => (ratings as unknown as Record<string, number>)[key]!,
	);
	const sampleYearEnd = dailyYear
		? yearEndSampler(dailyYear, ratings as any)
		: undefined;
	const values = new Float64Array(YEAR_KEYS.length);
	const rookie: number[] = [];
	const best: number[] = [];
	const lastAge = Math.max(LAST_AGE, rookieAge);
	for (let i = 0; i < sims; i++) {
		if (sampleYearEnd) {
			sampleYearEnd(random, values);
		} else {
			values.set(start);
		}
		let first: number | undefined;
		let top = 0;
		for (let at = age; at <= lastAge; at++) {
			if (at > age) {
				developSeasonValuesSync(values, at, DEFAULT_LEVEL, real, dice);
			}
			if (at >= rookieAge) {
				const ovr = ovrOfYear(values);
				first ??= ovr;
				top = Math.max(top, ovr);
			}
		}
		rookie.push(first ?? ovrOfYear(values));
		best.push(top);
	}
	return { rookie, best };
};
