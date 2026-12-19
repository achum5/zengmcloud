import { developSeasonSync } from "../player/developSeason.ts";
import { type DailyProgYear, yearEndSampler } from "../player/dailyProgs.ts";
import { YEAR_KEYS } from "../player/developSeason.basketball.ts";
import ovr from "../player/ovr.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { RATINGS } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import type { MinimalPlayerRatings } from "../../../common/types.ts";

export type RatingsProjection = {
	// Expected ratings for each season, this one first.
	ratings: MinimalPlayerRatings[];
	ovr: number[];
	// Spread of his overall that season across the simulated careers.
	ovrSd: number[];
	// measure averaged over the simulated careers, each season - not measure of
	// the average ratings, which undersells anyone whose future is uncertain
	// when value is convex. Empty without measure.
	measures: number[][];
	// Each season, the worse and the better half of the simulated careers by
	// his overall then: their average ratings, overall and measure. A roster
	// gives a player who turns out well the minutes of one who did, which an
	// average of the two undersells. Empty without measure.
	halves: Split[];
	// The same split into the best quarter of his careers (BOOM_SHARE) and the
	// rest: a star's chance, which the better half averages away. Empty
	// without measure.
	boom: Split[];
	// Every simulated career, each season, when asked for (keepCareers).
	careers?: { ratings: number[]; ovr: number; measure: number[] }[][];
	// His potential as the game defines it (monteCarloPot): the 75th
	// percentile of his best overall through age 29 over these careers, which
	// must run that far (years) - his overall now from 29 on.
	pot: number;
};

type Split = {
	ratings: [MinimalPlayerRatings, MinimalPlayerRatings];
	ovr: [number, number];
	measures: [number[], number[]];
};

// The share of a player's simulated careers in the better part of the boom
// split (RatingsProjection.boom).
export const BOOM_SHARE = 0.25;

// A player's ratings in the seasons ahead, played out with the game's own
// development code many times over and averaged. Seeded from the caller (a
// player and a season, say), so every device in a shared league projects the
// same player the same way, and asking again cannot change the answer.
//
// developSeasonSync draws from Math.random, so for the length of this
// synchronous block Math.random is the seeded stream; nothing else can run in
// between.
export const projectRatings = ({
	ratings,
	age,
	years,
	samples,
	seed,
	coachingLevel = DEFAULT_LEVEL,
	measure,
	keepCareers = false,
	dailyYear,
}: {
	ratings: MinimalPlayerRatings;
	age: number;
	years: number;
	samples: number;
	seed: number;
	coachingLevel?: number;
	measure?: (ratings: MinimalPlayerRatings) => number[];
	keepCareers?: boolean;
	// His year of daily progs, while it is going on (player/dailyProgs.ts):
	// `ratings` are where it is today, and each career finishes it, from
	// there, before the next season's progs - as the game's own potential
	// does (develop.ts monteCarloPot).
	dailyYear?: DailyProgYear;
}): RatingsProjection => {
	const sums = Array.from({ length: years + 1 }, () =>
		Object.fromEntries(RATINGS.map((key) => [key, 0])),
	);
	const ovrSums = new Array<number>(years + 1).fill(0);
	const ovrSumSqs = new Array<number>(years + 1).fill(0);
	const measureSums: number[][] = [];
	// Every career's ratings, overall and measure each season, for the halves.
	const careers: { ratings: number[]; ovr: number; measure: number[] }[][] =
		Array.from({ length: years + 1 }, () => []);

	const peaks = new Array<number>(samples).fill(0);
	const realRandom = Math.random;
	Math.random = makeSeededRandom(seed);
	try {
		const finishYear = dailyYear
			? yearEndSampler(dailyYear, ratings)
			: undefined;
		const yearEnd = new Float64Array(YEAR_KEYS.length);
		for (let s = 0; s < samples; s++) {
			const copy = { ...ratings };
			for (let y = 0; y <= years; y++) {
				if (y > 0) {
					if (y === 1 && finishYear) {
						// The rest of this year first.
						finishYear(Math.random, yearEnd);
						for (let k = 0; k < YEAR_KEYS.length; k++) {
							(copy as any)[YEAR_KEYS[k]!] = yearEnd[k];
						}
						if (age < 30) {
							peaks[s] = Math.max(peaks[s]!, ovr(copy as any));
						}
					}
					developSeasonSync(copy, age + y, coachingLevel, undefined);
				}
				for (const key of RATINGS) {
					sums[y]![key]! += (copy as any)[key];
				}
				const o = ovr(copy as any);
				if (y === 0 || age + y < 30) {
					peaks[s] = Math.max(peaks[s]!, o);
				}
				ovrSums[y]! += o;
				ovrSumSqs[y]! += o * o;
				if (measure) {
					const m = measure({ ...copy, ovr: o });
					const sum = (measureSums[y] ??= new Array<number>(m.length).fill(0));
					for (let i = 0; i < m.length; i++) {
						sum[i]! += m[i]!;
					}
					careers[y]!.push({
						ratings: RATINGS.map((key) => (copy as any)[key] as number),
						ovr: o,
						measure: m,
					});
				}
			}
		}
	} finally {
		Math.random = realRandom;
	}

	return {
		ratings: sums.map(
			(row) =>
				({
					...ratings,
					...Object.fromEntries(
						RATINGS.map((key) => [key, row[key]! / samples]),
					),
				}) as MinimalPlayerRatings,
		),
		ovr: ovrSums.map((x) => x / samples),
		ovrSd: ovrSumSqs.map((x, y) =>
			Math.sqrt(Math.max(0, x / samples - (ovrSums[y]! / samples) ** 2)),
		),
		measures: measureSums.map((sum) => sum.map((x) => x / samples)),
		halves: measure
			? careers.map((season) =>
					splitCareers(ratings, season, Math.floor(season.length / 2)),
				)
			: [],
		boom: measure
			? careers.map((season) =>
					splitCareers(
						ratings,
						season,
						season.length - Math.max(1, Math.round(season.length * BOOM_SHARE)),
					),
				)
			: [],
		careers: keepCareers ? careers : undefined,
		pot:
			age >= 29
				? ovrSums[0]! / samples
				: peaks.sort((a, b) => a - b)[Math.floor(0.75 * samples)]!,
	};
};

// Careers split by overall at `at`: the average ratings, overall and measure
// of those below it and of the rest.
const splitCareers = (
	ratings: MinimalPlayerRatings,
	season: { ratings: number[]; ovr: number; measure: number[] }[],
	at: number,
): Split => {
	const sorted = [...season].sort((a, b) => a.ovr - b.ovr);
	const part = (list: typeof sorted) => {
		const n = Math.max(1, list.length);
		return {
			ratings: {
				...ratings,
				...Object.fromEntries(
					RATINGS.map((key, i) => [
						key,
						list.reduce((a, c) => a + c.ratings[i]!, 0) / n,
					]),
				),
			} as MinimalPlayerRatings,
			ovr: list.reduce((a, c) => a + c.ovr, 0) / n,
			measure: (list[0]?.measure ?? []).map(
				(_, i) => list.reduce((a, c) => a + c.measure[i]!, 0) / n,
			),
		};
	};
	const lo = part(sorted.slice(0, at));
	const hi = part(sorted.slice(at));
	return {
		ratings: [lo.ratings, hi.ratings],
		ovr: [lo.ovr, hi.ovr],
		measures: [lo.measure, hi.measure],
	};
};
