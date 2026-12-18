import developSeasonBaseball from "./developSeason.baseball.ts";
import developSeasonBasketball, {
	developSeasonValues,
	type ProgDice,
	YEAR_KEYS,
} from "./developSeason.basketball.ts";
import developSeasonFootball from "./developSeason.football.ts";
import developSeasonHockey from "./developSeason.hockey.ts";
import type { MinimalPlayerRatings } from "../../../common/types.ts";
import { g, helpers } from "../../util/index.ts";
import { RATINGS } from "../../../common/constants.ts";
import loadDataBasketball from "../realRosters/loadData.basketball.ts";
import type { Ratings } from "../realRosters/loadData.basketball.ts";
import limitRating from "./limitRating.ts";
import { bySport } from "../../../common/sportFunctions.ts";

// Cache for performance
let groupedRatings: Record<string, Ratings> | undefined;

export type RealPlayerDeterminismInfo = {
	bornYear: number;
	realPlayerDeterminism: number;
	srID: string;
};

// Async part of developSeason, split out so it can be done only once when calling developSeasonSync many times (like in monteCarloPot)
export const getRealPlayerDeterminismInfo = async (
	srID: string | undefined,
	forPot: boolean,
): Promise<RealPlayerDeterminismInfo | undefined> => {
	if (__SPORT !== "basketball" || !Object.hasOwn(g, "realPlayerDeterminism")) {
		return;
	}

	if (forPot && !g.get("rpdPot")) {
		return;
	}

	if (srID === undefined) {
		return;
	}

	const realPlayerDeterminism =
		helpers.bound(g.get("realPlayerDeterminism"), 0, 1) ** 2;
	if (realPlayerDeterminism === 0) {
		return;
	}

	const basketball = await loadDataBasketball();
	const bio = basketball.bios[srID];
	if (!bio) {
		return;
	}

	if (!groupedRatings) {
		groupedRatings = {};
		for (const row of basketball.ratings) {
			groupedRatings[`${row.slug}_${row.season}`] = row;
		}
	}

	return {
		bornYear: bio.bornYear,
		realPlayerDeterminism,
		srID,
	};
};

// Real Player Determinism's pull at this age: after the year's progs, each
// rating is moved `weight` of the way to the real player's rating at the same
// age. Undefined when there's nothing to pull toward.
export const realPlayerDeterminismPull = (
	realPlayerDeterminismInfo: RealPlayerDeterminismInfo | undefined,
	age: number,
): { weight: number; to: Record<string, number> } | undefined => {
	if (!realPlayerDeterminismInfo || !groupedRatings) {
		return;
	}

	const { bornYear, realPlayerDeterminism, srID } = realPlayerDeterminismInfo;

	// Find real ratings with same age - can't just use season to look it up, because legends and random debut
	const targetSeason = bornYear + age;
	const realRatings = groupedRatings[`${srID}_${targetSeason}`];
	if (!realRatings) {
		return;
	}

	return {
		weight: realPlayerDeterminism,
		to: realRatings as unknown as Record<string, number>,
	};
};

// A pull applied to one rating (see realPlayerDeterminismPull).
export const pulledRating = (weight: number, to: number, rating: number) =>
	limitRating(weight * to + (1 - weight) * rating);

export const developSeasonSync = (
	ratings: MinimalPlayerRatings,
	age: number,
	coachingLevel: number,
	realPlayerDeterminismInfo: RealPlayerDeterminismInfo | undefined,
	// Basketball's dice (developSeason.basketball.ts), when not Math.random's.
	dice?: ProgDice,
) => {
	bySport({
		baseball: developSeasonBaseball(ratings as any, age, coachingLevel),
		basketball: developSeasonBasketball(
			ratings as any,
			age,
			coachingLevel,
			dice,
		),
		football: developSeasonFootball(ratings as any, age, coachingLevel),
		hockey: developSeasonHockey(ratings as any, age, coachingLevel),
	});

	const pull = realPlayerDeterminismPull(realPlayerDeterminismInfo, age);
	if (pull) {
		for (const key of RATINGS) {
			(ratings as any)[key] = pulledRating(
				pull.weight,
				pull.to[key]!,
				(ratings as any)[key],
			);
		}
	}
};

// Basketball's developSeasonSync on ratings kept as plain numbers in
// YEAR_KEYS order (developSeason.basketball.ts): monteCarloPot's years.
export const developSeasonValuesSync = (
	values: Float64Array,
	age: number,
	coachingLevel: number,
	realPlayerDeterminismInfo: RealPlayerDeterminismInfo | undefined,
	dice?: ProgDice,
) => {
	developSeasonValues(values, age, coachingLevel, dice);

	const pull = realPlayerDeterminismPull(realPlayerDeterminismInfo, age);
	if (pull) {
		for (let k = 0; k < YEAR_KEYS.length; k++) {
			values[k] = pulledRating(
				pull.weight,
				pull.to[YEAR_KEYS[k]!]!,
				values[k]!,
			);
		}
	}
};

export const developSeason = async (
	ratings: MinimalPlayerRatings,
	age: number,
	srID: string | undefined,
	coachingLevel: number,
	forPot: boolean,
) => {
	const realPlayerDeterminismInfo = await getRealPlayerDeterminismInfo(
		srID,
		forPot,
	);
	developSeasonSync(ratings, age, coachingLevel, realPlayerDeterminismInfo);
};
