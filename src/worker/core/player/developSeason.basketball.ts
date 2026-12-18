import limitRating from "./limitRating.ts";
import { helpers } from "../../util/index.ts";
import type {
	PlayerRatings,
	RatingKey,
} from "../../../common/types.basketball.ts";
import { coachingEffect } from "../../../common/budgetLevels.ts";
import { realGauss, uniformFrom } from "../../../common/random.ts";

// ONE YEAR'S PROGS = THE DICE + THE FORMULA. A player's yearly change is a
// fixed function (below) of a handful of rolls: whether a young player grows,
// one "how good a year" roll shared by every rating, a young player's
// endurance roll, and one multiplier per rating. developSeason rolls them all
// at once, in the order BBGM always has; daily progs (dailyProgs.ts) roll the
// same dice slowly over the season and put them through the same formula, so
// any change to the formula is a change to both.
export type ProgKey = Exclude<RatingKey, "hgt">;
export type ProgDice = {
	// Uniform 0-1: a young player's growth.
	height: () => number;
	// Standard normal: how good a year (the base change's noise).
	noise: () => number;
	// Uniform 0-1: a young player's endurance gain.
	ageRoll: () => number;
	// Uniform 0-1: this rating's share of the year's change.
	multiplier: (key: ProgKey) => number;
};

// The dice drawn from `random` (default: Math.random, whatever it is when
// they're rolled), in the order and with the arithmetic BBGM's own rolls
// always used, so a seeded league progs as it always did.
export const randomProgDice = (
	random: () => number = () => Math.random(),
): ProgDice => ({
	height: random,
	noise: () => realGauss(0, 1, random),
	ageRoll: random,
	multiplier: () => random(),
});
const MATH_RANDOM_DICE = randomProgDice();

type RatingFormula = {
	ageModifier: (age: number, roll: () => number) => number;
	changeLimits: (age: number) => [number, number];
};

const shootingFormula: RatingFormula = {
	ageModifier: (age: number) => {
		// Reverse most of the age-related decline in yearBaseChange
		if (age <= 27) {
			return 0;
		}

		if (age <= 29) {
			return 0.5;
		}

		if (age <= 31) {
			return 1.5;
		}

		return 2;
	},
	changeLimits: () => [-3, 13],
};
const iqFormula: RatingFormula = {
	ageModifier: (age: number) => {
		if (age <= 21) {
			return 4;
		}

		if (age <= 23) {
			return 3;
		}

		// Reverse most of the age-related decline in yearBaseChange
		if (age <= 27) {
			return 0;
		}

		if (age <= 29) {
			return 0.5;
		}

		if (age <= 31) {
			return 1.5;
		}

		return 2;
	},
	changeLimits: (age) => {
		if (age >= 24) {
			return [-3, 9];
		}

		// For 19: [-3, 32]
		// For 23: [-3, 12]
		return [-3, 7 + 5 * (24 - age)];
	},
};
const ratingsFormulas: Record<Exclude<RatingKey, "hgt">, RatingFormula> = {
	stre: {
		ageModifier: () => 0,
		changeLimits: () => [-Infinity, Infinity],
	},
	spd: {
		ageModifier: (age: number) => {
			if (age <= 27) {
				return 0;
			}

			if (age <= 30) {
				return -2;
			}

			if (age <= 35) {
				return -3;
			}

			if (age <= 40) {
				return -4;
			}

			return -8;
		},
		changeLimits: () => [-12, 2],
	},
	jmp: {
		ageModifier: (age: number) => {
			if (age <= 26) {
				return 0;
			}

			if (age <= 30) {
				return -3;
			}

			if (age <= 35) {
				return -4;
			}

			if (age <= 40) {
				return -5;
			}

			return -10;
		},
		changeLimits: () => [-12, 2],
	},
	endu: {
		ageModifier: (age: number, roll) => {
			if (age <= 23) {
				return uniformFrom(roll(), 0, 9);
			}

			if (age <= 30) {
				return 0;
			}

			if (age <= 35) {
				return -2;
			}

			if (age <= 40) {
				return -4;
			}

			return -8;
		},
		changeLimits: () => [-11, 19],
	},
	dnk: {
		ageModifier: (age: number) => {
			// Like shootingFormula, except for old players
			if (age <= 27) {
				return 0;
			}

			return 0.5;
		},
		changeLimits: () => [-3, 13],
	},
	ins: shootingFormula,
	ft: shootingFormula,
	fg: shootingFormula,
	tp: shootingFormula,
	oiq: iqFormula,
	diq: iqFormula,
	drb: {
		ageModifier: shootingFormula.ageModifier,
		changeLimits: () => [-2, 5],
	},
	pss: {
		ageModifier: shootingFormula.ageModifier,
		changeLimits: () => [-2, 5],
	},
	reb: {
		ageModifier: shootingFormula.ageModifier,
		changeLimits: () => [-2, 5],
	},
};

// Cached for performance, since developSeason is called a lot in monteCarloPot
const ratingsFormulasEntries = helpers.entries(ratingsFormulas);

// The ratings a year progs, in the order the dice are rolled.
export const PROG_KEYS: readonly ProgKey[] = ratingsFormulasEntries.map(
	([key]) => key,
);

// The year's base change, from its noise roll (standard normal).
export const yearBaseChange = (
	age: number,
	coachingLevel: number,
	noise: number,
): number => {
	let val: number;

	if (age <= 21) {
		val = 2;
	} else if (age <= 25) {
		val = 1;
	} else if (age <= 27) {
		val = 0;
	} else if (age <= 29) {
		val = -1;
	} else if (age <= 31) {
		val = -2;
	} else if (age <= 34) {
		val = -3;
	} else if (age <= 40) {
		val = -4;
	} else if (age <= 43) {
		val = -5;
	} else {
		val = -6;
	}

	// Noise (realGauss(0, sigma) is the standard roll times sigma)
	if (age <= 23) {
		val += helpers.bound(noise * 5, -4, 20);
	} else if (age <= 25) {
		val += helpers.bound(noise * 5, -4, 10);
	} else {
		val += helpers.bound(noise * 3, -2, 4);
	}

	val *= 1 + (val > 0 ? 1 : -1) * coachingEffect(coachingLevel);

	return val;
};

const ratingAfter = (
	key: ProgKey,
	formula: RatingFormula,
	value: number,
	age: number,
	baseChange: number,
	dice: Pick<ProgDice, "ageRoll" | "multiplier">,
) => {
	const ageModifier = formula.ageModifier(age, dice.ageRoll);
	const changeLimits = formula.changeLimits(age);

	return limitRating(
		value +
			helpers.bound(
				(baseChange + ageModifier) *
					uniformFrom(dice.multiplier(key), 0.4, 1.4),
				changeLimits[0],
				changeLimits[1],
			),
	);
};

// One rating at the end of a year that started at `value`.
export const yearRating = (
	key: ProgKey,
	value: number,
	age: number,
	baseChange: number,
	dice: Pick<ProgDice, "ageRoll" | "multiplier">,
) => ratingAfter(key, ratingsFormulas[key], value, age, baseChange, dice);

// Height at the end of a year: young players sometimes grow.
export const yearHeight = (hgt: number, age: number, heightRoll: number) => {
	if (age > 21) {
		return hgt;
	}

	if (heightRoll > 0.99 && age <= 20 && hgt <= 99) {
		hgt += 1;
	}

	if (heightRoll > 0.999 && hgt <= 99) {
		hgt += 1;
	}

	return hgt;
};

const developSeason = (
	ratings: PlayerRatings,
	age: number,
	coachingLevel: number,
	dice: ProgDice = MATH_RANDOM_DICE,
) => {
	// In young players, height can sometimes increase
	if (age <= 21) {
		ratings.hgt = yearHeight(ratings.hgt, age, dice.height());
	}

	const baseChange = yearBaseChange(age, coachingLevel, dice.noise());

	for (const [key, formula] of ratingsFormulasEntries) {
		ratings[key] = ratingAfter(
			key,
			formula,
			ratings[key],
			age,
			baseChange,
			dice,
		);
	}
};

export default developSeason;
