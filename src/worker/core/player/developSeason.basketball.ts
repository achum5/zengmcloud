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

// Every rating a year moves - height, then PROG_KEYS - in the order a year
// kept as plain numbers has them (developSeasonValues).
export const YEAR_KEYS: readonly RatingKey[] = ["hgt", ...PROG_KEYS];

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

// THE FORMULA AT ONE AGE. Every rating's age modifier and change limits
// depend on nothing but his age - except a young player's endurance, which
// takes the year's endurance roll - so they're worked out once an age, not
// for every rating of every year (monteCarloPot runs ~200 years a player, and
// daily progs put a year through the formula every sim day).
export type AgeFormula = {
	age: number;
	// PROG_KEYS order. Undefined: this rating's modifier takes the roll.
	ageModifiers: (number | undefined)[];
	lows: number[];
	highs: number[];
};
const ageFormulas = new Map<number, AgeFormula>();
export const formulaAtAge = (age: number): AgeFormula => {
	let formula = ageFormulas.get(age);
	if (!formula) {
		formula = { age, ageModifiers: [], lows: [], highs: [] };
		for (const [, rating] of ratingsFormulasEntries) {
			let rolled = false;
			const ageModifier = rating.ageModifier(age, () => {
				rolled = true;
				return 0;
			});
			formula.ageModifiers.push(rolled ? undefined : ageModifier);
			const [low, high] = rating.changeLimits(age);
			formula.lows.push(low);
			formula.highs.push(high);
		}
		ageFormulas.set(age, formula);
	}
	return formula;
};

// Whether rating i (PROG_KEYS order) takes the endurance roll at this age.
export const usesAgeRoll = (formula: AgeFormula, i: number) =>
	formula.ageModifiers[i] === undefined;

// Rating i's age modifier, rolling the endurance roll only where it's used
// (so a year's rolls come in the order BBGM always drew them).
const ageModifierOf = (formula: AgeFormula, i: number, roll: () => number) =>
	formula.ageModifiers[i] ??
	ratingsFormulasEntries[i]![1].ageModifier(formula.age, roll);

// The multiplier's range: a rating's change is (base change + age modifier)
// times a flat roll from the first to the second.
export const MULTIPLIER_RANGE = [0.4, 1.4] as const;

// Rating i at the end of a year that started at `value`, from its age
// modifier and its multiplier roll (uniform 0-1).
const ratingAfter = (
	formula: AgeFormula,
	i: number,
	value: number,
	baseChange: number,
	ageModifier: number,
	multiplier: number,
) =>
	limitRating(
		value +
			helpers.bound(
				(baseChange + ageModifier) *
					uniformFrom(multiplier, MULTIPLIER_RANGE[0], MULTIPLIER_RANGE[1]),
				formula.lows[i]!,
				formula.highs[i]!,
			),
	);

// (yearRating's endurance roll, without a closure a call.)
let ageRollNow = 0;
const ageRollNowFn = () => ageRollNow;

// Rating i (PROG_KEYS order) at the end of a year that started at `value`,
// from the year's endurance roll and this rating's multiplier roll (both
// uniform 0-1).
export const yearRating = (
	formula: AgeFormula,
	i: number,
	value: number,
	baseChange: number,
	ageRoll: number,
	multiplier: number,
) => {
	ageRollNow = ageRoll;
	return ratingAfter(
		formula,
		i,
		value,
		baseChange,
		ageModifierOf(formula, i, ageRollNowFn),
		multiplier,
	);
};

// Rating i's age modifier (PROG_KEYS order) with the year's endurance roll
// (uniform 0-1) where it takes it.
export const yearAgeModifier = (
	formula: AgeFormula,
	i: number,
	ageRoll: number,
) => {
	ageRollNow = ageRoll;
	return ageModifierOf(formula, i, ageRollNowFn);
};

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

// One year of progs on ratings kept as plain numbers in YEAR_KEYS order -
// what monteCarloPot runs year after year, without looking up each rating by
// name on an object.
export const developSeasonValues = (
	values: Float64Array,
	age: number,
	coachingLevel: number,
	dice: ProgDice = MATH_RANDOM_DICE,
) => {
	// In young players, height can sometimes increase
	if (age <= 21) {
		values[0] = yearHeight(values[0]!, age, dice.height());
	}

	const baseChange = yearBaseChange(age, coachingLevel, dice.noise());

	const formula = formulaAtAge(age);
	for (let i = 0; i < PROG_KEYS.length; i++) {
		// (The endurance roll, where used, before the multiplier.)
		const ageModifier = ageModifierOf(formula, i, dice.ageRoll);
		values[i + 1] = ratingAfter(
			formula,
			i,
			values[i + 1]!,
			baseChange,
			ageModifier,
			dice.multiplier(PROG_KEYS[i]!),
		);
	}
};

// (developSeason's working space.)
const VALUES = new Float64Array(YEAR_KEYS.length);

const developSeason = (
	ratings: PlayerRatings,
	age: number,
	coachingLevel: number,
	dice: ProgDice = MATH_RANDOM_DICE,
) => {
	for (let k = 0; k < YEAR_KEYS.length; k++) {
		VALUES[k] = ratings[YEAR_KEYS[k]!];
	}
	developSeasonValues(VALUES, age, coachingLevel, dice);
	for (let k = 0; k < YEAR_KEYS.length; k++) {
		ratings[YEAR_KEYS[k]!] = VALUES[k]!;
	}
};

export default developSeason;
