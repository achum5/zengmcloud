import { realGauss } from "../../../common/random.ts";
import type { DailyProgYear } from "../../../common/types.ts";
import {
	PROG_KEYS,
	yearBaseChange,
	yearHeight,
	yearRating,
} from "./developSeason.basketball.ts";
import { pulledRating } from "./developSeason.ts";

// DAILY PROGS (basketball). A player's year of progs, from one preseason to
// the end of the playoffs, a little every sim day instead of all at once at
// preseason - with exactly the same odds for the year as BBGM's own prog.
//
// BBGM's yearly prog is a fixed formula of a few dice (developSeason.
// basketball.ts ProgDice): a "how good a year" roll shared by every rating, a
// multiplier per rating, a young player's endurance and growth rolls. Here
// each die is a slow random path instead of one roll: every step adds a fresh
// nudge drawn that day, with momentum (a player is on an upswing or in a
// slump for weeks, not flipping daily). A path is scaled so its value is
// always exactly a standard normal - the die's own odds - and at the end of
// the year it is put through the formula, so the year ends on exactly BBGM's
// odds, every rating together. Nothing about the year is decided in advance.
//
// What shows during the year: the player's average change for his age and
// ratings, phased in on one clock, plus his luck so far (the formula at
// today's dice, less the average), phased in on another. At preseason a
// quarter of the average and half of the luck; both clocks finish on the
// year's last step. A rating on the screen moves only when the true value is
// HYSTERESIS past the shown one, so it ticks every few weeks, not every day.
//
// The year has YEAR_STEPS steps; the season's own progress (games played,
// then playoff rounds - dailyProgsLeague.ts) says which step today is, and
// the end of the playoffs is the last.
//
// Measured in the 12-18 study (daily-progs/ in the project files): one year
// matches the yearly prog at every age 19-38 (KS, 20,000 players an age);
// 61,000 careers both ways give the same peaks and top end.

export const YEAR_STEPS = 165;
// The paths' momentum, in steps.
const TAU = 25;
const RHO = Math.exp(-1 / TAU);
const RHO_NOISE = Math.sqrt(1 - RHO * RHO);
// How far past the shown rating the true value has to be to move it.
const HYSTERESIS = 0.3;
// Each die's variance already in place at preseason; the season adds the rest.
const START_DICE_VARIANCE = 0.5;
// The average change and the luck shown at preseason.
export const PRESEASON_MEAN_SHARE = 0.25;
export const PRESEASON_LUCK_SHARE = 0.5;

// The ratings a year moves: height, then the prog formula's, in its order.
export const DAILY_KEYS = ["hgt", ...PROG_KEYS] as const;
export type DailyKey = (typeof DAILY_KEYS)[number];

// The dice: 0 the base change's noise, 1 growth, 2 the endurance roll, then a
// multiplier per prog rating.
const NOISE = 0;
const HEIGHT = 1;
const AGE_ROLL = 2;
const FIRST_MULTIPLIER = 3;
const NUM_DICE = FIRST_MULTIPLIER + PROG_KEYS.length;

export type { DailyProgYear };

// --- The paths' spread ---------------------------------------------------

// A die: x its value, u its momentum over its momentum's spread SV. Each step
// u' = RHO u + RHO_NOISE N and x' = x + SV u'. Var(x) after k steps, with x
// from N(0, START_DICE_VARIANCE) and u stationary:
const pathVariances = (sv: number) => {
	let vx = START_DICE_VARIANCE;
	let cxv = 0;
	const vv = sv * sv;
	const out = [vx];
	for (let k = 1; k <= YEAR_STEPS; k++) {
		// Cov(x, v') = RHO Cov(x, v); Var(x') = Var(x) + 2 Cov(x, v') + Var(v').
		vx = vx + 2 * RHO * cxv + vv;
		cxv = RHO * cxv + vv;
		out.push(vx);
	}
	return out;
};

// SV such that a die's variance at the end of the year is exactly 1.
const SV = (() => {
	let lo = 0;
	let hi = 1;
	for (let i = 0; i < 80; i++) {
		const mid = (lo + hi) / 2;
		if (pathVariances(mid)[YEAR_STEPS]! > 1) {
			hi = mid;
		} else {
			lo = mid;
		}
	}
	return (lo + hi) / 2;
})();
// A die's spread after k steps.
const SD = pathVariances(SV).map((v) => Math.sqrt(v));

// For a draw of the year's end from where a die is now, n steps before it:
// x_end = x + SV u REACH[n] + sqrt(LEFT[n]) N.
const REACH: number[] = [0];
const LEFT: number[] = [0];
{
	let reach = 0;
	let left = 0;
	for (let n = 1; n <= YEAR_STEPS; n++) {
		reach += RHO ** n;
		left += ((1 - RHO ** n) / (1 - RHO)) ** 2;
		REACH.push(reach);
		LEFT.push((1 - RHO * RHO) * SV * SV * left);
	}
}

// Standard normal CDF (erfc, Numerical Recipes' erfcc: relative error under
// 1.2e-7 everywhere, tails included).
const erfc = (x: number) => {
	const z = Math.abs(x);
	const t = 1 / (1 + 0.5 * z);
	const r =
		t *
		Math.exp(
			-z * z -
				1.26551223 +
				t *
					(1.00002368 +
						t *
							(0.37409196 +
								t *
									(0.09678418 +
										t *
											(-0.18628806 +
												t *
													(0.27886807 +
														t *
															(-1.13520398 +
																t *
																	(1.48851587 +
																		t * (-0.82215223 + t * 0.17087277)))))))),
		);
	return x >= 0 ? r : 2 - r;
};
export const normalCdf = (x: number) => 0.5 * erfc(-x / Math.SQRT2);

// --- The formula at a set of dice ----------------------------------------

type Ratings = Record<string, any>;

const pulled = (year: DailyProgYear, i: number, value: number) => {
	if (year.pulls) {
		for (const pull of year.pulls) {
			const to = pull.to[i];
			if (to !== null && to !== undefined) {
				value = pulledRating(pull.weight, to, value);
			}
		}
	}
	return value;
};

// Rating i at the end of the year, from the normalized dice `z`.
const yearEndOf = (
	year: DailyProgYear,
	i: number,
	baseChange: number,
	z: readonly number[],
	from: readonly number[],
) => {
	if (i === 0) {
		return pulled(
			year,
			0,
			yearHeight(from[0]!, year.age, normalCdf(z[HEIGHT]!)),
		);
	}
	const ageRoll = normalCdf(z[AGE_ROLL]!);
	const multiplier = normalCdf(z[FIRST_MULTIPLIER + i - 1]!);
	return pulled(
		year,
		i,
		yearRating(PROG_KEYS[i - 1]!, from[i]!, year.age, baseChange, {
			ageRoll: () => ageRoll,
			multiplier: () => multiplier,
		}),
	);
};

// Every rating at the end of the year from the normalized dice `z`, for a
// year from `from` (default: where it started).
const yearEnd = (
	year: DailyProgYear,
	z: readonly number[],
	from: readonly number[] = year.from,
) => {
	const baseChange = yearBaseChange(year.age, year.coachingLevel, z[NOISE]!);
	return DAILY_KEYS.map((_, i) => yearEndOf(year, i, baseChange, z, from));
};

// Where the year starts from with any edit made to the row since it last
// showed (see takeEdits).
const fromNow = (year: DailyProgYear, ratings: Ratings) =>
	DAILY_KEYS.map(
		(key, i) => year.from[i]! + (ratings[key] as number) - year.shown[i]!,
	);

// Gauss-Hermite nodes and weights for a standard normal.
const GH8 = {
	x: [
		-4.14454718612589, -2.80248586128754, -1.63651904243511, -0.539079811351375,
		0.539079811351375, 1.63651904243511, 2.80248586128754, 4.14454718612589,
	],
	w: [
		0.000112614538375368, 0.00963522012078826, 0.117239907661759,
		0.373012257679077, 0.373012257679077, 0.117239907661759,
		0.00963522012078826, 0.000112614538375368,
	],
};
const GH6 = {
	x: [
		-3.32425743355212, -1.88917587775371, -0.616706590192594, 0.616706590192594,
		1.88917587775371, 3.32425743355212,
	],
	w: [
		0.00255578440205625, 0.0886157460419145, 0.408828469556029,
		0.408828469556029, 0.0886157460419145, 0.00255578440205625,
	],
};
const GH8_U = GH8.x.map(normalCdf);
const GH6_U = GH6.x.map(normalCdf);

const round3 = (x: number) => Math.round(x * 1000) / 1000;

// Rating i's average change over the year, by quadrature over its dice.
const meanChange = (year: DailyProgYear, i: number) => {
	const from = year.from[i]!;
	let total = 0;
	if (i === 0) {
		for (const [j, u] of GH8_U.entries()) {
			total += GH8.w[j]! * pulled(year, 0, yearHeight(from, year.age, u));
		}
		return round3(total - from);
	}
	const key = PROG_KEYS[i - 1]!;
	// Whether this rating uses the endurance roll at his age.
	let usesAgeRoll = false;
	yearRating(key, from, year.age, 0, {
		ageRoll: () => {
			usesAgeRoll = true;
			return 0.5;
		},
		multiplier: () => 0.5,
	});
	const ageRolls = usesAgeRoll ? GH6 : { x: [0], w: [1] };
	const ageRollUs = usesAgeRoll ? GH6_U : [0.5];
	for (const [a, za] of GH8.x.entries()) {
		const baseChange = yearBaseChange(year.age, year.coachingLevel, za);
		for (const [m, mu] of GH8_U.entries()) {
			for (const [r, ru] of ageRollUs.entries()) {
				total +=
					GH8.w[a]! *
					GH8.w[m]! *
					ageRolls.w[r]! *
					pulled(
						year,
						i,
						yearRating(key, from, year.age, baseChange, {
							ageRoll: () => ru,
							multiplier: () => mu,
						}),
					);
			}
		}
	}
	return round3(total - from);
};

// --- The dice field --------------------------------------------------------

const encodeDice = (x: readonly number[], u: readonly number[]) =>
	[...x, ...u].map((v) => Math.round(v * 1000) || 0).join(",");

// The dice as encodeDice keeps them (what decodeDice reads back).
const asKept = (x: readonly number[]) =>
	x.map((v) => (Math.round(v * 1000) || 0) / 1000);

const decodeDice = (dice: string) => {
	const all = dice.split(",").map((v) => Number(v) / 1000);
	return { x: all.slice(0, NUM_DICE), u: all.slice(NUM_DICE) };
};

// --- The year ----------------------------------------------------------------

// The year's dice, normalized: each a standard normal.
const normalized = (x: readonly number[], step: number) =>
	x.map((v) => v / SD[step]!);

// Put the year's step on the row: the shown ratings at step `year.step`, from
// dice `x`. Returns whether a rating moved.
const show = (year: DailyProgYear, ratings: Ratings, x: readonly number[]) => {
	const end = yearEnd(year, normalized(x, year.step));
	const f = year.step / YEAR_STEPS;
	const luck = PRESEASON_LUCK_SHARE + (1 - PRESEASON_LUCK_SHARE) * f;
	const average = PRESEASON_MEAN_SHARE + (1 - PRESEASON_MEAN_SHARE) * f;
	let moved = false;
	for (const [i, key] of DAILY_KEYS.entries()) {
		const from = year.from[i]!;
		let value: number;
		if (year.step >= YEAR_STEPS) {
			// The year's end: the formula, exactly.
			value = end[i]!;
		} else {
			const mean = year.mean[i]!;
			const target = from + luck * (end[i]! - from - mean) + average * mean;
			value = ratings[key];
			if (Math.abs(target - value) >= 0.5 + HYSTERESIS) {
				value = Math.min(100, Math.max(0, Math.round(target)));
			}
		}
		if (value !== ratings[key]) {
			ratings[key] = value;
			moved = true;
		}
		year.shown[i] = value;
	}
	return moved;
};

// Start a player's year at preseason from his ratings now (this season's
// row, before any progs): its preseason share goes on the row. `pulls`: see
// DailyProgYear.
export const beginYear = ({
	ratings,
	season,
	age,
	coachingLevel,
	pulls,
	random = Math.random,
}: {
	ratings: Ratings;
	season: number;
	age: number;
	coachingLevel: number;
	pulls?: { weight: number; to: (number | null)[] }[];
	random?: () => number;
}): DailyProgYear => {
	const from = DAILY_KEYS.map((key) => ratings[key] as number);
	const year: DailyProgYear = {
		season,
		age,
		coachingLevel,
		step: 0,
		from,
		mean: [],
		shown: [...from],
		dice: "",
		seed: Math.floor(random() * 2 ** 31),
	};
	if (pulls && pulls.length > 0) {
		year.pulls = pulls;
	}
	year.mean = DAILY_KEYS.map((_, i) => meanChange(year, i));
	const x: number[] = [];
	const u: number[] = [];
	for (let d = 0; d < NUM_DICE; d++) {
		x.push(SD[0]! * realGauss(0, 1, random));
		u.push(realGauss(0, 1, random));
	}
	year.dice = encodeDice(x, u);
	// (From the dice as kept, as every later step is.)
	show(year, ratings, asKept(x));
	return year;
};

// An edit made to the row since the year last showed (an injury's loss, God
// Mode): the year goes on from the edited ratings.
const takeEdits = (year: DailyProgYear, ratings: Ratings) => {
	for (const [i, key] of DAILY_KEYS.entries()) {
		const now = ratings[key] as number;
		if (now !== year.shown[i]) {
			year.from[i] = year.from[i]! + now - year.shown[i]!;
			year.shown[i] = now;
			year.mean[i] = meanChange(year, i);
		}
	}
};

// Take the year on to step `toStep` (YEAR_STEPS: its end, exactly the
// formula). Returns whether a rating on the row moved.
export const advanceYear = (
	year: DailyProgYear,
	ratings: Ratings,
	toStep: number,
	random: () => number = Math.random,
) => {
	toStep = Math.min(YEAR_STEPS, toStep);
	takeEdits(year, ratings);
	if (toStep <= year.step) {
		return false;
	}
	const { x, u } = decodeDice(year.dice);
	for (let s = year.step; s < toStep; s++) {
		for (let d = 0; d < NUM_DICE; d++) {
			u[d] = RHO * u[d]! + RHO_NOISE * realGauss(0, 1, random);
			x[d] = x[d]! + SV * u[d]!;
		}
	}
	year.step = toStep;
	year.dice = encodeDice(x, u);
	// (From the dice as kept, so a league mate's copy shows the same.)
	return show(year, ratings, asKept(x));
};

// One draw of where the year ends, from where it is now: the ratings at the
// end of the playoffs, for pot's estimates (develop.ts monteCarloPot).
export const sampleYearEnd = (
	year: DailyProgYear,
	ratings: Ratings,
	random: () => number,
): Ratings => {
	const { x, u } = decodeDice(year.dice);
	const n = YEAR_STEPS - Math.min(YEAR_STEPS, year.step);
	const z = x.map(
		(v, d) =>
			(v +
				SV * u[d]! * REACH[n]! +
				Math.sqrt(LEFT[n]!) * realGauss(0, 1, random)) /
			SD[YEAR_STEPS]!,
	);
	const end = yearEnd(year, z, fromNow(year, ratings));
	const out: Ratings = { ...ratings };
	for (const [i, key] of DAILY_KEYS.entries()) {
		out[key] = end[i];
	}
	return out;
};

// Where the year ends if the dice stay where they are now (pot's quick
// estimate, potEstimator).
export const projectedYearEnd = (
	year: DailyProgYear,
	ratings: Ratings,
): Ratings => {
	const end = yearEnd(
		year,
		normalized(decodeDice(year.dice).x, Math.min(YEAR_STEPS, year.step)),
		fromNow(year, ratings),
	);
	const out: Ratings = { ...ratings };
	for (const [i, key] of DAILY_KEYS.entries()) {
		out[key] = end[i];
	}
	return out;
};
