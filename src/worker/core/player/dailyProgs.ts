import { realGauss } from "../../../common/random.ts";
import type { DailyProgYear } from "../../../common/types.ts";
import {
	formulaAtAge,
	MULTIPLIER_RANGE,
	PROG_KEYS,
	usesAgeRoll,
	YEAR_KEYS,
	yearAgeModifier,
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
// ratings, phased in on a clock from a quarter at preseason, plus his luck so
// far (the formula at today's dice, less the average) at the share of the
// year's luck the dice hold yet - half at preseason, all of it at the year's
// last step - so what shows of his luck is the dice's own best guess at it,
// and a jump at preseason says nothing about which way the rest of the year
// goes (2026-12-18; before, the dice began holding more than showed, and a
// big preseason jump meant more of the same to come). A rating on the screen
// moves only when the true value is HYSTERESIS past the shown one, so it
// ticks every few weeks, not every day.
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
// The average change and the luck shown at preseason.
export const PRESEASON_MEAN_SHARE = 0.25;
export const PRESEASON_LUCK_SHARE = 0.5;
// Each die's variance already in place at preseason; the season adds the
// rest. The luck shown is what the dice hold so far (see luckShown), so at
// preseason they hold the share shown there.
const START_DICE_VARIANCE = PRESEASON_LUCK_SHARE ** 2;
// Years begun before 2026-12-18 (no startVariance on the year) started their
// dice at 0.5 but showed their luck on a straight clock from half: a
// preseason jump told half again of it still to come. They go on as they
// began, so their year still ends on the yearly prog's odds.
const OLD_START_DICE_VARIANCE = 0.5;

// The ratings a year moves: height, then the prog formula's, in its order
// (developSeason.basketball.ts YEAR_KEYS, the order of a year kept as plain
// numbers).
export const DAILY_KEYS = YEAR_KEYS;
const NUM_KEYS = DAILY_KEYS.length;

// The dice: 0 the base change's noise, 1 growth, 2 the endurance roll, then a
// multiplier per prog rating.
const NOISE = 0;
const HEIGHT = 1;
const AGE_ROLL = 2;
const FIRST_MULTIPLIER = 3;
const NUM_DICE = FIRST_MULTIPLIER + PROG_KEYS.length;

export type { DailyProgYear };

// --- The paths' spread ---------------------------------------------------

// A die: x its value, u its momentum over its momentum's spread sv. Each step
// u' = RHO u + RHO_NOISE N and x' = x + sv u'. Var(x) after k steps, with x
// from N(0, startVariance) and u stationary:
const pathVariances = (startVariance: number, sv: number) => {
	let vx = startVariance;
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

type Paths = {
	// The momentum's spread: a die's variance at the end of the year is
	// exactly 1.
	sv: number;
	// A die's spread after k steps (sd[YEAR_STEPS] = 1).
	sd: number[];
	// For a draw of the year's end from where a die is now, n steps before
	// it: x_end = x + sv u reach[n] + sqrt(left[n]) N.
	reach: number[];
	left: number[];
};

const pathsFrom = (startVariance: number): Paths => {
	let lo = 0;
	let hi = 1;
	for (let i = 0; i < 80; i++) {
		const mid = (lo + hi) / 2;
		if (pathVariances(startVariance, mid)[YEAR_STEPS]! > 1) {
			hi = mid;
		} else {
			lo = mid;
		}
	}
	const sv = (lo + hi) / 2;
	const sd = pathVariances(startVariance, sv).map((v) => Math.sqrt(v));
	const reach: number[] = [0];
	const left: number[] = [0];
	let r = 0;
	let l = 0;
	for (let n = 1; n <= YEAR_STEPS; n++) {
		r += RHO ** n;
		l += ((1 - RHO ** n) / (1 - RHO)) ** 2;
		reach.push(r);
		left.push((1 - RHO * RHO) * sv * sv * l);
	}
	return { sv, sd, reach, left };
};

// By the year's startVariance (absent: OLD_START_DICE_VARIANCE).
const pathsByStart = new Map<number, Paths>();
const pathsOf = (year: DailyProgYear) => {
	const start = year.startVariance ?? OLD_START_DICE_VARIANCE;
	let paths = pathsByStart.get(start);
	if (!paths) {
		paths = pathsFrom(start);
		pathsByStart.set(start, paths);
	}
	return paths;
};

// How much of the year's luck shows at a step: what the dice hold of it so
// far, their spread now. A die's value now is its best guess at its end
// (momentum aside), and that is its odds now times its spread now; so what
// shows is the formula's best guess at the year's luck, taken as a straight
// line through it, and a jump at preseason, or any rise so far, says
// nothing about which way the rest of the year goes - only a hot or cold
// stretch's momentum carries on, for a few weeks. (Next to nothing: where
// the formula bends at a rating's caps the straight line is off a little.)
const luckShown = (year: DailyProgYear, step: number) =>
	year.startVariance === undefined
		? PRESEASON_LUCK_SHARE + ((1 - PRESEASON_LUCK_SHARE) * step) / YEAR_STEPS
		: pathsOf(year).sd[step]!;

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

// Every rating at the end of the year from the normalized dice `z`, for a
// year from `from`, into `out` (DAILY_KEYS order).
const yearEnd = (
	out: Float64Array,
	year: DailyProgYear,
	z: Float64Array,
	from: ArrayLike<number>,
) => {
	const baseChange = yearBaseChange(year.age, year.coachingLevel, z[NOISE]!);
	out[0] = pulled(
		year,
		0,
		yearHeight(from[0]!, year.age, normalCdf(z[HEIGHT]!)),
	);
	const formula = formulaAtAge(year.age);
	const ageRoll = normalCdf(z[AGE_ROLL]!);
	for (let i = 1; i < NUM_KEYS; i++) {
		out[i] = pulled(
			year,
			i,
			yearRating(
				formula,
				i - 1,
				from[i]!,
				baseChange,
				ageRoll,
				normalCdf(z[FIRST_MULTIPLIER + i - 1]!),
			),
		);
	}
};

// Where the year starts from with any edit made to the row since it last
// showed (see takeEdits), into `out`.
const fromNow = (out: Float64Array, year: DailyProgYear, ratings: Ratings) => {
	for (let i = 0; i < NUM_KEYS; i++) {
		out[i] =
			year.from[i]! + (ratings[DAILY_KEYS[i]!] as number) - year.shown[i]!;
	}
	return out;
};

// (Working space: the formula's ratings, the dice normalized, the dice on
// their way. Nothing here outlives a call.)
const END = new Float64Array(NUM_KEYS);
const FROM = new Float64Array(NUM_KEYS);
const Z = new Float64Array(NUM_DICE);
const X = new Float64Array(NUM_DICE);
const U = new Float64Array(NUM_DICE);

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
// (A rating with no endurance roll at his age: one node, its roll unused.)
const NO_AGE_ROLL = { x: [0], w: [1] };
const NO_AGE_ROLL_U = [0.5];

const round3 = (x: number) => Math.round(x * 1000) / 1000;

// Rating i's average change over the year, by quadrature over its dice.
const meanChange = (year: DailyProgYear, i: number) => {
	const from = year.from[i]!;
	let total = 0;
	if (i === 0) {
		for (let j = 0; j < GH8_U.length; j++) {
			total +=
				GH8.w[j]! * pulled(year, 0, yearHeight(from, year.age, GH8_U[j]!));
		}
		return round3(total - from);
	}
	const formula = formulaAtAge(year.age);
	const ageRolls = usesAgeRoll(formula, i - 1) ? GH6 : NO_AGE_ROLL;
	const ageRollUs = usesAgeRoll(formula, i - 1) ? GH6_U : NO_AGE_ROLL_U;
	for (let a = 0; a < GH8.x.length; a++) {
		const baseChange = yearBaseChange(year.age, year.coachingLevel, GH8.x[a]!);
		for (let m = 0; m < GH8_U.length; m++) {
			for (let r = 0; r < ageRollUs.length; r++) {
				total +=
					GH8.w[a]! *
					GH8.w[m]! *
					ageRolls.w[r]! *
					pulled(
						year,
						i,
						yearRating(
							formula,
							i - 1,
							from,
							baseChange,
							ageRollUs[r]!,
							GH8_U[m]!,
						),
					);
			}
		}
	}
	return round3(total - from);
};

// --- The dice field --------------------------------------------------------

// On the year (what's saved and synced) the dice are thousandths, comma
// separated: each die's value, then each one's momentum. They're worked on as
// those whole numbers, kept here beside the year, and read back from the
// field only when it isn't what was last written to it (a year read back from
// the database, a league mate's copy) - not parsed every sim day.
const keptDice = new WeakMap<
	DailyProgYear,
	{ dice: string; kept: Int32Array }
>();

// The year's dice, in thousandths: values 0..NUM_DICE-1, momentums after.
const diceOf = (year: DailyProgYear) => {
	const entry = keptDice.get(year);
	if (entry && entry.dice === year.dice) {
		return entry.kept;
	}
	const kept = entry?.kept ?? new Int32Array(2 * NUM_DICE);
	const parts = year.dice.split(",");
	for (let j = 0; j < kept.length; j++) {
		kept[j] = Number(parts[j] ?? 0);
	}
	if (entry) {
		entry.dice = year.dice;
	} else {
		keptDice.set(year, { dice: year.dice, kept });
	}
	return kept;
};

// The dice at full precision, kept: on the year, and beside it.
const keepDice = (
	year: DailyProgYear,
	kept: Int32Array,
	x: ArrayLike<number>,
	u: ArrayLike<number>,
) => {
	for (let d = 0; d < NUM_DICE; d++) {
		kept[d] = Math.round(x[d]! * 1000);
		kept[NUM_DICE + d] = Math.round(u[d]! * 1000);
	}
	year.dice = kept.join(",");
	const entry = keptDice.get(year);
	if (entry?.kept === kept) {
		entry.dice = year.dice;
	} else {
		keptDice.set(year, { dice: year.dice, kept });
	}
};

// --- The year ----------------------------------------------------------------

// The year's dice as kept, normalized (each a standard normal) at its step,
// into Z.
const normalized = (year: DailyProgYear, kept: Int32Array, step: number) => {
	const sd = pathsOf(year).sd[step]!;
	for (let d = 0; d < NUM_DICE; d++) {
		Z[d] = kept[d]! / 1000 / sd;
	}
	return Z;
};

// Put the year's step on the row: the shown ratings at step `year.step`, from
// its dice as kept. Returns whether a rating moved.
const show = (year: DailyProgYear, ratings: Ratings, kept: Int32Array) => {
	yearEnd(END, year, normalized(year, kept, year.step), year.from);
	const luck = luckShown(year, year.step);
	const average =
		PRESEASON_MEAN_SHARE +
		((1 - PRESEASON_MEAN_SHARE) * year.step) / YEAR_STEPS;
	let moved = false;
	// (What's on the row is year.shown: takeEdits, or the year's start, has
	// just made them the same.)
	for (let i = 0; i < NUM_KEYS; i++) {
		const from = year.from[i]!;
		const now = year.shown[i]!;
		let value: number;
		if (year.step >= YEAR_STEPS) {
			// The year's end: the formula, exactly.
			value = END[i]!;
		} else {
			const mean = year.mean[i]!;
			const target = from + luck * (END[i]! - from - mean) + average * mean;
			value = now;
			if (Math.abs(target - value) >= 0.5 + HYSTERESIS) {
				value = Math.min(100, Math.max(0, Math.round(target)));
			}
		}
		if (value !== now) {
			ratings[DAILY_KEYS[i]!] = value;
			year.shown[i] = value;
			moved = true;
		}
	}
	return moved;
};

// Start a player's year at preseason from his ratings now (this season's
// row, before any progs): its preseason share goes on the row. `pulls`: see
// DailyProgYear. `from`: where the year starts from when the row already
// shows this season's ratings (a player arriving mid-year, startForYearEnd);
// the row keeps them till the year moves it, as at any step.
export const beginYear = ({
	ratings,
	season,
	age,
	coachingLevel,
	pulls,
	from: fromIn,
	random = Math.random,
}: {
	ratings: Ratings;
	season: number;
	age: number;
	coachingLevel: number;
	pulls?: { weight: number; to: (number | null)[] }[];
	from?: number[];
	random?: () => number;
}): DailyProgYear => {
	const onRow = DAILY_KEYS.map((key) => ratings[key] as number);
	const from = fromIn ?? onRow;
	const year: DailyProgYear = {
		season,
		age,
		coachingLevel,
		step: 0,
		from,
		mean: [],
		shown: [...onRow],
		dice: "",
		seed: Math.floor(random() * 2 ** 31),
		startVariance: START_DICE_VARIANCE,
	};
	if (pulls && pulls.length > 0) {
		year.pulls = pulls;
	}
	year.mean = DAILY_KEYS.map((_, i) => meanChange(year, i));
	const start = pathsOf(year).sd[0]!;
	for (let d = 0; d < NUM_DICE; d++) {
		X[d] = start * realGauss(0, 1, random);
		U[d] = realGauss(0, 1, random);
	}
	const kept = new Int32Array(2 * NUM_DICE);
	keepDice(year, kept, X, U);
	// (From the dice as kept, as every later step is.)
	show(year, ratings, kept);
	// Nothing moves again before opening night (dailyProgsLeague.ts
	// stepToday), so these are his ratings then.
	year.opening = [...year.shown];
	return year;
};

// His ratings on opening night, by rating; undefined for a year begun before
// they were kept.
export const openingRatings = (
	year: DailyProgYear,
): Record<string, number> | undefined => {
	if (!year.opening) {
		return;
	}
	const out: Record<string, number> = {};
	for (let i = 0; i < NUM_KEYS; i++) {
		out[DAILY_KEYS[i]!] = year.opening[i]!;
	}
	return out;
};

// --- A rating's change over a year, by the whole point ---------------------
//
// For a player who arrives with this season's ratings already his
// (dailyProgsLeague.ts openArrivedYears), the year has to start where it ends,
// on average, on them - exactly, so that a league of arrivals ends its first
// season on its ratings. (meanChange's quick quadrature, all the shown
// average needs, is a few tenths off where the formula rounds down.)
//
// The formula changes a rating by (base change + age modifier) times a flat
// roll over MULTIPLIER_RANGE, held within the rating's limits and rounded
// down. For one base change that change is flat over a stretch, so each whole
// point's chance comes exactly; the base change's roll is taken on a fine
// grid of its bell curve (and a young player's endurance roll, flat, on a
// grid of its own). It doesn't depend on the rating, until 0 or 100.

const ODDS_Z_STEP = 0.02;
const ODDS_Z_MAX = 7;
const ODDS_AGE_ROLLS = 64;
// Changes kept from -ODDS_OFFSET to +ODDS_OFFSET (a year's never near).
const ODDS_OFFSET = 64;

const oddsZ: { z: number[]; w: number[] } = (() => {
	const z: number[] = [];
	const w: number[] = [];
	let total = 0;
	for (let x = -ODDS_Z_MAX; x <= ODDS_Z_MAX + 1e-9; x += ODDS_Z_STEP) {
		z.push(x);
		w.push(Math.exp((-x * x) / 2));
		total += w.at(-1)!;
	}
	return { z, w: w.map((x) => x / total) };
})();

// Rating i's (PROG_KEYS order) change over a year at `age`: the chance of each
// whole number from -ODDS_OFFSET (odds[0]) up. Kept once worked out.
const changeOddsKept = new Map<string, Float64Array>();
const changeOdds = (age: number, coachingLevel: number, i: number) => {
	const id = `${age} ${coachingLevel} ${i}`;
	let odds = changeOddsKept.get(id);
	if (odds) {
		return odds;
	}
	odds = new Float64Array(2 * ODDS_OFFSET + 1);
	const formula = formulaAtAge(age);
	const lo = formula.lows[i]!;
	const hi = formula.highs[i]!;
	const ageRolls = usesAgeRoll(formula, i)
		? Array.from(
				{ length: ODDS_AGE_ROLLS },
				(_, r) => (r + 0.5) / ODDS_AGE_ROLLS,
			)
		: [0.5];
	const [mLow, mHigh] = MULTIPLIER_RANGE;
	for (const ageRoll of ageRolls) {
		const ageModifier = yearAgeModifier(formula, i, ageRoll);
		for (let j = 0; j < oddsZ.z.length; j++) {
			const weight = oddsZ.w[j]! / ageRolls.length;
			const s = yearBaseChange(age, coachingLevel, oddsZ.z[j]!) + ageModifier;
			// The change before rounding, flat from x0 to x1 (s = 0: just 0),
			// held within lo..hi: the chance it's below x.
			const x0 = Math.min(s * mLow, s * mHigh);
			const x1 = Math.max(s * mLow, s * mHigh);
			const below = (x: number) =>
				x <= lo
					? 0
					: x > hi
						? 1
						: x1 > x0
							? Math.min(1, Math.max(0, (x - x0) / (x1 - x0)))
							: x0 < x
								? 1
								: 0;
			const first = Math.floor(Math.min(hi, Math.max(lo, x0)));
			const last = Math.floor(Math.min(hi, Math.max(lo, x1)));
			for (let k = first; k <= last; k++) {
				odds[k + ODDS_OFFSET]! += weight * (below(k + 1) - below(k));
			}
		}
	}
	changeOddsKept.set(id, odds);
	return odds;
};

// Where rating i of a year from a whole-number `from` ends, on average.
const averageEnd = (odds: Float64Array, from: number) => {
	let total = 0;
	for (let k = 0; k < odds.length; k++) {
		if (odds[k]! > 0) {
			total += odds[k]! * Math.min(100, Math.max(0, from + k - ODDS_OFFSET));
		}
	}
	return total;
};

// Where a year at `age` starts from to end, on average, on `ratings`. A
// rating starts from a whole number, and its average change mostly isn't
// one, so it's the whole number on either side, by chance, in the share that
// puts the average on the rating (always the one below would leave every
// arrival a fraction high). (Height as it is: a year adds a hundredth of an
// inch on average.)
export const startForYearEnd = (
	ratings: Ratings,
	age: number,
	coachingLevel: number,
	random: () => number = Math.random,
) =>
	DAILY_KEYS.map((key, i) => {
		const end = ratings[key] as number;
		if (i === 0) {
			return end;
		}
		const odds = changeOdds(age, coachingLevel, i - 1);
		// The whole number whose year ends at or below the rating, nearest it.
		let below = Math.min(
			100,
			Math.max(0, Math.floor(end - (averageEnd(odds, 50) - 50))),
		);
		// (Off the average change only near 0 or 100.)
		while (below > 0 && averageEnd(odds, below) > end) {
			below -= 1;
		}
		while (below < 100 && averageEnd(odds, below + 1) <= end) {
			below += 1;
		}
		const low = averageEnd(odds, below);
		const high = below < 100 ? averageEnd(odds, below + 1) : low;
		return high > low && random() < (end - low) / (high - low)
			? below + 1
			: below;
	});

// An edit made to the row since the year last showed (an injury's loss, God
// Mode): the year goes on from the edited ratings.
const takeEdits = (year: DailyProgYear, ratings: Ratings) => {
	for (let i = 0; i < NUM_KEYS; i++) {
		const now = ratings[DAILY_KEYS[i]!] as number;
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
	const kept = diceOf(year);
	for (let d = 0; d < NUM_DICE; d++) {
		X[d] = kept[d]! / 1000;
		U[d] = kept[NUM_DICE + d]! / 1000;
	}
	const sv = pathsOf(year).sv;
	for (let s = year.step; s < toStep; s++) {
		for (let d = 0; d < NUM_DICE; d++) {
			U[d] = RHO * U[d]! + RHO_NOISE * realGauss(0, 1, random);
			X[d] = X[d]! + sv * U[d]!;
		}
	}
	year.step = toStep;
	keepDice(year, kept, X, U);
	// (From the dice as kept, so a league mate's copy shows the same.)
	return show(year, ratings, kept);
};

// The ratings row with the year's end in `end` put on it.
const withYearEnd = (ratings: Ratings, end: Float64Array): Ratings => {
	const out: Ratings = { ...ratings };
	for (let i = 0; i < NUM_KEYS; i++) {
		out[DAILY_KEYS[i]!] = end[i];
	}
	return out;
};

// Die d's expected value at the end of the year, n steps before it, from its
// value and momentum now.
const expectedEnd = (paths: Paths, kept: Int32Array, d: number, n: number) =>
	kept[d]! / 1000 + paths.sv * (kept[NUM_DICE + d]! / 1000) * paths.reach[n]!;

// Draws of where the year ends, from where it is now: each call puts one
// draw of the ratings at the end of the playoffs in `out` (YEAR_KEYS order),
// for pot's estimates (develop.ts monteCarloPot, ~20 a player).
export const yearEndSampler = (year: DailyProgYear, ratings: Ratings) => {
	const kept = diceOf(year);
	const from = fromNow(new Float64Array(NUM_KEYS), year, ratings);
	const n = YEAR_STEPS - Math.min(YEAR_STEPS, year.step);
	const paths = pathsOf(year);
	const left = Math.sqrt(paths.left[n]!);
	return (random: () => number, out: Float64Array) => {
		for (let d = 0; d < NUM_DICE; d++) {
			Z[d] =
				(expectedEnd(paths, kept, d, n) + left * realGauss(0, 1, random)) /
				paths.sd[YEAR_STEPS]!;
		}
		yearEnd(out, year, Z, from);
	};
};

// One draw of where the year ends, as a ratings row.
export const sampleYearEnd = (
	year: DailyProgYear,
	ratings: Ratings,
	random: () => number,
): Ratings => {
	yearEndSampler(year, ratings)(random, END);
	return withYearEnd(ratings, END);
};

// Where the year ends with each die at its expected end (pot's quick
// estimate, potEstimator; the middle of yearEndSampler's draws).
export const projectedYearEnd = (
	year: DailyProgYear,
	ratings: Ratings,
): Ratings => {
	const kept = diceOf(year);
	const n = YEAR_STEPS - Math.min(YEAR_STEPS, year.step);
	const paths = pathsOf(year);
	for (let d = 0; d < NUM_DICE; d++) {
		Z[d] = expectedEnd(paths, kept, d, n) / paths.sd[YEAR_STEPS]!;
	}
	yearEnd(END, year, Z, fromNow(FROM, year, ratings));
	return withYearEnd(ratings, END);
};
