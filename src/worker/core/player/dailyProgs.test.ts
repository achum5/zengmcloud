import { assert, beforeAll, describe, test } from "vitest";
import { coachingEffect, DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { makeSeededRandom, realGauss } from "../../../common/random.ts";
import { helpers } from "../../util/index.ts";
import { resetG } from "../../../test/helpers.ts";
import developSeasonBasketball, {
	randomProgDice,
} from "./developSeason.basketball.ts";
import { developSeasonSync } from "./developSeason.ts";
import genProspect from "./genRatings.basketball.ts";
import {
	advanceYear,
	beginYear,
	DAILY_KEYS,
	openingRatings,
	sampleYearEnd,
	YEAR_STEPS,
} from "./dailyProgs.ts";
import { monteCarloPot } from "./develop.ts";
import limitRating from "./limitRating.ts";
import ovr from "./ovr.ts";

// DAILY PROGS ARE BBGM'S PROGS, A DAY AT A TIME (dailyProgs.ts): a year of
// daily steps ends on exactly the odds of the yearly prog, at every age, for
// every rating and together.

beforeAll(() => {
	resetG();
});

const withRandom = <T>(seed: number, f: () => T): T => {
	const real = Math.random;
	Math.random = makeSeededRandom(seed);
	try {
		return f();
	} finally {
		Math.random = real;
	}
};

const genRatings = (random: () => number): Record<string, any> => {
	const r: Record<string, number> = {
		hgt: helpers.bound(Math.round(48 + 15 * realGauss(0, 1, random)), 0, 100),
	};
	for (const key of DAILY_KEYS.slice(1)) {
		r[key] = helpers.bound(
			Math.round(47 + 12 * realGauss(0, 1, random)),
			0,
			100,
		);
	}
	return { ...r, ovr: 0, pot: 0, season: 2030, fuzz: 0, pos: "F", skills: [] };
};

// BBGM's yearly basketball prog as it was before it was split into dice and
// formula (2026-12-18), kept here to show the split changed nothing.
const ORIGINAL = (() => {
	const shootAge = (age: number) =>
		age <= 27 ? 0 : age <= 29 ? 0.5 : age <= 31 ? 1.5 : 2;
	const shooting = { ageModifier: shootAge, changeLimits: () => [-3, 13] };
	const iq = {
		ageModifier: (age: number) =>
			age <= 21 ? 4 : age <= 23 ? 3 : shootAge(age),
		changeLimits: (age: number) =>
			age >= 24 ? [-3, 9] : [-3, 7 + 5 * (24 - age)],
	};
	const uniform = (a: number, b: number) => Math.random() * (b - a) + a;
	const formulas: [
		string,
		{
			ageModifier: (age: number) => number;
			changeLimits: (age: number) => number[];
		},
	][] = [
		[
			"stre",
			{ ageModifier: () => 0, changeLimits: () => [-Infinity, Infinity] },
		],
		[
			"spd",
			{
				ageModifier: (a) =>
					a <= 27 ? 0 : a <= 30 ? -2 : a <= 35 ? -3 : a <= 40 ? -4 : -8,
				changeLimits: () => [-12, 2],
			},
		],
		[
			"jmp",
			{
				ageModifier: (a) =>
					a <= 26 ? 0 : a <= 30 ? -3 : a <= 35 ? -4 : a <= 40 ? -5 : -10,
				changeLimits: () => [-12, 2],
			},
		],
		[
			"endu",
			{
				ageModifier: (a) =>
					a <= 23
						? uniform(0, 9)
						: a <= 30
							? 0
							: a <= 35
								? -2
								: a <= 40
									? -4
									: -8,
				changeLimits: () => [-11, 19],
			},
		],
		[
			"dnk",
			{ ageModifier: (a) => (a <= 27 ? 0 : 0.5), changeLimits: () => [-3, 13] },
		],
		["ins", shooting],
		["ft", shooting],
		["fg", shooting],
		["tp", shooting],
		["oiq", iq],
		["diq", iq],
		["drb", { ageModifier: shootAge, changeLimits: () => [-2, 5] }],
		["pss", { ageModifier: shootAge, changeLimits: () => [-2, 5] }],
		["reb", { ageModifier: shootAge, changeLimits: () => [-2, 5] }],
	];
	const base = (age: number, coachingEffect: number) => {
		let val =
			age <= 21
				? 2
				: age <= 25
					? 1
					: age <= 27
						? 0
						: age <= 29
							? -1
							: age <= 31
								? -2
								: age <= 34
									? -3
									: age <= 40
										? -4
										: age <= 43
											? -5
											: -6;
		if (age <= 23) {
			val += helpers.bound(realGauss(0, 5), -4, 20);
		} else if (age <= 25) {
			val += helpers.bound(realGauss(0, 5), -4, 10);
		} else {
			val += helpers.bound(realGauss(0, 3), -2, 4);
		}
		val *= 1 + (val > 0 ? 1 : -1) * coachingEffect;
		return val;
	};
	return (ratings: Record<string, number>, age: number) => {
		if (age <= 21) {
			const heightRand = Math.random();
			if (heightRand > 0.99 && age <= 20 && ratings.hgt! <= 99) {
				ratings.hgt! += 1;
			}
			if (heightRand > 0.999 && ratings.hgt! <= 99) {
				ratings.hgt! += 1;
			}
		}
		const baseChange = base(age, coachingEffect(DEFAULT_LEVEL));
		for (const [key, formula] of formulas) {
			const ageModifier = formula.ageModifier(age);
			const changeLimits = formula.changeLimits(age);
			ratings[key] = limitRating(
				ratings[key]! +
					helpers.bound(
						(baseChange + ageModifier) * uniform(0.4, 1.4),
						changeLimits[0]!,
						changeLimits[1]!,
					),
			);
		}
	};
})();

test("the yearly prog, split into dice and formula, rolls exactly as before", () => {
	const random = makeSeededRandom(11);
	for (let n = 0; n < 4000; n++) {
		const age = 19 + (n % 22);
		const r0 = genRatings(random);
		const seed = Math.floor(random() * 1e9);
		const before = withRandom(seed, () => {
			const r = { ...r0 };
			ORIGINAL(r, age);
			return r;
		});
		const after = withRandom(seed, () => {
			const r = { ...r0 } as any;
			developSeasonBasketball(r, age, DEFAULT_LEVEL);
			return r;
		});
		for (const key of DAILY_KEYS) {
			assert.strictEqual(after[key], before[key], `${key} at ${age}`);
		}
	}
});

// Two-sample Kolmogorov-Smirnov distance between two lists of integers.
const ks = (a: number[], b: number[]) => {
	const count = (xs: number[]) => {
		const m = new Map<number, number>();
		for (const x of xs) {
			m.set(x, (m.get(x) ?? 0) + 1);
		}
		return m;
	};
	const ca = count(a);
	const cb = count(b);
	const values = [...new Set([...a, ...b])].sort((x, y) => x - y);
	let fa = 0;
	let fb = 0;
	let d = 0;
	for (const v of values) {
		fa += (ca.get(v) ?? 0) / a.length;
		fb += (cb.get(v) ?? 0) / b.length;
		d = Math.max(d, Math.abs(fa - fb));
	}
	return d;
};

const mean = (xs: number[]) => xs.reduce((s, x) => s + x, 0) / xs.length;
const spread = (xs: number[]) => {
	const m = mean(xs);
	return Math.sqrt(mean(xs.map((x) => (x - m) ** 2)));
};
const corr = (xs: number[], ys: number[]) => {
	const mx = mean(xs);
	const my = mean(ys);
	let sxy = 0;
	let sxx = 0;
	let syy = 0;
	for (const [i, x] of xs.entries()) {
		sxy += (x - mx) * (ys[i]! - my);
		sxx += (x - mx) ** 2;
		syy += (ys[i]! - my) ** 2;
	}
	return sxy / Math.sqrt(sxx * syy);
};

// A season's days as the league takes them: a step or two a day, now and
// then a few at once (an All-Star break, a calendar's quiet nights, a
// playoff round over early), the last one the end of the playoffs.
const seasonSteps = (random: () => number) => {
	const steps: number[] = [];
	let step = 0;
	while (step < YEAR_STEPS - 1) {
		step = Math.min(
			YEAR_STEPS - 1,
			step + (random() < 0.05 ? 4 : random() < 0.5 ? 1 : 2),
		);
		steps.push(step);
	}
	steps.push(YEAR_STEPS);
	return steps;
};

describe("a year of daily steps", () => {
	const N = 2000;
	// The 0.1% critical value of the KS distance for two samples of N.
	const KS_CRIT = 1.95 * Math.sqrt(2 / N);

	test("ends on the yearly prog's odds at every age, 19 to 38", () => {
		const random = makeSeededRandom(5);
		for (let age = 19; age <= 38; age++) {
			const yearly: Record<string, number[]> = {};
			const daily: Record<string, number[]> = {};
			for (const key of [...DAILY_KEYS, "ovr"]) {
				yearly[key] = [];
				daily[key] = [];
			}
			for (let n = 0; n < N; n++) {
				const r0 = genRatings(random);
				const a = { ...r0 } as any;
				withRandom(Math.floor(random() * 1e9), () =>
					developSeasonSync(a, age, DEFAULT_LEVEL, undefined),
				);
				const b = { ...r0 } as any;
				const year = beginYear({
					ratings: b,
					season: 2030,
					age,
					coachingLevel: DEFAULT_LEVEL,
					random,
				});
				for (const step of seasonSteps(random)) {
					advanceYear(year, b, step, random);
				}
				for (const key of DAILY_KEYS) {
					yearly[key]!.push(a[key] - r0[key]);
					daily[key]!.push(b[key] - r0[key]);
				}
				yearly.ovr!.push(ovr(a) - ovr(r0 as any));
				daily.ovr!.push(ovr(b) - ovr(r0 as any));
			}
			for (const key of [...DAILY_KEYS, "ovr"]) {
				const d = ks(yearly[key]!, daily[key]!);
				assert.isBelow(d, KS_CRIT, `${key} at age ${age}: KS ${d}`);
			}
			// The ratings move together as they do in the yearly prog.
			const cy = corr(yearly.oiq!, yearly.tp!);
			const cd = corr(daily.oiq!, daily.tp!);
			assert.isBelow(
				Math.abs(cy - cd),
				0.06,
				`oiq/tp at ${age}: ${cy} vs ${cd}`,
			);
		}
	}, 600_000);

	test("starts with a quarter of the average change and moves a few times a season", () => {
		const random = makeSeededRandom(8);
		const age = 20;
		let opening = 0;
		let end = 0;
		let ticks = 0;
		let reversals = 0;
		const n = 600;
		for (let i = 0; i < n; i++) {
			const r0 = genRatings(random);
			const r = { ...r0 } as any;
			const year = beginYear({
				ratings: r,
				season: 2030,
				age,
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			opening += ovr(r) - ovr(r0 as any);
			const last: Record<string, number> = {};
			for (let step = 1; step <= YEAR_STEPS; step++) {
				const before = { ...r };
				advanceYear(year, r, step, random);
				if (step < YEAR_STEPS) {
					for (const key of DAILY_KEYS) {
						const d = Math.sign(r[key] - before[key]);
						if (d !== 0) {
							ticks += 1;
							if (last[key] !== undefined && last[key] !== d) {
								reversals += 1;
							}
							last[key] = d;
						}
					}
				}
			}
			end += ovr(r) - ovr(r0 as any);
		}
		// A 20-year-old gains through the season: opening night about a
		// quarter of the way plus luck, not the whole year's gain.
		assert.isAbove(end / n, 3);
		assert.isBelow(opening / n, (0.6 * end) / n);
		assert.isAbove(opening / n, 0);
		// Every few weeks a rating, not every day, and seldom back and forth.
		const perSeason = ticks / n;
		assert.isAbove(perSeason, 15);
		assert.isBelow(perSeason, 80);
		assert.isBelow(reversals / ticks, 0.3);
	});

	// What shows of the year's luck is what the dice hold so far
	// (dailyProgs.ts luckShown): a big jump at preseason says next to nothing
	// about which way the rest of the year goes. (Before 2026-12-18 a
	// 20-year-old's jump and the rest of his year went together, corr 0.26;
	// 0.27 at 34.) On BBGM's own players: a prospect, and one grown to 34 by
	// the yearly prog. (What is left comes from the formula's caps, which
	// the dice's best guess at the year passes through as a straight line.)
	test("a preseason jump says next to nothing about the rest of the year", () => {
		const random = makeSeededRandom(13);
		for (const age of [20, 34]) {
			const opening: number[] = [];
			const rest: number[] = [];
			for (let i = 0; i < 4000; i++) {
				const r0 = withRandom(Math.floor(random() * 1e9), () => {
					const r: any = {
						...genProspect(2030, DEFAULT_LEVEL).ratings,
						skills: [],
					};
					for (let a = 20; a < age; a++) {
						developSeasonSync(r, a, DEFAULT_LEVEL, undefined);
					}
					return r;
				});
				const r = { ...r0 } as any;
				const year = beginYear({
					ratings: r,
					season: 2030,
					age,
					coachingLevel: DEFAULT_LEVEL,
					random,
				});
				const open = ovr(r);
				for (const step of seasonSteps(random)) {
					advanceYear(year, r, step, random);
				}
				opening.push(open - ovr(r0 as any));
				rest.push(ovr(r) - open);
			}
			const c = corr(opening, rest);
			assert.isBelow(Math.abs(c), 0.1, `age ${age}: corr ${c}`);
		}
	}, 600_000);

	// A year begun before 2026-12-18 (no startVariance: its dice started
	// wider, at variance 0.5) goes on by its own spread and still ends on the
	// yearly prog's odds.
	test("a year begun before 2026-12-18 goes on as it began", () => {
		const random = makeSeededRandom(31);
		const age = 22;
		const yearly: number[] = [];
		const daily: number[] = [];
		for (let n = 0; n < N; n++) {
			const r0 = genRatings(random);
			const a = { ...r0 } as any;
			withRandom(Math.floor(random() * 1e9), () =>
				developSeasonSync(a, age, DEFAULT_LEVEL, undefined),
			);
			yearly.push(ovr(a) - ovr(r0 as any));
			const b = { ...r0 } as any;
			const year = beginYear({
				ratings: b,
				season: 2030,
				age,
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			// As it was begun then: the same odds now, at the old spread.
			const dice = year.dice.split(",").map(Number);
			for (let d = 0; d < dice.length / 2; d++) {
				dice[d] = Math.round(dice[d]! * Math.SQRT2);
			}
			year.dice = dice.join(",");
			delete year.startVariance;
			for (const step of seasonSteps(random)) {
				advanceYear(year, b, step, random);
			}
			daily.push(ovr(b) - ovr(r0 as any));
		}
		assert.isBelow(ks(yearly, daily), KS_CRIT);
	}, 600_000);

	test("an edit during the year is the new base (an injury's loss stays lost)", () => {
		const random = makeSeededRandom(3);
		let kept = 0;
		const n = 300;
		for (let i = 0; i < n; i++) {
			const r = genRatings(random) as any;
			r.spd = 60;
			const year = beginYear({
				ratings: r,
				season: 2030,
				age: 27,
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			advanceYear(year, r, 60, random);
			const hurt = r.spd - 12;
			r.spd = hurt;
			for (let step = 61; step <= YEAR_STEPS; step++) {
				advanceYear(year, r, step, random);
			}
			// A 27-year-old's speed barely moves in a year (ageModifier 0,
			// limits -12..2): it ends near the hurt value, not the old one.
			if (Math.abs(r.spd - hurt) <= 4) {
				kept += 1;
			}
		}
		assert.isAbove(kept / n, 0.95);
	});

	test("keeps his ratings on opening night while the year moves on", () => {
		const random = makeSeededRandom(13);
		let moved = 0;
		for (let n = 0; n < 200; n++) {
			const r = genRatings(random) as any;
			const year = beginYear({
				ratings: r,
				season: 2030,
				age: 19 + (n % 15),
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			// What preseason put on the row is what opening night shows.
			const opening = DAILY_KEYS.map((key) => r[key]);
			assert.deepStrictEqual(year.opening, opening);
			// An injury's loss on the way doesn't touch it.
			advanceYear(year, r, 80, random);
			r.spd -= 5;
			for (let step = 81; step <= YEAR_STEPS; step++) {
				advanceYear(year, r, step, random);
			}
			assert.deepStrictEqual(year.opening, opening);
			const byKey = openingRatings(year)!;
			for (const [i, key] of DAILY_KEYS.entries()) {
				assert.strictEqual(byKey[key], opening[i]);
				if (r[key] !== opening[i]) {
					moved += 1;
				}
			}
		}
		assert.isAbove(moved, 0);
		// A year begun before they were kept has none.
		const old = beginYear({
			ratings: genRatings(random),
			season: 2030,
			age: 25,
			coachingLevel: DEFAULT_LEVEL,
			random,
		});
		delete old.opening;
		assert.isUndefined(openingRatings(old));
	});

	test("a player who arrives at this season's ratings is where his year is today, and has the rest of it", () => {
		// (A new league's real players, a league file's, the schools' when the
		// college level arrives: dailyProgsLeague.ts openArrivedYears.) His
		// ratings are where his year is: nothing moves then, and what's left
		// is the rest of a year's average change (from opening night, 3/4)
		// and less than a year's luck.
		const random = makeSeededRandom(17);
		const N = 3000;
		const cases: [number, number][] = [
			[0, 20],
			[0, 23],
			[0, 27],
			[0, 31],
			[0, 35],
			// The playoffs' start.
			[124, 20],
			[124, 35],
		];
		for (const [atStep, age] of cases) {
			const left = 0.75 * (1 - atStep / YEAR_STEPS);
			let movedAtArrival = 0;
			const end: number[] = [];
			const yearly: number[] = [];
			const endByKey = DAILY_KEYS.map(() => 0);
			const yearlyByKey = DAILY_KEYS.map(() => 0);
			for (let n = 0; n < N; n++) {
				const came = genRatings(random) as any;
				const r = { ...came };
				const year = beginYear({
					ratings: r,
					season: 2030,
					age,
					coachingLevel: DEFAULT_LEVEL,
					rowAtStep: atStep,
					random,
				});
				assert.strictEqual(year.step, atStep);
				for (const key of DAILY_KEYS) {
					if (r[key] !== came[key]) {
						movedAtArrival += 1;
					}
				}
				for (const step of seasonSteps(random)) {
					advanceYear(year, r, step, random);
				}
				end.push(ovr(r) - ovr(came));
				const v = { ...came };
				withRandom(Math.floor(random() * 1e9), () =>
					developSeasonSync(v, age, DEFAULT_LEVEL, undefined),
				);
				yearly.push(ovr(v) - ovr(came));
				for (const [i, key] of DAILY_KEYS.entries()) {
					endByKey[i]! += (r[key] - came[key]) / N;
					yearlyByKey[i]! += (v[key] - came[key]) / N;
				}
			}
			const at = `${age}, step ${atStep}`;
			assert.isBelow(movedAtArrival, 0.002 * N * DAILY_KEYS.length, at);
			for (const [i, key] of DAILY_KEYS.entries()) {
				assert.isBelow(
					Math.abs(endByKey[i]! - left * yearlyByKey[i]!),
					0.35,
					`${key} at ${at}: ${endByKey[i]} vs ${yearlyByKey[i]}`,
				);
			}
			assert.isBelow(
				Math.abs(mean(end) - left * mean(yearly)),
				0.5,
				`ovr at ${at}: ${mean(end)} vs ${mean(yearly)}`,
			);
			assert.isBelow(spread(end), spread(yearly), `luck at ${at}`);
		}
	}, 180_000);

	test("pot's draw of the year's end has the year's own odds", () => {
		const random = makeSeededRandom(21);
		const age = 21;
		const yearly: number[] = [];
		const sampled: number[] = [];
		for (let i = 0; i < N; i++) {
			const r0 = genRatings(random);
			const a = { ...r0 } as any;
			withRandom(Math.floor(random() * 1e9), () =>
				developSeasonSync(a, age, DEFAULT_LEVEL, undefined),
			);
			yearly.push(ovr(a) - ovr(r0 as any));
			const b = { ...r0 } as any;
			const year = beginYear({
				ratings: b,
				season: 2030,
				age,
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			// From somewhere in the middle of the year.
			advanceYear(year, b, 70, random);
			sampled.push(ovr(sampleYearEnd(year, b, random) as any) - ovr(r0 as any));
		}
		assert.isBelow(ks(yearly, sampled), KS_CRIT);
	});
});

// Pot's simulations run on ratings kept as plain numbers (2026-12-18, for
// speed): the same pots as running them on ratings rows, as they were.
describe("pot on plain numbers", () => {
	// monteCarloPot's loop as it was, on ratings rows.
	const potOnRows = (
		ratings: Record<string, any>,
		age: number,
		year?: ReturnType<typeof beginYear>,
	) => {
		const random = year ? makeSeededRandom(year.seed) : Math.random;
		const dice = year ? randomProgDice(random) : undefined;
		const maxOvrs: number[] = [];
		for (let i = 0; i < 20; i++) {
			let copied: any = { ...ratings };
			let maxOvr = ratings.ovr;
			if (year) {
				copied = sampleYearEnd(year, ratings, random);
				maxOvr = Math.max(maxOvr, ovr(copied));
			}
			for (let ageTemp = age + 1; ageTemp < 30; ageTemp++) {
				developSeasonSync(copied, ageTemp, DEFAULT_LEVEL, undefined, dice);
				maxOvr = Math.max(maxOvr, ovr(copied));
			}
			maxOvrs.push(maxOvr);
		}
		return maxOvrs.sort((a, b) => a - b)[15];
	};

	test("the same pot, preseason and mid-year", async () => {
		const random = makeSeededRandom(31);
		for (let n = 0; n < 400; n++) {
			const age = 18 + (n % 11);
			const r = genRatings(random);
			r.ovr = ovr(r as any);
			const seed = Math.floor(random() * 1e9);
			const before = withRandom(seed, () => potOnRows(r, age));
			const after = await (async () => {
				const real = Math.random;
				Math.random = makeSeededRandom(seed);
				try {
					return await monteCarloPot({ ratings: r as any, age });
				} finally {
					Math.random = real;
				}
			})();
			assert.strictEqual(after, before, `pot at ${age}`);

			const year = beginYear({
				ratings: r,
				season: 2030,
				age,
				coachingLevel: DEFAULT_LEVEL,
				random,
			});
			advanceYear(year, r, 1 + (n % (YEAR_STEPS - 1)), random);
			r.ovr = ovr(r as any);
			assert.strictEqual(
				await monteCarloPot({ ratings: r as any, age, dailyYear: year }),
				potOnRows(r, age, year),
				`mid-year pot at ${age}`,
			);
		}
	});
});

// The dice are worked on beside the year, not parsed from its field every
// day: a year read back from its saved copy goes on exactly as the one in
// memory, and a field rewritten in place (a league mate's copy) is read.
test("a year read back from its saved copy goes on the same", () => {
	const random = makeSeededRandom(41);
	for (let n = 0; n < 200; n++) {
		const r = genRatings(random);
		const year = beginYear({
			ratings: r,
			season: 2030,
			age: 19 + (n % 15),
			coachingLevel: DEFAULT_LEVEL,
			random,
		});
		const mid = 1 + (n % 120);
		advanceYear(year, r, mid, random);
		const saved = structuredClone(year);
		const savedRatings = { ...r };
		const seed = Math.floor(random() * 1e9);
		const goOn = (y: typeof year, ratings: Record<string, any>) => {
			const stepRandom = makeSeededRandom(seed);
			for (let step = mid + 1; step <= YEAR_STEPS; step += 3) {
				advanceYear(y, ratings, step, stepRandom);
			}
			advanceYear(y, ratings, YEAR_STEPS, stepRandom);
			return JSON.stringify([y, DAILY_KEYS.map((key) => ratings[key])]);
		};
		// In place: the field rewritten on the same year, as a league mate's
		// copy of it comes in.
		const inPlace = structuredClone(saved);
		const inPlaceRatings = { ...savedRatings };
		advanceYear(inPlace, inPlaceRatings, mid + 5, makeSeededRandom(1));
		Object.assign(inPlace, structuredClone(saved));
		Object.assign(inPlaceRatings, savedRatings);
		const inMemory = goOn(year, r);
		assert.strictEqual(goOn(saved, { ...savedRatings }), inMemory);
		assert.strictEqual(goOn(inPlace, inPlaceRatings), inMemory);
	}
});
