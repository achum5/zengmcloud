import { assert, beforeAll, test } from "vitest";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { makeSeededRandom, realGauss } from "../../../common/random.ts";
import { resetG } from "../../../test/helpers.ts";
import { helpers } from "../../util/index.ts";
import {
	advanceYear,
	beginYear,
	DAILY_KEYS,
	sampleYearEnd,
} from "../player/dailyProgs.ts";
import { developSeasonSync } from "../player/developSeason.ts";
import ovr from "../player/ovr.ts";
import { projectRatings } from "./projection.ts";

beforeAll(() => {
	resetG();
});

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

// A player's seasons ahead with his year of daily progs still going on
// (2026-12-18): the rest of the year is played out first, from where it is,
// so the seasons ahead are where his ratings really go - at preseason, a
// 20-year-old read from today's ratings alone came out ~3 points short in
// every one of them, a 33-year-old ~3 over.
test("a year of daily progs still going on is finished before the seasons ahead", () => {
	const random = makeSeededRandom(8);
	for (const age of [20, 33]) {
		for (const step of [0, 80]) {
			let finished = 0;
			let fromToday = 0;
			let truth = 0;
			let finishedSd = 0;
			let truthSd = 0;
			const N = 150;
			for (let i = 0; i < N; i++) {
				const r = genRatings(random);
				const year = beginYear({
					ratings: r,
					season: 2030,
					age,
					coachingLevel: DEFAULT_LEVEL,
					random,
				});
				if (step > 0) {
					advanceYear(year, r, step, random);
				}
				r.ovr = ovr(r as any);
				const seed = Math.floor(random() * 1e9);
				const args = { ratings: r as any, age, years: 2, samples: 200, seed };
				const done = projectRatings({ ...args, dailyYear: year });
				finished += done.ovr[1]!;
				finishedSd += done.ovrSd[1]!;
				fromToday += projectRatings(args).ovr[1]!;
				// The truth: the year's end drawn from where it is, then a
				// yearly prog.
				const real = Math.random;
				Math.random = makeSeededRandom(seed + 1);
				try {
					const ends: number[] = [];
					for (let k = 0; k < 200; k++) {
						const end = sampleYearEnd(year, r, Math.random) as any;
						developSeasonSync(end, age + 1, DEFAULT_LEVEL, undefined);
						ends.push(ovr(end));
					}
					const mean = ends.reduce((a, b) => a + b, 0) / ends.length;
					truth += mean;
					truthSd += Math.sqrt(
						ends.reduce((a, b) => a + (b - mean) ** 2, 0) / ends.length,
					);
				} finally {
					Math.random = real;
				}
			}
			const label = `age ${age}, step ${step}`;
			assert.closeTo(finished / N, truth / N, 0.25, label);
			assert.closeTo(finishedSd / N, truthSd / N, 0.25, label);
			if (step === 0) {
				// What it was read as before.
				assert.isAbove(Math.abs(fromToday / N - truth / N), 1.5, label);
			}
		}
	}
}, 120_000);
