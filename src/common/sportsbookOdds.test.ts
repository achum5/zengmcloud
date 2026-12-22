import { assert, describe, test } from "vitest";
import {
	capTopProb,
	awardProbsFromScores,
	combineIndependentSigmas,
	eventProb,
	expectedGameTotal,
	marginToWinProb,
	milestoneProb,
	mulberry32,
	normalCdf,
	normalSample,
	betterSeedHome,
	MARGIN_SIGMA,
	mcShade,
	overProb,
	overProbFromSigma,
	probNear,
	sampleMean,
	sampleStdDev,
	seriesWinProb,
	smoothedOverProb,
	strengthProbs,
	tierMembershipProbs,
	toHalfPointLine,
	winTotalOverProb,
	coverProbs,
	leagueAvgGameTotal,
	marginDistribution,
	marginOfSpread,
	postedSpread,
	probIgnoringPush,
	regressedScoring,
	totalsPrior,
} from "./sportsbookOdds.ts";

const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);

describe("normalCdf", () => {
	test("0 is 0.5, symmetric, monotonic", () => {
		assert.ok(Math.abs(normalCdf(0) - 0.5) < 1e-6);
		assert.ok(Math.abs(normalCdf(-1) + normalCdf(1) - 1) < 1e-6);
		assert.ok(normalCdf(1) > normalCdf(0));
		assert.ok(normalCdf(2) > 0.97);
	});
});

describe("marginToWinProb", () => {
	test("a pick'em is 50/50; favorites above, dogs below", () => {
		assert.ok(Math.abs(marginToWinProb(0) - 0.5) < 1e-6);
		assert.ok(marginToWinProb(6) > 0.5);
		assert.ok(marginToWinProb(-6) < 0.5);
		// Home + away win probs of a single game complement.
		assert.ok(Math.abs(marginToWinProb(6) + marginToWinProb(-6) - 1) < 1e-6);
	});
	test("a big favorite is a heavy favorite but never certain", () => {
		const p = marginToWinProb(20);
		assert.ok(p > 0.85 && p < 0.995);
	});
});

describe("expectedGameTotal", () => {
	test("additive matchup model from real points for/against", () => {
		const t = expectedGameTotal({
			homeFor: 115,
			homeAgainst: 110,
			awayFor: 105,
			awayAgainst: 108,
			leagueAvgTotal: 220,
		});
		// homePts = 115 + 108 - 110 = 113; awayPts = 105 + 110 - 110 = 105 → 218.
		assert.ok(Math.abs(t - 218) < 1e-6, `${t}`);
	});

	test("great offense vs bad defense projects ABOVE both season averages", () => {
		// Home scores 118/gm; away allows 120/gm in a 110-average league. A naive
		// blend would pull toward the middle; the additive model goes up.
		const t = expectedGameTotal({
			homeFor: 118,
			homeAgainst: 110,
			awayFor: 110,
			awayAgainst: 120,
			leagueAvgTotal: 220,
		});
		// homePts = 118 + 120 - 110 = 128 → total 238.
		assert.ok(t > 230, `${t}`);
	});
	test("falls back to league average when a team has no data", () => {
		const t = expectedGameTotal({ leagueAvgTotal: 220 });
		assert.ok(Math.abs(t - 220) < 1e-6);
	});
});

describe("overProb", () => {
	test("at the projection it's a coin flip; scales with the line", () => {
		assert.ok(Math.abs(overProb(220, 220) - 0.5) < 1e-6);
		assert.ok(overProb(220, 210) > 0.5); // low line → likely over
		assert.ok(overProb(220, 230) < 0.5);
	});
});

describe("toHalfPointLine", () => {
	test("lands on a half point", () => {
		assert.strictEqual(toHalfPointLine(47.3), 47.5);
		assert.strictEqual(toHalfPointLine(47.8), 47.5);
		assert.strictEqual(toHalfPointLine(48), 48.5);
		// Always a half point, never an integer.
		for (const x of [10, 10.2, 10.9, 55.5]) {
			assert.notStrictEqual(toHalfPointLine(x) % 1, 0);
		}
	});
});

describe("strengthProbs", () => {
	test("sums to 1 and favors the strongest", () => {
		const probs = strengthProbs([70, 60, 55, 50], 1.2);
		assert.ok(Math.abs(sum(probs) - 1) < 1e-9);
		assert.ok(probs[0]! > probs[1]!);
		assert.ok(probs[1]! > probs[2]!);
	});
	test("higher power concentrates on the favorite", () => {
		const soft = strengthProbs([70, 60, 55, 50], 0.5);
		const sharp = strengthProbs([70, 60, 55, 50], 2.5);
		assert.ok(sharp[0]! > soft[0]!);
	});
	test("equal strengths split evenly", () => {
		const probs = strengthProbs([50, 50, 50, 50], 1.5);
		for (const p of probs) {
			assert.ok(Math.abs(p - 0.25) < 1e-9);
		}
	});
});

describe("capTopProb", () => {
	test("caps the favourite, the rest keep their order and the sum", () => {
		const out = capTopProb([0.024, 0.96, 0.012, 0.004], 0.9);
		assert.closeTo(out[1]!, 0.9, 1e-12);
		assert.closeTo(
			out.reduce((a, b) => a + b, 0),
			1,
			1e-12,
		);
		assert.closeTo(out[0]! / out[2]!, 2, 1e-12);
		assert.isAbove(out[2]!, out[3]!);
	});
	test("a field under the cap is left alone", () => {
		const probs = [0.5, 0.3, 0.2];
		assert.strictEqual(capTopProb(probs, 0.9), probs);
	});
});

describe("winTotalOverProb", () => {
	test("line at the projection is ~50/50", () => {
		const p = winTotalOverProb({
			projectedWins: 41,
			line: 41,
			gamesTotal: 82,
			winProb: 0.5,
		});
		assert.ok(Math.abs(p - 0.5) < 1e-6);
	});
	test("a line below the projection is more likely to go over", () => {
		const p = winTotalOverProb({
			projectedWins: 55,
			line: 48.5,
			gamesTotal: 82,
			winProb: 0.67,
		});
		assert.ok(p > 0.5);
	});
});

describe("seriesWinProb", () => {
	test("a coin flip is 50/50 over any series", () => {
		assert.ok(Math.abs(seriesWinProb(0.5, 7) - 0.5) < 1e-9);
		assert.ok(Math.abs(seriesWinProb(0.5, 1) - 0.5) < 1e-9);
	});
	test("a best-of-1 equals the single-game probability", () => {
		assert.ok(Math.abs(seriesWinProb(0.62, 1) - 0.62) < 1e-9);
	});
	test("a series amplifies the favorite", () => {
		assert.ok(seriesWinProb(0.6, 7) > 0.6);
		assert.ok(seriesWinProb(0.7, 7) > 0.7);
		// Known value: a 60% team wins a best-of-7 about 71% of the time.
		assert.ok(Math.abs(seriesWinProb(0.6, 7) - 0.71) < 0.02);
	});
	test("stays a probability and is monotonic", () => {
		let prev = 0;
		for (let p = 0.05; p <= 0.95; p += 0.05) {
			const s = seriesWinProb(p, 7);
			assert.ok(s >= 0 && s <= 1);
			assert.ok(s >= prev);
			prev = s;
		}
	});
});

describe("mulberry32 / normalSample", () => {
	test("mulberry32 is deterministic per seed and stays in [0,1)", () => {
		const a = mulberry32(42);
		const b = mulberry32(42);
		for (let i = 0; i < 20; i++) {
			const x = a();
			const y = b();
			assert.strictEqual(x, y);
			assert.ok(x >= 0 && x < 1);
		}
	});
	test("different seeds diverge", () => {
		const a = mulberry32(1);
		const b = mulberry32(2);
		const seqA = Array.from({ length: 5 }, () => a());
		const seqB = Array.from({ length: 5 }, () => b());
		assert.notDeepEqual(seqA, seqB);
	});
	test("normalSample is roughly standard-normal over many draws", () => {
		const rand = mulberry32(7);
		const n = 20000;
		let sum = 0;
		let sumSq = 0;
		for (let i = 0; i < n; i++) {
			const x = normalSample(rand);
			sum += x;
			sumSq += x * x;
		}
		const mean = sum / n;
		const variance = sumSq / n - mean * mean;
		assert.ok(Math.abs(mean) < 0.05, `mean=${mean}`);
		assert.ok(Math.abs(variance - 1) < 0.1, `variance=${variance}`);
	});
});

describe("tierMembershipProbs", () => {
	test("each candidate's tier probabilities sum to at most 1 (rest is 'misses every tier')", () => {
		const probs = tierMembershipProbs([90, 80, 70, 60, 50, 40], [2, 2], {
			seed: 1,
		});
		for (const row of probs) {
			const total = row.reduce((a, b) => a + b, 0);
			assert.ok(total >= 0 && total <= 1 + 1e-9);
		}
	});
	test("every simulated world assigns each tier slot to exactly one candidate (probabilities sum across the field to the tier size)", () => {
		const scores = [90, 80, 70, 60, 50, 40];
		const tierSizes = [2, 2];
		const probs = tierMembershipProbs(scores, tierSizes, { seed: 3 });
		for (let tier = 0; tier < tierSizes.length; tier++) {
			const total = probs.reduce((sum, row) => sum + row[tier]!, 0);
			assert.ok(
				Math.abs(total - tierSizes[tier]!) < 1e-9,
				`tier ${tier} total=${total}`,
			);
		}
	});
	test("a dominant leader is heavily favored for the top tier, a bottom-dweller is not", () => {
		const probs = tierMembershipProbs([1000, 10, 9, 8, 7, 6], [1, 1, 1], {
			seed: 5,
			iterations: 4000,
		});
		assert.ok(probs[0]![0]! > 0.9, `leader P(tier1)=${probs[0]![0]}`);
		assert.ok(probs.at(-1)![0]! < 0.1, `last P(tier1)=${probs.at(-1)![0]}`);
	});
	test("a tight, bunched field is genuinely competitive (no one is a lock)", () => {
		const probs = tierMembershipProbs([61, 60, 59, 58], [1], {
			seed: 9,
			iterations: 4000,
		});
		// The nominal #1 should still lose the single spot a meaningful share of
		// the time in a near-tied field - noise is scaled to the field's own
		// spread, so tiny real gaps never collapse to a near-certain outcome.
		assert.ok(probs[0]![0]! < 0.95, `nominal leader P(tier1)=${probs[0]![0]}`);
	});
	test("deterministic per seed", () => {
		const a = tierMembershipProbs([50, 40, 30], [1, 1], { seed: 11 });
		const b = tierMembershipProbs([50, 40, 30], [1, 1], { seed: 11 });
		assert.deepStrictEqual(a, b);
	});
	test("a bigger noiseFactor makes the field more competitive (leader less certain)", () => {
		const scores = [100, 80, 60, 40];
		const low = tierMembershipProbs(scores, [1], {
			seed: 7,
			iterations: 4000,
			noiseFactor: 0.6,
		});
		const high = tierMembershipProbs(scores, [1], {
			seed: 7,
			iterations: 4000,
			noiseFactor: 1.4,
		});
		// More noise → the nominal leader wins the single spot less often.
		assert.ok(
			high[0]![0]! < low[0]![0]!,
			`high=${high[0]![0]} should be < low=${low[0]![0]}`,
		);
	});
	test("omitting noiseFactor matches the historical 0.6 default", () => {
		const scores = [90, 70, 55, 30];
		const withDefault = tierMembershipProbs(scores, [1, 1], { seed: 4 });
		const explicit = tierMembershipProbs(scores, [1, 1], {
			seed: 4,
			noiseFactor: 0.6,
		});
		assert.deepStrictEqual(withDefault, explicit);
	});
	test("empty field or no tiers returns all zeros, one row per candidate", () => {
		assert.deepStrictEqual(tierMembershipProbs([], [1, 1]), []);
		const probs = tierMembershipProbs([10, 20], []);
		assert.deepStrictEqual(probs, [[], []]);
	});
});

describe("awardProbsFromScores", () => {
	test("sums to 1, favorite leads, long shots non-zero", () => {
		const probs = awardProbsFromScores([100, 80, 70, 40, 20]);
		assert.ok(Math.abs(sum(probs) - 1) < 1e-9);
		assert.ok(probs[0]! > probs[1]!);
		assert.ok(probs.at(-1)! > 0);
	});
	test("works as a pure rank model with a descending series", () => {
		const probs = awardProbsFromScores([5, 4, 3, 2, 1]);
		assert.ok(probs[0]! > probs[4]!);
		assert.ok(Math.abs(sum(probs) - 1) < 1e-9);
	});
});

describe("overProbFromSigma", () => {
	test("at the mean it's a coin flip", () => {
		assert.ok(Math.abs(overProbFromSigma(20, 20, 4) - 0.5) < 1e-6);
	});
	test("a lower line is more likely to go over; a higher line less likely", () => {
		assert.ok(overProbFromSigma(20, 15, 4) > 0.5);
		assert.ok(overProbFromSigma(20, 25, 4) < 0.5);
	});
	test("a tighter sigma makes the same line's probability more extreme", () => {
		const wide = overProbFromSigma(20, 25, 8);
		const tight = overProbFromSigma(20, 25, 2);
		assert.ok(tight < wide, `tight=${tight} wide=${wide}`);
	});
	test("overProb(expectedTotal, line) matches its own 9%-of-mean sigma", () => {
		const direct = overProb(220, 220);
		const viaSigma = overProbFromSigma(220, 220, 220 * 0.09);
		assert.ok(Math.abs(direct - viaSigma) < 1e-9);
	});
});

describe("combineIndependentSigmas", () => {
	test("combines via sqrt of sum of squares (never exceeds the naive sum)", () => {
		const combined = combineIndependentSigmas([3, 4]);
		assert.ok(Math.abs(combined - 5) < 1e-9); // 3-4-5 triangle
		assert.ok(combined < 3 + 4);
	});
	test("a single sigma is unchanged", () => {
		assert.ok(Math.abs(combineIndependentSigmas([7]) - 7) < 1e-9);
	});
	test("empty input is 0", () => {
		assert.strictEqual(combineIndependentSigmas([]), 0);
	});
});

describe("probNear", () => {
	test("an even matchup (mean 0) has the highest near-zero density", () => {
		const even = probNear(0, 13, 2);
		const lopsided = probNear(20, 13, 2);
		assert.ok(even > lopsided, `even=${even} lopsided=${lopsided}`);
	});
	test("a wider band always contains at least as much probability", () => {
		const narrow = probNear(0, 13, 1);
		const wide = probNear(0, 13, 5);
		assert.ok(wide > narrow);
	});
	test("stays a valid probability", () => {
		for (const mean of [-30, -5, 0, 5, 30]) {
			const p = probNear(mean, 13, 2);
			assert.ok(p >= 0 && p <= 1, `mean=${mean} p=${p}`);
		}
	});
});

describe("milestoneProb", () => {
	test("a player projected well above the threshold in every category is a near-lock for the double-double", () => {
		const cats = [
			{ mean: 25, sigma: 5 },
			{ mean: 12, sigma: 3 },
			{ mean: 11, sigma: 3 },
			{ mean: 1.5, sigma: 1 },
			{ mean: 0.8, sigma: 0.6 },
		];
		const p = milestoneProb(cats, 10, 2, { seed: 1 });
		assert.ok(p > 0.85, `p=${p}`);
	});
	test("a player nowhere near the threshold in any category is a near-zero for the double-double", () => {
		const cats = [
			{ mean: 8, sigma: 3 },
			{ mean: 2, sigma: 1.2 },
			{ mean: 3, sigma: 1.2 },
			{ mean: 0.5, sigma: 0.6 },
			{ mean: 0.3, sigma: 0.6 },
		];
		const p = milestoneProb(cats, 10, 2, { seed: 1 });
		assert.ok(p < 0.1, `p=${p}`);
	});
	test("triple-double (need 3) is always <= double-double (need 2) probability for the same player", () => {
		const cats = [
			{ mean: 18, sigma: 5 },
			{ mean: 10, sigma: 3 },
			{ mean: 9, sigma: 3 },
			{ mean: 1.5, sigma: 1 },
			{ mean: 1, sigma: 0.8 },
		];
		const dd = milestoneProb(cats, 10, 2, { seed: 2 });
		const td = milestoneProb(cats, 10, 3, { seed: 2 });
		assert.ok(td <= dd, `dd=${dd} td=${td}`);
	});
	test("needing more categories than exist is impossible", () => {
		const cats = [{ mean: 20, sigma: 3 }];
		assert.strictEqual(milestoneProb(cats, 10, 2, { seed: 1 }), 0);
	});
	test("deterministic per seed", () => {
		const cats = [
			{ mean: 15, sigma: 4 },
			{ mean: 8, sigma: 2 },
		];
		const a = milestoneProb(cats, 10, 2, { seed: 9 });
		const b = milestoneProb(cats, 10, 2, { seed: 9 });
		assert.strictEqual(a, b);
	});
});

describe("pricing off simulated games", () => {
	// A stand-in for the sim's output: a stable, lumpy, integer-valued set of
	// box-score lines rather than draws from a curve.
	const samples = (mean: number, spread: number, n = 400) => {
		const rand = mulberry32(42);
		return Array.from({ length: n }, () =>
			Math.max(0, Math.round(mean + normalSample(rand) * spread)),
		);
	};

	test("mean and standard deviation come back out", () => {
		const xs = samples(24, 8);
		assert.ok(Math.abs(sampleMean(xs) - 24) < 1);
		assert.ok(Math.abs(sampleStdDev(xs) - 8) < 1);
		assert.strictEqual(sampleMean([]), 0);
		assert.strictEqual(sampleStdDev([5]), 0);
	});

	test("a line at the mean is close to a coin flip", () => {
		const xs = samples(24, 8);
		const line = toHalfPointLine(sampleMean(xs));
		const p = smoothedOverProb(xs, line);
		assert.ok(Math.abs(p - 0.5) < 0.06, `over at ${p}`);
	});

	test("the odds move the right way as the line moves", () => {
		const xs = samples(24, 8);
		assert.ok(smoothedOverProb(xs, 14.5) > smoothedOverProb(xs, 24.5));
		assert.ok(smoothedOverProb(xs, 24.5) > smoothedOverProb(xs, 34.5));
		assert.ok(smoothedOverProb(xs, 200.5) < 0.01);
		assert.ok(smoothedOverProb(xs, -0.5) > 0.99);
	});

	// The point of smoothing: with whole-number box scores the raw empirical CDF
	// steps a chunk at a time, so two lines a hair apart can price very
	// differently for no reason a bettor would recognize.
	test("smoothing tracks the samples without stepping", () => {
		const xs = samples(6, 2);
		const empirical = (line: number) =>
			xs.filter((x) => x > line).length / xs.length;
		for (const line of [3.5, 5.5, 6.5, 7.5, 9.5]) {
			assert.ok(
				Math.abs(smoothedOverProb(xs, line) - empirical(line)) < 0.06,
				`line ${line}: ${smoothedOverProb(xs, line)} vs ${empirical(line)}`,
			);
		}
	});

	test("degenerate sample sets don't produce nonsense", () => {
		assert.strictEqual(smoothedOverProb([], 10.5), 0.5);
		assert.strictEqual(smoothedOverProb([4, 4, 4], 3.5), 1);
		assert.strictEqual(smoothedOverProb([4, 4, 4], 4.5), 0);
	});

	test("something that never happened is unlikely, not impossible", () => {
		// A triple-double that didn't turn up in 500 simulated games is a longshot,
		// not a market the house should refuse to lose.
		const never = eventProb(0, 500);
		assert.ok(never > 0 && never < 0.005, `${never}`);
		// And something that always happened is not a certainty either.
		assert.ok(eventProb(500, 500) < 1);
		assert.ok(Math.abs(eventProb(250, 500) - 0.5) < 0.01);
		assert.strictEqual(eventProb(0, 0), 0.5);
	});
});

describe("betterSeedHome", () => {
	const pattern = (bestOf: number) =>
		Array.from({ length: bestOf }, (_, g) => betterSeedHome(bestOf, g));

	test("best-of-7 is the 2-2-1-1-1 the schedule actually plays", () => {
		assert.deepStrictEqual(pattern(7), [
			true,
			true,
			false,
			false,
			true,
			false,
			true,
		]);
	});

	test("best-of-5 and best-of-3 and a single game", () => {
		assert.deepStrictEqual(pattern(5), [true, true, false, false, true]);
		assert.deepStrictEqual(pattern(3), [true, false, true]);
		assert.deepStrictEqual(pattern(1), [true]);
	});

	test("the better seed always hosts a potential last game", () => {
		for (const bestOf of [1, 3, 5, 7, 9, 11]) {
			assert.strictEqual(betterSeedHome(bestOf, bestOf - 1), true);
		}
	});
});

describe("mcShade", () => {
	test("adds two standard errors of the estimate", () => {
		const shaded = mcShade(0.5, 4000);
		assert.ok(Math.abs(shaded - (0.5 + 2 * Math.sqrt(0.25 / 4000))) < 1e-12);
	});

	test("a closed-form probability is not shaded", () => {
		assert.strictEqual(mcShade(0.3, Infinity), 0.3);
	});

	test("an impossible outcome stays impossible", () => {
		assert.strictEqual(mcShade(0, 4000), 0);
	});
});

describe("marginToWinProb with a custom sigma", () => {
	test("defaults to MARGIN_SIGMA", () => {
		assert.strictEqual(marginToWinProb(6), marginToWinProb(6, MARGIN_SIGMA));
	});

	test("noisier games pull the favorite toward a coin flip", () => {
		const short = marginToWinProb(6, 26);
		const normal = marginToWinProb(6, 13);
		assert.ok(short > 0.5 && short < normal);
	});
});

describe("the shape of a final margin", () => {
	test("is a distribution with no ties and the 7-8 point pile-up", () => {
		const d = marginDistribution(2);
		let sum = 0;
		for (let k = d.from; k <= d.to; k++) {
			sum += d.probOf(k);
		}
		assert.closeTo(sum, 1, 1e-9);
		assert.strictEqual(d.probOf(0), 0);
		// A 7 is far likelier than a 6 or a 9, a 1 rarer than a 3.
		assert.ok(d.probOf(7) > 1.5 * d.probOf(6));
		assert.ok(d.probOf(7) > 1.5 * d.probOf(9));
		assert.ok(d.probOf(1) < d.probOf(3));
	});

	test("a small favourite covers more often than half, a big one less", () => {
		// The audit's finding, which a flat normal curve priced at 50/50.
		assert.ok(probIgnoringPush(coverProbs(2.5, -2.5)) > 0.52);
		assert.ok(probIgnoringPush(coverProbs(8.5, -8.5)) < 0.495);
		assert.ok(probIgnoringPush(coverProbs(13.5, -13.5)) < 0.49);
	});

	test("a whole-number line can push; a half-point one cannot", () => {
		assert.ok(coverProbs(7, -7).push > 0.05);
		assert.strictEqual(coverProbs(7, -6.5).push, 0);
		const { win, push, lose } = coverProbs(3, -3);
		assert.closeTo(win + push + lose, 1, 1e-9);
	});

	test("the two sides of a line are mirror images", () => {
		const home = coverProbs(4, -4.5);
		const away = coverProbs(-4, 4.5);
		assert.closeTo(home.win, away.lose, 1e-9);
	});
});

describe("game totals before the season says much", () => {
	test("start from last season's average, which fades as games arrive", () => {
		const prior = totalsPrior(210);
		assert.strictEqual(leagueAvgGameTotal([], prior), 210);
		// One night of 15 high-scoring games barely moves it...
		const night = Array.from({ length: 30 }, () => ({
			gp: 1,
			pts: 115,
			oppPts: 115,
		}));
		const early = leagueAvgGameTotal(night, prior);
		assert.ok(early > 210 && early < 213, `${early}`);
		// ...a season of them does.
		const season = night.map((r) => ({ ...r, gp: 60 }));
		assert.ok(leagueAvgGameTotal(season, prior) > 225);
	});

	test("with no last season, the default is a weak guess", () => {
		const prior = totalsPrior(undefined);
		const night = Array.from({ length: 30 }, () => ({
			gp: 1,
			pts: 106,
			oppPts: 106,
		}));
		// One night of 212s takes the 215 default half the way there.
		assert.closeTo(leagueAvgGameTotal(night, prior), 213.5, 1e-9);
	});

	test("a team's scoring is trusted by how many games it rests on", () => {
		// 8 games used to be full trust; now it is a fifth of the way.
		const r = regressedScoring(120, 8, 210)!;
		assert.closeTo(r, 105 + 15 * (8 / 40), 1e-9);
	});
});

describe("postedSpread", () => {
	test("and back: the margin of a line posts that line", () => {
		for (let margin = -25; margin <= 25; margin += 0.5) {
			const line = postedSpread(margin);
			assert.strictEqual(postedSpread(marginOfSpread(line)), line);
			assert.closeTo(marginOfSpread(line), margin, 0.5);
		}
	});

	test("each side of the posted line covers about half the time", () => {
		for (let margin = -18; margin <= 18; margin += 0.37) {
			const line = postedSpread(margin);
			assert.strictEqual(line * 2, Math.round(line * 2), `${margin}`);
			const p = probIgnoringPush(coverProbs(margin, -line));
			// No half point off it is nearer the coin flip.
			for (const other of [line - 0.5, line + 0.5]) {
				const q = probIgnoringPush(coverProbs(margin, -other));
				assert.isAtMost(Math.abs(p - 0.5), Math.abs(q - 0.5) + 1e-9);
			}
			assert.isBelow(Math.abs(p - 0.5), 0.03, `${margin} -> ${line}`);
		}
	});

	test("the rounded margin is not the coin flip: a 6-point favourite", () => {
		// Posted at the rounded margin, the favourite covers well over half.
		const atMean = probIgnoringPush(coverProbs(6, -6));
		const posted = probIgnoringPush(coverProbs(6, -postedSpread(6)));
		assert.isBelow(Math.abs(posted - 0.5), Math.abs(atMean - 0.5));
	});
});
