import { bySport } from "./sportFunctions.ts";

// The pure probability models behind the sportsbook's live lines. Kept
// data-free and deterministic so they can be unit-tested and reused by the
// worker odds engine. Turning these probabilities into displayed American
// prices (with the house vig) is done in common/sportsbook.ts.

// Small deterministic PRNG (mulberry32) and a standard-normal sampler built on
// it (Box-Muller). Shared by every Monte Carlo model in the sportsbook
// (season/playoff futures in sportsbookFutures.ts, tier-membership odds
// below) so they all get the same reproducible-per-seed behavior from one
// place.
export const mulberry32 = (seed: number) => {
	let s = seed | 0;
	return () => {
		s = (s + 0x6d2b79f5) | 0;
		let t = Math.imul(s ^ (s >>> 15), 1 | s);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

export const normalSample = (rand: () => number): number => {
	const u = Math.max(1e-12, 1 - rand());
	const v = rand();
	return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
};

// Standard normal CDF via a numerical erf approximation (Abramowitz & Stegun
// 7.1.26). Good to ~1e-7, plenty for odds.
export const normalCdf = (z: number): number => {
	const sign = z < 0 ? -1 : 1;
	const x = Math.abs(z) / Math.SQRT2;
	const t = 1 / (1 + 0.3275911 * x);
	const y =
		1 -
		((((1.061405429 * t - 1.453152027) * t + 1.421413741) * t - 0.284496736) *
			t +
			0.254829592) *
			t *
			Math.exp(-x * x);
	return 0.5 * (1 + sign * y);
};

// Typical standard deviation of a game's final margin, per sport. Converts an
// expected point margin (from getGameSpread) into a win probability: a team
// favored by `margin` wins with probability Phi(margin / sigma). Exported so
// other margin-distribution models (e.g. the "does this game go to overtime"
// prop in getGameProps.ts) use the exact same spread rather than a
// second, potentially-inconsistent guess.
//
// The basketball 13 is measured against the engine itself, not styled after
// the NBA: on two real leagues' rosters (104,400 games, spreadCalibration
// .test.ts) the within-matchup margin sigma came out 13.09 and 13.10, and it
// is flat across spread sizes (13.0-13.8 from pick'em to 20+ blowouts), so one
// number really does describe every game. At the default game length - scale
// by Math.sqrt(gameLengthFactor(...)) for anything else.
export const MARGIN_SIGMA = bySport({
	basketball: 13,
	football: 14.5,
	baseball: 4.4,
	hockey: 3.1,
});

// Cap on how big a sustained margin the LEGACY (non-basketball) futures rating
// will claim. Real-league intuition - the best point differential in NBA
// history is about +12 a night because real teams rest starters and coast -
// applied via tanh, which passes ordinary margins through almost untouched
// (+5 stays +4.9) while pulling the tail in (+21 becomes +10.5).
//
// The basketball futures rating does NOT use this anymore, deliberately: the
// engine was measured (real rosters, 100k+ sims) and its margins are LINEAR in
// the rating gap out beyond +35 - simulated teams never coast - so capping the
// book's number at 9 while the engine keeps producing +15 made every
// juggernaut future free money for anyone who could count. The book's job is
// to price the engine, not the NBA.
export const MAX_SUSTAINED_MARGIN = 9;

export const softCapMargin = (
	margin: number,
	limit = MAX_SUSTAINED_MARGIN,
): number => limit * Math.tanh(margin / limit);

// Win probability for a team expected to win by `expectedMargin` points
// (negative if the underdog). Clamped away from 0/1. Pass `sigma` when the
// league's game length differs from the default: margins scale linearly with
// minutes but noise only with the square root, so sigma is
// MARGIN_SIGMA * Math.sqrt(gameLengthFactor).
export const marginToWinProb = (
	expectedMargin: number,
	sigma: number = MARGIN_SIGMA,
): number => {
	const p = normalCdf(expectedMargin / Math.max(1e-6, sigma));
	return Math.min(0.995, Math.max(0.005, p));
};

// THE SHAPE OF A BASKETBALL GAME'S FINAL MARGIN. A normal curve gets the
// average right and the shape wrong, and a spread bet is decided by the shape.
// The engine's trailing team fouls on purpose when it is down 1 to 6 in the
// last 27 seconds (GameSim.basketball shouldIntentionalFoul), so close games
// are pushed out of the 1-6 band and pile up just past it: across 61,500 regular-season
// games of the owner's league settings, 9% of all games ended 7 apart and
// 6.8% 8 apart, against about 4.5% for their neighbours, and a 1-point game
// is rarer than a 3-point one. Priced on a plain normal curve, a 2.5-point
// favourite covered 53% of the time (a bettor's edge at -110) and a 7.5-point
// favourite 49%.
//
// So the book prices a basketball line off a normal curve reshaped by how
// often each final margin actually happens: the chance of a margin of k is
// proportional to phi((k - SHRINK * mean) / sigma) times the weight below for
// |k|, and 0 for a tie. Fitted by maximum likelihood (all 50 seasons of the
// audit, linesAudit.test.ts) and checked on seasons it was not fitted on:
// predicted cover rates by line sit within sampling noise of the actual ones.
// SHRINK is what the same fit found the quoted margin is worth - a forecast
// that leans slightly too far, the usual price of an estimate.
export const BASKETBALL_MARGIN_KEY_WEIGHTS = [
	0.633, 0.84, 1.051, 0.936, 0.98, 0.87, 1.905, 1.483, 1.018, 1.051, 0.965,
	0.978, 0.968, 1.003, 0.946, 1.021,
];
export const BASKETBALL_MARGIN_SHRINK = 0.96;
export const BASKETBALL_MARGIN_KEY_SIGMA = 13.1;

// The chance of each whole-number final margin (home minus away) for a game
// expected to finish `mean` apart, basketball. `sigma` scales with game length
// like MARGIN_SIGMA does (the fouling band does not: it is in points).
export const marginDistribution = (
	mean: number,
	sigma: number = BASKETBALL_MARGIN_KEY_SIGMA,
): { probOf: (k: number) => number; from: number; to: number } => {
	const center = BASKETBALL_MARGIN_SHRINK * mean;
	const reach = Math.ceil(6 * sigma) + 1;
	const from = Math.floor(center) - reach;
	const to = Math.ceil(center) + reach;
	const weights: number[] = [];
	let sum = 0;
	for (let k = from; k <= to; k++) {
		const z = (k - center) / sigma;
		const a = Math.abs(k);
		const w =
			k === 0
				? 0
				: Math.exp(-0.5 * z * z) * (BASKETBALL_MARGIN_KEY_WEIGHTS[a - 1] ?? 1);
		weights.push(w);
		sum += w;
	}
	return {
		probOf: (k: number) =>
			k < from || k > to ? 0 : (weights[k - from] ?? 0) / sum,
		from,
		to,
	};
};

// Win, push and lose chances for a side that wins when (its margin + line)
// is positive - a moneyline is line 0. `margin` is that side's expected margin.
export const coverProbs = (
	margin: number,
	line: number,
	sigma?: number,
): { win: number; push: number; lose: number } => {
	const dist = marginDistribution(margin, sigma);
	let win = 0;
	let push = 0;
	for (let k = dist.from; k <= dist.to; k++) {
		const v = k + line;
		if (v > 0) {
			win += dist.probOf(k);
		} else if (v === 0) {
			push += dist.probOf(k);
		}
	}
	return { win, push, lose: Math.max(0, 1 - win - push) };
};

// A side's fair probability once a push (stake back) is set aside - what its
// price is set from. A bet paying d per unit breaks even when
// win * (d - 1) = lose, i.e. at a probability of win / (win + lose).
export const probIgnoringPush = ({
	win,
	lose,
}: {
	win: number;
	lose: number;
}): number => (win + lose > 0 ? win / (win + lose) : 0.5);

// THE POSTED SPREAD: the half-point line each side covers about half the
// time, which is what a book hangs -110 on both sides of. Basketball's real
// margins are not a bell curve (marginDistribution: the engine's finals sit
// a little nearer zero than the expected margin, and bunch at the key
// numbers), so the rounded expected margin is not that line - posted there,
// a 6-point favourite covered 55% and had to be juiced -125/+105. The line
// is the home side's margin, as getGameSpread gives it (home favoured by it).
// Every place a spread is shown or stored reads it from here.
export const postedSpread = (margin: number, sigma?: number): number => {
	const rounded = Math.round(margin * 2) / 2;
	if (__SPORT !== "basketball") {
		return rounded + 0;
	}
	// Home's final margins, once; then each candidate line's split of them.
	const dist = marginDistribution(margin, sigma);
	const coinFlipOff = (line: number) => {
		let win = 0;
		let lose = 0;
		for (let k = dist.from; k <= dist.to; k++) {
			if (k > line) {
				win += dist.probOf(k);
			} else if (k < line) {
				lose += dist.probOf(k);
			}
		}
		return Math.abs(probIgnoringPush({ win, lose }) - 0.5);
	};
	let best = rounded;
	let bestOff = coinFlipOff(rounded);
	for (let step = 1; step <= 6; step++) {
		for (const line of [rounded - step / 2, rounded + step / 2]) {
			const off = coinFlipOff(line);
			if (off < bestOff - 1e-9) {
				best = line;
				bestOff = off;
			}
		}
	}
	return best + 0;
};

// And back: the expected margin whose coin-flip line this is.
const marginsOfSpreads = new Map<number, number>();
export const marginOfSpread = (line: number): number =>
	__SPORT === "basketball"
		? marginsOfSpreads.getOrInsertComputed(line, () => {
				let [low, high] = [line - 8, line + 8];
				for (let i = 0; i < 12; i++) {
					const margin = (low + high) / 2;
					if (probIgnoringPush(coverProbs(margin, -line)) < 0.5) {
						low = margin;
					} else {
						high = margin;
					}
				}
				return (low + high) / 2;
			})
		: line;

// Which game of a playoff series the better seed hosts, 0-indexed - the exact
// scheduling rule the engine uses (worker/core/season/newSchedulePlayoffsDay.ts
// imports THIS function, so the book and the schedule can never disagree).
// Best-of-7 comes out H,H,A,A,H,A,H - the standard 2-2-1-1-1.
export const betterSeedHome = (
	numGamesPlayoffSeries: number,
	gameNum: number,
): boolean => {
	// For series lengths like 3, 7, 11, 15, etc., special case last 3 games to
	// ensure the home team always gets the last game
	const needsSpecialEnding = (numGamesPlayoffSeries + 1) % 4 === 0;

	if (needsSpecialEnding) {
		// Special case for last 3 games
		if (gameNum >= numGamesPlayoffSeries - 3) {
			return (
				gameNum === numGamesPlayoffSeries - 3 ||
				gameNum === numGamesPlayoffSeries - 1
			);
		}
	}

	const num = Math.floor(gameNum / 2);
	return num % 2 === 0;
};

// Expected total points for a game from each team's GENUINE season scoring
// (points scored and allowed per game). Additive matchup model - the standard
// bookmaker approach: a side's expected score is its own offense plus how much
// the opponent's defense gives up relative to league average, so a great
// offense meeting a bad defense projects high instead of being averaged down.
// Falls back to the league-average total when a team has no data yet.
export const expectedGameTotal = ({
	homeFor,
	homeAgainst,
	awayFor,
	awayAgainst,
	leagueAvgTotal,
}: {
	homeFor?: number;
	homeAgainst?: number;
	awayFor?: number;
	awayAgainst?: number;
	leagueAvgTotal: number;
}): number => {
	const halfLeague = leagueAvgTotal / 2;
	const homePts =
		(homeFor ?? halfLeague) + (awayAgainst ?? halfLeague) - halfLeague;
	const awayPts =
		(awayFor ?? halfLeague) + (homeAgainst ?? halfLeague) - halfLeague;
	return homePts + awayPts;
};

// A game total when nobody in the league has played yet and there is no
// season before this one to go on. At the default game length - scale by
// gameLengthFactor for anything else. (Basketball's: the owner's league
// settings averaged 212.9 a game over 50 audited seasons, season to season
// within 1.4; the old 220 opened every league's first night 7 points high.)
export const DEFAULT_GAME_TOTAL = bySport({
	basketball: 215,
	football: 45,
	baseball: 9,
	hockey: 6,
});

// A team's regular-season scoring, per game: what a game total is set from.
export type ScoringRate = { gp: number; pts: number; oppPts: number };

// What the league's game total is before this season's games say anything,
// and how many games that guess is worth. Last season's league average is a
// good guess - basketball's moved by 1.4 a game season to season, while the
// first night's fifteen games carry nearly 5 of noise - so it is worth 150
// games: it still leads the number through the first ten days and fades out
// over the first month. The sport's default is a weak guess, worth a single
// night. (Other sports keep their old rule: the season's own average the
// moment it has one.)
export type TotalsPrior = { total: number; games: number };
export const totalsPrior = (
	lastSeasonAvg: number | undefined,
	lengthFactor = 1,
): TotalsPrior => {
	const known = lastSeasonAvg !== undefined && Number.isFinite(lastSeasonAvg);
	return {
		total: known ? lastSeasonAvg : DEFAULT_GAME_TOTAL * lengthFactor,
		games: __SPORT === "basketball" ? (known ? 150 : 15) : 0,
	};
};

// The league's average game total (both teams), from every team's per-game
// scoring and the prior above - teams yet to play left out. A bare number is
// a prior worth nothing (used only when nobody has played).
export const leagueAvgGameTotal = (
	rates: Iterable<ScoringRate>,
	prior: number | TotalsPrior,
): number => {
	const p = typeof prior === "number" ? { total: prior, games: 0 } : prior;
	let points = 0;
	let teamGames = 0;
	for (const s of rates) {
		if (s.gp > 0) {
			points += s.pts * s.gp;
			teamGames += s.gp;
		}
	}
	const games = teamGames / 2;
	return games + p.games > 0
		? (p.total * p.games + points) / (games + p.games)
		: p.total;
};

// A team's per-game rate pulled toward the league mean by how little of the
// season it rests on. Basketball: a Bayesian weight of gp / (gp + 32), the
// size that predicted the audit's game totals best (from 8 to 48 tried; 24-48
// all within a hair). It used to trust a team fully after 8 games, which let
// one hot fortnight move a total by four points. Undefined for a team yet to
// play.
export const TEAM_SCORING_PRIOR_GAMES = 32;
export const regressedScoring = (
	perGame: number,
	gp: number,
	leagueAvgTotal: number,
): number | undefined => {
	if (gp <= 0) {
		return undefined;
	}
	const halfLeague = leagueAvgTotal / 2;
	const w =
		__SPORT === "basketball"
			? gp / (gp + TEAM_SCORING_PRIOR_GAMES)
			: Math.min(1, gp / 8);
	return halfLeague + (perGame - halfLeague) * w;
};

// The expected total of one game from the two teams' scoring rates - the
// number the sportsbook's over/under is set from (see gameLines.ts).
// `factor`: the playoff adjustment, where it applies.
export const expectedTotalFromRates = ({
	home,
	away,
	leagueAvgTotal,
	factor = 1,
}: {
	home: ScoringRate;
	away: ScoringRate;
	leagueAvgTotal: number;
	factor?: number;
}): number =>
	factor *
	expectedGameTotal({
		homeFor: regressedScoring(home.pts, home.gp, leagueAvgTotal),
		homeAgainst: regressedScoring(home.oppPts, home.gp, leagueAvgTotal),
		awayFor: regressedScoring(away.pts, away.gp, leagueAvgTotal),
		awayAgainst: regressedScoring(away.oppPts, away.gp, leagueAvgTotal),
		leagueAvgTotal,
	});

// Probability a Normal(mean, sigma) draw lands over `line`. The general form
// behind every over/under in the sportsbook - overProb below is just this
// with a whole-game-total-specific sigma baked in; player/team prop lines
// (getGameProps.ts) need their OWN calibrated sigma per stat (a player's
// rebounds and a whole game's combined point total do not share one spread
// model), so they call this directly instead.
export const overProbFromSigma = (
	mean: number,
	line: number,
	sigma: number,
): number => 1 - normalCdf((line - mean) / Math.max(1e-6, sigma));

// Probability the actual total lands OVER a line, given the expected total.
// Uses a normal model whose spread scales with the total (more points → more
// variance). Symmetric around expected === line. The 8.5% is measured, not
// styled: on two real leagues' rosters (104,400 engine games) the total's
// within-matchup sigma came out 8.49% and 8.54% of the mean total.
export const overProb = (expectedTotal: number, line: number): number =>
	overProbFromSigma(expectedTotal, line, Math.max(1, expectedTotal * 0.085));

// The house never extends the benefit of Monte Carlo doubt: a simulated
// probability is priced at its upper confidence edge (two standard errors of
// Binomial(n, p)) before the vig goes on. The boards are deterministic per
// league state, so a longshot whose 4000-iteration estimate happened to land
// a couple of sigma low would otherwise sit there as the one +EV row on an
// otherwise-vigged board until something simmed. Costs a favorite about a
// point of implied probability; closes the tail completely.
export const mcShade = (p: number, iterations: number): number =>
	p + 2 * Math.sqrt(Math.max(0, p * (1 - p)) / Math.max(1, iterations));

// A half-point line placed right at a projection, so an over/under sits near a
// coin flip (the vig is what makes the house edge). e.g. 47.3 → 47.5.
export const toHalfPointLine = (projection: number): number =>
	Math.round(projection - 0.5) + 0.5;

// n-choose-k, for the series-win formula below (small n, no overflow concern).
const choose = (n: number, k: number): number => {
	if (k < 0 || k > n) {
		return 0;
	}
	let r = 1;
	for (let i = 0; i < k; i++) {
		r = (r * (n - i)) / (i + 1);
	}
	return r;
};

// Probability of winning a best-of-`bestOf` series given a per-game win
// probability. A series amplifies the favorite (0.6/game → ~0.71 in a best-of-7),
// which is why a strong team's title odds shouldn't be a naive per-game number.
export const seriesWinProb = (pGame: number, bestOf = 7): number => {
	const p = Math.min(0.999, Math.max(0.001, pGame));
	const winsNeeded = Math.ceil(bestOf / 2);
	let prob = 0;
	// Win the deciding game after conceding `losses` of the prior games.
	for (let losses = 0; losses < winsNeeded; losses++) {
		prob +=
			choose(winsNeeded - 1 + losses, losses) *
			p ** winsNeeded *
			(1 - p) ** losses;
	}
	return prob;
};

// Convert a set of team "strengths" into probabilities via a tempered softmax.
// Higher `power` concentrates probability on the strongest; used for
// championship / conference / division futures and (with a season-progress-
// scaled power) the single-winner award races. Returns probs in input order,
// summing to 1.
export const strengthProbs = (strengths: number[], power: number): number[] => {
	if (strengths.length === 0) {
		return [];
	}
	const mean = strengths.reduce((a, b) => a + b, 0) / strengths.length;
	const sd =
		Math.sqrt(
			strengths.reduce((a, b) => a + (b - mean) ** 2, 0) / strengths.length,
		) || 1;
	const weights = strengths.map((s) => Math.exp((power * (s - mean)) / sd));
	const sum = weights.reduce((a, b) => a + b, 0);
	return weights.map((w) => w / sum);
};

// A field's chances with no one past `max`: the favourite's excess shared
// out among the rest in proportion to their own.
export const capTopProb = (probs: number[], max: number): number[] => {
	let top = 0;
	for (const [i, p] of probs.entries()) {
		if (p > probs[top]!) {
			top = i;
		}
	}
	const excess = (probs[top] ?? 0) - max;
	const rest = probs.reduce((s, p, i) => (i === top ? s : s + p), 0);
	if (excess <= 0 || rest <= 0) {
		return probs;
	}
	return probs.map((p, i) => (i === top ? max : p + (p / rest) * excess));
};

// Probability a team's season win total lands OVER a line, from its projected
// final wins and per-game win probability (season-long normal approximation).
export const winTotalOverProb = ({
	projectedWins,
	line,
	gamesTotal,
	winProb,
}: {
	projectedWins: number;
	line: number;
	gamesTotal: number;
	winProb: number;
}): number => {
	// Wins ~ Normal(projectedWins, sqrt(n p (1-p))) by the CLT over the season.
	const variance = Math.max(1, gamesTotal * winProb * (1 - winProb));
	const sigma = Math.sqrt(variance);
	// Continuity correction: a half-point line sits between integers.
	return 1 - normalCdf((line - projectedWins) / sigma);
};

// Award (MVP, etc.) probabilities from an ORDERED list of candidate "scores"
// (best first). A softened, normalized power of each score, with a floor so the
// tail still has non-zero (long-shot) odds. When scores are unavailable, pass a
// descending synthetic series (e.g. n, n-1, …) to price purely by rank.
export const awardProbsFromScores = (
	scoresBestFirst: number[],
	power = 3,
): number[] => {
	if (scoresBestFirst.length === 0) {
		return [];
	}
	const min = Math.min(...scoresBestFirst);
	const max = Math.max(...scoresBestFirst);
	const range = max - min || 1;
	// Normalize to 0..1, raise to a power to reward the leaders, add a small
	// floor so nobody is exactly 0.
	const weights = scoresBestFirst.map((s) => {
		const norm = (s - min) / range;
		return 0.02 + norm ** power;
	});
	const sum = weights.reduce((a, b) => a + b, 0);
	return weights.map((w) => w / sum);
};

// Probability each candidate ends up in each size-bounded TIER of a ranking,
// e.g. All-League 1st/2nd/3rd Team (5 players apiece) or an All-Rookie Team
// (one tier of 5) - a "will player X make team Y" market, as opposed to the
// single-winner races above. A seeded Monte Carlo: each simulated world jitters
// every candidate's real-formula score with normal noise (scaled to the
// field's own spread, so a blowout-strong field still occasionally upsets and
// a bunched field is genuinely competitive), re-ranks, and tallies which tier
// (if any) each candidate's rank lands in. `scores` need not be pre-sorted -
// ranking happens internally - and the result is returned in the SAME order as
// `scores`, one probability per tier per candidate.
export const tierMembershipProbs = (
	scores: number[],
	tierSizes: number[],
	{
		iterations = 4000,
		seed = 1,
		noiseFactor = 0.6,
	}: { iterations?: number; seed?: number; noiseFactor?: number } = {},
): number[][] => {
	const n = scores.length;
	const numTiers = tierSizes.length;
	if (n === 0 || numTiers === 0) {
		return scores.map(() => tierSizes.map(() => 0));
	}

	const mean = scores.reduce((a, b) => a + b, 0) / n;
	const sd =
		Math.sqrt(scores.reduce((a, b) => a + (b - mean) ** 2, 0) / n) || 1;
	// A bigger factor jitters scores more, so the field is more competitive (used
	// to widen odds early in a season, when scores mean less). Defaults to the
	// long-standing 0.6.
	const noiseScale = sd * noiseFactor;

	const cutoffs: number[] = [];
	{
		let acc = 0;
		for (const size of tierSizes) {
			acc += size;
			cutoffs.push(acc);
		}
	}

	const rand = mulberry32(seed);
	const counts: number[][] = scores.map(() => tierSizes.map(() => 0));
	const indices = scores.map((_, i) => i);

	for (let iter = 0; iter < iterations; iter++) {
		const noised = scores.map((s) => s + normalSample(rand) * noiseScale);
		const order = [...indices].sort((a, b) => noised[b]! - noised[a]!);
		for (const [rank, idx] of order.entries()) {
			for (let tier = 0; tier < numTiers; tier++) {
				const lo = tier === 0 ? 0 : cutoffs[tier - 1]!;
				const hi = cutoffs[tier]!;
				if (rank >= lo && rank < hi) {
					counts[idx]![tier]! += 1;
					break;
				}
				if (rank < lo) {
					break;
				}
			}
		}
	}

	return counts.map((row) => row.map((c) => c / iterations));
};

// --- Player/team prop pricing primitives -----------------------------------
// The formulas behind per-game player and team props (points/rebounds/assists
// over-unders, double-double/triple-double, team totals, overtime). Every one
// of these is projection (mean + variance) → probability via the SAME normal
// model already used for the whole-game total (overProb) - nothing here
// invents a new pricing philosophy, just applies it to more stats.

// Combine independent stat variances into one (e.g. a PRA prop's variance from
// its points/rebounds/assists variances). Assumes independence, the standard
// and defensible approximation absent a real covariance model - summing raw
// sigmas instead would systematically overstate a combo prop's true spread.
export const combineIndependentSigmas = (sigmas: number[]): number =>
	Math.sqrt(sigmas.reduce((sum, s) => sum + s * s, 0));

// P(a normal(mean, sigma) draw lands within `band` of zero) - the formula
// behind the "does this game go to overtime" prop: a team's final margin is
// modeled as Normal(expectedMargin, sigma) (see marginToWinProb), and a game
// that ends up within a make-or-two of tied at the buzzer is the one that can
// go to OT. A lopsided expectedMargin correctly pushes this toward 0; an
// even matchup correctly pushes it toward its peak.
export const probNear = (mean: number, sigma: number, band: number): number =>
	normalCdf((band - mean) / sigma) - normalCdf((-band - mean) / sigma);

// P(at least `need` of the given categories individually clear `threshold`),
// e.g. double-double = at least 2 of {pts, reb, ast, stl, blk} hitting 10 -
// the exact rule the game engine itself uses to flag dd/td (see
// worker/core/game/writePlayerStats.ts). A seeded Monte Carlo: each trial
// draws every category from its OWN Normal(mean, sigma) (clamped at 0 - a
// stat can't go negative) and tallies how many trials clear the bar in at
// least `need` categories. Assumes categories are independent, which slightly
// UNDERSTATES real correlation (a big offensive night nudges assists up too),
// so this is a conservative (not inflated) estimate - never the more
// exploitable direction for a "no freebies" line.
export const milestoneProb = (
	categories: { mean: number; sigma: number }[],
	threshold: number,
	need: number,
	{ iterations = 4000, seed = 1 }: { iterations?: number; seed?: number } = {},
): number => {
	if (categories.length === 0 || need > categories.length) {
		return 0;
	}
	const rand = mulberry32(seed);
	let hits = 0;
	for (let iter = 0; iter < iterations; iter++) {
		let cleared = 0;
		for (const c of categories) {
			const draw = Math.max(0, c.mean + normalSample(rand) * c.sigma);
			if (draw >= threshold) {
				cleared += 1;
			}
		}
		if (cleared >= need) {
			hits += 1;
		}
	}
	return hits / iterations;
};

// --- Pricing off simulated games -----------------------------------------
//
// Player and team props come from running the league's own engine on the actual
// matchup a few hundred times (worker/core/sportsbook/simGameOutcomes.ts), so
// the answer is already in the samples - there is no curve to fit. What's left
// is turning a pile of simulated box scores into a line and a price.
//
// The line goes at the mean, which converges fast: a few hundred samples pin a
// scorer's average to a few tenths of a point. The price is how often the
// samples cleared it. That count is noisier, and because the samples are whole
// numbers the raw empirical CDF also steps in visible jumps. Smoothing it with
// a narrow Gaussian kernel - bandwidth scaled to the spread of the samples,
// Silverman-style - takes out the jitter without pulling the probability off
// the shape the sim actually produced.

export const sampleMean = (samples: number[]): number =>
	samples.length === 0
		? 0
		: samples.reduce((sum, x) => sum + x, 0) / samples.length;

export const sampleStdDev = (samples: number[]): number => {
	const n = samples.length;
	if (n < 2) {
		return 0;
	}
	const mean = sampleMean(samples);
	return Math.sqrt(
		samples.reduce((sum, x) => sum + (x - mean) ** 2, 0) / (n - 1),
	);
};

// Deliberately narrower than Silverman's rule-of-thumb bandwidth, which is tuned
// for drawing a smooth density rather than for reading a probability off one
// point of the CDF. At this width the smoothing is worth a fraction of a
// simulated game, so it settles the jitter without moving the answer.
const KERNEL_BANDWIDTH_FACTOR = 0.6;

export const smoothedOverProb = (samples: number[], line: number): number => {
	const n = samples.length;
	if (n === 0) {
		return 0.5;
	}
	const h = KERNEL_BANDWIDTH_FACTOR * sampleStdDev(samples) * n ** (-1 / 5);
	if (h <= 0) {
		// Every simulated game came out identical - nothing to smooth.
		return samples[0]! > line ? 1 : 0;
	}
	let total = 0;
	for (const x of samples) {
		total += normalCdf((x - line) / h);
	}
	return total / n;
};

// A yes/no outcome (double-double, overtime) priced from the count of simulated
// games it happened in. Zero out of a few hundred is not proof that something
// can't happen, so the count carries half a game of prior either way - the same
// reason the award boards floor their longshots instead of pricing them at
// infinity.
export const eventProb = (successes: number, n: number): number =>
	n <= 0 ? 0.5 : (successes + 0.5) / (n + 1);
