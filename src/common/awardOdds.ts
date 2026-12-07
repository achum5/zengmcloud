import { bySport } from "./sportFunctions.ts";

// Live award odds.
//
// The award formulas the game ranks candidates by are built for a FINISHED
// season: they add up cumulative production (EWA, VORP, win shares, WAR, point
// shares) and compare the totals. Applied at game 10 that is a rate stat with
// ten games of noise in it, and applied to a player who missed four of those
// games it is a rate stat scaled down by 40% for no reason that will still be
// true in April.
//
// That is exactly how the best rookie in a league ends up fourth at +1000: he
// missed a few games in November, so his EWA is 60% of a peer who played every
// night, and the odds treat a November absence as a settled fact about the
// season. Nobody reasons that way.
//
// So odds are computed from a PROJECTED final season, not from the standings so
// far:
//
//   1. Scale each candidate's cumulative production to the games he is on pace
//      to actually play, so missing time costs only the games he will really
//      miss (current injury included) rather than a proportional share of the
//      whole year.
//   2. Early on, pull the ranking toward talent. Ten games of box score is a
//      worse predictor of an end-of-season award than the fact that one player
//      is far better than the others, and the weight on talent falls to zero as
//      the season fills in.
//   3. Sample. The remaining season is uncertain, so the win probability is the
//      share of simulated finishes a candidate leads - and the spread of those
//      finishes narrows as fewer games are left. In October nobody is a lock;
//      in April the leader nearly is. A single deterministic ranking cannot
//      express that, which is the other half of why the old numbers felt wrong.

// Stats that ACCUMULATE across a season, and so have to be scaled up when
// projecting a partial season forward.
//
// Basketball divides box score stats by games played, so only the advanced
// totals accumulate. The other sports keep raw season totals for everything, so
// their counting stats accumulate too. Anything not listed here is a rate (per
// game, per 100, a percentage, a rating) and is already the right scale.
export const cumulativeAwardStats = (): ReadonlySet<string> =>
	bySport({
		basketball: BASKETBALL_CUMULATIVE,
		football: FOOTBALL_CUMULATIVE,
		hockey: HOCKEY_CUMULATIVE,
		baseball: BASEBALL_CUMULATIVE,
	});

const BASKETBALL_CUMULATIVE: ReadonlySet<string> = new Set([
	// Games started has to scale with games played. The Sixth Man filter is
	// `gs === 0 || gp / gs > 2`, so projecting gp to a full season while leaving
	// gs at what a player has actually started turns every starter into a bench
	// player and fills the race with 25-a-night starters.
	"gs",
	"ewa",
	"vorp",
	"ws",
	// The team's win shares, which the MVP formula reads against a player's
	// own (min(ws / teamWs, 0.8)). It is summed from unscaled ws before the
	// projection runs, so it has to scale with the ws it is compared to.
	"teamWs",
	"ows",
	"dws",
	"fracWS",
	"dd",
	"td",
	"qd",
	"fxf",
]);

const FOOTBALL_CUMULATIVE: ReadonlySet<string> = new Set([
	"gs",
	"av",
	"krTD",
	"krYds",
	"prTD",
	"prYds",
	"pntYds",
	"defSk",
	"defInt",
	"defTck",
]);

const HOCKEY_CUMULATIVE: ReadonlySet<string> = new Set([
	"gs",
	"gpGoalie",
	"ps",
	"ops",
	"dps",
	"gps",
	"g",
	"a",
	"pts",
	"hit",
	"tk",
	"blk",
]);

const BASEBALL_CUMULATIVE: ReadonlySet<string> = new Set([
	"gs",
	"gpPit",
	"gsPit",
	"war",
	"rbat",
	"rbr",
	"rfld",
	"rpit",
	"rpos",
	"raa",
]);

// How many games a candidate finishes the season having played, given what he
// has played, what his team has left, and how long he is currently hurt for.
// The point is that missed games only cost what they actually cost: four games
// out in November is four games, not 40% of a season.
export const projectedGamesPlayed = ({
	gp,
	teamGp,
	numGames,
	injuryGamesRemaining = 0,
}: {
	gp: number;
	teamGp: number;
	numGames: number;
	injuryGamesRemaining?: number;
}): number => {
	const teamGamesLeft = Math.max(0, numGames - teamGp);
	const willMiss = Math.min(teamGamesLeft, Math.max(0, injuryGamesRemaining));

	// Availability so far, so a player who keeps sitting out is not projected to
	// suddenly play every remaining night. Shrunk toward full health, because
	// four missed games out of ten is not evidence of a 60%-available player -
	// it is a small sample, and treating it as a rate is the same mistake the
	// cumulative stats make. By midseason the observed rate dominates.
	const AVAILABILITY_PRIOR_GAMES = 20;
	const availability = Math.min(
		1,
		(gp + AVAILABILITY_PRIOR_GAMES) / (teamGp + AVAILABILITY_PRIOR_GAMES),
	);

	return gp + (teamGamesLeft - willMiss) * availability;
};

// Deterministic RNG, so odds don't jump every time the page re-renders. Same
// season and award always sample the same finishes.
const makeRng = (seed: string) => {
	let h = 2166136261;
	for (let i = 0; i < seed.length; i++) {
		h ^= seed.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	let a = h >>> 0;
	return () => {
		a |= 0;
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

// Box-Muller, for the noise on each simulated finish.
const gauss = (rng: () => number) => {
	const u = Math.max(1e-12, rng());
	return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * rng());
};

// Award races have FAT tails. A normal distribution says the fourth-best
// candidate essentially never wins, which prices him at 30-1 and makes betting
// the back half of every race free money. In reality the favorite gets hurt, a
// role player explodes, a contender collapses - the finish is upset far more
// often than a bell curve allows. So the noise is a scale mixture: most
// finishes are ordinary, and a minority are drawn from a much wider
// distribution. That is what a real season looks like.
const HEAVY_TAIL_SHARE = 0.2;
const HEAVY_TAIL_SCALE = 3;

const heavyTailed = (rng: () => number) =>
	gauss(rng) * (rng() < HEAVY_TAIL_SHARE ? HEAVY_TAIL_SCALE : 1);

const stdDev = (values: number[]) => {
	if (values.length < 2) {
		return 0;
	}
	const mean = values.reduce((sum, x) => sum + x, 0) / values.length;
	return Math.sqrt(
		values.reduce((sum, x) => sum + (x - mean) ** 2, 0) / values.length,
	);
};

// How wide the remaining season is, as a multiple of the spread between
// candidates. At a full season's remove the field is nearly a coin flip between
// the plausible contenders; with a handful of games left the order is close to
// settled.
const UNCERTAINTY = 1.1;

// How much of the ranking talent carries when nothing has been played. Falls
// off with the square of the season elapsed, so it is gone well before the
// halfway mark rather than propping a name up all year.
const TALENT_WEIGHT = 0.75;

export const talentWeight = (fractionComplete: number): number =>
	TALENT_WEIGHT * (1 - Math.min(1, Math.max(0, fractionComplete))) ** 2;

// Rank-match talent onto the score scale: the most talented candidate is given
// the best projected score in the field, the next the second best, and so on.
// This sidesteps having to convert an overall rating into award-score units,
// which has no principled answer, while still saying the useful thing - early
// on, expect the finish to look more like the talent order than like ten games
// of box score.
export const talentScores = (scores: number[], talent: number[]): number[] => {
	const sortedScores = [...scores].sort((a, b) => b - a);
	const order = talent
		.map((value, i) => ({ value, i }))
		.sort((a, b) => b.value - a.value);
	const out = Array<number>(scores.length).fill(0);
	for (const [rank, entry] of order.entries()) {
		out[entry.i] = sortedScores[rank]!;
	}
	return out;
};

export const awardWinProbs = (
	candidates: { score: number; talent: number }[],
	{
		fractionComplete,
		seed = "",
		samples = 2000,
	}: { fractionComplete: number; seed?: string; samples?: number },
): number[] => {
	const n = candidates.length;
	if (n === 0) {
		return [];
	}
	if (n === 1) {
		return [1];
	}

	const f = Math.min(1, Math.max(0, fractionComplete));
	const scores = candidates.map((c) => c.score);
	const talent = talentScores(
		scores,
		candidates.map((c) => c.talent),
	);

	const w = talentWeight(f);
	const blended = scores.map((score, i) => (1 - w) * score + w * talent[i]!);

	// Scale the noise to how far apart the candidates are, so this works for any
	// award formula's units. A field that is all bunched up stays bunched up.
	const spread = stdDev(blended) || Math.abs(blended[0] ?? 1) || 1;
	const sigma = UNCERTAINTY * Math.sqrt(1 - f) * spread;

	if (sigma <= 0) {
		// Season is over: the leader has it.
		let best = 0;
		for (let i = 1; i < n; i++) {
			if (blended[i]! > blended[best]!) {
				best = i;
			}
		}
		return blended.map((_, i) => (i === best ? 1 : 0));
	}

	const rng = makeRng(`${seed}|${n}`);
	const wins = Array<number>(n).fill(0);
	for (let s = 0; s < samples; s++) {
		let best = 0;
		let bestValue = -Infinity;
		for (let i = 0; i < n; i++) {
			const value = blended[i]! + sigma * heavyTailed(rng);
			if (value > bestValue) {
				bestValue = value;
				best = i;
			}
		}
		wins[best] = (wins[best] ?? 0) + 1;
	}

	// Nobody in a field this small is a 500-1 shot while games remain. With a
	// couple of thousand samples a candidate who never happens to win reads as
	// impossible, and pricing that literally is how the tail of every race became
	// free money. Floor everyone, then renormalize so the book still adds to one.
	//
	// The floor is there because the season can still turn, so it fades out with
	// the season - by April a runaway leader really is a lock and should be
	// priced like one.
	const floor = (MIN_PROB / n) * (1 - f);
	const floored = wins.map((count) => Math.max(floor, count / samples));
	const total = floored.reduce((sum, x) => sum + x, 0);
	return floored.map((x) => x / total);
};

// As a share of an even split across the field.
const MIN_PROB = 0.35;

// HOW OFTEN THE LEADER HOLDS ON, AWARD BY AWARD (basketball). The finishes
// above are sampled the same way for every award, and the awards don't
// behave the same way. Graded against 72 audited seasons, the MVP leader went
// on to win 68% of the time from a third of the way in while priced at 47%,
// and the leading rookie 85% while priced at 49% - backing the leader all
// season returned +13% and +43%. Defensive Player and Sixth Man came in
// about as priced. So each award's chances are raised to the power that
// fits its winners and renormalized: MVP 1.5, Most Improved 1.2, and the
// rookie race from 1.5 at tip-off to 4.8 at the end, its best rookie rarely
// caught once he leads. The odds board and the Award Races page both read
// this.
export const awardSharpness = (
	award: "mvp" | "dpoy" | "roy" | "smoy" | "mip" | undefined,
	fractionComplete: number,
): number => {
	const f = Math.min(1, Math.max(0, fractionComplete));
	if (award === "mvp") {
		return 1.5;
	}
	if (award === "roy") {
		return 1.5 + 3.3 * f;
	}
	if (award === "mip") {
		return 1.2;
	}
	return 1;
};

export const sharpenProbs = (probs: number[], power: number): number[] => {
	if (power === 1) {
		return probs;
	}
	const raised = probs.map((p) => Math.max(0, p) ** power);
	const total = raised.reduce((sum, x) => sum + x, 0);
	return total > 0 ? raised.map((x) => x / total) : probs;
};
