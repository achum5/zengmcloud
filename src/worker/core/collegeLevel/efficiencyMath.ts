// EFFICIENCY RATINGS, the math (efficiency.ts reads the games and keeps
// the numbers): how many points a school scores and allows per 100
// possessions against an average D1 team on a neutral floor, and how many
// possessions it plays in 40 minutes, the way the best-known college
// ratings are worked out (tempo-free stats, Dean Oliver's and Ken
// Pomeroy's):
//
// - Possessions in a game: FGA - OREB + TOV + 0.475 x FTA, the two teams'
//   counts averaged. Efficiency = points per 100 of them, tempo = them per
//   40 minutes.
// - Each game's offense is adjusted for the defense it faced and where it
//   was played, ADDITIVELY (a defense 4 points better than average takes 4
//   off what an offense would score): adjusted = raw - (opponent's adjusted
//   defense - average) -/+ the home edge. Defense the same way, tempo
//   multiplicatively (two fast teams play faster than either). Over and
//   over until the numbers settle.
// - The adjusted games averaged with recent ones counting more: full
//   weight for the last 40 days, 1% less a day after that, down to 60%.
// - A blowout counts, but not all of it: past the season's 90th percentile
//   of margins, only a fifth of the rest.
// - A preseason rating (efficiency.ts) counts as about five games at first,
//   fading out by late January.
// - The home edge is measured from this season's games.
// - Luck: wins minus the wins each game's own efficiencies say a team
//   should have had (a one-point win is barely more than half a win), per
//   game.
// - Strength of schedule: opponents' average adjusted margin (and their
//   offense and defense), and the same for non-conference games.
// - A game's prediction: tempo = A's x B's / average, each side's points =
//   its offense + the other's defense - average (+/- home edge) at that
//   tempo, the chance of winning from a normal curve around the margin.

export const FT_FACTOR = 0.475;
// The exponent for a game's expected win share from its efficiencies.
export const PYTHAG_EXP = 10.25;
const RECENT_DAYS = 40;
const OLD_WEIGHT = 0.6;
const BLOWOUT_PCT = 0.9;
const BLOWOUT_KEEP = 0.2;
const ITERATIONS = 40;
// The home edge before any games (each side's share of it, per 100
// possessions: home offense up, home defense down), and how many games it
// counts as when the season's own games are measured.
const HOME_EDGE_START = 2.5;
const HOME_EDGE_PRIOR_GAMES = 100;
// How far a prediction's margin misses on average (one standard
// deviation, points): measured on the sim's games (efficiency.test.ts).
export const PREDICTION_SD = 12.4;

export type EffTeamLine = {
	tid: number;
	pts: number;
	fga: number;
	orb: number;
	tov: number;
	fta: number;
	// Team minutes (5 x the game's).
	min: number;
};

export type EffGame = {
	day: number;
	neutral: boolean;
	teams: readonly [EffTeamLine, EffTeamLine];
};

// A preseason rating, next to the league: offense and defense in points
// per 100 above average (defense: allowed, so lower is better), tempo as a
// share of the average.
export type EffPrior = { o: number; d: number; t: number };

export type EffRating = {
	o: number;
	d: number;
	t: number;
	gp: number;
	won: number;
	lost: number;
	luck: number;
	sos: number;
	oppO: number;
	oppD: number;
	ncsos: number;
};

export type EffLeague = {
	// Average efficiency and tempo, and each side's home edge (per 100).
	avgO: number;
	avgT: number;
	home: number;
};

export const possessionsOf = (t: EffTeamLine) =>
	t.fga - t.orb + t.tov + FT_FACTOR * t.fta;

// What a game's efficiencies say its winner should get: 0.5 for a tie,
// near 1 for a rout.
export const pythagWin = (o: number, d: number) => {
	if (o <= 0 && d <= 0) {
		return 0.5;
	}
	const a = o ** PYTHAG_EXP;
	return a / (a + d ** PYTHAG_EXP);
};

// The standard normal curve's share below z.
export const normalCdf = (z: number) => {
	// Abramowitz-Stegun 7.1.26.
	const x = Math.abs(z) / Math.SQRT2;
	const t = 1 / (1 + 0.3275911 * x);
	const erf =
		1 -
		((((1.061405429 * t - 1.453152027) * t + 1.421413741) * t - 0.284496736) *
			t +
			0.254829592) *
			t *
			Math.exp(-x * x);
	return z >= 0 ? 0.5 * (1 + erf) : 0.5 * (1 - erf);
};

const recencyWeight = (daysAgo: number) =>
	daysAgo <= RECENT_DAYS
		? 1
		: Math.max(OLD_WEIGHT, 1 - 0.01 * (daysAgo - RECENT_DAYS));

type Played = {
	weight: number;
	home: number; // +1 home, -1 away, 0 neutral (for teams[0]; flipped for 1)
	tids: [number, number];
	pts: [number, number];
	// Raw efficiencies (per 100) and tempo (per 40).
	raw: [number, number];
	// The same with a blowout's margin past the cap cut back.
	kept: [number, number];
	tempo: number;
};

const prepare = (games: readonly EffGame[], asOfDay: number) => {
	const played: Played[] = [];
	for (const game of games) {
		const [a, b] = game.teams;
		const poss = (possessionsOf(a) + possessionsOf(b)) / 2;
		const minutes = (a.min + b.min) / 10;
		if (!(poss > 0) || !(minutes > 0)) {
			continue;
		}
		const raw: [number, number] = [(100 * a.pts) / poss, (100 * b.pts) / poss];
		played.push({
			weight: recencyWeight(asOfDay - game.day),
			home: game.neutral ? 0 : 1,
			tids: [a.tid, b.tid],
			pts: [a.pts, b.pts],
			raw,
			kept: [raw[0], raw[1]],
			tempo: (poss * 40) / minutes,
		});
	}
	// Blowouts: the margin past the cap counts a fifth.
	const margins = played
		.map((p) => Math.abs(p.pts[0] - p.pts[1]))
		.sort((x, y) => x - y);
	const cap =
		margins.length >= 50
			? margins[Math.floor(BLOWOUT_PCT * (margins.length - 1))]!
			: 25;
	for (const p of played) {
		const margin = Math.abs(p.pts[0] - p.pts[1]);
		if (margin > cap) {
			const f = (cap + BLOWOUT_KEEP * (margin - cap)) / margin;
			const mid = (p.raw[0] + p.raw[1]) / 2;
			p.kept = [mid + f * (p.raw[0] - mid), mid + f * (p.raw[1] - mid)];
		}
	}
	return played;
};

// Every school's ratings from these games (box score team lines), as of
// `asOfDay` (for the recency weights). `priors`: each school's preseason
// rating and how many games it counts as (0 when it has faded out).
// `confOf`: a school's conference, for the non-conference schedule.
export const computeEfficiency = ({
	games,
	asOfDay,
	priors,
	priorGames,
	confOf,
	baseline,
}: {
	games: readonly EffGame[];
	asOfDay: number;
	priors: ReadonlyMap<number, EffPrior>;
	priorGames: number;
	confOf: (tid: number) => number | undefined;
	// The league's averages before any games are played (last season's).
	baseline: { avgO: number; avgT: number };
}): { league: EffLeague; ratings: Map<number, EffRating> } => {
	const played = prepare(games, asOfDay);

	// League averages, all games alike.
	let sumO = 0;
	let sumT = 0;
	for (const p of played) {
		sumO += p.raw[0] + p.raw[1];
		sumT += p.tempo;
	}
	let avgO = played.length > 0 ? sumO / (2 * played.length) : 0;
	let avgT = played.length > 0 ? sumT / played.length : 0;
	if (played.length === 0) {
		avgO = baseline.avgO;
		avgT = baseline.avgT;
	}
	const priorO = (p: EffPrior) => avgO + p.o;
	const priorD = (p: EffPrior) => avgO + p.d;
	const priorT = (p: EffPrior) => avgT * p.t;

	// Each school by index, for speed (this runs after every night on the
	// pages that show it).
	const tids = new Set<number>(priors.keys());
	for (const p of played) {
		tids.add(p.tids[0]);
		tids.add(p.tids[1]);
	}
	const tidList = [...tids];
	const n = tidList.length;
	const index = new Map(tidList.map((tid, i) => [tid, i]));
	const gi = new Int32Array(2 * played.length);
	for (const [g, p] of played.entries()) {
		gi[2 * g] = index.get(p.tids[0])!;
		gi[2 * g + 1] = index.get(p.tids[1])!;
	}
	const pO = new Float64Array(n);
	const pD = new Float64Array(n);
	const pT = new Float64Array(n);
	const hasPrior = new Uint8Array(n);
	const O = new Float64Array(n);
	const D = new Float64Array(n);
	const T = new Float64Array(n);
	for (const [i, tid] of tidList.entries()) {
		const prior = priors.get(tid);
		hasPrior[i] = prior ? 1 : 0;
		pO[i] = prior ? priorO(prior) : avgO;
		pD[i] = prior ? priorD(prior) : avgO;
		pT[i] = prior ? priorT(prior) : avgT;
		O[i] = pO[i]!;
		D[i] = pD[i]!;
		T[i] = pT[i]!;
	}

	let home = HOME_EDGE_START;
	const sO = new Float64Array(n);
	const sD = new Float64Array(n);
	const sT = new Float64Array(n);
	const sW = new Float64Array(n);
	for (let iter = 0; iter < ITERATIONS && played.length > 0; iter++) {
		sO.fill(0);
		sD.fill(0);
		sT.fill(0);
		sW.fill(0);
		let homeSum = 0;
		let homeN = 0;
		for (let g = 0; g < played.length; g++) {
			const p = played[g]!;
			const h = gi[2 * g]!;
			const a = gi[2 * g + 1]!;
			const loc = p.home * home;
			const w = p.weight;
			// The home side (its offense up by the edge, its defense down)...
			sO[h]! += w * (p.kept[0] - (D[a]! - avgO) - loc);
			sD[h]! += w * (p.kept[1] - (O[a]! - avgO) + loc);
			sT[h]! += (w * (p.tempo * avgT)) / T[a]!;
			sW[h]! += w;
			// ... and the road side.
			sO[a]! += w * (p.kept[1] - (D[h]! - avgO) + loc);
			sD[a]! += w * (p.kept[0] - (O[h]! - avgO) - loc);
			sT[a]! += (w * (p.tempo * avgT)) / T[h]!;
			sW[a]! += w;
			if (p.home !== 0) {
				// The home side's margin past what the two ratings say, half of
				// it each side's.
				const expected = O[h]! - D[h]! - (O[a]! - D[a]!);
				homeSum += (p.kept[0] - p.kept[1] - expected) / 2;
				homeN += 1;
			}
		}
		let mO = 0;
		let mD = 0;
		let mT = 0;
		for (let i = 0; i < n; i++) {
			const pw = hasPrior[i] ? priorGames : 0;
			const w = sW[i]! + pw;
			if (w > 0) {
				O[i] = (sO[i]! + pw * pO[i]!) / w;
				D[i] = (sD[i]! + pw * pD[i]!) / w;
				T[i] = (sT[i]! + pw * pT[i]!) / w;
			}
			mO += O[i]!;
			mD += D[i]!;
			mT += T[i]!;
		}
		// Kept centered: the average school's offense and defense are the
		// league's average efficiency, its tempo the average tempo.
		mO = avgO - mO / n;
		mD = avgO - mD / n;
		mT = avgT / (mT / n);
		for (let i = 0; i < n; i++) {
			O[i]! += mO;
			D[i]! += mD;
			T[i]! *= mT;
		}
		home =
			(homeSum + HOME_EDGE_PRIOR_GAMES * HOME_EDGE_START) /
			(homeN + HOME_EDGE_PRIOR_GAMES);
	}
	const o = new Map(tidList.map((tid, i) => [tid, O[i]!]));
	const d = new Map(tidList.map((tid, i) => [tid, D[i]!]));
	const t = new Map(tidList.map((tid, i) => [tid, T[i]!]));

	// Luck, strength of schedule.
	const ratings = new Map<number, EffRating>();
	for (const tid of tids) {
		ratings.set(tid, {
			o: o.get(tid)!,
			d: d.get(tid)!,
			t: t.get(tid)!,
			gp: 0,
			won: 0,
			lost: 0,
			luck: 0,
			sos: 0,
			oppO: 0,
			oppD: 0,
			ncsos: 0,
		});
	}
	const ncCount = new Map<number, number>();
	for (const p of played) {
		for (const side of [0, 1] as const) {
			const r = ratings.get(p.tids[side])!;
			const opp = ratings.get(p.tids[1 - side]!)!;
			const won = p.pts[side] > p.pts[1 - side]!;
			r.gp += 1;
			r.won += won ? 1 : 0;
			r.lost += won ? 0 : 1;
			r.luck += (won ? 1 : 0) - pythagWin(p.raw[side], p.raw[1 - side]!);
			r.sos += opp.o - opp.d;
			r.oppO += opp.o;
			r.oppD += opp.d;
			const conf = confOf(p.tids[side]);
			if (conf === undefined || conf !== confOf(p.tids[1 - side]!)) {
				r.ncsos += opp.o - opp.d;
				ncCount.set(p.tids[side], (ncCount.get(p.tids[side]) ?? 0) + 1);
			}
		}
	}
	for (const [tid, r] of ratings) {
		if (r.gp > 0) {
			r.luck /= r.gp;
			r.sos /= r.gp;
			r.oppO /= r.gp;
			r.oppD /= r.gp;
		} else {
			r.oppO = avgO;
			r.oppD = avgO;
		}
		const nc = ncCount.get(tid) ?? 0;
		r.ncsos = nc > 0 ? r.ncsos / nc : 0;
	}

	return { league: { avgO, avgT, home }, ratings };
};

// A game's prediction: each side's points, the home side's chance to win.
// `neutral`: no home edge.
export const predictGame = (
	league: EffLeague,
	h: Pick<EffRating, "o" | "d" | "t">,
	a: Pick<EffRating, "o" | "d" | "t">,
	neutral: boolean,
) => {
	const tempo = league.avgT > 0 ? (h.t * a.t) / league.avgT : 0;
	const edge = neutral ? 0 : league.home;
	const ptsH = ((h.o + a.d - league.avgO + edge) * tempo) / 100;
	const ptsA = ((a.o + h.d - league.avgO - edge) * tempo) / 100;
	return {
		tempo,
		pts: [ptsH, ptsA] as [number, number],
		winProb: normalCdf((ptsH - ptsA) / PREDICTION_SD),
	};
};
