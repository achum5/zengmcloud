import { assert, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	computeEfficiency,
	normalCdf,
	predictGame,
	pythagWin,
	type EffGame,
} from "./efficiencyMath.ts";

// A league of made-up teams with known offense, defense and pace, its
// games played with noise: the ratings find them again.
const makeLeague = (seed: number) => {
	const random = makeSeededRandom(seed);
	const gauss = () => {
		const u = Math.max(1e-9, random());
		return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * random());
	};
	const AVG = 104;
	const PACE = 68;
	const HOME = 2.5;
	const teams = Array.from({ length: 60 }, (_, i) => ({
		tid: 100000 + i,
		o: AVG + 6 * gauss(),
		d: AVG + 6 * gauss(),
		t: PACE * (1 + 0.05 * gauss()),
	}));
	const games: EffGame[] = [];
	for (let day = 1; day <= 120; day += 2) {
		const order = [...teams].sort(() => random() - 0.5);
		for (let i = 0; i + 1 < order.length; i += 2) {
			const h = order[i]!;
			const a = order[i + 1]!;
			const neutral = random() < 0.1;
			const edge = neutral ? 0 : HOME;
			const poss = Math.round((h.t * a.t) / PACE + 2 * gauss());
			const ptsH = Math.round(
				((h.o + a.d - AVG + edge + 9 * gauss()) * poss) / 100,
			);
			const ptsA = Math.round(
				((a.o + h.d - AVG - edge + 9 * gauss()) * poss) / 100,
			);
			// A box score line giving `poss` possessions.
			const line = (tid: number, pts: number) => ({
				tid,
				pts,
				fga: poss,
				orb: 10,
				tov: 10,
				fta: 0,
				min: 200,
			});
			games.push({
				day,
				neutral,
				teams: [line(h.tid, ptsH), line(a.tid, ptsA)],
			});
		}
	}
	return { teams, games, HOME };
};

const corr = (xs: number[], ys: number[]) => {
	const n = xs.length;
	const mx = xs.reduce((a, b) => a + b, 0) / n;
	const my = ys.reduce((a, b) => a + b, 0) / n;
	let sxy = 0;
	let sxx = 0;
	let syy = 0;
	for (let i = 0; i < n; i++) {
		sxy += (xs[i]! - mx) * (ys[i]! - my);
		sxx += (xs[i]! - mx) ** 2;
		syy += (ys[i]! - my) ** 2;
	}
	return sxy / Math.sqrt(sxx * syy);
};

test("finds each team's offense, defense, tempo and the home edge", () => {
	const { teams, games, HOME } = makeLeague(1);
	const { league, ratings } = computeEfficiency({
		games,
		asOfDay: 120,
		priors: new Map(),
		priorGames: 0,
		confOf: () => 0,
		baseline: { avgO: 100, avgT: 70 },
	});
	const r = teams.map((t) => ratings.get(t.tid)!);
	assert.isAbove(
		corr(
			teams.map((t) => t.o - t.d),
			r.map((x) => x.o - x.d),
		),
		0.93,
	);
	assert.isAbove(
		corr(
			teams.map((t) => t.o),
			r.map((x) => x.o),
		),
		0.85,
	);
	assert.isAbove(
		corr(
			teams.map((t) => t.t),
			r.map((x) => x.t),
		),
		0.85,
	);
	assert.approximately(league.home, HOME, 1);
	const meanT = teams.reduce((a, t) => a + t.t, 0) / teams.length;
	assert.approximately(league.avgT, meanT ** 2 / 68, 1);
	// Luck sums to about nothing.
	const luck = r.reduce((a, x) => a + x.luck, 0) / r.length;
	assert.approximately(luck, 0, 0.02);
	// Everyone played everyone in the same conference: no non-conference.
	assert.strictEqual(r[0]!.ncsos, 0);
});

test("preseason ratings with no games are the ratings", () => {
	const priors = new Map([
		[100000, { o: 5, d: -3, t: 1.05 }],
		[100001, { o: -5, d: 3, t: 0.95 }],
	]);
	const { league, ratings } = computeEfficiency({
		games: [],
		asOfDay: 0,
		priors,
		priorGames: 5,
		confOf: () => undefined,
		baseline: { avgO: 102, avgT: 69 },
	});
	assert.approximately(ratings.get(100000)!.o, 107, 1e-9);
	assert.approximately(ratings.get(100000)!.d, 99, 1e-9);
	assert.approximately(ratings.get(100001)!.t, 69 * 0.95, 1e-9);
	const p = predictGame(
		league,
		ratings.get(100000)!,
		ratings.get(100001)!,
		true,
	);
	assert.isAbove(p.pts[0], p.pts[1]);
	assert.isAbove(p.winProb, 0.5);
	// The same game the other way round.
	const q = predictGame(
		league,
		ratings.get(100001)!,
		ratings.get(100000)!,
		true,
	);
	assert.approximately(p.winProb + q.winProb, 1, 1e-9);
	assert.approximately(p.pts[0], q.pts[1], 1e-9);
});

test("a game's own win share and the normal curve", () => {
	assert.strictEqual(pythagWin(100, 100), 0.5);
	assert.isAbove(pythagWin(101, 100), 0.5);
	assert.isBelow(pythagWin(101, 100), 0.56);
	assert.isAbove(pythagWin(130, 90), 0.97);
	assert.approximately(normalCdf(0), 0.5, 1e-7);
	assert.approximately(normalCdf(1), 0.8413, 1e-3);
	assert.approximately(normalCdf(-1.96), 0.025, 1e-3);
});
