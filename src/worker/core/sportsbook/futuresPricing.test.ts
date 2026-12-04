import { assert, test } from "vitest";
import {
	FUTURES_CAPS,
	FUTURES_LADDER,
	futuresHeldProb,
	priceTeamFuture,
	smoothMarket,
	smoothTitleByConf,
	TAIL_SLOPE,
} from "./futuresPricing.ts";

const N = 4000;

test("prices sit on the ladder, longshots rounded short and favourites long", () => {
	const ladder = new Set(FUTURES_LADDER);
	for (let p = 0.0001; p < 0.99; p *= 1.07) {
		const a = priceTeamFuture(p, FUTURES_CAPS.title);
		assert.isTrue(ladder.has(Math.abs(a)), `${p} -> ${a}`);
		const held = futuresHeldProb(p);
		// Never pays more than the held price.
		const implied = a > 0 ? 100 / (a + 100) : -a / (-a + 100);
		assert.isAtLeast(implied, held - 1e-9, `${p} -> ${a}`);
	}
	assert.strictEqual(priceTeamFuture(0, FUTURES_CAPS.division), 25_000);
	assert.strictEqual(priceTeamFuture(0.0001, FUTURES_CAPS.title), 100_000);
});

test("prices never get shorter as the chance falls", () => {
	let last = Infinity;
	for (let p = 0.98; p > 0.00005; p *= 0.95) {
		const a = priceTeamFuture(p, FUTURES_CAPS.title);
		const implied = a > 0 ? 100 / (a + 100) : -a / (-a + 100);
		assert.isAtMost(implied, last);
		last = implied;
	}
});

test("the tail is spread by projected wins instead of piling up at the cap", () => {
	// Two favourites, then a long tail the simulation barely saw win.
	const teams = [
		{ tid: 0, p: 0.55, x: 62 },
		{ tid: 1, p: 0.3, x: 58 },
		{ tid: 2, p: 0.08, x: 52 },
		{ tid: 3, p: 0.04, x: 50 },
		{ tid: 4, p: 0.02, x: 48 },
		{ tid: 5, p: 0.006, x: 46 },
		{ tid: 6, p: 0.001, x: 45 },
		{ tid: 7, p: 0, x: 44 },
		{ tid: 8, p: 0.00025, x: 40 },
		{ tid: 9, p: 0, x: 38 },
		{ tid: 10, p: 0, x: 30 },
		{ tid: 11, p: 0, x: 24 },
	];
	const est = smoothMarket(teams, N, TAIL_SLOPE.title);
	const prices = teams.map((t) =>
		priceTeamFuture(est.get(t.tid)!, FUTURES_CAPS.title),
	);
	// Ordered by projected wins all the way down.
	for (let i = 1; i < prices.length; i++) {
		assert.isAtLeast(prices[i]!, prices[i - 1]!, prices.join(" "));
	}
	// Spread out: the 44-win team is not at the cap with the 24-win team.
	assert.isBelow(prices[7]!, 100_000, prices.join(" "));
	assert.strictEqual(prices[11], 100_000);
	// A team the simulation saw win is never priced longer than that says.
	assert.isAtLeast(est.get(8)!, 0.00025);
});

test("a title is always a longer price than the conference", () => {
	const conf = [
		{ tid: 0, cid: 0, p: 0.7, x: 64 },
		{ tid: 1, cid: 0, p: 0.2, x: 55 },
		{ tid: 2, cid: 0, p: 0.07, x: 50 },
		{ tid: 3, cid: 0, p: 0.025, x: 47 },
		{ tid: 4, cid: 0, p: 0.004, x: 44 },
		{ tid: 5, cid: 0, p: 0.001, x: 41 },
		{ tid: 6, cid: 0, p: 0, x: 30 },
	];
	const title = [0.6, 0.12, 0.02, 0.004, 0.0005, 0, 0];
	const confEst = smoothMarket(conf, N, TAIL_SLOPE.conference);
	const titleEst = smoothTitleByConf({
		teams: conf.map((t, i) => ({ ...t, p: title[i]! })),
		confRaw: new Map(conf.map((t) => [t.tid, t.p])),
		confEst,
		iterations: N,
	});
	for (const t of conf) {
		const c = priceTeamFuture(confEst.get(t.tid)!, FUTURES_CAPS.conference);
		const ti = priceTeamFuture(titleEst.get(t.tid)!, FUTURES_CAPS.title);
		assert.isAtLeast(ti, c, `team ${t.tid}: title ${ti} conf ${c}`);
	}
});
