import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "./realGameForTests.ts";
import type { MissedFrom } from "./boards.ts";
import { goesUpOdds, secondChance, shotsOffTheGlass } from "./secondChance.ts";

// AFTER AN OWN BOARD, AS IN THE NBA (play-by-play of 2022-23 and 2023-24):
// half of them go straight back up, and three shots in four that follow one
// are up within 3 seconds or so of it.

const realRandom = Math.random;
const seeded = (seed: number) => () => {
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
beforeAll(() => {
	Math.random = seeded(7);
});
afterAll(() => {
	Math.random = realRandom;
});

const N = 20_000;
const many = (...args: Parameters<typeof secondChance>) =>
	Array.from({ length: N }, () => secondChance(...args));

describe("after an own board", () => {
	test("he goes back up more off a miss in close, and a better finisher does", () => {
		const off = (from: MissedFrom, blocked = false) =>
			goesUpOdds(0.55, { from, blocked });
		assert.isAbove(off("rim"), off("post"));
		assert.isAbove(off("post"), off("mid"));
		assert.isAbove(off("mid"), off("three"));
		assert.isAbove(off("rim"), off("rim", true) + 0.15);
		assert.isAbove(goesUpOdds(0.7), goesUpOdds(0.4));
		// (73% and 31% for the men who get them.)
		assert.closeTo(off("rim"), 0.72, 0.05);
		assert.closeTo(off("three"), 0.28, 0.05);
	});

	test("a tip is at once, a gather about a second, the rest seconds on", () => {
		const all = many(0.55, 300, 14);
		const mean = (x: { dt: number }[]) =>
			x.reduce((sum, { dt }) => sum + dt, 0) / x.length;
		const tips = all.filter(({ up }) => up === "tip");
		const gathers = all.filter(({ up }) => up === "gather");
		const on = all.filter(({ up }) => !up);
		assert.isAbove(tips.length, N * 0.08);
		assert.isAbove(gathers.length, tips.length);
		assert.isBelow(Math.max(...tips.map(({ dt }) => dt)), 0.4);
		assert.closeTo(mean(gathers), 1.2, 0.3);
		assert.closeTo(mean(on), 4.8, 0.7);
	});

	test("never later than there is time for", () => {
		for (const t of [0.3, 1, 2, 5]) {
			for (const { dt } of many(0.55, t, t)) {
				assert.isAbove(dt, 0);
				assert.isAtMost(dt, t);
			}
		}
	});

	test("the shots he gets off the glass come out of his own", () => {
		const shares = shotsOffTheGlass([4, 1, 1, 1, 1], [0.6, 0.5, 0.5, 0.5, 0.5]);
		const total = shares.reduce((sum, x) => sum + x, 0);
		assert.isAbove(shares[0]!, 0.4 * total);
		assert.isBelow(total, 0.12);
	});
});

test("a game's own boards are mostly followed by a shot at once", async () => {
	let boards = 0;
	let backUp = 0;
	let shots = 0;
	let soon = 0;
	let tips = 0;
	for (let seed = 1; seed <= 12; seed++) {
		const { events } = await simRealGame(seed);
		const lines = (events as any[]).filter(
			(e) => e.type !== "stat" && typeof e.clock === "number",
		);
		for (const [i, e] of lines.entries()) {
			if (e.type !== "orb") {
				continue;
			}
			boards += 1;
			const next = lines[i + 1];
			if (next?.type.startsWith("fga")) {
				shots += 1;
				soon += e.clock - next.clock <= 3 ? 1 : 0;
			}
			if (next?.type === "fgaPutBack") {
				backUp += 1;
				assert.strictEqual(next.pid, e.pid);
				tips += next.tip ? 1 : 0;
				if (next.tip) {
					assert.isBelow(e.clock - next.clock, 0.5);
				}
			}
		}
	}
	assert.isAbove(boards, 150);
	assert.closeTo(backUp / boards, 0.48, 0.12);
	// (Over 1,200 games: 0.67)
	assert.closeTo(soon / shots, 0.67, 0.12);
	assert.isAbove(tips / backUp, 0.15);
	assert.isBelow(tips / backUp, 0.6);
}, 120_000);
