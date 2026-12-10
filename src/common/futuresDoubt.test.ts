import { assert, test } from "vitest";
import {
	drawWorlds,
	normalQuantile,
	studentTCdf,
	studentTQuantile,
} from "./futuresDoubt.ts";

test("t and normal quantiles", () => {
	assert.closeTo(normalQuantile(0.975), 1.959964, 1e-5);
	assert.closeTo(normalQuantile(0.001), -3.090232, 1e-5);
	assert.closeTo(studentTQuantile(0.975, 6), 2.446912, 1e-5);
	assert.closeTo(studentTQuantile(0.995, 3), 5.840909, 1e-5);
	assert.closeTo(studentTCdf(-2.446912, 6), 0.025, 1e-6);
	assert.closeTo(studentTQuantile(0.9, Infinity), 1.281552, 1e-5);
});

test("each team runs through every stratum of its doubt once", () => {
	const n = 64;
	const worlds = drawWorlds({
		tids: [3, 5],
		sd: () => 1,
		doubt: { scale: 2, dof: 6 },
		firstDay: () => 0,
		days: 20,
		n,
		seed: 1,
	});
	const misses = (tid: number) =>
		worlds.map((w) => w.miss.get(tid)!).sort((a, b) => a - b);
	assert.deepEqual(misses(3), misses(5));
	// Symmetric, centred.
	assert.closeTo(
		misses(3).reduce((s, x) => s + x, 0),
		0,
		1e-9,
	);
	// Not the same order for both teams.
	assert.notDeepEqual(
		worlds.map((w) => w.miss.get(3)),
		worlds.map((w) => w.miss.get(5)),
	);
});

test("a man is hurt in the worlds his rate says, and his team is weaker while he's out", () => {
	const n = 1000;
	const hazard = 0.02;
	const days = 25;
	const worlds = drawWorlds({
		tids: [0],
		sd: () => 0,
		hurtRisks: new Map([
			[
				0,
				[
					{
						hazard,
						// Always out 5 days.
						lengths: [0, 0, 0, 0, 0, 1],
						drop: [0, -1, -2, -3],
					},
				],
			],
		]),
		firstDay: () => 0,
		days,
		n,
		seed: 2,
	});
	const hurt = worlds.filter((w) => w.hurt.has(0));
	// Hurt in one of the games before the last day.
	const expected = n * (1 - (1 - hazard) ** (days - 1));
	assert.closeTo(hurt.length, expected, 2);
	for (const w of hurt) {
		const row = w.hurt.get(0)!;
		const first = row.findIndex((x) => x !== 0);
		// Out (4 days left, past the last entry: the last), then playing
		// through as he heals, then back.
		assert.deepEqual(
			row.slice(first, first + 5).filter((_, i) => first + i < days),
			[-3, -3, -2, -1]
				.slice(0, Math.min(4, days - first))
				.concat(first + 4 < days ? [0] : []),
		);
	}
});
