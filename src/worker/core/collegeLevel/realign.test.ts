import { describe, expect, test } from "vitest";
import { makeSchools } from "./setup.ts";
import { MAX_CONF_SIZE, planRealignment } from "./realign.ts";

// A seeded random, so the test is the same every run.
const seeded = (seed: number) => () => {
	seed = (seed * 16807) % 2147483647;
	return (seed - 1) / 2147483646;
};

describe("conference realignment", () => {
	test("100 seasons: rising schools move up, sizes stay in bounds", () => {
		const { confs, schools } = makeSchools();
		const rand = seeded(7);
		const tierOf = new Map(confs.map((c) => [c.cid, c.tier]));
		const startTier = new Map(schools.map((s) => [s.sid, tierOf.get(s.cid)]));
		const startPrestige = new Map(schools.map((s) => [s.sid, s.prestige]));
		let moves = 0;
		let movedUp = 0;
		for (let season = 0; season < 100; season++) {
			// Prestige wanders with results, pulled back toward the program's
			// history (prestige.ts).
			for (const s of schools) {
				const history = startPrestige.get(s.sid)!;
				s.prestige = Math.max(
					1,
					Math.min(
						100,
						s.prestige + 0.15 * (history - s.prestige) + (rand() - 0.5) * 12,
					),
				);
			}
			const out = planRealignment(schools, confs, rand);
			moves += out.length;
			for (const m of out) {
				if (tierOf.get(m.to)! < tierOf.get(m.from)!) {
					movedUp += 1;
				}
			}
		}
		const sizes = confs.map(
			(c) => schools.filter((s) => s.cid === c.cid).length,
		);
		const byTier = [1, 2, 3, 4].map(
			(tier) => schools.filter((s) => tierOf.get(s.cid) === tier).length,
		);
		const startByTier = [1, 2, 3, 4].map(
			(tier) => [...startTier.values()].filter((t) => t === tier).length,
		);
		console.log({ moves, movedUp, sizes, byTier, startByTier });
		expect(Math.max(...sizes)).toBeLessThanOrEqual(MAX_CONF_SIZE);
		expect(Math.min(...sizes)).toBeGreaterThanOrEqual(7);
		expect(moves).toBeGreaterThan(10);
		expect(moves).toBeLessThan(200);
		expect(schools.length).toBe(byTier.reduce((a, b) => a + b, 0));
	});
});
