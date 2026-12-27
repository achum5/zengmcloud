import { assert, test } from "vitest";
import {
	readProspect,
	SCOUT_TRAIT_KEYS,
	type ScoutRated,
	type ScoutTrait,
} from "./scoutTraits.ts";

// Guards (short) who handle and pass, bigs (tall) who rebound and protect the
// rim, 30 of each, a little apart from one another.
const pool: ScoutRated[] = Array.from({ length: 60 }, (_, pid) => {
	const big = pid >= 30;
	const off = (pid % 30) / 300;
	return {
		pid,
		hgt: big ? 60 + (pid % 5) : 30 + (pid % 5),
		traits: Object.fromEntries(
			SCOUT_TRAIT_KEYS.map((trait) => [
				trait,
				(trait === "handle" || trait === "passing"
					? big
						? 0.2
						: 0.6
					: trait === "rebounding" || trait === "rimProtection"
						? big
							? 0.6
							: 0.2
						: 0.4) + off,
			]),
		),
	};
});
const man = (
	hgt: number,
	traits: Partial<Record<ScoutTrait, number>>,
): ScoutRated => ({
	pid: 1000,
	hgt,
	traits: {
		...Object.fromEntries(SCOUT_TRAIT_KEYS.map((trait) => [trait, 0.45])),
		...traits,
	},
});

test("a guard is held up against guards, for what's asked of guards", () => {
	const { strengths, weaknesses } = readProspect(
		man(32, {
			three: 0.9,
			passing: 0.62,
			handle: 0.5,
			rebounding: 0.21,
			rimProtection: 0.1,
		}),
		pool,
	);
	assert.strictEqual(strengths[0]!.trait, "three");
	assert.strictEqual(strengths[0]!.rank, 1);
	const weak = weaknesses.map((r) => r.trait);
	assert.include(weak, "handle");
	// The worst rim protector of them all, and no guard's report says so.
	assert.notInclude(weak, "rimProtection");
	assert.notInclude(weak, "rebounding");
});

test("everybody has a strength and a weakness, never the same one", () => {
	for (const level of [0, 0.45, 1]) {
		const p = man(
			61,
			Object.fromEntries(SCOUT_TRAIT_KEYS.map((trait) => [trait, level])),
		);
		const { strengths, weaknesses } = readProspect(p, pool);
		assert.isAtLeast(strengths.length, 1);
		assert.isAtMost(strengths.length, 4);
		assert.isAtLeast(weaknesses.length, 1);
		assert.isAtMost(weaknesses.length, 3);
		for (const { trait, rank, of } of [...strengths, ...weaknesses]) {
			assert.isAtLeast(rank, 1);
			assert.isAtMost(rank, of);
			assert.isBelow(
				[...strengths, ...weaknesses].filter((r) => r.trait === trait).length,
				2,
			);
		}
	}
});

test("a trait there's nothing to go by for is left out", () => {
	const p = man(32, { athleticism: undefined });
	const { strengths, weaknesses } = readProspect(p, pool);
	assert.isFalse(
		[...strengths, ...weaknesses].some((r) => r.trait === "athleticism"),
	);
});
