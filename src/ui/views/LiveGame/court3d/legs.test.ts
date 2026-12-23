import { assert, describe, test } from "vitest";
import { type Job, legsOf, spared } from "./legs.ts";
import type { CourtRatings } from "./ratings.ts";

const KEYS = [
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
] as const;
const JOBS: Job[] = ["up", "back", "loose", "guard"];
const man = (level: number, more: CourtRatings = {}): CourtRatings => ({
	...Object.fromEntries(KEYS.map((k) => [k, level])),
	...more,
});

describe("who saves his legs", () => {
	test("the man who runs the team eases up off the ball, his mates make it up", () => {
		const star = man(50, { pss: 80, oiq: 75, drb: 80 });
		const five = [star, man(45), man(50), man(48), man(52)];
		for (const job of JOBS) {
			const each = five.map((r) => legsOf(r, five, job));
			assert.isBelow(each[0]!, -0.03, job);
			// (Never out on his feet: a fifth at the most.)
			assert.isAbove(each[0]!, -0.2 - 1e-9, job);
			assert.closeTo(
				each.reduce((a, b) => a + b, 0),
				0,
				1e-9,
				job,
			);
		}
	});

	test("nobody does with five alike, or with no ratings to go by", () => {
		const same = [50, 50, 50, 50, 50].map((l) => man(l));
		for (const job of JOBS) {
			assert.closeTo(legsOf(same[0], same, job), 0, 1e-9);
			assert.strictEqual(legsOf(undefined, same, job), 0);
			assert.strictEqual(
				legsOf(same[0], [...same.slice(1), undefined], job),
				0,
			);
		}
	});

	test("on the man with the ball he goes as hard as anybody", () => {
		assert.strictEqual(spared(3), 0);
		assert.strictEqual(spared(20), 1);
	});
});
