import { describe, expect, test } from "vitest";
import { wayPull } from "./offWays.ts";

describe("a screen by where the two are going", () => {
	test("likelier for a man whose way runs by the one setting it", () => {
		// (From the corner up past a man at the elbow, or the other way.)
		const by = wayPull(20, 5, 30, 25, 25, 18, 24, 14);
		const away = wayPull(20, 5, 10, 3, 25, 18, 30, 30);
		expect(by).toBeGreaterThan(away + 0.5);
	});

	test("less for a man who stays where he is", () => {
		const runs = wayPull(20, 5, 30, 20, 26, 14, 26, 13);
		const stays = wayPull(20, 5, 20, 5, 26, 14, 26, 13);
		expect(runs).toBeGreaterThan(stays + 1);
	});

	test("the same at either side of the floor", () => {
		expect(wayPull(20, 5, 30, 20, 26, 14, 26, 13)).toBeCloseTo(
			wayPull(20, 45, 30, 30, 26, 36, 26, 37),
			9,
		);
	});
});
