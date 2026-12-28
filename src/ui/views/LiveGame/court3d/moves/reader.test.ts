import { describe, expect, test } from "vitest";
import {
	ABDUCTED,
	readBent,
	readLow,
	readOut,
	readOver,
	straightOn,
	swungAhead,
	swungRound,
} from "./reader.ts";

describe("what the reader of film makes of a man, put right", () => {
	test("the way he leans: back up by its lean, less of it bent well over, none leaning back", () => {
		expect(readOver(15)).toBeCloseTo(8, 5);
		expect(readOver(60)).toBeCloseTo(3.2, 5);
		expect(readOver(-10)).toBe(0);
		// (Who was read further over still is: nobody is turned round by it.)
		for (let lean = -20; lean < 80; lean++) {
			expect(lean + 1 - readOver(lean + 1)).toBeGreaterThan(
				lean - readOver(lean),
			);
		}
	});

	test("his legs: longer, but no longer than they are", () => {
		expect(readLow(0, 2.7, 3, 0.05)).toBeCloseTo(0.135, 5);
		expect(readLow(0, 2.9, 3, 0.05)).toBeCloseTo(0.055, 5);
		expect(readLow(0.5, 2.97, 3, 0.05)).toBe(0);
		expect(readBent(4)).toBe(0);
		expect(readBent(30)).toBeGreaterThan(readBent(90));
	});

	test("his elbow in to him, not past where it hangs", () => {
		expect(readOut(ABDUCTED - 3)).toBe(0);
		for (let out = ABDUCTED; out < 60; out++) {
			expect(out - readOut(out)).toBeGreaterThanOrEqual(ABDUCTED);
		}
	});

	test("on the run his arm goes with the other side's foot, his shoulders against his hips", () => {
		expect(swungAhead(12, 1)).toBeGreaterThan(swungAhead(12, -1));
		expect(swungRound(12, 1)).toBeLessThan(0);
		expect(straightOn(10, 1)).toBe(1);
		expect(straightOn(10, 0)).toBe(0);
		expect(straightOn(1, 1)).toBe(0);
	});
});
