import { describe, expect, test } from "vitest";
import { PASS_SCR_TILL, passScreenOdds, passScreenWhen } from "./passScreen.ts";
import { screenRate } from "./screenOff.ts";
import { throwFromOf, throwFromRow } from "./throwFrom.ts";

describe("a ball screen up top", () => {
	test("called off for a man gone in, never for one out top", () => {
		expect(screenRate(30)).toBe(1);
		expect(screenRate(26)).toBe(1);
		expect(screenRate(21)).toBeCloseTo(0.65, 9);
		// (In there more than enough come by themselves.)
		expect(screenRate(16)).toBeLessThan(0.1);
	});

	test("comes with the pass from a tall man who threw it from near", () => {
		const odds = (kind: 0 | 1 | 2, ft: number, taller: number) =>
			passScreenOdds({ kind, ft, toward: 0, taller }, 26, 8, 3);
		expect(odds(0, 3, 0)).toBeGreaterThan(odds(1, 14, 0));
		expect(odds(1, 6, 0)).toBeGreaterThan(odds(1, 14, 0));
		expect(odds(1, 6, 0)).toBeGreaterThan(odds(1, 6, 4) + 2);
		for (const kind of [0, 1, 2] as const) {
			for (const ft of [2, 9, 15, 30]) {
				for (const u of [0, 0.5, 1]) {
					const at = passScreenWhen(kind, ft, u);
					expect(at).toBeGreaterThanOrEqual(0);
					expect(at).toBeLessThanOrEqual(PASS_SCR_TILL);
				}
			}
		}
	});

	test("a man to hold it a while is laid out top to throw it", () => {
		const long = throwFromRow(4);
		expect(throwFromOf(long, 27)).toBeGreaterThan(throwFromOf(long, 8) + 0.5);
		const soon = throwFromRow(0.5);
		expect(throwFromOf(soon, 27)).toBe(throwFromOf(soon, 8));
	});
});
