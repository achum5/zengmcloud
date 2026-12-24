import { describe, expect, test } from "vitest";
import { PASS_SCR_TILL, passScreenOdds, passScreenWhen } from "./passScreen.ts";
import { screenRate } from "./screenOff.ts";
import {
	throwFromOf,
	throwFromRow,
	throwGoneOf,
	throwGoneRow,
} from "./throwFrom.ts";

describe("a ball screen up top", () => {
	test("called off for a man gone in, never for one out top", () => {
		expect(screenRate(30)).toBe(1);
		expect(screenRate(26)).toBe(1);
		expect(screenRate(21)).toBeCloseTo(0.7, 9);
		expect(screenRate(19)).toBeLessThan(0.2);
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

	test("he is laid farther in to throw it to a man who shoots it", () => {
		for (const dt of [1.5, 2.5, 3.7]) {
			const shot = throwFromRow(dt, true);
			const on = throwFromRow(dt, false);
			const more = (row: number[]) =>
				[6, 10, 14].reduce(
					(sum, ft) => sum + throwFromOf(row, ft) - throwFromOf(row, ft + 16),
					0,
				);
			expect(more(shot)).toBeGreaterThan(more(on));
			// (And no farther from where he has it than he can go.)
			const gone = throwGoneRow(0.5, false);
			expect(throwGoneOf(gone, 3)).toBeGreaterThan(throwGoneOf(gone, 14) + 2);
		}
	});
});
