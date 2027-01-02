import { describe, expect, test } from "vitest";
import { GRAVITY } from "../bounce.ts";
import { passAirMs, passRoll, passSpeed, type Thrown } from "./passAir.ts";

// How far a ball `ms` in the air rises over the line from hand to hand (ft).
const rise = (ms: number) => (GRAVITY * (ms / 1000) ** 2) / 8;

describe("learned/passAir", () => {
	test("on a line, not a lob: a 20 ft pass rises about a foot, hands to hands", () => {
		// (NBA, 8 SportVU games: 0.54 s from the one man's hands to the
		// other's, 20 to 25 ft apart, 0.46 at 16 to 20.)
		const ms = passAirMs("straight", 20, 0.5);
		expect(ms).toBeGreaterThan(440);
		expect(ms).toBeLessThan(540);
		expect(rise(ms)).toBeLessThan(1.1);
	});
	test("as quick across the floor as NBA passes that far", () => {
		// (Ft/s: the middle one of each, 10 SportVU games.)
		for (const [apart, v] of [
			[12, 23.5],
			[20, 34.4],
			[28, 40.4],
		] as const) {
			expect(Math.abs(passSpeed("straight", apart, 0.5, 9) - v)).toBeLessThan(
				2.5,
			);
		}
	});
	test("over the top, thrown on a line as well", () => {
		for (const apart of [14, 20, 28]) {
			expect(rise(passAirMs("over", apart, 0.5))).toBeLessThan(2.2);
		}
	});
	test("farther is longer in the air and quicker, harder is shorter", () => {
		for (const how of ["straight", "over", "bounce"] as Thrown[]) {
			for (let apart = 10; apart < 60; apart += 2) {
				for (const u of [0, 0.3, 0.5, 0.8, 1]) {
					expect(passAirMs(how, apart + 2, u)).toBeGreaterThanOrEqual(
						passAirMs(how, apart, u) - 1e-9,
					);
				}
				expect(passSpeed(how, apart, 0.9)).toBeGreaterThan(
					passSpeed(how, apart, 0.1),
				);
			}
		}
	});
	test("a good passer throws it harder", () => {
		expect(passRoll(0.5, 1)).toBeGreaterThan(passRoll(0.5, 0));
		expect(passRoll(0.5, undefined)).toBe(0.5);
	});
});
