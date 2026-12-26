import { expect, test } from "vitest";
import { inByRim, SECOND_IN } from "./mateRoom.ts";

test("one mate laid in by the rim keeps the next out of there, and nobody else", () => {
	expect(SECOND_IN).toBeLessThan(0);
	expect(inByRim(3)).toBe(1);
	expect(inByRim(8)).toBe(1);
	expect(inByRim(10)).toBeCloseTo(0.5);
	expect(inByRim(12)).toBe(0);
	expect(inByRim(23)).toBe(0);
	expect(inByRim(Infinity)).toBe(0);
});
