import { expect, test } from "vitest";
import { ownCatchFar, ownRate } from "./rimCatch.ts";

test("a big man has it nearer where he shoots, and goes up with it sooner, by his ratings and by chance", () => {
	const big = { hgt: 75, drb: 40 };
	const guard = { hgt: 30, drb: 70 };
	const far = (who: typeof big, u: number) =>
		ownCatchFar(2, true, true, u, who);
	expect(far(big, 0.5)).toBeGreaterThan(7);
	expect(far(big, 0.5)).toBeLessThan(13);
	expect(far(guard, 0.5)).toBeGreaterThan(16);
	// (Now and then as far out as a guard's.)
	expect(far(big, 0.97)).toBeGreaterThan(far(guard, 0.4));
	expect(ownRate(big)).toBeGreaterThan(1.2);
	expect(ownRate(guard)).toBeLessThan(0.8);
});
