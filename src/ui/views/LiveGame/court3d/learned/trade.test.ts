import { expect, test } from "vitest";
import { tradePlaces } from "./trade.ts";

// Two of them, ten feet apart and coming together till the 30th tenth, then apart.
const xy = () =>
	Array.from({ length: 61 }, (_, k) => {
		const off = 2 + Math.abs(k - 30) / 4;
		return Float32Array.of(20 + k / 10, 25, 20 + k / 10, 25 + off);
	});
const far = (q: Float32Array, p: Float32Array, i: number, j: number) =>
	Math.hypot(q[2 * i]! - p[2 * j]!, q[2 * i + 1]! - p[2 * j + 1]!);

test("they trade as they are nearest each other, by each other and not through", () => {
	const was = xy();
	const now = xy();
	const when = tradePlaces(now, 0, 1, 24)!;
	expect(Math.abs(when - 30)).toBeLessThanOrEqual(2);
	// (Till then where they were; after it each where the other would have been.)
	expect(far(now[10]!, was[10]!, 0, 0)).toBe(0);
	expect(far(now[60]!, was[60]!, 0, 1)).toBeLessThan(0.01);
	expect(far(now[60]!, was[60]!, 1, 0)).toBeLessThan(0.01);
	for (const [k, q] of now.entries()) {
		expect(far(q, q, 0, 1)).toBeGreaterThan(1.9);
		if (k > 0) {
			expect(far(q, now[k - 1]!, 0, 0)).toBeLessThan(1.6);
		}
	}
});

test("no time for it: as they were", () => {
	const was = xy().slice(0, 8);
	const now = xy().slice(0, 8);
	expect(tradePlaces(now, 0, 1, 4)).toBeUndefined();
	expect(now).toEqual(was);
});
