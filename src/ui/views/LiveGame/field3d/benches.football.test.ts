import { describe, expect, test } from "vitest";
import {
	BENCH_LEN,
	BENCH_SEAT_Z,
	BENCH_SIDES,
	BENCH_X,
} from "./gridironBowl.ts";
import { BENCH_OFF, FIELD_L, FIELD_W, SIDE_ROOM } from "./geometry.ts";
import { BENCHES } from "./sideline.ts";

describe("the team benches in the 3D venue", () => {
	test("match the sideline model: three 24 ft benches at its centres", () => {
		expect(BENCH_X.length).toBe(BENCHES.length);
		for (const [i, [x0, x1]] of BENCHES.entries()) {
			expect(BENCH_X[i]).toBeCloseTo((x0 + x1) / 2, 6); // centred on it
			expect(x1 - x0).toBeCloseTo(BENCH_LEN, 6); // and as long
		}
	});

	test("sit just off each sideline, inside the apron", () => {
		const [far, near] = BENCH_SIDES;
		expect(far).toBeCloseTo(-BENCH_OFF, 6);
		expect(near).toBeCloseTo(FIELD_W + BENCH_OFF, 6);
		// clear of the field and short of the wall
		expect(-far).toBeGreaterThan(0);
		expect(-far).toBeLessThan(SIDE_ROOM);
		expect(near - FIELD_W).toBeLessThan(SIDE_ROOM);
	});

	test("stay within the field's length, seat at a sensible height", () => {
		for (const cx of BENCH_X) {
			expect(cx - BENCH_LEN / 2).toBeGreaterThan(0);
			expect(cx + BENCH_LEN / 2).toBeLessThan(FIELD_L);
		}
		expect(BENCH_SEAT_Z).toBeGreaterThan(1);
		expect(BENCH_SEAT_Z).toBeLessThan(2);
	});
});
