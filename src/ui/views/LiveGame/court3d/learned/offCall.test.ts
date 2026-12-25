import { describe, expect, test } from "vitest";
import { offCall, offSoonest, type OffCallOn } from "./offCall.ts";

// (Man 1 to run off a screen by man 2; 0 has the ball, 6 is man 1's own man,
// 7 man 2's.)
const floor = (
	his: [number, number] = [21, 8],
	ball: [number, number] = [30, 40],
): OffCallOn => {
	const xy = [...ball, 18, 6, 22, 16, 5, 45, 5, 25];
	xy[12] = his[0];
	xy[13] = his[1];
	xy[14] = 20;
	xy[15] = 18;
	// (Man 1 goes by man 2, who stays about where he is.)
	const ends = [...xy];
	ends[2] = 28;
	ends[3] = 26;
	return {
		xy,
		ends,
		ball: 0,
		next: 1,
		until: 2.5,
		ran: 0,
		since: 3,
		rimX: 5.25,
		rimY: 25,
	};
};
const odds = (how: OffCallOn) => offCall(how, 1, 2, 6, 7);

describe("which screen off the ball is run", () => {
	test("one for a man guarded close more than for one left alone", () => {
		expect(odds(floor())).toBeGreaterThan(odds(floor([8, 20])) + 1);
	});

	test("one he goes by more than one he goes away from", () => {
		const away = floor();
		away.ends[2] = 6;
		away.ends[3] = 2;
		expect(odds(floor())).toBeGreaterThan(odds(away) + 1);
	});

	test("one for the man who has it next more than for another", () => {
		const other = { ...floor(), next: 3 };
		expect(odds(floor())).toBeGreaterThan(odds(other));
	});

	test("not beside the man with the ball", () => {
		expect(odds(floor())).toBeGreaterThan(odds(floor([21, 8], [26, 20])) + 2);
	});

	test("starts no sooner than the men in it can be there", () => {
		const near = floor();
		expect(offSoonest(near.xy, 1, 2, 6)).toBeLessThan(10);
		const far = floor([5, 2]);
		expect(offSoonest(far.xy, 1, 2, 6)).toBeGreaterThan(15);
		near.xy[2] = 21;
		near.xy[3] = 13;
		near.xy[12] = 22;
		near.xy[13] = 15;
		expect(offSoonest(near.xy, 1, 2, 6)).toBe(0);
	});
});
