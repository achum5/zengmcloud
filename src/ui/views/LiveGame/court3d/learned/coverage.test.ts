import { assert, describe, test } from "vitest";
import { COVER_AT, COVER_TAB, coverPlace } from "./coverage.ts";

const RIM = [5.25, 25] as const;
// (The man with it out top going right off a screen, the screener rolling.)
const place = (c: number, tau: number, side = 1, u = 0, v = 0) => {
	const out = new Float64Array(2);
	const f = Math.max(0, tau) / 10;
	const h = [28 - 6 * f, 25 + side * 9 * f] as const;
	const k = [26 - 8 * f, 25 + side * 4] as const;
	coverPlace(
		out,
		c,
		tau,
		h[0],
		h[1],
		-6,
		side * 9,
		k[0],
		k[1],
		-8,
		0,
		RIM[0],
		RIM[1],
		side,
		u,
		v,
	);
	return {
		h: Math.hypot(out[0]! - h[0], out[1]! - h[1]),
		k: Math.hypot(out[0]! - k[0], out[1]! - k[1]),
		rim: Math.hypot(out[0]! - RIM[0], out[1]! - RIM[1]),
		at: [out[0]!, out[1]!] as const,
	};
};
const [SWITCH, TRAP, SHOW, DROP, LEVEL, SWITCHED, TRAPPING] = [
	0, 1, 2, 3, 4, 5, 6,
];

describe("the coverage called, played", () => {
	test("each call puts the screener's man where it says", () => {
		// (As it is set: dropped back, or up at the screen.)
		const at0 = [SWITCH, TRAP, SHOW, DROP, LEVEL].map((c) => place(c, 0));
		assert(at0[DROP]!.rim < at0[LEVEL]!.rim - 2);
		assert(at0[DROP]!.rim < at0[SHOW]!.rim - 2);
		assert(at0[DROP]!.h > at0[TRAP]!.h + 2);
		// (1.3 s on: on the ball in a switch or a trap, off it in a drop.)
		const on = [SWITCH, TRAP, SHOW, DROP].map((c) => place(c, 13));
		assert(on[SWITCH]!.h < 7);
		assert(on[TRAP]!.h < 7);
		assert(on[DROP]!.h > on[SWITCH]!.h + 1.5);
		// (... and the man who was on the ball on the screener.)
		const his = place(SWITCHED, 13);
		assert(his.k < his.h);
		assert(his.k < 6);
		// (... in a trap, on the ball with him.)
		assert(place(TRAPPING, 6).h < 6);
	});

	test("the same either side of the way to the rim", () => {
		for (let c = 0; c < COVER_TAB.length; c++) {
			for (const tau of [-10, -3, 0, 4.5, 26]) {
				const a = place(c, tau, 1, 0.5, -1).at;
				const b = place(c, tau, -1, 0.5, -1).at;
				assert(Math.abs(a[0] - b[0]) < 1e-9);
				assert(Math.abs(a[1] - 25 + (b[1] - 25)) < 1e-9);
			}
		}
	});

	test("goes from one knot to the next without a jump", () => {
		for (let c = 0; c < COVER_TAB.length; c++) {
			assert.strictEqual(COVER_TAB[c]!.length, COVER_AT.length);
			for (const k of COVER_AT) {
				const a = place(c, k - 1e-6).at;
				const b = place(c, k + 1e-6).at;
				assert(Math.hypot(a[0] - b[0], a[1] - b[1]) < 1e-3);
			}
		}
	});
});
