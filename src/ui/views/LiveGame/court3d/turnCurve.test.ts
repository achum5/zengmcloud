import { assert, test } from "vitest";
import { turnBetween, turnOffset } from "./turnCurve.ts";

test("turn speed matches across beats, including stops and reversals", () => {
	const h = 1e-6;
	for (const b of [0.04, 0.3, 0, -0.1]) {
		const left = (0.2 - turnOffset(0, 0.2, b, 1 - h)) / h;
		const right = turnOffset(0.2, b, 0, h) / h;
		assert.closeTo(left, right, 2e-6);
		if (b <= 0) {
			assert.closeTo(left, 0, 1e-6);
		}
	}
});

test("a slow beat between quick turns never overshoots or reverses", () => {
	for (const d of [-0.01, 0, 0.01]) {
		let prev = 0;
		for (let i = 0; i <= 100; i++) {
			const y = turnOffset(40 * d, d, 25 * d, i / 100);
			assert.isAtLeast((y - prev) * d, 0);
			prev = y;
		}
		assert.equal(prev, d);
	}
});

test("steady turns preserve timing across the angle boundary", () => {
	const rad = Math.PI / 180;
	for (const u of [0, 0.25, 0.5, 0.75, 1]) {
		const angle = turnBetween(177 * rad, 179 * rad, -179 * rad, -177 * rad, u);
		assert.closeTo(angle, (179 + 2 * u) * rad, 1e-12);
	}
});
