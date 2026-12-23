import { assert, describe, test } from "vitest";
import { acrossOf, heelOver, leftBehind, toesUp } from "./swing.ts";

const most = (f: (u: number) => number): number => {
	let x = 0;
	for (let u = 0; u <= 1; u += 0.01) {
		x = Math.max(x, f(u));
	}
	return x;
};

describe("how a foot goes through a step", () => {
	test("up off the floor and back down onto it, flat", () => {
		for (const pace of [0, 2, 6, 10, 14, 25]) {
			for (const across of [0, 0.5, 1]) {
				assert.closeTo(toesUp(pace, across, 0), 0, 1e-9);
				assert.closeTo(toesUp(pace, across, 1), 0, 1e-9);
				assert.closeTo(heelOver(pace, across, 1), 0, 1e-9);
				for (let u = 0; u < 1; u += 0.01) {
					// (Never through it, and never thrown from one height to
					// another.)
					assert.isAtLeast(toesUp(pace, across, u), 0);
					assert.isBelow(
						Math.abs(toesUp(pace, across, u + 0.01) - toesUp(pace, across, u)),
						0.05,
					);
					assert.isBelow(
						Math.abs(
							heelOver(pace, across, u + 0.01) - heelOver(pace, across, u),
						),
						4,
					);
				}
			}
		}
	});

	test("the quicker he runs the higher it comes; across or back, near flat", () => {
		let was = 0;
		for (const pace of [2, 5, 8, 11, 14]) {
			const up = most((u) => toesUp(pace, 0, u));
			assert.isAbove(up, was);
			was = up;
		}
		assert.isAbove(was, 0.6);
		for (const pace of [2, 5, 8]) {
			assert.isBelow(
				most((u) => toesUp(pace, 1, u)),
				0.17,
			);
			assert.isBelow(
				most((u) => heelOver(pace, 1, u)),
				25,
			);
		}
	});

	test("left behind him as he goes off it, then through under him", () => {
		for (const pace of [0, 2, 6, 10, 14, 19, 25]) {
			for (const across of [0, 0.5, 1]) {
				assert.closeTo(leftBehind(pace, across, 0), 0, 1e-9);
				assert.closeTo(leftBehind(pace, across, 1), 0, 1e-9);
				for (let u = 0; u < 1; u += 0.01) {
					assert.isBelow(
						Math.abs(
							leftBehind(pace, across, u + 0.01) - leftBehind(pace, across, u),
						),
						0.015,
					);
				}
			}
		}
		// (Running, by more than walking: his thigh out behind his hips.)
		assert.isAbove(
			most((u) => leftBehind(14, 0, u)),
			0.1,
		);
		assert.isAbove(
			most((u) => leftBehind(14, 0, u)),
			most((u) => leftBehind(3, 0, u)),
		);
	});

	test("which way he goes, off the way he faces", () => {
		assert.equal(acrossOf(0), 0);
		assert.equal(acrossOf(-Math.PI / 2), 1);
		assert.equal(acrossOf(Math.PI), 1);
		assert.closeTo(acrossOf(Math.PI / 4), 0.5, 1e-9);
	});
});
