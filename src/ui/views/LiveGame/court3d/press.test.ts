import { assert, describe, test } from "vitest";
import { type Torso, torsoShape } from "./bodyShape.ts";
import { degreesToMeet, leanOnto } from "./press.ts";
import { bodyOf } from "./poses.ts";

// TWO BODIES UP AGAINST EACH OTHER (see press.ts): how far the two tip to
// meet is what it takes, no more.

// A man stood up straight at x, facing along it (or back down it), tipped
// `deg` over his feet that way, and `aside` across.
const man = (x: number, faces: 1 | -1, deg = 0, aside = 0): Torso => {
	const body = bodyOf();
	const rad = Math.PI / 180;
	const at = (z: number) => ({
		x: x + faces * Math.sin(deg * rad) * z,
		y: Math.sin(aside * rad) * z,
		z,
	});
	return torsoShape(at(3.4), at(5.1), [0, faces], [0, faces], at(6.1), body, 0);
};

describe("two men up against each other", () => {
	test("tipped that far, they just meet", () => {
		for (const d of [1.4, 1.8, 2.2]) {
			const { along, aside } = degreesToMeet(man(0, 1), man(d, -1), 1, 0);
			assert.isAbove(along, 0);
			// (B goes along (uy, -ux): down y.)
			const A = man(0, 1, along / 2, aside / 2);
			const B = man(d, -1, along / 2, -aside / 2);
			const left = degreesToMeet(A, B, 1, 0).along;
			// (Or their heads do, side by side as far as they go.)
			const heads =
				Math.hypot(A.h.x - B.h.x, A.h.y - B.h.y, A.h.z - B.h.z) -
				(A.hr + B.hr) * 1.15;
			assert.isAbove(heads, -0.1, `${d} apart`);
			assert.isAbove(left, -1, `${d} apart`);
			assert.isTrue(left < 1 || heads < 0.1, `${d} apart: ${left}, ${heads}`);
		}
	});

	test("the further apart, the further over; in each other, back off", () => {
		const of = (d: number) => degreesToMeet(man(0, 1), man(d, -1), 1, 0).along;
		assert.isBelow(of(1.4), of(1.8));
		assert.isBelow(of(1.8), of(2.2));
		assert.isBelow(of(0.5), 0);
	});

	test("nobody leans on a man too far off to reach", () => {
		assert.strictEqual(leanOnto(5), 5);
		assert.strictEqual(leanOnto(-3), -3);
		assert.strictEqual(leanOnto(40), 0);
		let last = Infinity;
		for (let d = 17; d < 40; d++) {
			assert.isAtMost(leanOnto(d), last);
			last = leanOnto(d);
		}
	});
});
