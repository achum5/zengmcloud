import { assert, describe, test } from "vitest";
import { SOCK_TOP } from "./gearEra.ts";
import {
	FINGER_BONES,
	SOCK_STRIPE,
	TAPED_BONE,
	sockStripeAt,
	sockUpOf,
	tapedFinger,
} from "./sculpt.ts";
import { BRACE_TOP } from "./worn.ts";

describe("socks", () => {
	test("as high as on a real man, under his knee", () => {
		const body = { H: 6.6, ankleH: 0.2, shin: 1.35 };
		// A crew sock's top where it is on a real man; to under his knee,
		// most of the way up his shin, and the rest in order between.
		assert.closeTo(sockUpOf(SOCK_TOP.crew, body), 6.6 * 0.115 - 0.2, 1e-9);
		assert.closeTo(sockUpOf(SOCK_TOP.low, body), 6.6 * 0.09 - 0.2, 1e-9);
		assert.closeTo(sockUpOf(SOCK_TOP.high, body), 1.35 * 0.82, 1e-9);
		const ups = (["low", "crew", "mid", "long", "high"] as const).map((h) =>
			sockUpOf(SOCK_TOP[h], body),
		);
		for (let i = 1; i < ups.length; i++) {
			assert.isAbove(ups[i]!, ups[i - 1]!);
		}
		assert.isBelow(ups.at(-1)!, body.shin);
	});

	test("stripes round the top", () => {
		const pitch = SOCK_STRIPE.width + SOCK_STRIPE.gap;
		const at = sockStripeAt;
		assert.strictEqual(at(0, 3), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + 0.001, 3), 0);
		assert.strictEqual(at(SOCK_STRIPE.from + SOCK_STRIPE.width + 0.001, 3), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + pitch + 0.001, 3), 1);
		assert.strictEqual(at(SOCK_STRIPE.from + 2 * pitch + 0.001, 3), 2);
		assert.strictEqual(at(SOCK_STRIPE.from + 2 * pitch + 0.001, 2), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + 0.001, 0), -1);
	});

	test("a brace on his ankle under his sock's top", () => {
		const body = { H: 6.6, ankleH: 0.2, shin: 1.35 };
		const brace = sockUpOf(BRACE_TOP, body);
		assert.isAbove(brace, 0.2);
		assert.isBelow(brace, sockUpOf(SOCK_TOP.crew, body));
	});

	test("tape on the two bones of a finger nearest its knuckle", () => {
		assert.isAbove(FINGER_BONES[1], TAPED_BONE);
		assert.isBelow(FINGER_BONES[2], TAPED_BONE);
		assert.isTrue(tapedFinger(0b1100, 3));
		assert.isTrue(tapedFinger(0b1100, 2));
		assert.isFalse(tapedFinger(0b1100, 1));
		assert.isFalse(tapedFinger(0b1111, 4));
		assert.isTrue(tapedFinger(0b10000, 4));
		assert.isFalse(tapedFinger(0b11111, 5));
		assert.isFalse(tapedFinger(0b1111, -1));
	});
});
