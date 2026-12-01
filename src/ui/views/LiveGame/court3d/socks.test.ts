import { assert, describe, test } from "vitest";
import { SOCK_TOP } from "./gearEra.ts";
import {
	BRACE_TOP,
	CALF_TOP,
	FINGER_BONES,
	SOCK_STRIPE,
	TAPED_BONE,
	TIGHTS_STOP,
	WRIST_FROM,
	WRIST_TO,
	shadeOff,
	sockLines,
	sockStripeAt,
	sockUpOf,
	tapedFinger,
} from "./sculpt.ts";
import type { Skeleton } from "./poses.ts";

describe("socks", () => {
	test("so far up his shin, however his leg is posed", () => {
		const leg = (
			mid: [number, number, number],
			end: [number, number, number],
		) => ({
			mid: { f: mid[0], s: mid[1], u: mid[2] },
			end: { f: end[0], s: end[1], u: end[2] },
		});
		// Standing: up his shin is up. Kicked up behind him, flat: the same
		// distance from his ankle along it.
		const sk = {
			legR: leg([0, 0.3, 1.8], [0, 0.3, 0.3]),
			legL: leg([0, -0.3, 1.8], [-1.5, -0.3, 1.8]),
		} as unknown as Skeleton;
		const [r, l] = sockLines(sk);
		const up = (s: number[], p: [number, number, number]) =>
			p[0] * s[0]! + p[1] * s[1]! + p[2] * s[2]! - s[3]!;
		assert.closeTo(up(r!, [0, 0.3, 1.0]), 0.7, 1e-9);
		assert.closeTo(up(l!, [-0.8, -0.3, 1.8]), 0.7, 1e-9);
		assert.closeTo(up(l!, [-1.5, -0.3, 1.8]), 0, 1e-9);
	});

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
		const H = 1.35;
		const pitch = SOCK_STRIPE.width + SOCK_STRIPE.gap;
		const at = (x: number, n: number) => sockStripeAt(x * H, H, n);
		assert.strictEqual(at(0, 3), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + 0.001, 3), 0);
		assert.strictEqual(at(SOCK_STRIPE.from + SOCK_STRIPE.width + 0.001, 3), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + pitch + 0.001, 3), 1);
		assert.strictEqual(at(SOCK_STRIPE.from + 2 * pitch + 0.001, 3), 2);
		assert.strictEqual(at(SOCK_STRIPE.from + 2 * pitch + 0.001, 2), -1);
		assert.strictEqual(at(SOCK_STRIPE.from + 0.001, 0), -1);
	});

	test("a brace on his ankle under his sock's top; a calf sleeve over it", () => {
		const body = { H: 6.6, ankleH: 0.2, shin: 1.35 };
		const brace = sockUpOf(BRACE_TOP, body);
		assert.isAbove(brace, 0.2);
		assert.isBelow(brace, sockUpOf(SOCK_TOP.crew, body));
		assert.isAbove(CALF_TOP * body.shin, sockUpOf(SOCK_TOP.high, body));
		assert.isBelow(CALF_TOP, 1);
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

	test("a shade off a color: lighter on a dark one, darker on a light one", () => {
		const dark = shadeOff([27, 27, 32]);
		const light = shadeOff([244, 241, 234]);
		assert.isAbove(dark[0], 27);
		assert.isBelow(light[0], 244);
	});

	test("tights only so far down; wristbands so wide", () => {
		const body = { H: 6.6, ankleH: 0.2, shin: 1.35 };
		// Three-quarter tights stop over a crew sock, to-the-knee ones higher.
		assert.isAbove(
			TIGHTS_STOP.three * body.shin,
			sockUpOf(SOCK_TOP.crew, body),
		);
		assert.isAbove(TIGHTS_STOP.knee, TIGHTS_STOP.three);
		assert.isBelow(TIGHTS_STOP.knee, CALF_TOP + 0.1);
		assert.strictEqual(TIGHTS_STOP.full, 0);
		assert.isAbove(TIGHTS_STOP.shorts, 1);
		assert.isBelow(WRIST_FROM.long, WRIST_FROM.wide);
		assert.isBelow(WRIST_FROM.wide, WRIST_FROM.thin);
		assert.isBelow(WRIST_FROM.thin, WRIST_TO);
	});
});
