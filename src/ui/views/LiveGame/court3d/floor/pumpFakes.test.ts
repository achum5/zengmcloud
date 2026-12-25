import { expect, test } from "vitest";
import {
	BITE_JUMP,
	FAKE_MS,
	FAKE_ROOM,
	fakeOdds,
	fakeWhen,
	straightOn,
} from "./pumpFakes.ts";

test("faked on long touches in the middle with a man near, seldom else", () => {
	expect(fakeOdds(2.5, 16, 4)).toBeGreaterThan(0.2);
	expect(fakeOdds(0.7, 16, 4)).toBeLessThan(0.01);
	expect(fakeOdds(2.5, 30, 12)).toBeLessThan(0.05);
	expect(fakeOdds(2.5, 40, 4)).toBe(0);
});

test("after the catch, and over before the next thing he does", () => {
	for (const held of [FAKE_ROOM, 1500, 4000]) {
		for (const u of [0, 0.5, 0.999]) {
			const at = fakeWhen(held, u);
			expect(at).toBeGreaterThanOrEqual(260);
			expect(at + FAKE_MS).toBeLessThan(held);
		}
	}
});

test("he goes up as high as he is long off the floor, on one line", () => {
	expect(BITE_JUMP[2]).toBeGreaterThan(0.6);
	expect(BITE_JUMP[2]).toBeLessThan(1.1);
	const a = { x: 0, y: 0 };
	expect(straightOn(a, { x: 2, y: 0.2 }, { x: 4, y: 0 })).toBe(true);
	expect(straightOn(a, { x: 2, y: 2 }, { x: 4, y: 0 })).toBe(false);
});
