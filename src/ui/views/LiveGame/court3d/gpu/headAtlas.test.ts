import { describe, expect, test } from "vitest";
import { atlasOf, atlasUsed, sideFor, slotIn, slotOut } from "./headAtlas.ts";

const overlap = (
	a: { x: number; y: number; side: number },
	b: { x: number; y: number; side: number },
) =>
	a.x < b.x + b.side &&
	b.x < a.x + a.side &&
	a.y < b.y + b.side &&
	b.y < a.y + a.side;

describe("headAtlas", () => {
	test("a picture's square: the least, or the next power of two up", () => {
		const a = atlasOf(1024, 16);
		expect(sideFor(a, 3, 5)).toBe(16);
		expect(sideFor(a, 16, 16)).toBe(16);
		expect(sideFor(a, 17, 4)).toBe(32);
		expect(sideFor(a, 40, 70)).toBe(128);
	});

	test("squares handed out never overlap, and all inside it", () => {
		const a = atlasOf(256, 16);
		const got = [];
		for (const side of [64, 16, 16, 32, 128, 16, 32, 64]) {
			const s = slotIn(a, side);
			expect(s).toBeDefined();
			expect(s!.side).toBe(side);
			expect(s!.x + s!.side).toBeLessThanOrEqual(256);
			expect(s!.y + s!.side).toBeLessThanOrEqual(256);
			for (const o of got) {
				expect(overlap(o, s!)).toBe(false);
			}
			got.push(s!);
		}
	});

	test("full: none; given back, room again, put back together whole", () => {
		const a = atlasOf(128, 16);
		const four = [0, 1, 2, 3].map(() => slotIn(a, 64)!);
		expect(slotIn(a, 16)).toBeUndefined();
		expect(atlasUsed(a)).toBe(1);
		slotOut(a, four[2]!);
		const small = slotIn(a, 16)!;
		expect(overlap(small, four[2]!)).toBe(true);
		slotOut(a, small);
		for (const s of four) {
			slotOut(a, s);
		}
		expect(atlasUsed(a)).toBe(0);
		// (All one square again: the whole of it to be had.)
		expect(slotIn(a, 128)).toEqual({ x: 0, y: 0, side: 128 });
	});

	test("a small one goes where the atlas is split already", () => {
		const a = atlasOf(256, 16);
		const first = slotIn(a, 16)!;
		slotIn(a, 128);
		const next = slotIn(a, 16)!;
		// (Beside the first, not splitting another of the big squares.)
		expect(next.x < 128 && next.y < 128).toBe(true);
		expect(overlap(first, next)).toBe(false);
	});

	test("half as tall: none under its middle, even once all are given back", () => {
		const a = atlasOf(128, 16, true);
		expect(a.tall).toBe(64);
		for (const _ of [0, 1]) {
			const two = [0, 1].map(() => slotIn(a, 64)!);
			expect(two.map((s) => [s.x, s.y])).toEqual([
				[0, 0],
				[64, 0],
			]);
			expect(atlasUsed(a)).toBe(1);
			expect(slotIn(a, 16)).toBeUndefined();
			for (const s of two) {
				slotOut(a, s);
			}
			expect(atlasUsed(a)).toBe(0);
		}
		expect(slotIn(a, 128)).toBeUndefined();
	});

	test("too big for it: none", () => {
		expect(slotIn(atlasOf(64, 16), 128)).toBeUndefined();
	});
});
