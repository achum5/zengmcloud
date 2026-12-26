import { assert, describe, test } from "vitest";
import { forNext, keepIn, nextBegun } from "./keepRound.ts";

const keys = (m: Map<number, string>) => [...m.keys()];

describe("kept only round now", () => {
	test("the last so many put in, the oldest gone first", () => {
		const m = new Map<number, string>();
		for (let i = 0; i < 10; i++) {
			keepIn(m, i, "", 4);
		}
		assert.deepStrictEqual(keys(m), [6, 7, 8, 9]);
	});

	test("what is made ready for the next play stays till the one after it is begun on", () => {
		const next = nextBegun();
		const m = new Map<number, string>();
		keepIn(m, 0, "", 8);
		for (const k of [100, 101, 102]) {
			forNext(next, () => {
				keepIn(m, k, "next", 8);
			});
		}
		for (let i = 1; i < 50; i++) {
			keepIn(m, i, "", 8);
		}
		assert.deepStrictEqual(keys(m), [100, 101, 102, 45, 46, 47, 48, 49]);
		nextBegun(next);
		for (let i = 50; i < 54; i++) {
			keepIn(m, i, "", 8);
		}
		assert.deepStrictEqual(keys(m), [46, 47, 48, 49, 50, 51, 52, 53]);
	});

	test("never more than half the room, the play shown left the rest", () => {
		const next = nextBegun();
		const m = new Map<number, string>();
		for (let k = 100; k < 120; k++) {
			forNext(next, () => {
				keepIn(m, k, "next", 8);
			});
		}
		for (let i = 0; i < 30; i++) {
			keepIn(m, i, "", 8);
			assert.isTrue(m.has(i));
			assert.isAtMost(m.size, 8);
		}
		assert.deepStrictEqual(keys(m), [100, 101, 102, 103, 26, 27, 28, 29]);
	});
});
