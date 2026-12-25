import { assert, describe, test } from "vitest";
import {
	IN_HELP,
	IN_MOST,
	IN_TAB,
	inBy,
	inDriven,
	inHelp,
	inRoom,
	inRow,
	told,
} from "./behindHelp.ts";

describe("3D game: a mate in behind the help, as NBA men went", () => {
	test("which row: his man gone to the ball, or the ball driven in", () => {
		// (At home, the ball not driven in, or out past where anything is
		// asked: none.)
		assert.strictEqual(inRow(15, 20, 0), -1);
		assert.strictEqual(inRow(3, IN_MOST, 9), -1);
		assert.isAtLeast(inRow(15, 20, 9), 0);
		assert.strictEqual(inHelp(inRow(3, 20, 0)), 0);
		assert.strictEqual(inHelp(inRow(8, 20, 0)), 1);
		assert.strictEqual(inHelp(inRow(15, 20, 9)), IN_HELP.length);
		// (Every row in the table.)
		for (const dBall of [3, 8, 15]) {
			for (const r of [2, 12, 18, 25]) {
				for (const vin of [0, 9]) {
					const row = inRow(dBall, r, vin);
					if (row >= 0) {
						assert.isFinite(inBy(row, 12, 0, 0.5));
						assert.isFinite(inRoom(row, 12, 10, 0.5));
					}
				}
			}
		}
		assert.strictEqual(IN_TAB.length, IN_HELP.length + 1);
		// (Which say the ball is driven in.)
		assert.isTrue(inDriven(inRow(3, 20, 9)));
		assert.isFalse(inDriven(inRow(3, 20, 0)));
		assert.isFalse(inDriven(-1));
	});

	test("the nearer he is to due somewhere, the more he goes there and the less by chance", () => {
		// (How far apart two draws of his own leave him, and how far a foot more
		// to go moves him.)
		const chance = (T: number) => told(1, 0, T) - told(-1, 0, T);
		const way = (T: number) => told(0, 0.2, T) - told(0, 0, T);
		for (const [a, b] of [
			[0.5, 1],
			[1, 2],
			[2, 3],
			[3, 6],
		] as const) {
			assert.isBelow(chance(a), chance(b));
		}
		assert.isBelow(chance(0.5), 0.5);
		assert.isAbove(chance(3), 1.5);
		for (const T of [0.3, 0.5, 1, 3, 6, 20]) {
			assert.isAbove(way(T), 0);
			// (Never past where NBA men went.)
			assert.isAtMost(told(0, 50, T), 2.5);
		}
	});

	test("his man gone to a drive he goes in; on his way in already, further; at home, less", () => {
		const gone = inRow(3, 8, 9);
		const home = inRow(15, 8, 9);
		assert.isBelow(inBy(gone, 14, 2, 0.5), -0.5);
		assert.isBelow(inBy(gone, 14, 2, 0.5), inBy(home, 14, 2, 0.5));
		assert.isBelow(inBy(gone, 14, 12, 0.5), inBy(gone, 14, 2, 0.5) - 1);
		// (His draw: in deep to barely.)
		for (const v of [-5, 0, 5, 10, 20]) {
			let last = -Infinity;
			for (const u of [0.05, 0.2, 0.5, 0.8, 0.95]) {
				const by = inBy(gone, 14, v, u);
				assert.isAbove(by, last);
				last = by;
			}
		}
	});

	test("the ball going up in close: a class by itself, and mates go in on it", () => {
		const up = inRow(15, 6, 0, true);
		assert.notStrictEqual(up, inRow(15, 6, 9));
		assert.isTrue(inDriven(up));
		let by = 0;
		let on = 0;
		for (const u of [0.1, 0.3, 0.5, 0.7, 0.9]) {
			by += inBy(up, 8, 0, u) / 5;
			on += inBy(inRow(15, 6, 9), 8, 0, u) / 5;
		}
		assert.isBelow(by, 0);
		assert.isBelow(by, on);
	});

	test("stood by the rim he steps out, making room", () => {
		const row = inRow(15, 12, 9);
		let by = 0;
		for (const u of [0.1, 0.3, 0.5, 0.7, 0.9]) {
			by += inBy(row, 1, 0, u) / 5;
		}
		assert.isAbove(by, 0.1);
	});
});
