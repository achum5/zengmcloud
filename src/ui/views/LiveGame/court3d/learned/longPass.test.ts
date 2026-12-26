import { assert, test } from "vitest";
import { paceAt, paceCell, paceToGo } from "./catchPace.ts";
import { backAgain, GAVE_ON, othersThen } from "./gaveIt.ts";
import { formWay, keyMost } from "./oneWay.ts";
import { comeNear, farFromShot, ownWay } from "./ownTouch.ts";
import { soonFar } from "./soonFar.ts";
import { nearEnough, passLenOf, passLenRow, throwAcross } from "./throwFrom.ts";

test("a mate far from the shooter is no way to him with little time left", () => {
	// (With 1.1 s to the shooter's own touch: near him, fine; across the
	// floor, hardly ever; with 3 s, wherever he is.)
	assert.isAbove(ownWay(1.1, 8), 0.7);
	assert.isBelow(ownWay(1.1, 34), 0.3);
	assert.strictEqual(ownWay(3, 34), 1);
	for (let far = 0; far < 60; far += 5) {
		assert.isAtMost(ownWay(1.5, far + 5), ownWay(1.5, far));
	}
});

test("a catcher goes as quick as the way to where he throws it from asks", () => {
	const cell = paceCell(24, 5, 20);
	const went = (p: number, n: number) => {
		let ft = 0;
		for (let k = 1; k <= n; k++) {
			ft += paceAt(cell, k, p) / 10;
		}
		return ft;
	};
	// (Nowhere to go, or quick enough as drawn: his own draw.)
	assert.strictEqual(paceToGo(cell, 0.3, 20, 0), 0.3);
	assert.strictEqual(paceToGo(cell, 0.3, 20, went(0.3, 20) - 0.1), 0.3);
	// (Further than that: there in time, or as quick as they go.)
	const far = went(0.7, 20);
	assert.isAtLeast(went(paceToGo(cell, 0.3, 20, far), 20), far);
	assert.strictEqual(paceToGo(cell, 0.3, 20, 200), 0.98);
	assert.strictEqual(paceToGo(cell, 0.99, 20, 200), 0.99);
});

test("a man is laid to throw it from pass length, not from across the floor", () => {
	for (const toShoot of [false, true]) {
		for (const dt of [0.5, 1.5, 2.5, 4, 7, 12]) {
			const row = passLenRow(dt, toShoot);
			assert.isBelow(passLenOf(row, 34), passLenOf(row, 20));
			assert.isTrue(Number.isFinite(passLenOf(row, 90)));
		}
	}
});

test("nobody across the floor is thrown it in no time", () => {
	// (Asked again with it in his hands: half a second on, a man 40 ft off next
	// to never against one 12 ft off; 4 s on, all one.)
	assert.isBelow(soonFar(true, 5, 40) / soonFar(true, 5, 12), 0.001);
	assert.isAbove(soonFar(true, 40, 40) / soonFar(true, 40, 12), 0.5);
	for (const again of [false, true]) {
		assert.isTrue(Number.isFinite(soonFar(again, 0, 0)));
		assert.isTrue(Number.isFinite(soonFar(again, 90, 90)));
	}
});

test("he comes near enough before he throws it", () => {
	assert.strictEqual(nearEnough(-5), 1);
	assert.strictEqual(nearEnough(3), 1);
	assert.isBelow(nearEnough(10), 0.2);
	assert.isAbove(nearEnough(40), 0);
	// (The shooter's own touch: at once from close by, not from across.)
	assert.strictEqual(comeNear(15), 0);
	assert.isAbove(comeNear(45), 10);
	assert.strictEqual(farFromShot(20), 1);
	assert.isBelow(farFromShot(45), 0.5);
});

test("a man by half court comes in", () => {
	// (25 ft to make up in 3 s, stood still: most of it asked for, all of it of a
	// man still on his way out.)
	assert.isAtLeast(keyMost(3), 20);
	assert.isAtLeast(keyMost(3, true), 25);
});

test("a man who has thrown it runs on, and seldom has it straight back", () => {
	assert.isBelow(backAgain(0.5), 0.2);
	assert.isAbove(backAgain(3.5), backAgain(1));
	for (const dt of [1.5, 3, 5]) {
		const on = formWay(GAVE_ON, dt, 0);
		assert.isAbove(on(16), on(4));
		assert.isAbove(on(4), on(-12));
	}
	// (One of the rest has it then instead: as often thrown by any time as before.)
	const pick = [0, 0.5, -0.4, -1];
	const dt = [
		[-2, -1, -3],
		[-1, -1, -2],
		[-1, -3, -1],
		[0, 0, 0],
	];
	const p = (k: number, b: number) =>
		(Math.exp(pick[k]!) * Math.exp(dt[k]![b]!)) /
		dt[k]!.reduce((sum, v) => sum + Math.exp(v), 0);
	const up = othersThen(pick, dt, 1);
	for (let b = 0; b < 3; b++) {
		const rest = p(0, b) + p(2, b) + p(3, b);
		assert.approximately(
			rest * up[b]! + p(1, b) * backAgain((2 * b + 1) / 10),
			rest + p(1, b),
			1e-9,
		);
	}
});

test("the man who brought it up a side goes on to throw it from there", () => {
	// (Off the middle, 3 s to go: out on his side sooner than in the middle.)
	for (const y of [-14, 14]) {
		const by = throwAcross(3, y, 0);
		const side = Math.sign(y);
		assert.isAbove(by(side * 18), by(side * 4));
		assert.isAbove(by(side * 18), by(0));
	}
	// (In the middle, off to a side, the one he is going to first.)
	const right = throwAcross(3, 0, 6);
	assert.isAbove(right(20), right(0));
	assert.isAbove(right(20), right(-20));
	// (The same on either side, and no jumps between what it was fitted at.)
	for (const dt of [0.5, 1, 1.7, 2.2, 3, 4.5, 8]) {
		for (let y = -24; y < 24; y++) {
			assert.closeTo(
				throwAcross(dt, 9, 3)(y),
				throwAcross(dt, -9, -3)(-y),
				1e-9,
			);
			assert.isBelow(
				Math.abs(throwAcross(dt, 9, 3)(y) - throwAcross(dt + 0.05, 9, 3)(y)),
				0.2,
			);
		}
	}
});
