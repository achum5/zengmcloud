import { assert, test } from "vitest";
import { paceAt, paceCell, paceToGo } from "./catchPace.ts";
import { passLenOf, passLenRow } from "./mateRoom.ts";
import { ownWay } from "./ownTouch.ts";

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
	for (const dt of [0.5, 1.5, 2.5, 4, 7, 12]) {
		const row = passLenRow(dt);
		assert.isBelow(passLenOf(row, 34), passLenOf(row, 20));
		assert.isTrue(Number.isFinite(passLenOf(row, 90)));
	}
});
