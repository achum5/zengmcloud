import { assert, test } from "vitest";
import { StepRows } from "./stepRows.ts";

const step = (k: number) => ({
	t: 1000 + 50 * k,
	x: k / 3,
	y: -k / 7,
	vx: Math.sin(k),
	vy: Math.cos(k),
});

test("a man's steps come back as they were put in, past one piece's length", () => {
	const rows = new StepRows();
	const put = Array.from({ length: 600 }, (_, k) => step(k));
	for (const q of put) {
		rows.push(q);
	}
	assert.strictEqual(rows.n, 600);
	assert.deepStrictEqual(rows.list(), put);
	assert.deepStrictEqual(rows.last, put[599]);
});

test("which step he was on: the last not after it, none before the first", () => {
	const rows = new StepRows();
	assert.strictEqual(rows.at(5), -1);
	for (let k = 0; k < 600; k++) {
		rows.push(step(k));
	}
	assert.strictEqual(rows.at(999), -1);
	assert.strictEqual(rows.at(1000), 0);
	assert.strictEqual(rows.at(1000 + 50 * 256 - 1), 255);
	assert.strictEqual(rows.at(1000 + 50 * 256), 256);
	assert.strictEqual(rows.at(1e9), 599);
});
