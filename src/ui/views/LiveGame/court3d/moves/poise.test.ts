import { assert, test } from "vitest";
import {
	bellOf,
	poiseLean,
	poiseLow,
	poiseNear,
	poiseOwn,
	poiseWide,
	waiting,
	weightOver,
} from "./poise.ts";

test("down as the ball is near, up as it is far", () => {
	assert(poiseNear(8) > 0.4 && poiseNear(40) < -0.4);
	for (let ft = 1; ft < 60; ft++) {
		assert(poiseNear(ft) <= poiseNear(ft - 1));
	}
});

test("all of him goes together", () => {
	assert(poiseWide(1) > 1.3 && poiseWide(-1) < 0.75);
	assert(poiseLow(1) > poiseLow(-1));
	assert(poiseLean(1) > poiseLean(-1));
});

test("a man keeps to how he waits, no two alike", () => {
	const now: number[] = [];
	for (let pid = 0; pid < 200; pid++) {
		now.push(poiseOwn(pid, 60000));
		// Most of the time not changing at all, never all at once.
		let still = 0;
		let n = 0;
		for (let t = 0; t < 60000; t += 100) {
			const by = Math.abs(poiseOwn(pid, t + 100) - poiseOwn(pid, t));
			assert(by < 0.9, `${pid} ${t} ${by}`);
			still += by < 1e-9 ? 1 : 0;
			n += 1;
		}
		assert(still / n > 0.75);
	}
	const mean = now.reduce((s, x) => s + x, 0) / now.length;
	const sd = Math.sqrt(
		now.reduce((s, x) => s + (x - mean) ** 2, 0) / now.length,
	);
	assert(Math.abs(mean) < 0.2, `${mean}`);
	assert(sd > 0.7 && sd < 1.3, `${sd}`);
	assert.strictEqual(poiseOwn(12, 34567), poiseOwn(12, 34567));
	assert(Math.abs(bellOf(3, 1)) <= 3);
});

test("stood easy his weight is on one leg, set it is between them", () => {
	const mean = (poise: number) => {
		let s = 0;
		let n = 0;
		for (let pid = 0; pid < 40; pid++) {
			for (let t = 0; t < 60000; t += 500) {
				const over = weightOver(pid, t, poise);
				assert(Math.abs(over) < 0.4);
				s += Math.abs(over);
				n += 1;
			}
		}
		return s / n;
	};
	assert(mean(-1) > 2 * mean(1), `${mean(-1)} ${mean(1)}`);
});

test("waiting only while he is going nowhere", () => {
	assert.strictEqual(waiting(0, 0), 1);
	assert.strictEqual(waiting(8, 0), 0);
	assert.strictEqual(waiting(0, 12), 0);
});
