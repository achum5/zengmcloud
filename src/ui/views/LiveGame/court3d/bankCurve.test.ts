import { assert, test } from "vitest";
import { bankFrom } from "./bank.ts";

const bend =
	(speed: number, side = 1) =>
	(t: number) => ({
		x: 2 * Math.sin((speed * t) / 2000),
		y: side * 2 * Math.cos((speed * t) / 2000),
	});

test("braking through a tight turn eases the shoulders back to level", () => {
	let prior = bankFrom(bend(7.5), 5000);
	assert.isAbove(prior, 0.5);
	for (let i = 749; i >= 450; i--) {
		const lean = bankFrom(bend(i / 100), 5000);
		assert.isAtMost(lean, prior + 1e-10);
		assert.isBelow(prior - lean, 0.01);
		assert.closeTo(bankFrom(bend(i / 100, -1), 5000), -lean, 1e-10);
		prior = lean;
	}
	assert.equal(prior, 0);
});

test("overlapping turn windows read each position once and preserve the full calculation", () => {
	const path = (t: number) => ({ x: t / 75, y: 2 * Math.sin(t / 250) });
	for (let t = 500; t < 3000; t += 17) {
		let reads = 0;
		const lean = bankFrom((at) => {
			reads++;
			return path(at);
		}, t);
		assert.equal(reads, 7);
		assert.closeTo(lean, bankFrom(path, t, 130, [0, 65, 130]), 1e-10);
	}
});
