import { assert, test } from "vitest";
import { GRAVITY } from "./bounce.ts";
import { beatOf, goesUp, handUp, heldOff, howHigh } from "./upForIt.ts";

const often = (him: {
	cost: number;
	reb: number;
	held: boolean;
	others?: number;
}) => {
	let n = 0;
	for (let i = 0; i < 2000; i++) {
		n += goesUp({ ...him, pid: i % 17 }, i * 977, him.others ?? 0) ? 1 : 0;
	}
	return n / 2000;
};

test("a good rebounder more often, one behind a man of theirs less, and less the more it asks", () => {
	const him = { cost: 0, reb: 0.5, held: false };
	const his = often(him);
	assert(often({ ...him, reb: 0.95 }) > often({ ...him, reb: 0.1 }) + 0.1);
	assert(often({ ...him, held: true }) < his * 0.7);
	assert(often({ ...him, cost: 0.6 }) < his * 0.7);
	// (As hard as a man can run for it and more, never.)
	assert.strictEqual(often({ ...him, cost: 2 }), 0);
	// (Somebody up at it beside him already: seldom.)
	assert(often({ ...him, others: 1 }) < his / 2);
});

test("each in his own time", () => {
	const at = Array.from({ length: 500 }, (_, i) => beatOf(i % 17, i * 977));
	at.sort((a, b) => a - b);
	assert(at[450]! - at[50]! > 0.6);
});

test("held off by a man between him and the ball, not one beside him", () => {
	const spot = { x: 0, y: 0 };
	const me = { x: 5, y: 0 };
	assert(heldOff(me, spot, [{ x: 3, y: 0.5 }]));
	assert(!heldOff(me, spot, [{ x: 5, y: 2 }]));
	assert(!heldOff(me, spot, [{ x: 7, y: 0 }]));
	assert(!heldOff({ x: 9, y: 0 }, spot, [{ x: 3, y: 0 }]));
});

test("a leaper gets up higher than a man who can't jump, the same ball", () => {
	for (let i = 0; i < 200; i++) {
		const [poor, good] = [0, 1].map((jmp) => howHigh(5, i * 977, 0.5, jmp));
		assert(good! > 1.5 * poor!);
		assert(poor! > 0.1 && good! < 2.2);
	}
});

test("one hand at the ball, off the floor between the two beats it was given", () => {
	const act = handUp(1000, 1400, 0.64, true, {
		at: { x: 84, y: 25, z: 9 },
		t: 1200,
	});
	const long = act.t1 - act.t0;
	assert.approximately(act.t0 + act.jump![0] * long, 1000, 1e-6);
	assert.approximately(act.t0 + act.jump![1] * long, 1400, 1e-6);
	assert.strictEqual(act.oneHand, "L");
	assert(Math.abs((GRAVITY / 8) * 0.4 * 0.4 - act.jump![2]) < 0.02);
});
