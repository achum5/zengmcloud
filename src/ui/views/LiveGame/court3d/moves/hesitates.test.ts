import { assert, test } from "vitest";
import { HESITATES_STEP, hesitatingAt, hesitationsIn } from "./hesitates.ts";

// Up the floor at a pace (feet a second) for every step of the way, and off to
// the side of it from step `turns` on, if he turns.
const goes = (paces: number[], turns = Infinity) => {
	const at = [{ x: 0, y: 0 }];
	for (const [k, pace] of paces.entries()) {
		const { x, y } = at.at(-1)!;
		const d = (pace * HESITATES_STEP) / 1000;
		at.push(k < turns ? { x: x + d, y } : { x, y: y + d });
	}
	return at;
};
const times = (n: number, pace: number) =>
	Array.from({ length: n }, () => pace);
const STOPS = [...times(8, 12), 9, 6, 3, 2, 3, 7, 10, ...times(8, 13)];

test("all but stopped and on the same way again, he hesitates, when he is slowest", () => {
	const [one, ...more] = hesitationsIn(goes(STOPS), 5000);
	assert.strictEqual(more.length, 0);
	assert.closeTo(one!.t, 5000 + 11.5 * HESITATES_STEP, HESITATES_STEP);
	assert.isAbove(one!.hard, 0.9);
});

test("no hesitation: a steady pace, a stop, a start, off another way", () => {
	for (const at of [
		goes(times(24, 12)),
		goes([...times(8, 12), 9, 6, 3, ...times(12, 0)]),
		goes([...times(12, 0), 3, 6, 9, ...times(8, 12)]),
		goes(STOPS, 11),
	]) {
		assert.deepEqual(hesitationsIn(at, 0), []);
	}
});

test("up tall as he slows, down as he goes, smoothly, and neither before nor after", () => {
	const all = [{ t: 2000, hard: 1 }];
	const at = (t: number) => {
		const into: [number, number] = [9, 9];
		hesitatingAt(all, t, into);
		return into;
	};
	assert.deepEqual(at(1500), [0, 0]);
	assert.deepEqual(at(3100), [0, 0]);
	assert.closeTo(at(2000)[0], 1, 1e-9);
	assert.closeTo(at(2330)[1], 1, 1e-9);
	assert.closeTo(at(2330)[0], 0, 1e-9);
	let was = at(1500);
	for (let t = 1500; t < 3100; t += 10) {
		const now = at(t);
		assert.isBelow(Math.abs(now[0] - was[0]), 0.06);
		assert.isBelow(Math.abs(now[1] - was[1]), 0.06);
		was = now;
	}
});
