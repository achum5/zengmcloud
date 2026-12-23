import { assert, test } from "vitest";
import { follow, wantFrom } from "./stepper.ts";
import { followWith } from "./possession/follow.ts";
import { step, stood } from "./possession/movement.ts";
import { steerAlong } from "./routeSteering.ts";

const body = {
	run: 20,
	top: 25,
	go: 17,
	brake: 18,
	side: 16,
	jerk: 130,
	spin: 10,
};
const free = { hit: () => false, next: () => Infinity, last: () => -Infinity };

test("both planners hold the radius through a sustained bend in either direction", () => {
	for (const plan of [follow, followWith(body)]) {
		for (const direction of [-1, 1]) {
			const path = (t: number) => ({
				x: 47 + 20 * Math.cos((t * 15) / 20000),
				y: 25 + direction * 20 * Math.sin((t * 15) / 20000),
			});
			const samples = plan(wantFrom(path), 0, 7000, free).filter(
				(s) => s.t >= 2000,
			);
			const error =
				samples.reduce(
					(total, s) => total + Math.abs(Math.hypot(s.x - 47, s.y - 25) - 20),
					0,
				) / samples.length;
			assert.isBelow(error, 0.5);
		}
	}
});

test("steering leaves straight lines, missing samples and planted cuts alone", () => {
	const start = { x: 0, y: 0 },
		end = { x: 10, y: 0 };
	for (const point of [undefined, { x: 3, y: 0 }, { x: 5, y: 5 }, start, end]) {
		assert.strictEqual(
			steerAlong(
				wantFrom(() => point),
				0,
				start,
				end,
				1,
				16,
				{ x: 0, y: 0 },
			),
			end,
		);
	}
});

test("the lateral correction is bounded by the player's grip", () => {
	const end = { x: 10, y: 0 };
	const aim = steerAlong(
		wantFrom(() => ({ x: 5, y: 1 })),
		0,
		{ x: 0, y: 0 },
		end,
		0.5,
		8,
		{ x: 0, y: 0 },
	);
	assert.equal(aim.x, 10);
	assert.closeTo(aim.y, 1, 1e-9);
});

test("diagonal closeouts brake before carrying past the spot", () => {
	for (const side of [-8, 8]) {
		let m = { ...stood({ x: 0, y: 0 }), vx: 14, vy: side };
		const to = { x: 14 ** 2 / (2 * body.brake) + 14 * 0.2, y: 0 };
		let over = 0;
		for (let k = 0; k < 100; k++) {
			m = step(m, { to, effort: 1 }, body);
			over = Math.max(over, m.x - to.x);
		}
		assert.isBelow(over, 0.75);
		assert.closeTo(m.x, to.x, 1e-6);
		assert.closeTo(m.y, to.y, 1e-6);
	}
});

test("lateral travel matching the target is not a braking cost", () => {
	const start = { ...stood({ x: 0, y: 0 }), vx: 5, vy: 5 };
	const tracked = step(
		start,
		{ to: { x: 2, y: 0 }, toV: { x: 0, y: 5 }, effort: 1 },
		body,
	);
	const straight = step(
		{ ...start, vy: 0 },
		{ to: { x: 2, y: 0 }, effort: 1 },
		body,
	);
	assert.closeTo(tracked.vx, straight.vx, 1e-8);
	assert.closeTo(tracked.vy, 5, 1e-8);
});
