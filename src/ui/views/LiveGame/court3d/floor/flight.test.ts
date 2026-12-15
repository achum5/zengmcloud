import { assert, test } from "vitest";
import { flightOf } from "./inGame.ts";

// Up at the rim off his run, a finisher flies on in a straight line at the
// pace his last strides leave him (floor/inGame.ts intoHisFlight): NBA
// dunkers are in the air at 0.6 to 0.9 of the pace they came in at.
const spot = { x: 5, y: 25 };

test("a man coming hard goes up further out and keeps most of his pace", () => {
	const run = { x: 14, y: 25 };
	const fly = flightOf(run, 16, spot, 0.3);
	const keep = Math.hypot(fly.v.x, fly.v.y);
	assert.isAtLeast(keep, 0.6 * 16 - 1e-9);
	assert.isAtMost(keep, 0.9 * 16 + 1.5 + 1e-9);
	// (Toward the spot, and on it when it leaves his hands.)
	assert.isBelow(fly.v.x, 0);
	assert.closeTo(fly.at.x + fly.v.x * 0.3, spot.x, 1e-9);
	assert.closeTo(fly.at.y + fly.v.y * 0.3, spot.y, 1e-9);
	assert.isAbove(fly.at.x - spot.x, 2.5);
});

test("a man walking in goes up in close, hardly moving", () => {
	const run = { x: 6, y: 25 };
	const fly = flightOf(run, 3, spot, 0.3);
	const keep = Math.hypot(fly.v.x, fly.v.y);
	assert.isAtMost(keep, 0.9 * 3 + 1.5 + 1e-9);
	assert.isBelow(fly.at.x - spot.x, 1.3);
});

test("a man already on the spot does not drift off it", () => {
	const fly = flightOf(spot, 0, spot, 0.3);
	assert.deepEqual(fly.v, { x: 0, y: 0 });
	assert.deepEqual(fly.at, spot);
});
