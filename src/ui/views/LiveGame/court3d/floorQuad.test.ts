import { assert, test } from "vitest";
import { floorQuadVertices } from "./floorQuad.ts";

const deck = { x0: -7.5, x1: 101.5, y0: -7.5, y1: 57.5 };
const full = { x0: -13, x1: 107, y0: -12, y1: 62 };

test("the raised apron stops at the fascia without rescaling artwork", () => {
	const points = floorQuadVertices(full, deck)!;
	for (const [i, x, y] of [
		[0, deck.x0, deck.y0],
		[5, deck.x1, deck.y0],
		[10, deck.x1, deck.y1],
		[15, deck.x0, deck.y1],
	] as const) {
		assert.equal(points[i], x);
		assert.equal(points[i + 1], y);
		assert.closeTo(full.x0 + points[i + 3]! * 120, x, 0.00001);
		assert.closeTo(full.y0 + points[i + 4]! * 74, y, 0.00001);
	}
});

test("preserves inbounds pictures, crops one edge and rejects disjoint images", () => {
	const court = { x0: 0, y0: 0, x1: 94, y1: 50 };
	assert.deepEqual(floorQuadVertices(court, deck), floorQuadVertices(court));
	const right = floorQuadVertices({ ...court, x1: 116 }, deck)!;
	assert.equal(right[8], 0.875);
	assert.equal(right[9], 0);
	assert.equal(floorQuadVertices({ ...full, x1: deck.x0 }, deck), undefined);
});
