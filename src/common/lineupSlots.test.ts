import { assert, test } from "vitest";
import { lineupSlotOrder } from "./lineupSlots.ts";

test("orders a five PG to C, ties in lineup order", () => {
	const five = ["SG", "PG", "C", "SG", "F"];
	const order = lineupSlotOrder(
		five.map((pos, i) => ({ pos, i })),
		(p) => p.pos,
	);
	assert.deepStrictEqual(
		order.map((p) => p.i),
		[1, 0, 3, 4, 2],
	);
});
