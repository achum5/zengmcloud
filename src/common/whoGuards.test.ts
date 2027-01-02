import { assert, test } from "vitest";
import { guardsOf, inOrder } from "./whoGuards.ts";

test("who has whom, there and back", () => {
	const pairs = [
		[12, 3],
		[7, 1],
		[30, 2],
	] as const;
	const said = inOrder(pairs);
	assert.deepEqual(said, [1, 3, 2]);
	assert.deepEqual(
		guardsOf(said, [30, 12, 7], [1, 2, 3]),
		new Map([
			[7, 1],
			[12, 3],
			[30, 2],
		]),
	);
});

test("not said of these men", () => {
	assert.isUndefined(guardsOf(undefined, [7, 12], [1, 2]));
	assert.isUndefined(guardsOf([1, 2, 3], [7, 12], [1, 2, 3]));
	assert.isUndefined(guardsOf([1, 4], [7, 12], [1, 2]));
	assert.isUndefined(guardsOf([1, 1], [7, 12], [1, 2]));
});
