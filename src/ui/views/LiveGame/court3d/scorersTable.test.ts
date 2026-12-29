import { assert, test } from "vitest";
import { scorersTableFor } from "./scorersTable.ts";

test("both rows of media, their solid models and equipment follow the Barn table", () => {
	const flat = scorersTableFor(undefined);
	const raised = scorersTableFor(undefined, undefined, { side: 7.5, end: 7.5, drop: 2 });
	for (const key of ["people", "solid", "solidFront", "items"] as const) {
		assert.isAbove(flat[key].length, 0);
		assert.equal(flat[key].length, raised[key].length);
		for (const [i, { at }] of flat[key].entries()) {
			const moved = raised[key][i]!.at;
			assert.equal(moved.x, at.x);
			assert.closeTo(moved.y, at.y - 2.58, 1e-9);
			assert.closeTo(moved.z, at.z - 2, 1e-9);
		}
	}
});
