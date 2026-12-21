import { assert, test } from "vitest";
import { stateName, stateOrProvinceName } from "./college.ts";

test("a state's or province's name for its letters", () => {
	assert.strictEqual(stateOrProvinceName("MA"), "Massachusetts");
	assert.strictEqual(stateOrProvinceName("ON"), "Ontario");
	assert.isUndefined(stateOrProvinceName("ZZ"));
	// (States alone where only states will do.)
	assert.isUndefined(stateName("ON"));
});
