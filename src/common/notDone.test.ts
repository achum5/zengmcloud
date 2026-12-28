import { assert, test } from "vitest";
import { answerOf, NotDone, readAnswer } from "./notDone.ts";

const overThere = async (call: () => unknown) => {
	try {
		return readAnswer(structuredClone(await answerOf(async () => call())));
	} catch (error) {
		return error;
	}
};

test("the page hears from the worker that a call wasn't done", async () => {
	const error = await overThere(() => {
		throw new NotDone("The league is simming.");
	});
	assert.instanceOf(error, NotDone);
	assert.strictEqual((error as Error).message, "The league is simming.");
});

test("anything else comes as it was", async () => {
	for (const value of [undefined, null, 0, "", "no", [], [1], { a: 1 }]) {
		assert.deepEqual(await overThere(() => value), value);
	}
	let error: unknown;
	try {
		await answerOf(async () => {
			throw new TypeError("Broken.");
		});
	} catch (error_) {
		error = error_;
	}
	assert.instanceOf(error, TypeError);
});
