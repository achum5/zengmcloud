import { describe, expect, test } from "vitest";
import { isStaleChunkError } from "./staleChunk.ts";

describe("isStaleChunkError", () => {
	test("a lazy part of the game gone with an old version, in each browser", () => {
		for (const message of [
			"Failed to fetch dynamically imported module: https://bbgmcloud.vercel.app/gen/ui-chunk-C3pHZAu-.js",
			"Importing a module script failed.",
			"error loading dynamically imported module: https://bbgmcloud.vercel.app/gen/ui-chunk-C3pHZAu-.js",
		]) {
			expect(isStaleChunkError(new TypeError(message))).toBe(true);
		}
	});

	test("whatever shape the error comes in", () => {
		expect(
			isStaleChunkError(
				"TypeError: Failed to fetch dynamically imported module: https://bbgmcloud.vercel.app/gen/ui-chunk-Cs9avkhv.js",
			),
		).toBe(true);
		expect(
			isStaleChunkError({ message: "Importing a module script failed." }),
		).toBe(true);
		expect(isStaleChunkError(undefined)).toBe(false);
		expect(isStaleChunkError({ message: 1 })).toBe(false);
	});

	test("anything else", () => {
		expect(
			isStaleChunkError(
				new SyntaxError("Identifier 'W' has already been declared"),
			),
		).toBe(false);
		expect(isStaleChunkError(new Error("League not found."))).toBe(false);
	});
});
