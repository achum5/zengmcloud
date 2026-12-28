import { expect, test } from "vitest";
import { buildersBeside } from "./codeRoom.ts";

test("a computer's builders beside the games it has up", () => {
	expect([0, 1, 2, 3, 4].map(buildersBeside)).toEqual([4, 4, 3, 2, 1]);
	// (Never none.)
	expect(buildersBeside(9)).toBe(1);
});
