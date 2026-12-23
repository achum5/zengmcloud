import { assert, describe, test } from "vitest";
import { marksName, readMarksName } from "./gearMarks.ts";

const SHEET = "https://example.com/2018.png";
const A = "https://example.com/a.png?x=1";

describe("marksName", () => {
	test("nothing picked: the season's sheet as it is", () => {
		assert.strictEqual(marksName(SHEET, undefined), SHEET);
		assert.isUndefined(marksName(undefined, undefined));
		assert.isUndefined(marksName("sheet.png", {}));
		assert.deepStrictEqual(readMarksName(SHEET), {
			sheet: SHEET,
			squares: [],
		});
	});

	test("a maker's mark in his squares, the league's left", () => {
		const { sheet, squares } = readMarksName(
			marksName(SHEET, { sleeve: A, sock: null })!,
		);
		assert.strictEqual(sheet, SHEET);
		assert.deepStrictEqual(squares, [
			{ at: 3, mark: A },
			{ at: 5, mark: undefined },
			{ at: 6, mark: undefined },
		]);
	});

	test("with no sheet, only what is picked", () => {
		assert.deepStrictEqual(readMarksName(marksName(undefined, { wrist: A })!), {
			sheet: undefined,
			squares: [{ at: 4, mark: A }],
		});
		assert.isUndefined(marksName(undefined, { wrist: null }));
	});

	test("one name for all who wear the same", () => {
		assert.strictEqual(
			marksName(SHEET, { sock: A, band: A }),
			marksName(SHEET, { band: A, sock: A }),
		);
	});
});
