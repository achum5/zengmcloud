import { assert, describe, test } from "vitest";
import type { DataTableCell, DataTableRow } from "./index.tsx";
import { getCandidatesByCol } from "./SizerRows.tsx";

const toRows = (data: DataTableCell[][]): DataTableRow[] =>
	data.map((cells, key) => ({ key, data: cells }));

const widest = (
	data: DataTableCell[][],
	{
		prev,
		rankCol,
	}: {
		prev?: Parameters<typeof getCandidatesByCol>[0]["prevCandidatesByCol"];
		rankCol?: number;
	} = {},
) => {
	const { candidatesByCol, hasPrevCells } = getCandidatesByCol({
		colIndexes: [0],
		prevCandidatesByCol: prev,
		rankCol,
		rows: toRows(data),
	});
	return {
		candidatesByCol,
		hasPrevCells,
		cells: candidatesByCol.get(0)!.map(({ cell }) => cell),
	};
};

describe("getCandidatesByCol", () => {
	test("the three widest cells, widest first, each once", () => {
		assert.deepEqual(
			widest([["bb"], ["dddd"], ["a"], ["dddd"], ["ccc"], ["eeee"]]).cells,
			["dddd", "eeee", "ccc"],
		);
	});

	test("fewer, if there are no more", () => {
		assert.deepEqual(widest([["a"], ["a"]]).cells, ["a"]);
		assert.deepEqual(widest([]).cells, []);
	});

	test("not a message across the whole row", () => {
		const message = { value: "a long message", colSpanToEnd: true };
		assert.deepEqual(widest([[message], ["a"]]).cells, ["a"]);
	});

	test("ranks are as wide as the number of rows", () => {
		assert.deepEqual(widest([["abc"], ["d"]], { rankCol: 0 }).cells, [2]);
	});

	test("the widest cell is remembered when it's no longer there", () => {
		const before = widest([["aaaa"], ["bb"]]);
		assert.strictEqual(before.hasPrevCells, false);

		const after = widest([["bb"], ["c"]], { prev: before.candidatesByCol });
		assert.deepEqual(after.cells, ["aaaa", "bb", "c"]);
		assert.strictEqual(after.hasPrevCells, true);

		const same = widest([["bb"], ["aaaa"]], { prev: before.candidatesByCol });
		assert.deepEqual(same.cells, ["aaaa", "bb"]);
		assert.strictEqual(same.hasPrevCells, false);
	});

	test("a row's cells are made once, however many columns are measured", () => {
		let made = 0;
		getCandidatesByCol({
			colIndexes: [0, 1, 2],
			prevCandidatesByCol: undefined,
			rankCol: undefined,
			rows: [
				{
					key: 0,
					get data() {
						made += 1;
						return ["a", "b", "c"];
					},
				},
			],
		});
		assert.strictEqual(made, 1);
	});
});
