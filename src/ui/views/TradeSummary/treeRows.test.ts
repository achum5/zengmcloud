import { assert, describe, test } from "vitest";
import type { TreeAsset, TreeEnd } from "../../../worker/util/tradeTree.ts";
import { treeLeft, treeRows } from "./treeRows.ts";

const asset = (name: string, end: TreeEnd, stat = 0): TreeAsset => ({
	key: name,
	name,
	stat,
	end,
});
const still: TreeEnd = { type: "still" };
const unused: TreeEnd = { type: "pick" };
const traded = (eid: number, got: TreeAsset[]): TreeEnd => ({
	type: "traded",
	trade: { eid, season: 2030, abbrev: "ATL", alsoSent: [], got },
});
const along = (eid: number, name: string): TreeEnd => ({
	type: "tradedWith",
	eid,
	name,
	season: 2030,
	abbrev: "ATL",
});

const drawn = (got: TreeAsset[]) =>
	treeRows(got).map(
		({ assets, elsewhere, lines }) =>
			lines
				.map(
					(line) => ({ none: " ", through: "|", tee: "+", elbow: "L" })[line],
				)
				.join("") +
			assets.map(({ name }) => name).join(",") +
			(elsewhere ? "*" : ""),
	);

describe("treeRows", () => {
	test("a straight swap: a line each, no tree", () => {
		assert.deepStrictEqual(
			drawn([asset("a", still), asset("b", { type: "released" })]),
			["a", "b"],
		);
	});

	test("what went in one deal sits together, what came back under the last", () => {
		assert.deepStrictEqual(
			drawn([
				asset("a", traded(1, [asset("x", still), asset("y", still)])),
				asset("b", still),
				asset("c", along(1, "a")),
			]),
			["a", "c", "+x", "Ly", "b"],
		);
	});

	test("lines run past a branch only while more hangs off them", () => {
		assert.deepStrictEqual(
			drawn([
				asset(
					"a",
					traded(1, [
						asset("b", traded(2, [asset("c", still)])),
						asset("d", traded(3, [asset("e", along(2, "b"))])),
					]),
				),
			]),
			["a", "+b", "|Lc", "Ld", " Le*"],
		);
	});

	test("picks not used yet share the last line", () => {
		assert.deepStrictEqual(
			drawn([asset("p1", unused), asset("a", still), asset("p2", unused)]),
			["a", "p1,p2"],
		);
	});
});

test("treeLeft: who is still there from every branch, best first", () => {
	const { players, picks } = treeLeft([
		asset("a", still, 1),
		asset("b", traded(1, [asset("c", still, 5), asset("p", unused)]), 9),
		asset("d", { type: "retired", season: 2031 }, 20),
	]);
	assert.deepStrictEqual(
		players.map(({ name }) => name),
		["c", "a"],
	);
	assert.deepStrictEqual(
		picks.map(({ name }) => name),
		["p"],
	);
});
