import { assert, describe, test } from "vitest";
import type { Game } from "../../../common/types.ts";
import { createLiveRows } from "./liveRows.ts";

const row = (gid: number) =>
	({
		gid,
		scoring: [10, 0, 2],
		periodEnds: [720, 1440, 2160, 2880],
		teams: [{ players: [] }, { players: [] }],
	}) as unknown as Game;

const setup = () => {
	const here = new Map<number, Game>();
	const asked: number[][] = [];
	let loads = 0;
	const rows = createLiveRows({
		getRow: async (gid) => here.get(gid),
		getGoingIn: async (games) => {
			asked.push(games.map(({ gid }) => gid));
			return new Map(
				games.map(({ gid }) => [gid, { records: ["1-0", "0-1"] }]),
			);
		},
		onLoaded: () => {
			loads += 1;
		},
	});
	return { asked, here, loads: () => loads, rows };
};
const settle = () => new Promise((resolve) => setTimeout(resolve, 5));

describe("what goes with the live scores", () => {
	test("each game's row is read once, when it's there", async () => {
		const { asked, here, loads, rows } = setup();
		here.set(1, row(1));
		rows.want([1, 2]);
		await settle();
		assert.isDefined(rows.book(1));
		assert.isUndefined(rows.book(2));
		assert.deepStrictEqual(Object.keys(rows.goingIn()), ["1"]);
		assert.strictEqual(loads(), 1);

		// (The other's comes in a moment later.)
		here.set(2, row(2));
		rows.want([1, 2]);
		await settle();
		assert.isDefined(rows.book(2));
		rows.want([1, 2]);
		await settle();
		assert.deepStrictEqual(asked, [[1], [2]]);
		assert.strictEqual(loads(), 2);
	});

	test("the same object to send till a game comes or goes", async () => {
		const { here, rows } = setup();
		here.set(1, row(1));
		here.set(2, row(2));
		rows.want([1, 2]);
		await settle();
		const both = rows.goingIn();
		rows.want([1, 2]);
		assert.strictEqual(rows.goingIn(), both);
		rows.want([2]);
		assert.isUndefined(rows.book(1));
		assert.deepStrictEqual(Object.keys(rows.goingIn()), ["2"]);
	});

	test("nothing of a league that's gone", async () => {
		const { here, rows } = setup();
		here.set(1, row(1));
		rows.want([1]);
		rows.clear();
		await settle();
		assert.isUndefined(rows.book(1));
		assert.deepStrictEqual(rows.goingIn(), {});
	});
});
