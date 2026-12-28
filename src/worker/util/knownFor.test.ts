import { assert, describe, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import type { Player } from "../../common/types.ts";
import { knownFor } from "./knownFor.ts";

const row = (season: number, tid: number, value: number, over = {}) => ({
	season,
	tid,
	playoffs: false,
	gp: 70,
	min: 2000,
	ows: value,
	dws: 0,
	ewa: value,
	...over,
});
const player = (...stats: object[]) =>
	({ stats }) as unknown as Pick<Player, "stats">;

describe("the team a player is known for", () => {
	test("the one he did the most for, in his best season there", () => {
		const p = player(
			row(2008, 1, 12), // his best season, but only one of them
			row(2017, 2, 9),
			row(2018, 2, 11),
			row(2019, 2, 10),
			row(2027, 3, 1), // and the last team he passed through
		);
		assert.deepStrictEqual(knownFor(p), { season: 2018, tid: 2 });
	});

	test("playoffs don't count, unless they are all he has", () => {
		const run = row(2019, 3, 30, { playoffs: true });
		assert.strictEqual(knownFor(player(row(2018, 2, 5), run))?.tid, 2);
		assert.strictEqual(knownFor(player(run))?.tid, 3);
	});

	test("seasons he never played in, and a player who never did", () => {
		const out = { gp: 0, min: 0 };
		assert.strictEqual(
			knownFor(player(row(2018, 2, 0), row(2019, 3, 0, out)))?.tid,
			2,
		);
		assert.isUndefined(knownFor(player(row(2019, 3, 0, out))));
		assert.isUndefined(knownFor(player()));
	});

	test("his pro career or his college one", () => {
		const p = player(row(2018, schoolTid(4), 20), row(2019, 2, 5));
		assert.strictEqual(knownFor(p)?.tid, 2);
		assert.strictEqual(knownFor(p, "college")?.tid, schoolTid(4));
	});
});
