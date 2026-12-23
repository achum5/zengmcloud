import { assert, beforeAll, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { PHASE } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { SeasonLines } from "./outlook.ts";

// What each deal weighed asks for is a new re-signing chance for everybody in
// it, and so new lines: kept for as long as the outlook, they were what a
// computer left simming ran out of memory on (2026-12-23).

beforeAll(() => {
	resetG();
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
});

const player = (pid: number, ovr = 50) =>
	({
		pid,
		contracts: [{ amounts: [5000, 5000, 5000, 5000, 5000], start: 2026 }],
		injury: { type: "Healthy", gamesRemaining: 0 },
		ratings: [{ ovr }],
		valueNoPot: ovr,
	}) as unknown as Player;

const ask = (lines: SeasonLines, p: Player, retention: number) =>
	lines.of(p, 2027, 40, retention, false);

test("never holds more than twice its size, however many deals are weighed", () => {
	const lines = new SeasonLines(100);
	for (let i = 0; i < 5000; i++) {
		ask(lines, player(i % 30), i / 5000);
		assert(lines.size <= 200, `${lines.size} held`);
	}
});

test("what is asked for again and again stays", () => {
	const lines = new SeasonLines(100);
	const p = player(1);
	const his = ask(lines, p, 0.5);
	for (let i = 0; i < 5000; i++) {
		ask(lines, player(2), i / 5000);
		if (i % 50 === 0) {
			assert.strictEqual(ask(lines, p, 0.5), his);
		}
	}
});

test("a player who has changed gets lines of his own", () => {
	const lines = new SeasonLines(100);
	const p = player(1);
	const his = ask(lines, p, 0.5);
	assert.notStrictEqual(ask(lines, player(1, 51), 0.5), his);
	assert.notStrictEqual(ask(lines, p, 0.6), his);
	assert.notStrictEqual(lines.of(p, 2027, 39, 0.5, false), his);
	assert.notStrictEqual(lines.of(p, 2027, 40, 0.5, true), his);
	assert.strictEqual(ask(lines, player(1), 0.5), his);
});
