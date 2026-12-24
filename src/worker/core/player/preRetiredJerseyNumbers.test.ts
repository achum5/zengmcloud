import { assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import checkJerseyNumberRetirement from "./checkJerseyNumberRetirement.ts";
import genJerseyNumber, { heldJerseyNumbers } from "./genJerseyNumber.ts";
import {
	cpuPreRetireJerseyNumbers,
	mustPreRetireJerseyNumber,
	preRetireJerseyNumber,
} from "./preRetiredJerseyNumbers.ts";

// A pre-retired number (Alex 12-18): the team retires it when the player
// retires, and nobody else wears it for the team till then. CPU teams
// pre-retire their greats'.

const SEASON = 2030;

const makePlayer = (
	pid: number,
	tid: number,
	jerseyNumber: string,
	// (WS + EWA) / 2 for the team, one season: over 80 is a number the
	// team retires.
	value: number,
	statsTid = tid,
) => {
	const p = player.generate(tid, 28, SEASON - 8, true, DEFAULT_LEVEL) as Player;
	p.pid = pid;
	p.jerseyNumber = jerseyNumber;
	p.stats = [
		{
			tid: statsTid,
			season: SEASON - 1,
			playoffs: false,
			gp: 82,
			jerseyNumber,
			ewa: value,
			ows: value / 2,
			dws: value / 2,
		},
	] as unknown as Player["stats"];
	return p;
};

const team = (tid: number) => ({
	tid,
	region: `Region${tid}`,
	name: `Name${tid}`,
	abbrev: `T${tid}`,
	retiredJerseyNumbers: [],
});

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("userTid", 9);
	g.setWithoutSavingToDB("userTids", [9]);
	g.setWithoutSavingToDB("aiJerseyRetirement", true);
});

describe("held numbers", () => {
	test("only the player a number is pre-retired for may wear it", () => {
		const t = {
			retiredJerseyNumbers: [],
			preRetiredJerseyNumbers: [{ number: "35", pid: 1, season: SEASON }],
		};
		assert.include(heldJerseyNumbers(t, { wearers: [2] }), "35");
		assert.notInclude(heldJerseyNumbers(t, { wearers: [1] }), "35");
	});

	test("nobody else on the team is given it", async () => {
		await resetCache({
			players: [],
			teams: [
				{
					...team(0),
					preRetiredJerseyNumbers: [{ number: "35", pid: 1, season: SEASON }],
				},
			],
		});
		const newcomer = makePlayer(2, 0, "35", 1);
		assert.notStrictEqual(await genJerseyNumber(newcomer), "35");

		// He keeps it if he comes back.
		const himself = makePlayer(1, 0, "35", 1);
		assert.strictEqual(await genJerseyNumber(himself), "35");
	});
});

test("pre-retiring takes the number off a teammate wearing it", async () => {
	const star = makePlayer(1, 3, "35", 100, 0);
	const teammate = makePlayer(2, 0, "35", 1);
	await resetCache({
		players: [star, teammate],
		teams: [team(0), team(3)],
	});

	await preRetireJerseyNumber({ tid: 0, pid: 1, number: "35" });

	const t = await idb.cache.teams.get(0);
	assert.deepStrictEqual(t!.preRetiredJerseyNumbers, [
		{ number: "35", pid: 1, season: SEASON },
	]);
	assert.notStrictEqual((await idb.cache.players.get(2))!.jerseyNumber, "35");
	// Nothing logged till he retires.
	assert.strictEqual((await idb.cache.events.getAll()).length, 0);

	// Taken back: free again.
	await preRetireJerseyNumber({ tid: 0, pid: 1, number: undefined });
	assert.isUndefined((await idb.cache.teams.get(0))!.preRetiredJerseyNumbers);
});

test("a pro team can't retire a number before he retires, a school can", () => {
	const school = SCHOOL_TID_OFFSET;
	for (const tid of [0, 3, PLAYER.FREE_AGENT]) {
		assert.isTrue(mustPreRetireJerseyNumber({ tid }, 0));
		assert.isFalse(mustPreRetireJerseyNumber({ tid }, school));
	}
	assert.isFalse(mustPreRetireJerseyNumber({ tid: PLAYER.RETIRED }, 0));
});

describe("when he retires", () => {
	test("the number is retired, whatever the jersey retirement setting", async () => {
		g.setWithoutSavingToDB("aiJerseyRetirement", false);
		// A modest career: the team wouldn't have retired it on its own.
		const p = makePlayer(1, 3, "35", 5, 0);
		await resetCache({
			players: [p],
			teams: [
				{
					...team(0),
					preRetiredJerseyNumbers: [{ number: "35", pid: 1, season: SEASON }],
				},
				team(3),
			],
		});

		await checkJerseyNumberRetirement(p);

		const t = (await idb.cache.teams.get(0))!;
		assert.isUndefined(t.preRetiredJerseyNumbers);
		assert.deepStrictEqual(
			t.retiredJerseyNumbers!.map((row) => [row.number, row.pid]),
			[["35", 1]],
		);
		assert.strictEqual((await idb.cache.events.getAll()).length, 1);
	});

	test("a team that pre-retired it doesn't retire it twice", async () => {
		const p = makePlayer(1, 3, "35", 100, 0);
		await resetCache({
			players: [p],
			teams: [
				{
					...team(0),
					preRetiredJerseyNumbers: [{ number: "35", pid: 1, season: SEASON }],
				},
				team(3),
			],
		});

		await checkJerseyNumberRetirement(p);

		const t = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t.retiredJerseyNumbers!.length, 1);
	});
});

describe("CPU teams", () => {
	test("pre-retire a great's number, even after he's gone", async () => {
		const great = makePlayer(1, 3, "35", 100, 0);
		const good = makePlayer(2, 3, "7", 40, 0);
		const teammate = makePlayer(3, 0, "35", 1);
		await resetCache({
			players: [great, good, teammate],
			teams: [team(0), team(3)],
		});

		await cpuPreRetireJerseyNumbers([great, good, teammate]);

		const t = (await idb.cache.teams.get(0))!;
		assert.deepStrictEqual(t.preRetiredJerseyNumbers, [
			{ number: "35", pid: 1, season: SEASON },
		]);
		// Only his number held: the teammate's 35 is taken at the preseason
		// number check (heldJerseyNumbers).
		assert.include(heldJerseyNumbers(t, { wearers: [3] }), "35");
	});

	test("not a user's team, and not with the setting off", async () => {
		const great = makePlayer(1, 3, "35", 100, 9);
		await resetCache({
			players: [great],
			teams: [team(9), team(3)],
		});
		await cpuPreRetireJerseyNumbers([great]);
		assert.isUndefined((await idb.cache.teams.get(9))!.preRetiredJerseyNumbers);

		g.setWithoutSavingToDB("userTids", [3]);
		g.setWithoutSavingToDB("aiJerseyRetirement", false);
		await cpuPreRetireJerseyNumbers([great]);
		assert.isUndefined((await idb.cache.teams.get(9))!.preRetiredJerseyNumbers);
	});

	test("not for a retired player", async () => {
		const p = makePlayer(1, PLAYER.RETIRED, "35", 100, 0);
		await resetCache({
			players: [p],
			teams: [team(0)],
		});
		await cpuPreRetireJerseyNumbers([p]);
		assert.isUndefined((await idb.cache.teams.get(0))!.preRetiredJerseyNumbers);
	});
});
