import { assert, describe, test, vi } from "vitest";
import realPlayerData from "../../../../data/real-player-data.basketball.json";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { PLAYER } from "../../../common/constants.ts";
import { range } from "../../../common/utils.ts";
import { HAND_NOT_FOUND, LEFT_HANDED } from "../../data/realHands.ts";
import { idb } from "../../db/index.ts";
import { leagueGearFor } from "../../util/realGear.ts";
import player from "../player/index.ts";
import processPlayerNewLeague from "./processPlayerNewLeague.ts";
import { realHandOf } from "./realHand.ts";

vi.mock("../../util/toUI.ts", () => ({ toUI: async () => {} }));

const { applyRealHandsNow, realHandsListed } =
	await import("./realHandsNow.ts");

const ids = (list: string) => list.trim().split(/\s+/);

const make = (pid: number, tid: number, srID?: string) => {
	const p = player.generate(tid, 25, 2020, true, DEFAULT_LEVEL);
	if (srID !== undefined) {
		p.srID = srID;
	}
	return { ...p, pid };
};

describe("the real players' hands", () => {
	test("only players in the real player data, each listed once", () => {
		const bios = new Set(
			Object.keys(realPlayerData.bios).map((id) => id.trim()),
		);
		const listed = [...ids(LEFT_HANDED), ...ids(HAND_NOT_FOUND)];
		assert.deepStrictEqual(
			listed.filter((id) => !bios.has(id)),
			[],
		);
		assert.strictEqual(new Set(listed).size, listed.length);
	});

	test("as they shoot in real life", () => {
		for (const id of ["russebi01", "hardeja01", "brunsja01", "ginobma01"]) {
			assert.strictEqual(realHandOf(id), "L", id);
		}
		for (const id of ["jordami01", "curryst01", "jamesle01", "birdla01"]) {
			assert.strictEqual(realHandOf(id), "R", id);
		}
		// Made up: none.
		assert.isUndefined(realHandOf(undefined));
	});
});

describe("applyRealHandsNow", () => {
	test("every real player given his, whoever he plays for", async () => {
		resetG();
		const players = [
			make(0, 0, "hardeja01"),
			make(1, PLAYER.RETIRED, "russebi01"),
			make(2, PLAYER.UNDRAFTED, "jamesle01"),
			make(3, 0),
		];
		await resetCache({ players });
		idb.league = mockIDBLeague();

		assert.isTrue(await realHandsListed());
		assert.deepStrictEqual(await applyRealHandsNow(), {
			players: 3,
			lefties: 2,
		});
		const now = await idb.cache.players.getAll();
		assert.deepStrictEqual(
			now.map((p) => p.hand),
			["L", "L", "R", undefined],
		);
		assert.strictEqual(leagueGearFor(now[0]!, 2020)?.hand, "L");
		assert.isUndefined(leagueGearFor(now[3]!, 2020)?.hand);
	});

	test("nothing to give in a league of made-up players", async () => {
		resetG();
		await resetCache({ players: [make(0, 0)] });
		assert.isFalse(await realHandsListed());
	});
});

test("a new league's real players come with theirs", async () => {
	resetG();
	const enter = async (srID?: string) =>
		(
			await processPlayerNewLeague({
				p: make(0, 0, srID),
				activeTids: range(30),
				hasRookieContracts: true,
				noStartingInjuries: false,
				realPlayerPhotos: undefined,
				scoutingLevel: DEFAULT_LEVEL,
				version: undefined,
			})
		).hand;
	assert.strictEqual(await enter("hardeja01"), "L");
	assert.strictEqual(await enter("jamesle01"), "R");
	assert.isUndefined(await enter());
});
