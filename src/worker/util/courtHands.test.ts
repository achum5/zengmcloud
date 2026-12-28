import { assert, describe, test } from "vitest";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import type { ReplayLooks } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { putHands } from "./courtHands.ts";

describe("putHands", () => {
	test("each man's hand on his line, where it is known", async () => {
		resetG();
		const picked = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		picked.pid = 1;
		picked.gear = { hand: "L", sock: "white" };
		const real = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		real.pid = 2;
		real.realGear = { "2016": { hand: "L" } };
		const both = player.generate(1, 25, 2014, true, DEFAULT_LEVEL);
		both.pid = 3;
		both.gear = { hand: "R" };
		both.realGear = { "2010": { hand: "L" } };
		const none = player.generate(1, 25, 2014, true, DEFAULT_LEVEL);
		none.pid = 4;
		// The real players' own list goes before Team Info's, under a pick.
		const listed = player.generate(1, 25, 2014, true, DEFAULT_LEVEL);
		listed.pid = 5;
		listed.hand = "R";
		listed.realGear = { "2010": { hand: "L" } };
		const listedPicked = player.generate(1, 25, 2014, true, DEFAULT_LEVEL);
		listedPicked.pid = 6;
		listedPicked.hand = "R";
		listedPicked.gear = { hand: "L" };
		await resetCache({
			players: [picked, real, both, none, listed, listedPicked],
		});

		const box = () => ({
			teams: [
				{ players: [{ pid: 1 }, { pid: 2 }] as any[] },
				{ players: [{ pid: 3 }, { pid: 4 }] as any[] },
			],
		});
		const now = box();
		await putHands(now, undefined, 2014);
		assert.deepEqual(
			now.teams.flatMap((t) => t.players.map((p) => p.hand)),
			// (The real man's hand whatever the season; picked wins.)
			["L", "L", "R", undefined],
		);

		const more = {
			teams: [{ players: [{ pid: 5 }, { pid: 6 }] as any[] }],
		};
		await putHands(more, undefined, 2014);
		assert.deepEqual(
			more.teams[0]!.players.map((p) => p.hand),
			["R", "L"],
		);

		// A replay that kept how everyone looked: as they were that night.
		const looks: ReplayLooks = {
			players: {
				1: { face: undefined, hgt: 77, weight: 200 } as any,
				2: { realGear: { hand: "R" } } as any,
				3: { gear: { hand: "L" } } as any,
			},
			teams: {},
		};
		const then = box();
		await putHands(then, looks, 2014);
		assert.deepEqual(
			then.teams.flatMap((t) => t.players.map((p) => p.hand)),
			[undefined, "R", "L", undefined],
		);
	});
});
