import { assert, describe, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import type { PlayerGear } from "../../common/playerGear.ts";
import { realGearSchema } from "../../common/realGearSchema.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { applyRealGear, leagueGearBrands, leagueGearFor } from "./realGear.ts";

describe("applyRealGear", () => {
	test("each player it names in his, season by season", async () => {
		resetG();
		const named = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		named.pid = 1;
		named.srID = "someon01";
		const unnamed = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		unnamed.pid = 2;
		unnamed.srID = "other01";
		unnamed.realGear = { "1980": { sock: "white" } };
		await resetCache({ players: [named, unnamed] });

		const seasons: Record<string, PlayerGear> = {
			"2001": {
				sleeve: { arm: "shoot", length: "full", color: "white" },
			},
			"2011": {},
		};
		const gear = realGearSchema.parse({
			players: { someon01: seasons },
			marks: {
				"1990": "https://example.com/old.png",
				"2005": "https://example.com/new.png",
			},
			brands: { a: { name: "A", mark: "https://example.com/a.png" } },
		});
		const save = async (x: Record<string, unknown>) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};

		assert.isTrue(await applyRealGear(gear, save));
		assert.deepStrictEqual((await idb.cache.players.get(1))?.realGear, seasons);
		// No longer listed: his own.
		assert.isUndefined((await idb.cache.players.get(2))?.realGear);

		assert.deepStrictEqual(leagueGearBrands(), gear.brands);

		// Again: nothing changes.
		assert.isFalse(await applyRealGear(gear, save));
		// None listed: the league's left as it is.
		assert.isFalse(await applyRealGear(undefined, save));
		assert.deepStrictEqual((await idb.cache.players.get(1))?.realGear, seasons);

		// Everybody's marks, as they were that season - a school's players' none.
		const p1 = (await idb.cache.players.get(1))!;
		const p2 = (await idb.cache.players.get(2))!;
		assert.isUndefined(leagueGearFor(p2, 1989));
		assert.deepStrictEqual(leagueGearFor(p2, 2004), {
			marks: "https://example.com/old.png",
		});
		assert.deepStrictEqual(leagueGearFor(p1, 2005), {
			marks: "https://example.com/new.png",
			...seasons["2001"],
		});
		assert.isUndefined(leagueGearFor(p2, 2005, schoolTid(3)));
	});
});
