import { assert, describe, test } from "vitest";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import type { PlayerGear } from "../../common/playerGear.ts";
import { realGearSchema } from "../../common/realGear.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { applyRealGear } from "./realGear.ts";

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
		const gear = realGearSchema.parse({ players: { someon01: seasons } });

		assert.isTrue(await applyRealGear(gear));
		assert.deepStrictEqual((await idb.cache.players.get(1))?.realGear, seasons);
		// No longer listed: his own.
		assert.isUndefined((await idb.cache.players.get(2))?.realGear);

		// Again: nothing changes.
		assert.isFalse(await applyRealGear(gear));
		// None listed: the league's left as it is.
		assert.isFalse(await applyRealGear(undefined));
		assert.deepStrictEqual((await idb.cache.players.get(1))?.realGear, seasons);
	});
});
