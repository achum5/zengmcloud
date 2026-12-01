import { assert, describe, test } from "vitest";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { realShoesSchema } from "../../common/realShoes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { applyRealShoes } from "./realShoes.ts";

const LINK = (n: number) => `https://example.com/shoes/${n}.png`;

describe("applyRealShoes", () => {
	test("the list, and each player it names in his", async () => {
		resetG();
		const named = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		named.pid = 1;
		named.srID = "someon01";
		const unnamed = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
		unnamed.pid = 2;
		unnamed.srID = "other01";
		unnamed.realShoes = { "1980": LINK(9) };
		await resetCache({ players: [named, unnamed] });

		const shoes = realShoesSchema.parse({
			list: {
				"brand-a/one": { brand: "Brand A", name: "One", picture: LINK(1) },
			},
			players: { someon01: { "2010": "brand-a/one" } },
		});
		const save = async (x: Record<string, unknown>) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};

		assert.isTrue(await applyRealShoes(shoes, save));
		assert.deepStrictEqual(g.get("realShoeList"), shoes.list);
		assert.deepStrictEqual((await idb.cache.players.get(1))?.realShoes, {
			"2010": LINK(1),
		});
		// No longer listed: his own.
		assert.isUndefined((await idb.cache.players.get(2))?.realShoes);

		// Again: nothing changes.
		assert.isFalse(await applyRealShoes(shoes, save));
		// None listed: the league's left as it is.
		assert.isFalse(await applyRealShoes(undefined, save));
		assert.deepStrictEqual(g.get("realShoeList"), shoes.list);
	});
});
