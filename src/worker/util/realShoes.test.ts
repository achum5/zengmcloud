import { assert, describe, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { realShoesSchema } from "../../common/realShoesSchema.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { applyRealShoes, leagueShoeFor } from "./realShoes.ts";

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

	test("the rest in what the league wore, a school's players in none", async () => {
		resetG();
		await resetCache({ players: [] });
		const shoe = (n: number) => ({
			brand: "A",
			name: `${n}`,
			picture: LINK(n),
		});
		const shoes = realShoesSchema.parse({
			list: { "a/1": shoe(1), "a/2": { ...shoe(2), cut: "low", paint: true } },
			common: { "2010": { "a/1": 3, "a/2": 1 } },
		});
		await applyRealShoes(shoes, async (x) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		});
		const seen = { [LINK(1)]: 0, [`${LINK(2)}#paint&cut=low`]: 0 };
		for (let pid = 0; pid < 400; pid++) {
			assert.isUndefined(leagueShoeFor({ pid, tid: 0 }, 2009));
			assert.isUndefined(leagueShoeFor({ pid, tid: 0 }, 2012, schoolTid(3)));
			seen[leagueShoeFor({ pid, tid: 0 }, 2012)!]! += 1;
		}
		assert.strictEqual(Object.keys(seen).length, 2);
		assert.closeTo(seen[LINK(1)]! / 400, 0.75, 0.08);
		// His own over them.
		assert.strictEqual(
			leagueShoeFor({ pid: 1, tid: 0, realShoes: { "2011": LINK(5) } }, 2012),
			LINK(5),
		);
	});
});
