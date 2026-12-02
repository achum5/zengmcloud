import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { team } from "../core/index.ts";
import { portraitJerseys } from "./portraitJerseys.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";

// Which jersey picture a portrait drawn in a team's look wears: the team's
// today, a past look's from Team Info, and nobody's for a look two
// franchises have worn.

const GREEN: [string, string, string] = ["#007a33", "#ffffff", "#ffffff"];
const PURPLE: [string, string, string] = ["#552583", "#fdb927", "#000000"];
const OLD: [string, string, string] = ["#00653a", "#ffc200", "#ffffff"];
const RED: [string, string, string] = ["#ce1141", "#000000", "#ffffff"];

const setup = async () => {
	resetG();
	g.setWithoutSavingToDB("numTeams", 4);
	g.setWithoutSavingToDB("numActiveTeams", 4);
	const season = g.get("season");
	const teams = [GREEN, PURPLE, RED, RED].map((colors, tid) => ({
		...team.generate({
			tid,
			cid: 0,
			did: 0,
			region: `R${tid}`,
			name: `T${tid}`,
			abbrev: `T${tid}`,
			pop: 3,
			popRank: tid + 1,
		}),
		colors,
		jersey: "jersey3",
	}));
	teams[0]!.jerseySkins = { home: "h0", away: "a0" };
	teams[2]!.jerseySkins = { away: "a2" };
	const row = (tid: number, s: number, colors: [string, string, string]) => ({
		...team.genSeasonRow(teams[tid]!),
		season: s,
		colors,
		jersey: "jersey3",
	});
	const teamSeasons = [
		row(0, season, GREEN),
		row(1, season, PURPLE),
		// Last season, before a rebrand: wore Team Info's old picture.
		{
			...row(1, season - 1, OLD),
			realLooks: { jerseySkins: { away: "old1" } },
		},
		row(2, season, RED),
		row(3, season, RED),
	];
	await resetCache({ teams, teamSeasons });
	idb.league = mockIDBLeague();
};

describe("portraitJerseys", () => {
	beforeEach(setup);

	test("a team's look wears its pictures, a past look Team Info's", async () => {
		const out = await portraitJerseys();
		assert.deepEqual(out[portraitJerseyKey(GREEN, "jersey3")!], {
			home: "h0",
			away: "a0",
		});
		assert.deepEqual(out[portraitJerseyKey(OLD, "jersey3")!], {
			away: "old1",
		});
		assert.isUndefined(out[portraitJerseyKey(PURPLE, "jersey3")!]);
	});

	test("a look two franchises wear is nobody's", async () => {
		const out = await portraitJerseys();
		assert.isUndefined(out[portraitJerseyKey(RED, "jersey3")!]);
		assert.strictEqual(Object.keys(out).length, 2);
	});
});
