import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { team } from "../core/index.ts";
import { portraitJerseys, type PortraitJerseys } from "./portraitJerseys.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";

// Which jersey picture a portrait drawn in a team's look wears: the team's
// today, a past look's from Team Info, nobody's for a look two franchises
// have worn - and, drawn for a past season, what the team wore then.

// What a face in this look wears (in this season), as the page finds it.
const at = (out: PortraitJerseys, key: string | undefined, season?: number) => {
	const i =
		(season === undefined ? undefined : out.byKey[`${key}@${season}`]) ??
		out.byKey[key!];
	return i === undefined ? undefined : out.skins[i];
};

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
		// The same colors in years gone by: kept from Team Info (5 back), from
		// the end of that season (2 back), and none kept (1 back, 3-4 back).
		row(0, season - 1, GREEN),
		{
			...row(0, season - 2, GREEN),
			realLooks: { jerseySkins: { home: "rbk" } },
		},
		row(0, season - 3, GREEN),
		row(0, season - 4, GREEN),
		{
			...row(0, season - 5, GREEN),
			realLooks: { jerseySkins: { home: "chp" } },
		},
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
		assert.deepEqual(at(out, portraitJerseyKey(GREEN, "jersey3")), {
			home: "h0",
			away: "a0",
		});
		assert.deepEqual(at(out, portraitJerseyKey(OLD, "jersey3")), {
			away: "old1",
		});
		assert.isUndefined(at(out, portraitJerseyKey(PURPLE, "jersey3")));
	});

	test("a look two franchises wear is nobody's", async () => {
		const out = await portraitJerseys();
		assert.isUndefined(at(out, portraitJerseyKey(RED, "jersey3")));
		assert.isUndefined(at(out, portraitJerseyKey(RED, "jersey3"), 0));
	});

	test("a face of a past season wears what the team wore then", async () => {
		const out = await portraitJerseys();
		const key = portraitJerseyKey(GREEN, "jersey3");
		const season = g.get("season");
		const now = { home: "h0", away: "a0" };
		assert.deepEqual(at(out, key, season), now);
		// (Nothing kept since: today's.)
		assert.deepEqual(at(out, key, season - 1), now);
		assert.deepEqual(at(out, key, season - 2), { home: "rbk" });
		// (Worn till it changed: the next season's kept.)
		assert.deepEqual(at(out, key, season - 3), { home: "rbk" });
		assert.deepEqual(at(out, key, season - 4), { home: "rbk" });
		assert.deepEqual(at(out, key, season - 5), { home: "chp" });
		// (A rebranded look's past season: as before.)
		assert.deepEqual(at(out, portraitJerseyKey(OLD, "jersey3"), season - 1), {
			away: "old1",
		});
	});
});
