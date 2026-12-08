import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { team } from "../core/index.ts";
import { portraitJerseys, type PortraitJerseys } from "./portraitJerseys.ts";
import {
	portraitJerseyFor,
	portraitJerseyKey,
} from "../../common/portraitJerseyKey.ts";
import { schoolTid } from "../../common/college.ts";
import { schoolTeamRow } from "../../common/collegeSchoolRow.ts";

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
	// Two schools (the college level): one in a look of its own, dressed by
	// School Info; one in the same colors as a pro team.
	const BLUE: [string, string, string] = ["#0033a0", "#ffffff", "#000000"];
	const school = (sid: number, colors: [string, string, string]) =>
		schoolTeamRow({
			sid,
			cid: 0,
			region: `S${sid}`,
			name: `S${sid}`,
			abbrev: `S${sid}`,
			colors,
			state: "KY",
			prestige: 50,
			facilities: 50,
			pop: 1,
			stadiumCapacity: 10000,
		} as any);
	const schools = [school(7, BLUE), school(8, RED)];
	schools[0]!.jerseySkins = { home: "uk-h", away: "uk-a" };
	schools[1]!.jerseySkins = { home: "s8" };
	await resetCache({ teams: [...teams, ...schools] as any, teamSeasons });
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

	test("a school dressed by School Info: its look wears its pictures", async () => {
		const out = await portraitJerseys();
		assert.deepEqual(
			at(out, portraitJerseyKey(["#0033a0", "#ffffff", "#000000"], undefined)),
			{ home: "uk-h", away: "uk-a" },
		);
	});

	test("a look teams share: nobody's by the look, each team's by its tid", async () => {
		const out = await portraitJerseys();
		// (RED: pro teams 2 and 3, and school 8 in the plain jersey style.)
		const key = portraitJerseyKey(RED, "jersey3")!;
		const of = (tid: number | undefined) => {
			const i = portraitJerseyFor(out.byKey, key, undefined, tid);
			return i === undefined ? undefined : out.skins[i];
		};
		assert.isUndefined(of(undefined));
		assert.deepEqual(of(2), { away: "a2" });
		assert.isUndefined(of(3));
		const schoolKey = portraitJerseyKey(RED, undefined)!;
		assert.deepEqual(
			out.skins[
				portraitJerseyFor(out.byKey, schoolKey, undefined, schoolTid(8))!
			],
			{ home: "s8" },
		);
	});
});
