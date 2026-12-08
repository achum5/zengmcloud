import { afterEach, assert, beforeEach, test } from "vitest";
import { homeState } from "../../../common/college.ts";
import type { HighSchoolList } from "../../../common/highSchools.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { backfillHighSchools, highSchoolPicker } from "./highSchools.ts";
import { collegeLevelPlayers } from "./players.ts";
import { getRecruits, startRecruitingClass } from "./recruiting.ts";
import { genRosters, makeSchools } from "./setup.ts";

// Every recruit comes out of a high school: in his home state, or a
// national prep program (the best ones far more often); made-up ones
// without a list, the list's with one.

const SEASON = 2026;

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	// (No relatives: no database to find them in - relatives.ts.)
	g.setWithoutSavingToDB("sonRate", 0);
	g.setWithoutSavingToDB("brotherRate", 0);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	const { schools: all } = makeSchools();
	const schools = all.filter((_, i) => i % 6 === 0);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	const players = await genRosters(schools);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
};

const realRandom = Math.random;
const realFetch = globalThis.fetch;
beforeEach(() => {
	Math.random = makeSeededRandom(11);
});
afterEach(() => {
	Math.random = realRandom;
	globalThis.fetch = realFetch;
});

const LIST: HighSchoolList = {
	version: 1,
	preps: [["Test Prep Academy", "Prep Town", "FL", 10]],
	states: {},
};

test("every recruit gets one", { timeout: 120_000 }, async () => {
	await setUp();
	// Everyone already at a school got one.
	for (const p of await collegeLevelPlayers()) {
		if (!p.real) {
			assert.notStrictEqual(p.highSchool, undefined, p.born.loc);
		}
	}
	await startRecruitingClass();
	for (const p of await getRecruits()) {
		assert.notStrictEqual(p.highSchool, undefined);
	}
});

// Made-up players born in the US (the test name list has none).
const kid = (loc: string) =>
	({
		born: { year: 2008, loc },
		real: undefined,
	}) as unknown as PlayerWithoutKey;

test("made-up schools: home state, or a prep (the best far more often)", async () => {
	resetG();
	await resetCache({});
	const give = await highSchoolPicker();
	const prepShare = (stars: number) => {
		let preps = 0;
		for (let i = 0; i < 2000; i++) {
			const p = kid("Texas, USA");
			give(p, stars);
			const hs = p.highSchool!;
			assert.strictEqual(hs.madeUp, true);
			const home = homeState(p.born.loc);
			assert.notStrictEqual(home, undefined);
			if (hs.state !== home) {
				assert(/ (Academy|Prep)$/.test(hs.name), hs.name);
				preps += 1;
			}
		}
		return preps / 2000;
	};
	const five = prepShare(5);
	const two = prepShare(2);
	assert(five > 0.2 && five < 0.45, `${five}`);
	assert(two < 0.06, `${two}`);
	// Home states spread like D1 players': Texas and California the most.
	const counts = new Map<string, number>();
	for (let i = 0; i < 3000; i++) {
		const p = kid("Vermont, USA");
		give(p, 3);
		const st = homeState(p.born.loc)!;
		counts.set(st, (counts.get(st) ?? 0) + 1);
	}
	assert((counts.get("TX") ?? 0) > (counts.get("VT") ?? 0) * 20);
	// Born abroad: a prep or nothing.
	for (let i = 0; i < 200; i++) {
		const p = kid("France");
		give(p, 4);
		assert(p.highSchool === null || p.highSchool!.state !== undefined);
		assert.strictEqual(p.born.loc, "France");
	}
	// Keeping his home state.
	const p = kid("Ohio, USA");
	give(p, 1, true);
	assert.strictEqual(p.born.loc, "Ohio, USA");
});

test(
	"a real list: fetched, kept, and put in place of made-up ones",
	{
		timeout: 120_000,
	},
	async () => {
		await setUp();
		let fetched = 0;
		const states: HighSchoolList["states"] = {};
		for (const st of [
			"TX",
			"CA",
			"NY",
			"FL",
			"GA",
			"NC",
			"IL",
			"PA",
			"OH",
			"MD",
		]) {
			states[st] = [[`${st} Real High School`, `${st} Town`, 500, 1]];
		}
		globalThis.fetch = (async () => {
			fetched += 1;
			return new Response(JSON.stringify({ ...LIST, states }));
		}) as typeof fetch;
		g.setWithoutSavingToDB(
			"collegeHighSchools",
			"https://example.test/hs.json",
		);
		const changed = await backfillHighSchools({ again: true });
		assert(changed > 0);
		assert.strictEqual(fetched, 1);
		for (const p of await collegeLevelPlayers()) {
			const hs = p.highSchool;
			if (p.real || !hs) {
				continue;
			}
			// From the list (a state it has no schools for: a prep).
			assert.strictEqual(hs.madeUp, undefined, hs.name);
			assert(
				hs.name === "Test Prep Academy" ||
					hs.name === `${hs.state} Real High School`,
				hs.name,
			);
		}
		// Kept: not fetched again.
		await backfillHighSchools({ again: true });
		assert.strictEqual(fetched, 1);
	},
);
