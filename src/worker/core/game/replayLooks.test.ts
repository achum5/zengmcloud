import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { team } from "../index.ts";
import { takeArenaLooks } from "./replayLooks.ts";
import { changeTracker } from "../../db/changeTracker.ts";

// The banners in the 3D arena's rafters are drawn like the ones on the team
// history page: each title's in the colors and logo the team had the season
// it won it, each retired number in the colors of the jersey it is shown in.

const NOW: [string, string, string] = ["#0e2240", "#fec524", "#8b2131"];
const THEN: [string, string, string] = ["#4d90cd", "#fdb927", "#0e2240"];

const setup = async () => {
	resetG();
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
	g.setWithoutSavingToDB("season", 2030);
	const teams = [0, 1].map((tid) =>
		team.generate({
			tid,
			cid: 0,
			did: 0,
			region: `R${tid}`,
			name: `T${tid}`,
			abbrev: `T${tid}`,
			pop: 3,
			popRank: tid + 1,
		}),
	);
	teams[0]!.colors = NOW;
	teams[0]!.imgURL = "/img/now.svg";
	teams[0]!.retiredJerseyNumbers = [
		{ number: "44", seasonRetired: 2025, seasonTeamInfo: 2012, text: "Legend" },
	];
	await resetCache({ teams });
	idb.league = mockIDBLeague();
	const rounds = g.get("numGamesPlayoffSeries", 2030).length;
	const t = (await idb.cache.teams.get(0))!;
	for (const [season, won, colors, imgURL] of [
		[2012, rounds, THEN, "/img/then.svg"],
		[2020, rounds, undefined, undefined],
		[2021, 1, NOW, undefined],
		[2030, -1, NOW, undefined],
	] as const) {
		const row: any = team.genSeasonRow(t);
		row.season = season;
		row.tid = 0;
		row.playoffRoundsWon = won;
		row.hype = season === 2030 ? 0.31234 : 0.9;
		if (colors) {
			row.colors = colors;
		} else {
			delete row.colors;
		}
		if (imgURL) {
			row.imgURL = imgURL;
		} else {
			delete row.imgURL;
			delete row.imgURLSmall;
		}
		await idb.cache.teamSeasons.add(row);
	}
};

describe("the arena's banners", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	test("each title in the team's colors and logo that season", async () => {
		await setup();
		const looks = (await takeArenaLooks(0, 2030))!;
		assert.deepStrictEqual(looks.titles, [2012, 2020]);
		assert.deepStrictEqual(looks.titleLooks, [
			{ colors: THEN, imgURL: "/img/then.svg" },
			// (A season that kept no colors or logo of its own: the team's.)
			{ colors: NOW, imgURL: "/img/now.svg" },
		]);
	});

	test("the team's hype that season, for how full and loud the crowd is", async () => {
		await setup();
		const looks = (await takeArenaLooks(0, 2030))!;
		assert.strictEqual(looks.hype, 0.312);
	});

	test("called what Team Info calls it, or as told for a past season - else nothing", async () => {
		await setup();
		assert.isUndefined((await takeArenaLooks(0, 2030))!.named);
		const t = (await idb.cache.teams.get(0))!;
		t.venue = {
			name: "Old Barn",
			sign: "https://example.com/barn.png",
			board: {
				bin: "https://example.com/barn.bin",
				light: "https://example.com/barn-light.png",
			},
			city: "Foo",
		};
		await idb.cache.teams.put(t);
		assert.deepStrictEqual((await takeArenaLooks(0, 2030))!.named, {
			name: "Old Barn",
			city: "Foo",
			sign: "https://example.com/barn.png",
			board: {
				bin: "https://example.com/barn.bin",
				light: "https://example.com/barn-light.png",
			},
		});
		const then = await takeArenaLooks(0, 2030, undefined, {
			venue: { name: "Older Barn" },
		});
		assert.deepStrictEqual(then!.named, { name: "Older Barn" });
	});

	test("a retired number in the colors of the jersey it is shown in", async () => {
		await setup();
		const looks = (await takeArenaLooks(0, 2030))!;
		assert.deepStrictEqual(looks.retired, [
			{ number: "44", name: "Legend", colors: THEN },
		]);
	});
});

describe("the arena's banners in the team's own style (Team Info)", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	const styled = async (from?: number) => {
		await setup();
		const rounds = g.get("numGamesPlayoffSeries", 2030).length;
		const t = (await idb.cache.teams.get(0))!;
		t.banners = {
			title: { shape: "tall", field: "#ffffff", rows: [] },
			...(from === undefined ? {} : { from }),
		};
		await idb.cache.teams.put(t);
		// A finals lost, and a division won (the other team behind it).
		for (const [tid, season, won, lost, playoffs] of [
			[0, 2022, 60, 22, rounds - 1],
			[1, 2022, 40, 42, -1],
			[1, 2021, 55, 27, 0],
		] as const) {
			const row: any = team.genSeasonRow((await idb.cache.teams.get(tid))!);
			Object.assign(row, {
				tid,
				season,
				won,
				lost,
				playoffRoundsWon: playoffs,
			});
			await idb.cache.teamSeasons.add(row);
		}
		for (const ts of await idb.cache.teamSeasons.getAll()) {
			if (ts.tid === 0 && ts.season === 2021) {
				Object.assign(ts, { won: 50, lost: 32 });
				await idb.cache.teamSeasons.put(ts);
			}
		}
		return (await takeArenaLooks(0, 2030))!;
	};

	test("its style, and its titles, the finals it lost and its division titles, each as the team was", async () => {
		const looks = await styled();
		assert.strictEqual(looks.bannerStyle?.title?.shape, "tall");
		const honors = (looks.honors ?? []).map((h) => `${h.kind} ${h.season}`);
		assert.includeMembers(honors, [
			"title 2012",
			"title 2020",
			"conf 2022",
			"div 2022",
		]);
		// (2021: a better team in its division.)
		assert.notInclude(honors, "div 2021");
		const t2012 = looks.honors!.find((h) => h.season === 2012)!;
		assert.deepStrictEqual(t2012.colors, THEN);
		assert.strictEqual(t2012.imgURL, "/img/then.svg");
		assert.strictEqual(looks.retired[0]!.season, 2025);
		assert.strictEqual(looks.retired[0]!.text, "Legend");
	});

	test("only from the season it says (a team that moved)", async () => {
		const looks = await styled(2021);
		assert.isTrue((looks.honors ?? []).every((h) => h.season >= 2021));
		assert.lengthOf(looks.retired, 1);
	});
});

test("Queens preserves its split home schedule in the game snapshot", async () => {
	changeTracker.disable();
	changeTracker.reset();
	await setup();
	const { schoolTid } = await import("../../../common/college.ts");
	const base = (await idb.cache.teams.get(0))!;
	for (const [sid, cid] of [[75, 1], [76, 1], [77, 2]] as const) {
		await idb.cache.schools.put({
			...base,
			sid,
			tid: schoolTid(sid),
			cid,
			abbrev: sid === 75 ? "QNS" : "VIS",
			state: "NY",
			prestige: 50,
			facilities: 50,
		});
	}
	const snapshot = (sid: number) =>
		takeArenaLooks(schoolTid(75), 2027, undefined, {}, schoolTid(sid));
	assert.isTrue((await snapshot(76))?.conferenceHome);
	assert.isUndefined((await snapshot(77))?.conferenceHome);
	const { BUILT_IN_ABBREVS } = await import("../../../common/collegeLogo.ts");
	const campus = { name: "Carnesecca Arena" };
	await idb.cache.schools.put({ ...(await idb.cache.schools.get(75))!, venue: campus });
	const league = ["IND", "STO", "OMA", "CHI", "WAS", "MIL", "PRV", "SOR", "MLN", "QCY"];
	for (const abbrev of [...league, "NRO", "SYR", "TUC"]) {
		const sid = BUILT_IN_ABBREVS.indexOf(abbrev);
		assert.isAtLeast(sid, 0);
		await idb.cache.schools.put({
			...(await idb.cache.schools.get(77))!,
			sid,
			tid: schoolTid(sid),
			abbrev,
		});
		const game = await snapshot(sid);
		assert.equal(game?.gardenHome === true, ["NRO", "SYR"].includes(abbrev));
		assert.equal(game?.conferenceHome === true, league.includes(abbrev));
		assert.equal(game?.named?.name, abbrev === "TUC" ? campus.name : undefined);
		if (abbrev === "TUC") {
			await idb.cache.schools.put({ ...(await idb.cache.schools.get(sid))!, cid: 1 });
			assert.isUndefined((await snapshot(sid))?.conferenceHome);
		}
	}
});

test("Main Line records Xfinity dates separately from campus and Big Five", async () => {
	changeTracker.disable();
	changeTracker.reset();
	await setup();
	const { schoolTid } = await import("../../../common/college.ts");
	const { BUILT_IN_ABBREVS } = await import("../../../common/collegeLogo.ts");
	const base = (await idb.cache.teams.get(0))!;
	const home = schoolTid(BUILT_IN_ABBREVS.indexOf("MLN"));
	for (const abbrev of ["MLN", "ANN", "MAD", "STO", "QNS", "PRV"]) {
		const sid = BUILT_IN_ABBREVS.indexOf(abbrev);
		assert.isAtLeast(sid, 0);
		await idb.cache.schools.put({
			...base, sid, tid: schoolTid(sid), cid: 1, abbrev, state: "PA",
			prestige: 50, facilities: 50, venue: { name: "Finneran Pavilion" },
		});
		if (abbrev === "MLN") continue;
		const game = await takeArenaLooks(home, 2027, undefined, {}, schoolTid(sid));
		assert.equal(!!game?.phillyHome, abbrev !== "PRV");
		assert.equal(game?.named?.name, abbrev === "PRV" ? "Finneran Pavilion" : undefined);
	}
});
