import { assert, describe, test } from "vitest";
import { cityFilmOf, filmNight } from "./cityFilm.ts";
import teamInfos from "./teamInfos.ts";

// (Node's own, asked for so the page's types don't look for them.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
const { existsSync }: { existsSync: (path: string) => boolean } =
	await importNode("node:fs");

const at = (...args: Parameters<typeof cityFilmOf>) =>
	new Date(cityFilmOf(...args)!.at).toISOString();

describe("the city a game's broadcast begins over", () => {
	test("by its building's town first, then its region", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		assert.strictEqual(
			cityFilmOf({ region: "Golden State" }, undefined, game)?.key,
			"sf",
		);
		assert.strictEqual(
			cityFilmOf({ region: "Nowhere" }, "Denver", game)?.key,
			"den",
		);
		assert.isUndefined(cityFilmOf({ region: "Nowhere" }, undefined, game));
	});

	test("every NBA city has its own", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		const of = (region: string) => cityFilmOf({ region }, undefined, game)?.key;
		const keys =
			"Atlanta Boston Brooklyn Charlotte Chicago Cleveland Dallas Denver Detroit Golden_State Houston Indiana Los_Angeles Memphis Miami Milwaukee Minnesota New_Orleans New_York Oklahoma_City Orlando Philadelphia Phoenix Portland Sacramento San_Antonio Toronto Utah Washington"
				.split(" ")
				.map((region) => of(region.replace("_", " ")));
		assert.notInclude(keys, undefined);
		assert.strictEqual(new Set(keys).size, 29);
	});

	test("and every other North American city", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		const keys = [
			"Albuquerque Anchorage Austin Baltimore Boise Buffalo Calgary Cincinnati Columbus Edmonton Honolulu Jacksonville Kansas_City Las_Vegas Louisville Montreal Nashville Newark Oakland Omaha Ottawa Pittsburgh Providence Quebec Raleigh San_Diego San_Jose Seattle St._Louis Tampa Vancouver Virginia_Beach Winnipeg",
			// (By a state's name: the city it plays in.)
			"Hawaii Kentucky New_Jersey",
		].map((names) =>
			names
				.split(" ")
				.map(
					(region) =>
						cityFilmOf({ region: region.replace("_", " ") }, undefined, game)
							?.key,
				),
		);
		assert.strictEqual(new Set(keys[0]).size, 33);
		assert.notInclude(keys[0], undefined);
		assert.deepEqual(keys[1], ["hnl", "lou", "nwk"]);
	});

	test("and every other city in the game", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		const none = Object.values(teamInfos)
			.map(({ region }) => region)
			.filter((region) => !cityFilmOf({ region }, undefined, game));
		assert.deepEqual(none, []);
	});

	test("a team made up near one gets that one", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		const of = (region: string) => cityFilmOf({ region }, undefined, game)?.key;
		assert.strictEqual(of("Anaheim"), "la");
		assert.strictEqual(of("Fort Worth"), "dal");
		assert.isUndefined(of("Reykjavik"));
		assert.isUndefined(of("Gotham"));
		assert.strictEqual(
			cityFilmOf(
				{ region: "Gotham", homeCity: { region: "Gotham", city: "Newark" } },
				undefined,
				game,
			)?.key,
			"nwk",
		);
	});

	test("each one's file is there", () => {
		const game = { season: 2026, date: "2026-12-21", tip: 1320 };
		for (const { region } of Object.values(teamInfos)) {
			const { key } = cityFilmOf({ region }, undefined, game)!;
			assert.isTrue(existsSync(`public/img/cities/${key}.bin`), region);
		}
	});

	test("at the game's own tip, winter and summer time", () => {
		const sf = { region: "San Francisco" };
		// 10 PM ET is 3 AM UTC in December, 2 AM in April.
		assert.strictEqual(
			at(sf, undefined, { season: 2026, date: "2026-12-21", tip: 1320 }),
			"2026-12-22T03:00:00.000Z",
		);
		assert.strictEqual(
			at(sf, undefined, { season: 2026, date: "2027-04-10", tip: 1320 }),
			"2027-04-11T02:00:00.000Z",
		);
	});

	test("in a league of numbered days, by how far its season is along", () => {
		const teams = (won: number, lost: number) => [
			{ won, lost },
			{ won: 0, lost: 0 },
		];
		assert.strictEqual(
			filmNight({ season: 2026, teams: teams(1, 0) }),
			"2025-10-21",
		);
		assert.strictEqual(
			filmNight({ season: 2026, teams: teams(41, 41) }),
			"2026-04-12",
		);
		assert.strictEqual(
			filmNight({ season: 2026, teams: teams(10, 5) }, { numGames: 29 }),
			"2026-01-16",
		);
		const playoffs = { won: 3, lost: 1 };
		assert.strictEqual(
			filmNight(
				{
					season: 2026,
					playoffs: true,
					teams: [{ won: 50, lost: 32, playoffs }],
				},
				{ round: 3 },
			),
			"2026-06-08",
		);
		assert.strictEqual(
			filmNight({ season: 2026, date: "2025-12-25", teams: teams(41, 41) }),
			"2025-12-25",
		);
	});

	test("with none kept, half past seven there", () => {
		assert.strictEqual(
			at({ region: "Denver" }, undefined, { season: 2026 }),
			"2026-01-16T02:30:00.000Z",
		);
	});
});
