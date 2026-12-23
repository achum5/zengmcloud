import { assert, describe, test } from "vitest";
import {
	realAllStarSchema,
	realNationalSchema,
	realTeamLooks,
	realTrophySchema,
	splitRealTeamInfo,
	realLeagueLogosSchema,
	realLeagueNamesSchema,
} from "./realTeamLooks.ts";
import { realSchoolInfoSchema, realTeamInfoSchema } from "./types.ts";

// A team's real look, season by season, from Real Team Info: checked when
// the file is loaded, and each part as last listed - or, a new season's,
// only what is listed for it.

const PNG = `data:image/png;base64,${"A".repeat(40)}=`;
const JPEG = `data:image/jpeg;base64,${"B".repeat(40)}`;
const BUG = {
	width: 600,
	height: 60,
	pieces: [{ show: "clock", x: 0, y: 0, w: 60, h: 50 }],
};

const parse = (raw: unknown) => realTeamInfoSchema.safeParse(raw);

describe("Real Team Info looks", () => {
	test("jerseys, a court and a score bug are read in, by season", () => {
		const result = parse({
			BOS: {
				seasons: {
					1947: {
						jerseySkins: { home: PNG, away: "https://example.com/a.png" },
						court: { floorImageURL: JPEG, floorLines: "picture" },
					},
					1996: { scoreBug: BUG },
				},
			},
		});
		assert.ok(result.success, JSON.stringify(result.error?.issues));
		const looks = realTeamLooks(result.data, "BOS", 2000);
		assert.deepStrictEqual(looks?.jerseySkins, {
			home: PNG,
			away: "https://example.com/a.png",
		});
		assert.strictEqual(looks?.court?.floorImageURL, JPEG);
		assert.strictEqual(looks?.scoreBug?.width, 600);
	});

	test("its banners' style, by season - and a bad one turned away", () => {
		const white = {
			shape: "tall",
			field: "#ffffff",
			rows: [{ t: "text", text: "{year}", y: 40, size: 20, color: "c0" }],
		};
		const result = parse({
			PHI: {
				banners: { title: white },
				seasons: {
					2015: { banners: { title: { ...white, field: "#c8102e" } } },
				},
			},
		});
		assert.ok(result.success, JSON.stringify(result.error?.issues));
		assert.strictEqual(
			realTeamLooks(result.data, "PHI", 2000)?.banners?.title?.field,
			"#ffffff",
		);
		assert.strictEqual(
			realTeamLooks(result.data, "PHI", 2020)?.banners?.title?.field,
			"#c8102e",
		);
		for (const bad of [
			{ title: { ...white, shape: "circle" } },
			{ title: { ...white, field: "red" } },
			{ title: { ...white, rows: [{ t: "text", text: "x", y: 1, size: 0 }] } },
			{ champs: white },
		]) {
			assert.notOk(
				parse({ PHI: { banners: bad } }).success,
				JSON.stringify(bad),
			);
		}
	});

	test("a picture must be a link or written in", () => {
		for (const bad of [
			{ jerseySkins: { home: "pic:abc" } },
			{ jerseySkins: { home: JPEG } }, // a jersey's is a PNG
			{ court: { floorImageURL: "pic:abc" } },
			{ court: { logoURL: "/img/logo.png" } },
			{ court: { floor: 7 } },
			{ court: { madeUp: "#fff" } },
			{ scoreBug: { ...BUG, image: "pic:abc" } },
			{ scoreBug: { pieces: [] } },
		]) {
			assert.notOk(
				parse({ BOS: { seasons: { 2000: bad } } }).success,
				JSON.stringify(bad),
			);
		}
	});

	test("each part as last listed; a new season, only its own", () => {
		const result = parse({
			BOS: {
				court: { floor: "#111111" },
				seasons: {
					1950: { jerseySkins: { home: PNG } },
					1970: { court: { floor: "#222222" } },
					1990: { name: "Celtics" },
				},
			},
		});
		assert.ok(result.success);
		const info = result.data;

		assert.deepStrictEqual(realTeamLooks(info, "BOS", 1940), {
			court: { floor: "#111111" },
		});
		assert.deepStrictEqual(realTeamLooks(info, "BOS", 1980), {
			court: { floor: "#222222" },
			jerseySkins: { home: PNG },
		});

		assert.deepStrictEqual(
			realTeamLooks(info, "BOS", 1970, { exactSeason: true }),
			{ court: { floor: "#222222" } },
		);
		assert.strictEqual(
			realTeamLooks(info, "BOS", 1971, { exactSeason: true }),
			undefined,
		);
		// A season listed for something else, not a look.
		assert.strictEqual(
			realTeamLooks(info, "BOS", 1990, { exactSeason: true }),
			undefined,
		);
		assert.strictEqual(realTeamLooks(info, "NYK", 1980), undefined);
		assert.strictEqual(realTeamLooks(info, undefined, 1980), undefined);
	});

	test("national networks beside the teams: kept apart, their pictures links or written in", () => {
		const raw = {
			BOS: { region: "Boston" },
			national: [
				{
					network: "CBS",
					from: 1974,
					to: 1977,
					nights: ["Sun"],
					scoreBug: {
						...BUG,
						fonts: [{ name: "Russo One", src: "https://example.com/r.woff2" }],
					},
				},
			],
		};
		const { teams, national } = splitRealTeamInfo(raw);
		assert.deepStrictEqual(teams, { BOS: { region: "Boston" } });
		assert.isTrue(parse(teams).success);
		const networks = realNationalSchema.safeParse(national);
		assert.isTrue(networks.success);
		assert.strictEqual(networks.data?.[0]?.to, 1977);
		// (Not a team, so the whole file isn't one.)
		assert.isFalse(parse(raw).success);

		// No networks listed: the file as it was.
		assert.deepStrictEqual(splitRealTeamInfo({ BOS: {} }), {
			teams: { BOS: {} },
			national: undefined,
			trophy: undefined,
			trophyShapes: undefined,
			shoes: undefined,
			gear: undefined,
			ball: undefined,
			college: undefined,
			leagueLogos: undefined,
			leagueNames: undefined,
			allStar: undefined,
		});

		// The leagues' logos beside the teams: links only.
		const withLogos = splitRealTeamInfo({
			leagueLogos: { pro: "https://example.com/pro.png" },
			BOS: {},
		});
		assert.deepStrictEqual(withLogos.teams, { BOS: {} });
		assert.deepStrictEqual(realLeagueLogosSchema.parse(withLogos.leagueLogos), {
			pro: "https://example.com/pro.png",
		});
		assert.isFalse(
			realLeagueLogosSchema.safeParse({ college: "ncaa.png" }).success,
		);

		// The leagues' names beside the teams: short words, never blank.
		const withNames = splitRealTeamInfo({
			leagueNames: { pro: "NBA", college: " NCAA " },
			BOS: {},
		});
		assert.deepStrictEqual(withNames.teams, { BOS: {} });
		assert.deepStrictEqual(realLeagueNamesSchema.parse(withNames.leagueNames), {
			pro: "NBA",
			college: "NCAA",
		});
		assert.isFalse(realLeagueNamesSchema.safeParse({ pro: " " }).success);

		// A trophy beside the teams: kept apart, a picture or nothing.
		const withTrophy = splitRealTeamInfo({ trophy: PNG, BOS: {} });
		assert.deepStrictEqual(withTrophy.teams, { BOS: {} });
		assert.isTrue(realTrophySchema.safeParse(withTrophy.trophy).success);
		assert.isTrue(
			realTrophySchema.safeParse("https://example.com/trophy.png").success,
		);
		assert.isFalse(realTrophySchema.safeParse("trophy.png").success);
		assert.isFalse(realTrophySchema.safeParse(7).success);

		// The All-Star game's look beside the teams: uniforms and a floor.
		const withAllStar = splitRealTeamInfo({
			allStar: {
				jerseySkins: { home: PNG, away: "https://example.com/a.png" },
				court: {
					floorImageURL: "https://example.com/floor.jpg",
					floorLines: "picture",
				},
			},
			BOS: {},
		});
		assert.deepStrictEqual(withAllStar.teams, { BOS: {} });
		const allStar = realAllStarSchema.safeParse(withAllStar.allStar);
		assert.isTrue(allStar.success);
		assert.strictEqual(
			allStar.data?.court?.floorImageURL,
			"https://example.com/floor.jpg",
		);
		assert.isFalse(
			realAllStarSchema.safeParse({ jerseySkins: { home: "a.png" } }).success,
		);

		const bad = realNationalSchema.safeParse([
			{ network: "CBS", scoreBug: { ...BUG, image: "pic:abc" } },
		]);
		assert.isFalse(bad.success);
		assert.include(bad.error?.issues[0]?.message, "CBS");
		assert.isFalse(realNationalSchema.safeParse({ network: "CBS" }).success);
		assert.isFalse(
			realNationalSchema.safeParse([
				{ network: "ABC", logo: "logo.png", scoreBug: BUG },
			]).success,
		);
	});

	test("college schools in the same file, kept apart from the pro teams", () => {
		const { teams, college } = splitRealTeamInfo({
			BOS: { region: "Boston" },
			college: {
				schools: { CHH: { region: "North Carolina", name: "Tar Heels" } },
				conferences: { ACC: { name: "Atlantic Coast", abbrev: "ACC" } },
			},
		});
		assert.deepStrictEqual(teams, { BOS: { region: "Boston" } });
		assert.isTrue(parse(teams).success);
		const schools = realSchoolInfoSchema.safeParse(college);
		assert.isTrue(schools.success);
		assert.strictEqual(schools.data?.schools.CHH?.name, "Tar Heels");
	});
});
