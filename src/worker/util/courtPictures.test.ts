import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { team } from "../core/index.ts";
import { changeTracker } from "../db/changeTracker.ts";
import {
	PIC,
	allStarSideLook,
	applyRealAllStar,
	applyRealNational,
	applyRealTrophy,
	applyRealTeamLooks,
	courtPictureIds,
	decalsForGame,
	homeCourtForGame,
	isHomeOpener,
	prunePictures,
	resolveCourt,
	resolveScoreBug,
	resolveStadium,
	stadiumPictureIds,
	storePicture,
	withDecals,
} from "./courtPictures.ts";
import type {
	CourtDecalPlaced,
	CourtStyle,
	Game,
	StadiumLook,
} from "../../common/types.ts";

// A picture uploaded for a court is kept once in the league and named from
// the court by id; whatever draws the court gets it filled back in, and a
// picture nothing uses any more is let go.

const PNG = (n: number) => `data:image/png;base64,${"A".repeat(40 + n)}=`;

const setup = async () => {
	resetG();
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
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
	await resetCache({ teams });
	idb.league = { ...mockIDBLeague(), get: async () => undefined };
};

describe("court pictures", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	test("stored once, named by id, filled back in to draw", async () => {
		await setup();
		const id = await storePicture(PNG(1));
		assert.strictEqual(await storePicture(PNG(1)), id);
		const court = {
			floor: "#335577",
			logoURL: `${PIC}${id}`,
			cornerLogoURL: "https://example.com/x.png",
			railImageURL: `${PIC}gone`,
		};
		assert.deepStrictEqual(courtPictureIds(court), [id, "gone"]);
		assert.deepStrictEqual(await resolveCourt(court), {
			floor: "#335577",
			logoURL: PNG(1),
			cornerLogoURL: "https://example.com/x.png",
		});
	});

	test("a whole-floor picture (a JPEG) is kept like any other", async () => {
		await setup();
		const jpeg = `data:image/jpeg;base64,${"B".repeat(300_000)}`;
		const id = await storePicture(jpeg);
		const court = {
			floorImageURL: `${PIC}${id}`,
			floorLines: "picture" as const,
		};
		assert.deepStrictEqual(courtPictureIds(court), [id]);
		assert.deepStrictEqual(await resolveCourt(court), {
			floorImageURL: jpeg,
			floorLines: "picture",
		});
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = court;
		await idb.cache.teams.put(t0);
		await prunePictures([id]);
		assert.ok(await idb.cache.jerseySkins.get(id));
	});

	test("only pictures are kept", async () => {
		await setup();
		for (const bad of [
			"https://example.com/x.png",
			"data:text/html;base64,AAAA",
			`data:image/png;base64,${"A".repeat(800_000)}`,
		]) {
			let threw = false;
			try {
				await storePicture(bad);
			} catch {
				threw = true;
			}
			assert.ok(threw, bad.slice(0, 30));
		}
	});

	test("a picture nothing uses is let go; one a court or uniform uses stays", async () => {
		await setup();
		const kept = await storePicture(PNG(2));
		const worn = await storePicture(PNG(3));
		const loose = await storePicture(PNG(4));
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = { logoURL: `${PIC}${kept}` };
		await idb.cache.teams.put(t0);
		const t1 = (await idb.cache.teams.get(1))!;
		t1.jerseySkins = { home: worn };
		await idb.cache.teams.put(t1);
		await prunePictures([kept, worn, loose]);
		assert.ok(await idb.cache.jerseySkins.get(kept));
		assert.ok(await idb.cache.jerseySkins.get(worn));
		assert.strictEqual(await idb.cache.jerseySkins.get(loose), undefined);
	});

	test("a picture a saved replay shows stays, though no team wears it now", async () => {
		await setup();
		const floor = await storePicture(PNG(11));
		const away = await storePicture(PNG(12));
		const gone = await storePicture(PNG(13));
		// One replay in memory, one only on disk.
		await idb.cache.liveGamePlayByPlay.put({
			gid: 1,
			season: 2024,
			playByPlay: [],
			looks: {
				players: {},
				teams: { 0: { court: { floorImageURL: `${PIC}${floor}` } } },
			},
		});
		const onDisk = {
			gid: 2,
			season: 2023,
			playByPlay: [],
			looks: { players: {}, teams: { 1: { jerseySkins: { away } } } },
		};
		idb.league = {
			...mockIDBLeague(),
			transaction: () => ({
				store: {
					async *iterate() {
						yield { value: onDisk };
					},
				},
			}),
		};
		await prunePictures([floor, away, gone]);
		assert.ok(await idb.cache.jerseySkins.get(floor));
		assert.ok(await idb.cache.jerseySkins.get(away));
		assert.strictEqual(await idb.cache.jerseySkins.get(gone), undefined);
	});

	test("a football stadium's pictures: filled back in to draw, kept while it uses them", async () => {
		await setup();
		const mid = await storePicture(PNG(5));
		const cup = await storePicture(PNG(6));
		const stadium: StadiumLook = {
			turfColor: "#0b3d91",
			midLogoURL: `${PIC}${mid}`,
			trophyURL: `${PIC}gone`,
		};
		assert.deepStrictEqual(stadiumPictureIds(stadium), [mid, "gone"]);
		assert.deepStrictEqual(await resolveStadium(stadium), {
			turfColor: "#0b3d91",
			midLogoURL: PNG(5),
		});
		const t0 = (await idb.cache.teams.get(0))!;
		t0.stadium = { midLogoURL: `${PIC}${mid}` };
		await idb.cache.teams.put(t0);
		await prunePictures([mid, cup]);
		assert.ok(await idb.cache.jerseySkins.get(mid));
		assert.strictEqual(await idb.cache.jerseySkins.get(cup), undefined);
		// (And the league's decals for a game laid on the field, with or
		// without a stadium of its own.)
		const decals: CourtDecalPlaced[] = [{ href: PNG(7), pair: true }];
		assert.deepStrictEqual(withDecals(stadium, decals), {
			...stadium,
			decals,
		});
		assert.deepStrictEqual(withDecals<StadiumLook>(undefined, decals), {
			decals,
		});
		assert.strictEqual(withDecals(stadium, []), stadium);
	});

	test("a football stadium's sponsors' pictures: filled back in, kept while they are up", async () => {
		await setup();
		const ad = await storePicture(PNG(8));
		const old = await storePicture(PNG(9));
		const stadium: StadiumLook = {
			arenaAds: [
				{ text: "ACME", bg: "#112233" },
				{ imageURL: `${PIC}${ad}` },
				{ text: "LOST", imageURL: `${PIC}gone` },
			],
		};
		assert.deepStrictEqual(stadiumPictureIds(stadium), [ad, "gone"]);
		assert.deepStrictEqual(await resolveStadium(stadium), {
			arenaAds: [
				{ text: "ACME", bg: "#112233" },
				{ imageURL: PNG(8) },
				{ text: "LOST" },
			],
		});
		const t0 = (await idb.cache.teams.get(0))!;
		t0.stadium = stadium;
		await idb.cache.teams.put(t0);
		await prunePictures([ad, old]);
		assert.ok(await idb.cache.jerseySkins.get(ad));
		assert.strictEqual(await idb.cache.jerseySkins.get(old), undefined);
	});

	test("a jersey linked from elsewhere is left alone: nothing to keep, nothing to remove", async () => {
		await setup();
		const link = "https://cdn.example.com/kits/BOS-home.png";
		const t0 = (await idb.cache.teams.get(0))!;
		t0.jerseySkins = { home: link };
		await idb.cache.teams.put(t0);
		let deleted = 0;
		const del = idb.cache.jerseySkins.delete.bind(idb.cache.jerseySkins);
		idb.cache.jerseySkins.delete = async (id: string) => {
			deleted += 1;
			return del(id);
		};
		await prunePictures([link, "https://cdn.example.com/kits/old.png"]);
		idb.cache.jerseySkins.delete = del;
		assert.strictEqual(deleted, 0);
	});

	test("a game gets the decals for its occasion and season", async () => {
		await setup();
		const id = await storePicture(PNG(5));
		g.setWithoutSavingToDB("courtDecals", [
			{ image: "https://example.com/always.png", when: "always" },
			{ image: `${PIC}${id}`, when: "openingNight", from: 2025, to: 2026 },
			{
				image: "https://example.com/playoffs.png",
				when: "playoffs",
				pair: true,
			},
			{ image: "https://example.com/finals.png", when: "finals", from: 2030 },
		]);
		const hrefs = async (game: Parameters<typeof decalsForGame>[0]) =>
			(await decalsForGame(game)).map((d) => d.href);
		assert.deepStrictEqual(await hrefs({ season: 2025, day: 1 }), [
			"https://example.com/always.png",
			PNG(5),
		]);
		assert.deepStrictEqual(await hrefs({ season: 2027, day: 1 }), [
			"https://example.com/always.png",
		]);
		assert.deepStrictEqual(await hrefs({ season: 2025, day: 40 }), [
			"https://example.com/always.png",
		]);
		assert.deepStrictEqual(
			await hrefs({ season: 2031, day: 1, playoffs: true, finals: true }),
			[
				"https://example.com/always.png",
				"https://example.com/playoffs.png",
				"https://example.com/finals.png",
			],
		);
		// And a picture a decal uses is kept.
		await prunePictures([id]);
		assert.ok(await idb.cache.jerseySkins.get(id));
	});

	test("a court's versions: their pictures kept and filled in, the game's laid on it", async () => {
		await setup();
		const id = await storePicture(PNG(8));
		const court: CourtStyle = {
			floor: "#335577",
			versions: {
				playoffs: {
					pictures: [
						{ image: `${PIC}${id}`, adjust: { dx: -38 }, pair: "diagonal" },
					],
				},
				homeOpener: {
					pictures: [{ image: "https://example.com/opener.png" }],
				},
			},
		};
		assert.deepStrictEqual(courtPictureIds(court), [id]);
		const shown = await resolveCourt(court);
		assert.strictEqual(shown?.versions?.playoffs?.pictures?.[0]?.image, PNG(8));
		g.setWithoutSavingToDB("courtDecals", [
			{ image: "https://example.com/league.png", when: "playoffs" },
		]);
		const season = g.get("season");
		const laid = async (game: Partial<Game>) =>
			(
				(
					await homeCourtForGame(shown, {
						gid: 10,
						season,
						day: 50,
						teams: [{ tid: 0 }, { tid: 1 }],
						...game,
					} as Game)
				)?.decals ?? []
			).map((d) => [d.href, d.pair]);
		const playoffs = [
			[PNG(8), "diagonal"],
			["https://example.com/league.png", undefined],
		];
		assert.deepStrictEqual(await laid({ playoffs: true }), playoffs);
		// (The finals, with none of their own, the playoffs'.)
		assert.deepStrictEqual(
			await laid({ playoffs: true, finals: true }),
			playoffs,
		);
		// Its first home game of the season - and not its second.
		const game = (gid: number, day: number, home: number) =>
			({
				gid,
				season,
				day,
				playoffs: false,
				teams: [{ tid: home }, { tid: 1 - home }],
			}) as Game;
		await idb.cache.games.put(game(1, 3, 1));
		await idb.cache.games.put(game(2, 5, 0));
		await idb.cache.games.put(game(3, 9, 0));
		assert.deepStrictEqual(await laid({ gid: 2, day: 5 }), [
			["https://example.com/opener.png", undefined],
		]);
		assert.deepStrictEqual(await laid({ gid: 3, day: 9 }), []);
		assert.isTrue(await isHomeOpener(game(1, 3, 1)));
		assert.isFalse(await isHomeOpener({ ...game(2, 5, 0), playoffs: true }));
		// And a picture a version uses is kept.
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = court;
		await idb.cache.teams.put(t0);
		await prunePictures([id]);
		assert.ok(await idb.cache.jerseySkins.get(id));
	});

	test("the league's score bug gets its pictures, and keeps them", async () => {
		await setup();
		const id = await storePicture(PNG(6));
		const bug = {
			width: 100,
			height: 20,
			image: `${PIC}${id}`,
			pieces: [
				{ show: "image" as const, x: 0, y: 0, w: 5, h: 5, image: `${PIC}gone` },
				{ show: "clock" as const, x: 5, y: 0, w: 5, h: 5 },
			],
		};
		g.setWithoutSavingToDB("scoreBug", bug);
		const shown = await resolveScoreBug(bug);
		assert.strictEqual(shown?.image, PNG(6));
		assert.strictEqual(shown?.pieces[0]!.image, undefined);
		assert.strictEqual(await resolveScoreBug(null), null);
		await prunePictures([id]);
		assert.ok(await idb.cache.jerseySkins.get(id));
	});

	test("a real look put on: what is written in kept, links as they are, what it wore let go", async () => {
		await setup();
		const t0 = (await idb.cache.teams.get(0))!;
		const worn = await storePicture(PNG(7));
		t0.jerseySkins = { home: worn };
		await idb.cache.teams.put(t0);
		const floor = `data:image/jpeg;base64,${"C".repeat(100)}`;
		const font = `data:font/woff2;base64,${"D".repeat(40)}`;
		const changed = await applyRealTeamLooks(t0, {
			jerseySkins: { home: PNG(8), away: "https://example.com/away.png" },
			court: { floorImageURL: floor, floorLines: "picture" },
			scoreBug: {
				width: 100,
				height: 20,
				fonts: [{ name: "Tall", src: font }],
				pieces: [{ show: "clock", x: 0, y: 0, w: 5, h: 5 }],
			},
		});
		assert.isTrue(changed);

		const t = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t.jerseySkins?.away, "https://example.com/away.png");
		const home = await idb.cache.jerseySkins.get(t.jerseySkins!.home!);
		assert.strictEqual(home?.url, PNG(8));
		assert.ok(t.court?.floorImageURL?.startsWith(PIC));
		assert.strictEqual((await resolveCourt(t.court))?.floorImageURL, floor);
		assert.ok(t.scoreBug?.fonts?.[0]?.src.startsWith(PIC));
		assert.strictEqual(await idb.cache.jerseySkins.get(worn), undefined);

		// Nothing listed: nothing to put on.
		assert.isFalse(await applyRealTeamLooks(t, undefined));
	});

	test("a real look's part that can't be kept leaves that part as it was", async () => {
		await setup();
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = { floor: "#123456" };
		await idb.cache.teams.put(t0);
		const changed = await applyRealTeamLooks(t0, {
			court: { floorImageURL: "data:image/jpeg;base64,not*base64" },
			jerseySkins: { home: "https://example.com/home.png" },
		});
		assert.isTrue(changed);
		const t = (await idb.cache.teams.get(0))!;
		assert.deepStrictEqual(t.court, { floor: "#123456" });
		assert.deepStrictEqual(t.jerseySkins, {
			home: "https://example.com/home.png",
		});
	});

	test("a real floor put on keeps the court's playoff pictures, and they're laid on in a playoff game", async () => {
		await setup();
		const logo = await storePicture(PNG(11));
		const playoffs = {
			pictures: [
				{ image: `${PIC}${logo}`, adjust: { dx: -30, dy: 20 }, pair: true },
			],
		};
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = {
			floorImageURL: "https://example.com/2026.jpg",
			versions: { playoffs },
		};
		await idb.cache.teams.put(t0);
		// (Team Info's floor for a new season - or Apply Team Info - lists no
		// versions of its own.)
		const letGo = new Set<string>();
		assert.isTrue(
			await applyRealTeamLooks(
				t0,
				{
					court: {
						floorImageURL: "https://example.com/2027.jpg",
						floorLines: "picture",
					},
				},
				{ letGo },
			),
		);
		await prunePictures(letGo);
		const t = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t.court?.floorImageURL, "https://example.com/2027.jpg");
		assert.deepStrictEqual(t.court?.versions, { playoffs });
		assert.ok(await idb.cache.jerseySkins.get(logo));
		const laid = await homeCourtForGame(await resolveCourt(t.court), {
			gid: 1,
			season: g.get("season"),
			playoffs: true,
			teams: [{ tid: 0 }, { tid: 1 }],
		});
		assert.deepStrictEqual(
			laid?.decals?.map((d) => d.href),
			[PNG(11)],
		);
		// A floor with versions of its own brings them; a whole look (a moved
		// team) leaves none of the old court's.
		const own = {
			finals: { pictures: [{ image: "https://example.com/f.png" }] },
		};
		await applyRealTeamLooks(t, {
			court: { floorImageURL: "https://example.com/x.jpg", versions: own },
		});
		assert.deepStrictEqual(t.court?.versions, own);
		await applyRealTeamLooks(
			t,
			{ court: { floorImageURL: "https://example.com/y.jpg" } },
			{ whole: true },
		);
		assert.strictEqual(t.court?.versions, undefined);
	});

	test("a moved team's whole real look: what the new one doesn't list comes off", async () => {
		await setup();
		const t0 = (await idb.cache.teams.get(0))!;
		t0.court = { floorImageURL: "https://example.com/old-city.jpg" };
		t0.jerseySkins = { home: "https://example.com/old-home.png" };
		await idb.cache.teams.put(t0);
		const looks = { jerseySkins: { home: "https://example.com/new-home.png" } };
		assert.isTrue(await applyRealTeamLooks(t0, looks, { whole: true }));
		const t = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t.court, undefined);
		assert.strictEqual(t.jerseySkins?.home, "https://example.com/new-home.png");
		// (Not whole: the rest stays.)
		t.court = { floor: "#123456" };
		await applyRealTeamLooks(t, looks);
		assert.deepStrictEqual(t.court, { floor: "#123456" });
	});

	test("real national networks put on: written-in pictures kept, links as they are, the same list not again", async () => {
		await setup();
		const old = await storePicture(PNG(9));
		g.setWithoutSavingToDB("nationalBroadcasts", [
			{
				network: "Own",
				scoreBug: {
					width: 100,
					height: 20,
					image: `${PIC}${old}`,
					pieces: [{ show: "clock", x: 0, y: 0, w: 5, h: 5 }],
				},
			},
		]);
		const font = `data:font/woff2;base64,${"E".repeat(40)}`;
		const national = [
			{
				network: "CBS",
				from: 1974,
				to: 1977,
				logo: PNG(10),
				scoreBug: {
					width: 100,
					height: 20,
					image: "https://example.com/cbs.png",
					fonts: [{ name: "Russo One", src: font }],
					pieces: [{ show: "clock" as const, x: 0, y: 0, w: 5, h: 5 }],
				},
			},
		];
		const saved: unknown[] = [];
		const save = async (x: Record<string, unknown>) => {
			saved.push(x);
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};
		assert.isTrue(await applyRealNational(national, save));
		const [n] = g.get("nationalBroadcasts");
		assert.strictEqual(n?.network, "CBS");
		assert.strictEqual(n?.to, 1977);
		assert.strictEqual(n?.scoreBug.image, "https://example.com/cbs.png");
		assert.ok(n?.scoreBug.fonts?.[0]?.src.startsWith(PIC));
		assert.strictEqual(
			(await resolveScoreBug(n!.scoreBug))?.fonts?.[0]?.src,
			font,
		);
		assert.ok(n?.logo?.startsWith(PIC));
		assert.notStrictEqual(g.get("realNationalPutOn"), "");
		assert.strictEqual(await idb.cache.jerseySkins.get(old), undefined);

		// The same list again: left alone, networks imported since kept.
		g.setWithoutSavingToDB("nationalBroadcasts", []);
		assert.isFalse(await applyRealNational(national, save));
		assert.deepStrictEqual(g.get("nationalBroadcasts"), []);
		assert.strictEqual(saved.length, 1);
		// A changed one: put on.
		assert.isTrue(
			await applyRealNational([{ ...national[0]!, to: 1978 }], save),
		);
		assert.strictEqual(g.get("nationalBroadcasts")[0]?.to, 1978);
		// None listed: nothing.
		assert.isFalse(await applyRealNational(undefined, save));
	});

	test("the league's trophy from real team info: kept, at center court in the finals only, a court's own first", async () => {
		await setup();
		const save = async (x: Record<string, unknown>) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};
		const season = g.get("season");
		const game = (finals: boolean) =>
			({
				gid: 10,
				season,
				day: 80,
				playoffs: true,
				finals,
				teams: [{ tid: 0 }, { tid: 1 }],
			}) as Game;
		const court: CourtStyle = { floor: "#123456" };

		// None: the finals floor is the home floor.
		g.setWithoutSavingToDB("finalsTrophyURL", "");
		assert.isUndefined((await homeCourtForGame(court, game(true)))?.trophyURL);

		// Written in: kept in the league, filled back in for the finals.
		assert.isTrue(await applyRealTrophy(PNG(20), save));
		const url = g.get("finalsTrophyURL");
		assert.ok(url.startsWith(PIC));
		assert.strictEqual(
			(await homeCourtForGame(court, game(true)))?.trophyURL,
			PNG(20),
		);
		assert.isUndefined((await homeCourtForGame(court, game(false)))?.trophyURL);
		assert.strictEqual(
			(
				await homeCourtForGame(
					{ ...court, trophyURL: "https://example.com/own.png" },
					game(true),
				)
			)?.trophyURL,
			"https://example.com/own.png",
		);

		// The same again, or none listed: nothing. A link: as it is, and the
		// written-in one let go.
		assert.isFalse(await applyRealTrophy(PNG(20), save));
		assert.isFalse(await applyRealTrophy(undefined, save));
		assert.isTrue(
			await applyRealTrophy("https://example.com/trophy.png", save),
		);
		assert.strictEqual(
			g.get("finalsTrophyURL"),
			"https://example.com/trophy.png",
		);
		assert.strictEqual(
			await idb.cache.jerseySkins.get(url.slice(PIC.length)),
			undefined,
		);
	});

	test("the All-Star game's look from real team info: each side its uniform, the home side the floor", async () => {
		await setup();
		const save = async (x: Record<string, unknown>) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};
		g.setWithoutSavingToDB("allStarLook", null);
		// None: as always.
		assert.deepStrictEqual(await allStarSideLook(true), {});
		assert.isFalse(await applyRealAllStar(undefined, save));

		// Written in: kept in the league, filled back in.
		const court: CourtStyle = {
			floorImageURL: "https://example.com/allstar.jpg",
			floorLines: "picture",
		};
		assert.isTrue(
			await applyRealAllStar(
				{ jerseySkins: { home: PNG(30), away: PNG(31) }, court },
				save,
			),
		);
		const look = g.get("allStarLook")!;
		const homeId = look.jerseySkins!.home!;
		assert.ok(await idb.cache.jerseySkins.get(homeId));
		const home = await allStarSideLook(true);
		const away = await allStarSideLook(false);
		assert.deepStrictEqual(home.jerseySkins, { home: homeId });
		assert.deepStrictEqual(away.jerseySkins, {
			away: look.jerseySkins!.away!,
		});
		assert.strictEqual(home.court?.floorImageURL, court.floorImageURL);
		assert.isUndefined(away.court);

		// The same again: nothing. Links instead: on, the written-in ones let
		// go.
		assert.isFalse(
			await applyRealAllStar(
				{ jerseySkins: { home: PNG(30), away: PNG(31) }, court },
				save,
			),
		);
		assert.isTrue(
			await applyRealAllStar(
				{
					jerseySkins: {
						home: "https://example.com/home.png",
						away: "https://example.com/away.png",
					},
				},
				save,
			),
		);
		assert.deepStrictEqual(g.get("allStarLook"), {
			jerseySkins: {
				home: "https://example.com/home.png",
				away: "https://example.com/away.png",
			},
		});
		assert.strictEqual(await idb.cache.jerseySkins.get(homeId), undefined);
		// (The floor not listed any more: off.)
		assert.isUndefined((await allStarSideLook(true)).court);
	});
});
