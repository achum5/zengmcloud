import * as fakeIndexedDB from "fake-indexeddb";
import { afterEach, assert, beforeEach, expect, test, vi } from "vitest";
import { simRealGame } from "../core/GameSim.basketball/realGameForTests.ts";
import { g, local } from "../util/index.ts";
import { connectLeague, connectMeta, idb } from "../db/index.ts";
import { SafeIdb } from "../db/SafeIdb.ts";
import * as toUI from "../util/toUI.ts";
import { EXHIBITION_GAME_SETTINGS } from "../../common/constants.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import type { ExhibitionGameAttributes } from "../../ui/views/Exhibition/index.tsx";
import type { Player, RealTeamInfo } from "../../common/types.ts";
import { schoolTid } from "../../common/college.ts";
import {
	endExhibition,
	keepExhibitionTeams,
	nextExhibitionPids,
} from "../util/exhibitionPlayers.ts";
import {
	dressRealTeams,
	exhibitionLook,
	type ExhibitionSource,
} from "../util/exhibitionLooks.ts";
import { generateFace } from "../util/face.ts";
import { simExhibitionGame } from "./exhibitionGame.ts";
import api from "./index.ts";

const IDB_GLOBALS = Object.keys(fakeIndexedDB).filter((name) =>
	name.startsWith("IDB"),
);

const { meta } = idb;
beforeEach(() => {
	for (const name of IDB_GLOBALS) {
		vi.stubGlobal(name, (fakeIndexedDB as any)[name]);
	}
	vi.stubGlobal("indexedDB", new fakeIndexedDB.IDBFactory());
	idb.meta = new SafeIdb(connectMeta);
});

afterEach(async () => {
	endExhibition();
	await idb.meta.close();
	idb.meta = meta;
	vi.unstubAllGlobals();
	vi.restoreAllMocks();
});

const face = (id: string) => ({ body: { id }, accessories: {} }) as any;

const putMeta = (values: Record<string, unknown>) =>
	Promise.all(
		Object.entries(values).map(([key, value]) =>
			(idb.meta as any).put("attributes", value, key),
		),
	);

const TEAM = {
	abbrev: "AAA",
	region: "Region",
	name: "Name",
	imgURL: "",
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	ovr: 50,
	seasonInfo: { won: 41, lost: 41 },
};

const HOME_COURT = "https://example.com/courts/bulls-1996.jpg";
const REAL_TEAMS: RealTeamInfo = {
	CHI: {
		abbrev: "CHI",
		region: "Chicago",
		name: "Bulls",
		seasons: {
			1996: {
				colors: ["#111111", "#222222", "#333333"],
				court: { floorImageURL: HOME_COURT },
				jerseySkins: { home: "https://example.com/jerseys/bulls.png" },
			},
		},
	},
} as any;

test("an exhibition game is played outside any league, its men and teams as they are", async () => {
	await simRealGame(1);
	await putMeta({ realTeamInfo: REAL_TEAMS });
	const teams: any[] = [];
	for (const tid of [0, 1]) {
		const first = nextExhibitionPids();
		const players = structuredClone(
			await idb.cache.players.indexGetAll("playersByTid", tid),
		) as Player[];
		for (const [i, p] of players.entries()) {
			p.pid = first + i;
			p.imgURL = "";
			p.face = face(`exhibition-${tid}-${i}`);
		}
		players[0]!.gear = { hand: "L" } as any;
		const t = {
			...TEAM,
			tid,
			season: 1996 + tid,
			...(tid === 0 ? { srID: "CHI" } : {}),
			players,
		};
		keepExhibitionTeams(tid, [t]);
		teams.push(t);
	}

	// No league: no settings, nothing in the cache
	for (const key of Object.keys(g)) {
		if (typeof (g as any)[key] !== "function") {
			delete (g as any)[key];
		}
	}
	const { cache } = idb;
	(idb as any).cache = undefined;
	const error = vi.spyOn(console, "error");
	const realtimeUpdate = vi.spyOn(toUI, "toUI");

	try {
		await simExhibitionGame(
			{
				neutralSite: false,
				healInjuries: false,
				gameAttributes: Object.fromEntries(
					EXHIBITION_GAME_SETTINGS.map((key) => [
						key,
						defaultGameAttributes[key],
					]),
				) as ExhibitionGameAttributes,
				phase: 1 as any,
				teams: teams as any,
			},
			undefined as any,
		);

		const pids = teams.map((t) => t.players[0]!.pid);
		const faces = await api.main.getPlayerFaces(
			pids.map((pid) => ({ pid, season: 1997 })),
		);
		expect(pids.map((pid) => faces[`${pid}:1997`]?.face)).toEqual([
			face("exhibition-0-0"),
			face("exhibition-1-0"),
		]);
		expect(faces[`${pids[0]}:1997`]!.colors).toEqual(TEAM.colors);
	} finally {
		idb.cache = cache;
	}

	expect(error).not.toHaveBeenCalled();
	expect(g.get("season")).toBe(1997);

	const { liveSim } = (realtimeUpdate.mock.calls as any[]).find(
		([name]) => name === "realtimeUpdate",
	)![1][2];
	const [home] = liveSim.initialBoxScore.teams;
	assert.strictEqual(home.court.floorImageURL, HOME_COURT);
	assert.deepEqual(home.jerseySkins, {
		home: "https://example.com/jerseys/bulls.png",
	});
	assert.strictEqual(
		home.players.find((p: any) => p.pid === teams[0]!.players[0]!.pid).hand,
		"L",
	);
	assert.isDefined(liveSim.initialBoxScore.arena);
});

test("real teams have their men's photos, faces, shoes and gear", async () => {
	const pippen = generateFace({ age: 30 });
	await putMeta({
		realTeamInfo: REAL_TEAMS,
		realPlayerPhotos: {
			jordami01: "https://example.com/jordan.png",
			pippesc01: pippen,
		},
	});
	const man = (pid: number, srID: string) =>
		({
			pid,
			srID,
			born: { year: 1963, loc: "" },
			draft: { year: 1984 },
			imgURL: "/img/blank-face.png",
			ratings: [{ season: 1996 }],
		}) as any as Player;
	const first = nextExhibitionPids();
	const players = [
		man(first, "jordami01"),
		man(first + 1, "pippesc01"),
		man(first + 2, "nobody01"),
	];
	const teams = [{ ...TEAM, srID: "CHI", players }];
	await dressRealTeams(teams as any, 1996);

	assert.strictEqual(teams[0]!.region, "Chicago");
	assert.deepEqual(teams[0]!.colors, ["#111111", "#222222", "#333333"]);
	assert.strictEqual(players[0]!.imgURL, "https://example.com/jordan.png");
	assert.deepEqual(players[1]!.face, pippen);
	// (No photo of him: one made up, like in a new league.)
	assert.isDefined(players[2]!.face?.accessories);
});

test("a league's team looks as it does there, whichever league is open", async () => {
	const lid = 7;
	const league = await connectLeague(lid);
	await league.put("gameAttributes", { key: "season", value: 2030 });
	await league.put("jerseySkins", {
		id: "pic1",
		url: "data:image/png;base64,AAAA",
	} as any);
	await league.put("teams", {
		tid: 3,
		region: "Region",
		name: "Name",
		court: { floorImageURL: "pic:pic1" },
		jerseySkins: { home: "pic1" },
		gear: { shoes: "x" },
	} as any);
	await league.put("teamSeasons", {
		tid: 3,
		season: 2030,
		region: "Region",
		name: "Name",
		stadiumCapacity: 17000,
		hype: 0.7,
	} as any);
	// A school's rows are in the same store
	await league.put("teamSeasons", { tid: schoolTid(3), season: 2030 } as any);
	league.close();

	const source: ExhibitionSource = { ...TEAM, tid: 3, lid, season: 2030 };
	const look = await exhibitionLook(source);
	assert.strictEqual(look.court?.floorImageURL, "data:image/png;base64,AAAA");
	assert.deepEqual(look.jerseySkins, { home: "data:image/png;base64,AAAA" });
	assert.isDefined(look.gear);
	assert.strictEqual(look.arena.capacity, 17000);
	assert.strictEqual(look.arena.hype, 0.7);
});

test("back in the open league, its own players are its own again", async () => {
	await simRealGame(1);
	const [mine] = await idb.cache.players.indexGetAll("playersByTid", 0);
	const other = structuredClone(mine!);
	other.pid = nextExhibitionPids();
	other.imgURL = "";
	other.face = face("other");
	mine!.imgURL = "";
	mine!.face = face("mine");
	await idb.cache.players.put(mine!);
	keepExhibitionTeams(0, [{ ...TEAM, players: [other] }]);

	const shown = async () => {
		const faces = await api.main.getPlayerFaces([
			{ pid: mine!.pid },
			{ pid: other.pid },
		]);
		return [faces[`${mine!.pid}:`]?.face, faces[`${other.pid}:`]?.face];
	};
	expect(await shown()).toEqual([face("mine"), face("other")]);
	endExhibition();
	assert.isUndefined(local.exhibitionGamePlayers);
	expect(await shown()).toEqual([face("mine"), undefined]);
});
