import { afterEach, assert, beforeEach, test, vi } from "vitest";
import type { PartHere } from "../../../common/leaguePeople.ts";
import { SERVER_ID, SERVER_UNDO_FROM } from "../../../common/leagueServer.ts";
import { NotDone } from "../../../common/notDone.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import * as toUI from "../../util/toUI.ts";
import { callInServerLeague, inServerLeague } from "./callInServerLeague.ts";
import { setSyncEngine } from "./engineHolder.ts";
import { setupLeagueServer, teardownLeagueServer } from "./leagueServer.ts";
import { keepPartHere } from "./partHere.ts";
import type { SyncTransport } from "./types.ts";

let sent: string[] = [];
let ranHere = 0;
let answer: Record<string, unknown> = { ok: true };

const transport = {
	sendOrder: async (id: string) => {
		sent.push(id);
		return { place: id, param: "" };
	},
	subscribeOrderAnswer: (_sent: unknown, answered: (answer: any) => void) => {
		queueMicrotask(() => {
			answered(answer);
		});
		return () => {};
	},
	fetchOrderAnswer: async () => answer,
	wakeServer: async () => true,
} as unknown as SyncTransport;

const GM: PartHere = { id: "a", team: { tid: 7 } };

const enter = async (
	part: PartHere,
	authority: object | undefined = {
		holderId: SERVER_ID,
		server: { url: "https://league.example" },
	},
) => {
	setSyncEngine({
		getAuthority: () => authority,
		isAuthority: () => false,
		isCaughtUp: () => true,
		catchUp: async () => true,
		kickCatchUp: () => {},
	} as any);
	setupLeagueServer(transport, { device: "mine" }, true);
	await keepPartHere(part);
};

const call = async (type: string, name: string, param?: unknown) => {
	sent = [];
	ranHere = 0;
	const said: string[] = [];
	const spy = vi
		.spyOn(toUI, "toUIWithoutWaiting")
		.mockImplementation((name: string, args: any) => {
			if (name === "showNotification") {
				said.push(args[0].text);
			}
			return undefined as any;
		});
	try {
		const value = await callInServerLeague(
			[type, name, param],
			{},
			async () => {
				ranHere += 1;
				return "here";
			},
		);
		return { value, said };
	} catch (error) {
		// (Its page says so, or a message does.)
		if (error instanceof NotDone) {
			return { value: undefined, said: [...said, error.message] };
		}
		throw error;
	} finally {
		spy.mockRestore();
	}
};

const realMeta = idb.meta;
beforeEach(async () => {
	(idb as any).meta = { get: async () => undefined, put: async () => {} };
	vi.useFakeTimers();
	resetG();
	await resetCache();
	g.setWithoutSavingToDB("userTid", 7);
	g.setWithoutSavingToDB("lid", 12);
	answer = { ok: true };
});
afterEach(async () => {
	await keepPartHere(undefined);
	(idb as any).meta = realMeta;
	teardownLeagueServer();
	setSyncEngine(undefined);
	vi.useRealTimers();
});

test("a GM's move is the server's to make, never this device's", async () => {
	await enter(GM);
	assert.isTrue(await inServerLeague());
	const nothing = { pids: [], pidsExcluded: [], dpids: [], dpidsExcluded: [] };
	await idb.cache.trade.put({
		rid: 0,
		teams: [
			{ tid: 7, ...nothing },
			{ tid: 8, ...nothing },
		],
	});
	answer = { ok: false, why: "No." };
	for (const name of [
		"releasePlayer",
		"proposeTrade",
		"reorderRosterDrag",
		"draftUser",
		"draftSetReady",
		"somethingNobodyThoughtOf",
	]) {
		await call("main", name);
		assert.strictEqual(ranHere, 0, name);
	}
	await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(sent.length, 1);
});

test("what is only this device's runs here", async () => {
	await enter(GM);
	for (const [type, name] of [
		["main", "updateTrade"],
		["main", "getRandomName"],
		["main", "updateOptions"],
	] as const) {
		const { value } = await call(type, name);
		assert.strictEqual(value, "here", name);
		assert.strictEqual(sent.length, 0, name);
	}
});

test("a commissioner's isn't even asked for by a GM", async () => {
	await enter(GM);
	// (The same words aren't said twice in half a minute.)
	vi.setSystemTime(Date.now() + 60_000);
	const { said } = await call("main", "updateGameAttributes", {
		godMode: true,
	});
	assert.strictEqual(sent.length + ranHere, 0);
	assert.match(said.join(" "), /commissioner/);
	const { said: day } = await call("playMenu", "week");
	assert.strictEqual(sent.length + ranHere, 0);
	assert.match(day.join(" "), /in charge of simming/);

	await enter({ ...GM, level: "coCommissioner" });
	await call("main", "updateGameAttributes", { godMode: true });
	assert.strictEqual(sent.length, 1);
	assert.strictEqual(ranHere, 0);
});

test("code of one's own is nobody's to run", async () => {
	await enter({ ...GM, level: "commissioner" });
	await call("main", "evalOnWorker", "1");
	assert.strictEqual(sent.length + ranHere, 0);
});

test("each is asked for by whoever may have it, and by nobody else", async () => {
	const asks = async (part: PartHere) => {
		await enter(part);
		const does: string[] = [];
		for (const [does1, type, name, param] of [
			["roster", "main", "autoSortRoster", undefined],
			["sim", "playMenu", "week", undefined],
			["settings", "main", "updateGameAttributes", { godMode: true }],
		] as const) {
			await call(type, name, param);
			assert.strictEqual(ranHere, 0);
			if (sent.length > 0) {
				does.push(does1);
			}
		}
		return does;
	};
	assert.deepEqual(await asks({}), []);
	assert.deepEqual(
		await asks({ id: "a", team: { tid: 7, assistant: true } }),
		[],
	);
	assert.deepEqual(await asks(GM), ["roster"]);
	assert.deepEqual(await asks({ id: "a", level: "mod" }), ["sim"]);
	assert.deepEqual(await asks({ ...GM, level: "mod" }), ["roster", "sim"]);
	for (const level of ["coCommissioner", "commissioner"] as const) {
		assert.deepEqual(await asks({ id: "a", level }), [
			"roster",
			"sim",
			"settings",
		]);
	}
});

test("a viewer's device keeps what it looks at to itself", async () => {
	await enter({});
	const { value } = await call("main", "collegeFollowSchool", 3);
	assert.strictEqual(value, "here");
	assert.strictEqual(sent.length, 0);
	await enter(GM);
	await call("main", "collegeFollowSchool", 3);
	assert.strictEqual(sent.length, 1);
});

test("with the server not up yet, or away from the room, nothing happens", async () => {
	await enter(GM, { holderId: "" });
	const { value } = await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(sent.length + ranHere, 0);
	assert.match(value as string, /starting/);
	setSyncEngine(undefined);
	const away = await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(sent.length + ranHere, 0);
	assert.match(away.value as string, /No connection/);
	// (Not for what auto play tries.)
	assert.deepEqual((await call("playMenu", "day")).said, []);
	assert.strictEqual(sent.length + ranHere, 0);
});

test("refused, it says why; gone wrong, it goes wrong here too", async () => {
	await enter(GM);
	answer = { ok: false, why: "He isn't on your team." };
	// (Said where its own screen does, or in a message.)
	const { value } = await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(value, "He isn't on your team.");
	const { said } = await call("main", "autoSortRoster");
	assert.deepEqual(said, ["He isn't on your team."]);
	answer = { ok: false, why: "Broken.", threw: true };
	assert.deepEqual((await call("main", "releasePlayer", { pids: [1] })).said, [
		"Broken.",
	]);
});

test("each undoes where it was done", async () => {
	await enter(GM);
	await call("undoLog", "undo", 3);
	assert.strictEqual(ranHere, 1);
	await call("undoLog", "undo", SERVER_UNDO_FROM + 3);
	assert.strictEqual(ranHere, 0);
	assert.strictEqual(sent.length, 1);
});
