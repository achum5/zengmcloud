import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { SERVER_ID, SERVER_UNDO_FROM } from "../../../common/leagueServer.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import * as toUI from "../../util/toUI.ts";
import { callInServerLeague, inServerLeague } from "./callInServerLeague.ts";
import { setSyncEngine } from "./engineHolder.ts";
import {
	setupLeagueServer,
	teardownLeagueServer,
	type ServerKeys,
} from "./leagueServer.ts";
import type { SyncTransport } from "./types.ts";

let sent: string[] = [];
let ranHere = 0;
let answer: Record<string, unknown> = { ok: true };

const transport = {
	sendOrder: async (id: string) => {
		sent.push(id);
	},
	subscribeOrderAnswer: (_id: string, answered: (answer: any) => void) => {
		queueMicrotask(() => {
			answered(answer);
		});
		return () => {};
	},
	fetchOrderAnswer: async () => answer,
	wakeServer: async () => true,
} as unknown as SyncTransport;

const enter = (keys: ServerKeys, up = true) => {
	setSyncEngine({
		getAuthority: () =>
			up
				? { holderId: SERVER_ID, server: { url: "https://league.example" } }
				: undefined,
		isAuthority: () => false,
		isCaughtUp: () => true,
		catchUp: async () => true,
		kickCatchUp: () => {},
	} as any);
	setupLeagueServer(transport, keys, true);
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
afterEach(() => {
	(idb as any).meta = realMeta;
	teardownLeagueServer();
	setSyncEngine(undefined);
	vi.useRealTimers();
});

test("a GM's move is the server's to make, never this device's", async () => {
	enter({ team: "mine" });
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
	enter({ team: "mine" });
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
	enter({ team: "mine" });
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

	enter({ team: "mine", commissioner: "key" });
	await call("main", "updateGameAttributes", { godMode: true });
	assert.strictEqual(sent.length, 1);
	assert.strictEqual(ranHere, 0);
});

test("code of one's own is nobody's to run", async () => {
	enter({ team: "mine", commissioner: "key" });
	await call("main", "evalOnWorker", "1");
	assert.strictEqual(sent.length + ranHere, 0);
});

test("with the server not up yet, or away from the room, nothing happens", async () => {
	enter({ team: "mine" }, false);
	const { value } = await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(sent.length + ranHere, 0);
	assert.match(value as string, /starting/);
	setSyncEngine(undefined);
	await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(sent.length + ranHere, 0);
});

test("refused, it says why; gone wrong, it goes wrong here too", async () => {
	enter({ team: "mine" });
	answer = { ok: false, why: "He isn't on your team." };
	// (Said where its own screen does, or in a message.)
	const { value } = await call("main", "releasePlayer", { pids: [1] });
	assert.strictEqual(value, "He isn't on your team.");
	const { said } = await call("main", "autoSortRoster");
	assert.deepEqual(said, ["He isn't on your team."]);
	answer = { ok: false, why: "Broken.", threw: true };
	let error: any;
	await call("main", "releasePlayer", { pids: [1] }).catch((error_) => {
		error = error_;
	});
	assert.strictEqual(error.message, "Broken.");
});

test("each undoes where it was done", async () => {
	enter({ team: "mine" });
	await call("undoLog", "undo", 3);
	assert.strictEqual(ranHere, 1);
	await call("undoLog", "undo", SERVER_UNDO_FROM + 3);
	assert.strictEqual(ranHere, 0);
	assert.strictEqual(sent.length, 1);
});
