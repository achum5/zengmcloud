import { gunzipSync, gzipSync } from "node:zlib";
import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { LEAGUE_DATABASE_VERSION, PHASE } from "../src/common/constants.ts";
import { makeSeededRandom } from "../src/common/random.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { createArenaLeague } from "../src/test/arena/runLeague.ts";
import { league, phase, player } from "../src/worker/core/index.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectMeta, idb } from "../src/worker/db/index.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { clearRoomAutoPlay } from "../src/worker/core/sync/roomAutoPlayClock.ts";
import { setTradeDeadlineGateActive } from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { LeagueHost, type HostState, type Room, type Save } from "./host.ts";
import {
	applyVersion,
	openCopy,
	packCopy,
	sharedRows,
	takeOverHooks,
} from "./league.ts";
import type { Answer, Order } from "./orders.ts";

// THE SERVER AND ITS ROOM, over a night on the real clock: woken when it asked
// to be and in between, brought down at the worst moments, with moves coming
// in. Whatever happens to it, each move and each game is in the league once.

// (Any day will do. 7 PM in New York.)
const START = Date.parse("2026-12-26T00:00:00Z");
const realRandom = Math.random;
const conditions = {} as any;

let first: Uint8Array;
let rosters: Map<number, number[]>;

class MemoryRoom implements Room {
	versions: { action: string; serialized: string }[] = [];
	copies = new Map([["first", first]]);
	host: HostState = {
		n: 0,
		autoPlay: {
			enabled: true,
			rules: [{ ...newRule(), mode: "clock", everyMinutes: 60 }],
			timeZone: "America/New_York",
		},
		copy: { version: 0, path: "first" },
	};
	orders = new Map<string, Order & { answer?: Answer }>();
	wakeUps: number[] = [];
	// What goes wrong, a save at a time.
	trouble: ((save: Save) => "before" | "after" | undefined) | undefined;
	private readAt = 0;

	send(tid: number, name: string, param: unknown, at = Date.now()) {
		const id = `order${this.orders.size}`;
		this.orders.set(id, { id, tid, name, param, at });
		return id;
	}
	async read() {
		this.readAt = this.host.n;
		return {
			version: this.versions.length,
			host: structuredClone(this.host),
			orders: [...this.orders.values()].filter(({ answer }) => !answer),
		};
	}
	async fetchVersion(version: number) {
		return this.versions[version - 1];
	}
	async save(save: Save) {
		const trouble = this.trouble?.(save);
		if (trouble === "before") {
			throw new Error("The server went down");
		}
		if (this.host.n !== this.readAt || save.from !== this.versions.length) {
			return false;
		}
		this.readAt += 1;
		this.host = structuredClone({ ...save.host, n: this.readAt });
		for (const serialized of save.payloads) {
			this.versions.push({ action: save.action, serialized });
		}
		for (const { id, answer } of save.answers) {
			this.orders.get(id)!.answer = answer;
		}
		if (trouble === "after") {
			throw new Error("The server went down");
		}
		return true;
	}
	async fetchCopy(path: string) {
		return this.copies.get(path)!;
	}
	async saveCopy(version: number, packed: Uint8Array) {
		this.copies.set(`copy${version}`, packed);
		return `copy${version}`;
	}
	async dropCopy(path: string) {
		this.copies.delete(path);
	}
	async wakeAt(at: number) {
		this.wakeUps.push(at);
	}
}

const server = (room: Room) =>
	new LeagueHost(room, undefined, async (ms) => {
		vi.setSystemTime(Date.now() + ms);
	});

// Woken whenever it asked to be, up to a time - by a new server each time.
const runTill = async (room: MemoryRoom, till: number) => {
	let failed = 0;
	for (;;) {
		try {
			await server(room).wake();
		} catch (error) {
			assert.match((error as Error).message, /went down/);
			failed += 1;
			assert(failed < 50);
			continue;
		}
		const next = room.wakeUps.filter((at) => at > Date.now());
		if (next.length === 0 || Math.min(...next) > till) {
			return failed;
		}
		vi.setSystemTime(Math.min(...next));
	}
};

// The league as a league mate has it: every version on the first copy.
const followed = async (room: MemoryRoom) => {
	await openCopy(first);
	for (const [i, { action, serialized }] of room.versions.entries()) {
		await applyVersion(i + 1, action, serialized);
	}
	return sharedRows();
};

const eachTeamOnceADay = async () => {
	const seen = new Set<string>();
	const games = await idb.cache.games.getAll();
	for (const { day, season, teams } of games) {
		for (const { tid } of teams) {
			const key = `${season} ${day} ${tid}`;
			assert(!seen.has(key), `${key} twice`);
			seen.add(key);
		}
	}
	return games.length;
};

beforeAll(async () => {
	await import(/* @vite-ignore */ "fake-indexeddb/auto" as string);
	Math.random = makeSeededRandom(47);
	(idb as any).league = undefined;
	(idb as any).meta = await connectMeta();
	takeOverHooks();
	await createArenaLeague(1);
	await league.setGameAttributes({ nbaCalendar: true, simStopDays: "" } as any);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await league.setGameAttributes({
		userTids: Array.from({ length: 30 }, (_, i) => i),
		spectator: false,
	});
	rosters = new Map();
	for (const t of await idb.cache.teams.getAll()) {
		t.simAtTip = true;
		await idb.cache.teams.put(t);
		const players = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		players.sort((a, b) => a.value - b.value);
		rosters.set(
			t.tid,
			players.map(({ pid }) => pid),
		);
	}
	first = await packCopy(0);
}, 600_000);

beforeEach(() => {
	vi.useFakeTimers({ toFake: ["Date"], now: START });
});

afterAll(() => {
	Math.random = realRandom;
	vi.useRealTimers();
	idb.cache.stopAutoFlush();
	setAfterActionHook(async () => false);
	setClockGamesSimmedHook(async () => {});
	setLiveHoldHook(undefined);
	setTradeDeadlineGateActive(false);
	clearRoomAutoPlay();
	changeTracker.disable();
	changeTracker.reset();
});

test("days go by on their own, and every copy is the same league", async () => {
	const room = new MemoryRoom();
	await runTill(room, START + 3 * 60 * 60_000);
	const mate = await followed(room);
	assert((await eachTeamOnceADay()) > 10);

	const { copy } = room.host;
	await openCopy(room.copies.get(copy.path)!);
	for (let v = copy.version + 1; v <= room.versions.length; v++) {
		const { action, serialized } = room.versions[v - 1]!;
		await applyVersion(v, action, serialized);
	}
	assert.deepEqual(await sharedRows(), mate);
});

test("a copy from an older version of the game is upgraded as a device's is", async () => {
	const [layout, ...rows] = gunzipSync(first).toString("utf8").split("\n");
	const now = JSON.parse(layout!);
	assert.equal(now.db, LEAGUE_DATABASE_VERSION);
	const packed = (laidOut: any, more: string[] = []) =>
		gzipSync([JSON.stringify(laidOut), ...more, ...rows].join("\n"));

	// (As of 105, college feats had a store of their own.)
	const old = structuredClone(now);
	old.db = 105;
	old.stores.push({
		name: "collegeFeats",
		keyPath: "fid",
		autoIncrement: true,
		indexes: [],
	});
	const players = old.stores.find(({ name }: any) => name === "players");
	players.indexes = players.indexes.filter(
		({ name }: any) => name !== "collegeHof",
	);
	await openCopy(
		packed(old, [
			JSON.stringify({ store: "collegeFeats", rows: 1, inline: true }),
			JSON.stringify({ fid: 7, pid: 1, name: "An old feat" }),
		]),
	);
	const db = idb.league as any;
	assert.equal(db.version, LEAGUE_DATABASE_VERSION);
	assert(!db.objectStoreNames.contains("collegeFeats"));
	assert(db.transaction("players").store.indexNames.contains("collegeHof"));
	assert.include(
		(await db.getAll("playerFeats")).map(({ name }: any) => name),
		"An old feat",
	);

	let why = "";
	await openCopy(packed({ ...now, db: LEAGUE_DATABASE_VERSION + 1 })).catch(
		(error) => {
			why = error.message;
		},
	);
	assert.match(why, /newer version/);
});

test("brought down before or after any save, everything is in once", async () => {
	const room = new MemoryRoom();
	const random = makeSeededRandom(5);
	room.trouble = () => {
		const roll = random();
		return roll < 0.2 ? "before" : roll < 0.4 ? "after" : undefined;
	};
	const released = [3, 8, 21].map((tid) => rosters.get(tid)![0]!);
	for (const [i, tid] of [3, 8, 21].entries()) {
		room.send(tid, "release", { pids: [released[i]] });
	}
	const failed = await runTill(room, START + 2 * 60 * 60_000);
	assert(failed > 5);
	for (const { answer } of room.orders.values()) {
		assert.deepEqual(answer, { ok: true });
	}
	await followed(room);
	assert((await eachTeamOnceADay()) > 5);
	const releases = (await idb.cache.events.getAll()).filter(
		({ type }) => type === "release",
	);
	assert.deepEqual(
		releases.map((event) => (event as any).pids[0]).sort(),
		[...released].sort(),
	);
});

test("a move sent before a tip counts for it, however late the server is", async () => {
	const room = new MemoryRoom();
	await server(room).wake();
	const tip = Math.min(...room.wakeUps);
	const played = room.versions.length;
	const before = room.send(
		5,
		"release",
		{ pids: [rosters.get(5)![0]] },
		tip - 1,
	);
	const after = room.send(
		6,
		"release",
		{ pids: [rosters.get(6)![0]] },
		tip + 1,
	);
	vi.setSystemTime(tip + 20 * 60_000);
	await server(room).wake();
	assert(room.orders.get(before)!.answer!.ok);
	assert(room.orders.get(after)!.answer!.ok);
	const actions = room.versions.slice(played).map(({ action }) => action);
	assert.equal(actions[0], "server.moves");
	assert(actions.indexOf("server.sim") < actions.lastIndexOf("server.moves"));
});

test("what a GM may not do is refused, and the rest is played", async () => {
	const room = new MemoryRoom();
	const theirs = rosters.get(1)![0]!;
	const refused = [
		room.send(0, "release", { pids: [theirs] }),
		room.send(0, "playingTime", { pid: theirs, ptModifier: 0 }),
		room.send(0, "playingTime", { pid: rosters.get(0)![0], ptModifier: 9 }),
		room.send(0, "updateGameAttributes", { salaryCap: 1 }),
		room.send(0, "constructor", {}),
		room.send(99, "simAtTip", { value: false }),
		room.send(0, "trade", { give: [theirs], get: [], to: 2 }),
	];
	const played = room.send(1, "simAtTip", { value: false });
	await server(room).wake();
	for (const id of refused) {
		assert.equal(room.orders.get(id)!.answer!.ok, false, id);
	}
	assert(room.orders.get(played)!.answer!.ok);
	await followed(room);
	assert.equal((await idb.cache.teams.get(1))!.simAtTip, false);
	assert.equal((await idb.cache.players.get(theirs))!.tid, 1);
});

test("a day waits for a roster that is over, and goes on once it's put right", async () => {
	const room = new MemoryRoom();
	await openCopy(first);
	const free = (await idb.cache.players.indexGetAll("playersByTid", -1))
		.sort((a, b) => a.value - b.value)
		.slice(0, 5);
	for (const p of free) {
		const { contractAmount } = await player.moodInfo(p, 4);
		room.send(4, "sign", { pid: p.pid, amount: contractAmount, exp: 2027 });
	}
	await runTill(room, START + 90 * 60_000);
	assert.include(room.host.autoPlay!.held, "maximum number of players");
	assert(room.host.autoPlay!.enabled);
	const stuckAt = room.versions.length;
	room.send(4, "release", { pids: free.map(({ pid }) => pid) });
	await server(room).wake();
	assert(room.versions.length > stuckAt + 1);
	assert.equal(room.host.autoPlay!.held, undefined);
});

test("a wake-up that comes long before its time is asked for again", async () => {
	const room = new MemoryRoom();
	await server(room).wake();
	const [at] = room.wakeUps;
	const host = server(room);
	await host.wake();
	assert.deepEqual(room.wakeUps, [at]);
	assert.deepEqual((await host.wake([at!])).did, []);
	assert.deepEqual(room.wakeUps, [at, at]);
	// (And in its time, it's the next one that is.)
	vi.setSystemTime(at!);
	assert((await host.wake([at!])).did.length > 0);
	assert.equal(room.wakeUps.length, 3);
	assert(room.wakeUps[2]! > at!);
});

test("a sim that keeps failing is left a while, and tried again", async () => {
	const room = new MemoryRoom();
	await server(room).wake();
	vi.setSystemTime(Math.min(...room.wakeUps));
	room.trouble = ({ action }) =>
		action === "server.sim" ? "before" : undefined;
	for (let i = 0; i < 3; i++) {
		let down = false;
		await server(room)
			.wake()
			.catch(() => {
				down = true;
			});
		assert(down);
	}
	const move = room.send(7, "simAtTip", { value: true });
	const { held, nextAt } = await server(room).wake();
	assert.equal(held, "The sim keeps failing.");
	assert(room.orders.get(move)!.answer!.ok);
	room.trouble = undefined;
	const played = room.versions.length;
	vi.setSystemTime(nextAt!);
	assert.equal((await server(room).wake()).held, undefined);
	assert(room.versions.length > played);
});
