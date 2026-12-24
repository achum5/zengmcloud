import { gunzipSync, gzipSync } from "node:zlib";
import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import {
	LEAGUE_DATABASE_VERSION,
	PHASE,
	PLAYER,
} from "../src/common/constants.ts";
import type { OnlineAbout, OnlineGms } from "../src/common/onlineLeague.ts";
import { isAllStarGame } from "../src/common/specialGames.ts";
import { makeSeededRandom } from "../src/common/random.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { createArenaLeague } from "../src/test/arena/runLeague.ts";
import {
	game,
	league,
	phase,
	player,
	season,
} from "../src/worker/core/index.ts";
import { g } from "../src/worker/util/index.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectMeta, idb } from "../src/worker/db/index.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { seatOf } from "../src/worker/core/sync/keyHash.ts";
import { clearRoomAutoPlay } from "../src/worker/core/sync/roomAutoPlayClock.ts";
import { serializeChangeset } from "../src/worker/core/sync/serialize.ts";
import type { SimDayClaimDoc } from "../src/worker/core/sync/simDayClaimPolicy.ts";
import {
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { setFaBoardsAsker } from "../src/worker/core/sync/faBoard.ts";
import { packLeague } from "../src/worker/core/sync/leagueCopy.ts";
import type {
	DraftReadyEntry,
	FaBoardEntry,
} from "../src/worker/core/sync/types.ts";
import { hashOfKey } from "./key.ts";
import {
	LeagueHost,
	NoLeague,
	type HostState,
	type Room,
	type Save,
	type Tell,
} from "./host.ts";
import {
	applyVersion,
	DEVICES_COPY,
	openCopy,
	packCopy,
	play,
	sharedRows,
	takeOverHooks,
	type DevicesCopy,
} from "./league.ts";
import type { OrderAnswer } from "../src/common/leagueServer.ts";
import type { Order } from "./calls.ts";
import type { Seats } from "./seats.ts";

// THE SERVER AND ITS ROOM, over a night on the real clock: woken when it asked
// to be and in between, brought down at the worst moments, with moves coming
// in. Whatever happens to it, each move and each game is in the league once.

// (Any day will do. 7 PM in New York.)
const START = Date.parse("2026-12-26T00:00:00Z");
const realRandom = Math.random;
const conditions = {} as any;

let first: Uint8Array;
let rosters: Map<number, number[]>;

const teamKey = (tid: number) => hashOfKey(`team ${tid}`);
// Every team has its GM.
const allSeats = (): Seats =>
	Object.fromEntries(
		Array.from({ length: 30 }, (_, tid) => [
			tid,
			{ name: `GM ${tid}`, key: hashOfKey(teamKey(tid)), uid: `gm${tid}` },
		]),
	);

class MemoryRoom implements Room {
	versions: { action: string; serialized: string }[] = [];
	copies = new Map([["first", first]]);
	// What the devices have been told, each time it was news.
	told: Tell[] = [];
	host: HostState = {
		n: 0,
		autoPlay: {
			enabled: true,
			rules: [{ ...newRule(), mode: "clock", everyMinutes: 60 }],
			timeZone: "America/New_York",
		},
		copy: { version: 0, path: "first" },
		commissioner: hashOfKey("the key"),
		seats: allSeats(),
	};
	orders = new Map<string, Order & { answer?: OrderAnswer }>();
	wakeUps: number[] = [];
	simDay: SimDayClaimDoc | undefined;
	// What goes wrong, a save at a time.
	trouble: ((save: Save) => "before" | "after" | undefined) | undefined;
	private readAt = 0;
	private simDayRead: SimDayClaimDoc | undefined;

	send(order: Omit<Order, "id" | "at" | "tid">, at = Date.now()) {
		const id = `order${this.orders.size}`;
		this.orders.set(id, { id, tid: 0, at, ...order });
		return id;
	}
	private param(label: string, param: unknown, more: object) {
		const [type, name] = label.split(".");
		return serializeChangeset({ type, name, param, tid: 0, ...more });
	}
	// What a GM does, as their device sends it.
	move(tid: number, label: string, param?: unknown, at?: number, more = {}) {
		return this.send(
			{
				name: "call",
				param: this.param(label, param, { tid, ...more }),
				key: teamKey(tid),
			},
			at,
		);
	}
	// And a commissioner.
	ask(name: string, param: unknown) {
		return this.send({ name, param, key: "the key" });
	}
	call(type: string, name: string, param?: unknown, more = {}) {
		return this.ask("call", this.param(`${type}.${name}`, param, more));
	}
	answer(id: string) {
		return this.orders.get(id)!.answer!;
	}
	why(id: string) {
		const answer = this.answer(id);
		return answer.ok ? undefined : answer.why;
	}
	async read() {
		if (!this.begun) {
			throw new NoLeague();
		}
		this.readAt = this.host.n;
		this.simDayRead = this.simDay;
		return {
			simDay: this.simDay,
			version: this.versions.length,
			host: structuredClone(this.host),
			orders: [...this.orders.values()].filter(({ answer }) => !answer),
		};
	}
	// The devices' copy, and the first version they have kept.
	atDoor: Omit<DevicesCopy, "format" | "database"> | undefined;
	since = 1;
	async devicesCopy() {
		return (
			this.atDoor && {
				version: this.atDoor.version,
				pieces: (async function* (pieces) {
					yield* pieces;
				})(this.atDoor.pieces),
				room: "room",
			}
		);
	}
	async putDevicesCopy({ version, pieces }: DevicesCopy) {
		if (this.atDoor && this.atDoor.version > version) {
			return false;
		}
		this.atDoor = { version, pieces };
		return true;
	}
	cleared: number[] = [];
	async clearGames(now: number) {
		this.cleared.push(now);
	}
	abouts: OnlineAbout[] = [];
	async putAbout(about: OnlineAbout) {
		this.abouts.push(about);
	}
	begun = true;
	shownGms: OnlineGms | undefined;
	async begin(host: HostState, gms: OnlineGms) {
		if (this.begun) {
			return false;
		}
		this.begun = true;
		this.host = structuredClone(host);
		this.shownGms = gms;
		return true;
	}
	async fetchVersion(version: number) {
		return version < this.since ? undefined : this.versions[version - 1];
	}
	async save(save: Save) {
		const trouble = this.trouble?.(save);
		if (trouble === "before") {
			throw new Error("The server went down");
		}
		if (this.host.n !== this.readAt || save.from !== this.versions.length) {
			return false;
		}
		if (save.simDay) {
			if (this.simDay !== this.simDayRead) {
				return false;
			}
			this.simDay = this.simDayRead = save.simDay;
		}
		this.readAt += 1;
		this.host = structuredClone({ ...save.host, n: this.readAt });
		for (const serialized of save.payloads) {
			this.versions.push({ action: save.action, serialized });
		}
		for (const { id, answer } of save.answers) {
			this.orders.get(id)!.answer = answer;
		}
		if (save.tell) {
			this.told.push(structuredClone(save.tell));
		}
		this.seen = save.gms ?? this.seen;
		Object.assign(this.ready, save.boards?.ready);
		Object.assign(this.boards, save.boards?.wanted);
		if (trouble === "after") {
			throw new Error("The server went down");
		}
		return true;
	}
	async fetchCopy(path: string) {
		return this.copies.get(path)!;
	}
	private saved = 0;
	async saveCopy(version: number, packed: Uint8Array) {
		this.saved += 1;
		const path = `copy${version}-${this.saved}`;
		this.copies.set(path, packed);
		return path;
	}
	async dropCopy(path: string) {
		this.copies.delete(path);
	}
	async wakeAt(at: number) {
		this.wakeUps.push(at);
	}
	// Whose team is whose, as the devices are told.
	seen: OnlineGms = {};
	async gms() {
		return this.seen;
	}
	ready: Record<string, DraftReadyEntry | null> = {};
	async readyUps() {
		return this.ready;
	}
	boards: Record<string, FaBoardEntry | null> = {};
	async faBoards() {
		return this.boards;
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

// Woken till there is nothing left to do for a commissioner.
const runUntilDone = async (room: MemoryRoom) => {
	let failed = 0;
	for (;;) {
		try {
			await server(room).wake();
			if (!room.host.sim) {
				return { failed };
			}
		} catch (error) {
			assert.match((error as Error).message, /went down/);
			failed += 1;
		}
	}
};

// The league as a league mate has it: every version on the first copy.
const followed = async (room: MemoryRoom) => {
	await openCopy(room.copies.get("first")!);
	for (const [i, { action, serialized }] of room.versions.entries()) {
		await applyVersion(i + 1, action, serialized);
	}
	// (What the game goes by is what the last of them left.)
	for (const key of ["season", "phase", "dayCloseDue"] as const) {
		const row = await idb.league.get("gameAttributes", key);
		assert.deepEqual(g.get(key), row?.value as any);
	}
	return sharedRows();
};

// How many records a league mate has otherwise.
const differing = async (room: MemoryRoom, mine: Map<string, string>) => {
	const theirs = await followed(room);
	return [...new Set([...mine.keys(), ...theirs.keys()])].filter(
		(key) => mine.get(key) !== theirs.get(key),
	).length;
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
	setRoomAgreedToStopCheck(undefined);
	setRoomReadyRefresher(undefined, undefined);
	setFaBoardsAsker(undefined);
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

test("the devices let changes go that the server hasn't seen", async () => {
	const room = new MemoryRoom();
	await runTill(room, START + 2 * 60 * 60_000);
	await followed(room);
	room.atDoor = {
		version: room.versions.length,
		pieces: await packLeague(idb.league),
	};
	// (Its own copy is still the first.)
	room.host.copy = { version: 0, path: "first" };
	await runTill(room, START + 3 * 60 * 60_000);
	assert(room.versions.length > room.atDoor.version);

	room.since = room.atDoor.version + 1;
	room.host.copy = { version: 0, path: "first" };
	const mine = room.move(0, "main.releasePlayer", rosterMove(0));
	await server(room).wake();
	assert.isUndefined(room.why(mine));
	const { version, path } = room.host.copy;
	assert.equal(version, room.versions.length);

	const mate = await followed(room);
	await openCopy(room.copies.get(path)!);
	assert.deepEqual(await sharedRows(), mate);
	assert.equal(g.get("userTid"), 0);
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
		room.move(tid, "main.releasePlayer", { pids: [released[i]] });
	}
	const failed = await runTill(room, START + 2 * 60 * 60_000);
	assert(failed > 5);
	for (const { answer } of room.orders.values()) {
		assert(answer!.ok);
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
	const before = room.move(
		5,
		"main.releasePlayer",
		{ pids: [rosters.get(5)![0]] },
		tip - 1,
	);
	const after = room.move(
		6,
		"main.releasePlayer",
		{ pids: [rosters.get(6)![0]] },
		tip + 1,
	);
	vi.setSystemTime(tip + 60_000);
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
		room.move(0, "main.releasePlayer", { pids: [theirs] }),
		room.move(0, "main.updatePlayingTime", { pid: theirs, ptModifier: 0 }),
		room.move(0, "main.updatePlayingTime", {
			pid: rosters.get(0)![0],
			ptModifier: 9,
		}),
		room.move(0, "main.updateGameAttributes", { salaryCap: 1 }),
		room.move(0, "main.constructor", {}),
		room.move(99, "main.updateSimAtTip", false),
		room.move(0, "main.proposeTrade", false, undefined, {
			trade: [
				{
					tid: 0,
					pids: [theirs],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
				{ tid: 2, pids: [], pidsExcluded: [], dpids: [], dpidsExcluded: [] },
			],
		}),
		// (Its key says whose it is, not what is in it.)
		room.send({
			name: "call",
			param: serializeChangeset({
				type: "main",
				name: "releasePlayer",
				param: { pids: [theirs] },
				tid: 1,
			}),
			key: teamKey(0),
		}),
	];
	const played = room.move(1, "main.updateSimAtTip", false);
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
	const free = await idb.cache.players.indexGetAll("playersByTid", -1);
	const over = free.slice(0, 5).map(({ pid }) => pid);
	for (const pid of over) {
		const p = (await idb.cache.players.get(pid))!;
		p.tid = 4;
		await idb.cache.players.put(p);
	}
	room.copies.set("first", await packCopy(0));
	await runTill(room, START + 90 * 60_000);
	assert.include(room.host.autoPlay!.held, "maximum number of players");
	assert(room.host.autoPlay!.enabled);
	const stuckAt = room.versions.length;
	room.move(4, "main.releasePlayer", { pids: over });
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
	const move = room.move(7, "main.updateSimAtTip", true);
	const { held, nextAt } = await server(room).wake();
	assert.equal(held, "The sim keeps failing.");
	assert(room.orders.get(move)!.answer!.ok);
	room.trouble = undefined;
	const played = room.versions.length;
	vi.setSystemTime(nextAt!);
	assert.equal((await server(room).wake()).held, undefined);
	assert(room.versions.length > played);
});

// ---- A commissioner (commissioner.ts) --------------------------------------

// The room with auto play off, and what's left of its league's schedule cut to
// so many days.
const quietRoom = async (days?: number, change?: () => Promise<void>) => {
	const room = new MemoryRoom();
	delete room.host.autoPlay;
	if (days !== undefined || change) {
		await openCopy(first);
		const schedule = await season.getSchedule();
		const last = schedule[0]!.day + (days ?? 1000);
		for (const { gid, day } of schedule) {
			if (day >= last) {
				await idb.cache.schedule.delete(gid);
			}
		}
		await change?.();
		room.copies.set("first", await packCopy(0));
	}
	return room;
};
const rosterMove = (tid: number) => ({ pids: [rosters.get(tid)![0]] });
const lastTold = (room: MemoryRoom) => room.told.at(-1)!.server;

test("a commissioner's week is saved a day at a time, GMs' moves in between", async () => {
	const room = await quietRoom();
	await openCopy(first);
	const before = await season.getDaysLeftSchedule();
	const week = room.call("playMenu", "week");
	let sims = 0;
	let move: string | undefined;
	room.trouble = ({ action, payloads }) => {
		if (action === "server.sim" && payloads.length > 0) {
			sims += 1;
			if (sims === 3) {
				move = room.move(9, "main.releasePlayer", rosterMove(9));
			}
			// (And it goes on from there after the server went down.)
			return sims === 4 ? "after" : undefined;
		}
	};
	const { failed } = await runUntilDone(room);
	assert.equal(failed, 1);
	assert.equal(room.answer(week).ok, true);
	assert(room.answer(move!).ok);
	assert.equal(await season.getDaysLeftSchedule(), before - 7);
	const actions = room.versions.map(({ action }) => action);
	assert.equal(actions[0], "playMenu.week");
	assert.isAbove(actions.indexOf("server.moves"), 1);
	assert.isBelow(
		actions.indexOf("server.moves"),
		actions.lastIndexOf("server.sim"),
	);
	assert.match(room.told[1]!.server.simming!, /^Playing \(6 days left\)$/);
	assert.deepEqual(lastTold(room), {});
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
	await eachTeamOnceADay();
}, 60_000);

test("a commissioner stops a long sim, and nothing goes on top of one", async () => {
	const room = await quietRoom();
	room.call("playMenu", "month");
	let sims = 0;
	const asked: string[] = [];
	room.trouble = ({ action }) => {
		if (action === "server.sim") {
			sims += 1;
			if (sims === 1) {
				asked.push(room.call("playMenu", "day"));
			} else if (sims === 2) {
				asked.push(room.call("playMenu", "stop"));
			}
		}
		return undefined;
	};
	await runUntilDone(room);
	const [day, stop] = asked;
	assert.equal(room.why(day!), "A sim is already running.");
	assert.equal(room.answer(stop!).ok, true);
	assert.isAtMost(sims, 3);
	assert.equal(room.host.sim, undefined);
}, 60_000);

test("only with the key, only what the main device could do, and only in time", async () => {
	const room = await quietRoom();
	const played = room.versions.length;
	const strangers = room.call("playMenu", "day");
	room.orders.get(strangers)!.key = "another key";
	const gms = room.move(3, "playMenu.day");
	const late = room.call("playMenu", "day");
	room.orders.get(late)!.at -= 3 * 60_000;
	const other = [
		room.call("main", "evalOnWorker", "1"),
		room.call("main", "constructor"),
		room.call("nothing", "day"),
		room.ask("call", { type: "playMenu" }),
	];
	const odd = room.ask("autoPlay", {
		enabled: true,
		rules: [],
		timeZone: "UTC",
	});
	await runUntilDone(room);
	assert.equal(room.why(strangers), "You don't have a team in this league.");
	assert.equal(room.why(gms), "Only a commissioner can do that.");
	assert.match(room.why(late)!, /up in time/);
	for (const id of other) {
		assert.equal(room.why(id), "The league's server doesn't do that.");
	}
	assert.equal(room.why(odd), "Not a schedule");
	assert.equal(room.versions.length, played);
});

test("a sim that can't go on says why", async () => {
	const free = async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", -1);
		for (const p of players.slice(0, 5)) {
			p.tid = 4;
			await idb.cache.players.put(p);
		}
	};
	const over = await quietRoom(undefined, free);
	const day = over.call("playMenu", "day");
	await runUntilDone(over);
	const answer = over.answer(day);
	assert(answer.ok);
	assert.match(answer.said![0]!.text, /maximum number of players/);

	const stop = await quietRoom(undefined, async () => {
		const [next] = await season.getSchedule();
		await league.setGameAttributes({ simStopDays: `${next!.day + 2}` } as any);
	});
	stop.call("playMenu", "week");
	await runUntilDone(stop);
	assert.match(lastTold(stop).stopped!.text, /every team has readied up/);
	const left = await season.getDaysLeftSchedule();
	// (Told who hasn't, and on with it anyway.)
	const across = stop.call("playMenu", "day", undefined, {
		crossing: true,
	});
	await runUntilDone(stop);
	assert(stop.answer(across).ok);
	assert.equal(lastTold(stop).stopped, undefined);
	assert.equal(await season.getDaysLeftSchedule(), left - 1);
}, 60_000);

test("a stop every team has readied up for is auto play's to cross", async () => {
	let day = 0;
	const room = await quietRoom(undefined, async () => {
		const [next] = await season.getSchedule();
		day = next!.day;
		await league.setGameAttributes({ simStopDays: `${day}` } as any);
	});
	room.host.autoPlay = {
		enabled: true,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 60 }],
		timeZone: "America/New_York",
	};
	await runTill(room, START + 2.5 * 60 * 60_000);
	assert.equal(room.versions.length, 0);
	assert(room.host.autoPlay.enabled);
	room.ready = allReady(day);
	await runTill(room, START + 3.5 * 60 * 60_000);
	assert.deepEqual(
		[...new Set(room.versions.map((v) => v.action))],
		["server.sim"],
	);
}, 60_000);

// Every team's ready-up, through a step of the part of the season it is in.
const allReady = (untilPick: number): Record<string, DraftReadyEntry> =>
	Object.fromEntries(
		Array.from({ length: 30 }, (_, tid) => [
			`gm${tid}`,
			{
				tid,
				untilPick,
				draftKey: `${g.get("season")}-${g.get("phase")}`,
				name: "",
			},
		]),
	);

test("with no auto play, the server goes on once every team has readied up", async () => {
	let day = 0;
	const room = await quietRoom(undefined, async () => {
		day = (await season.getSchedule())[0]!.day;
		await league.setGameAttributes({ simStopDays: `${day}` } as any);
	});
	const { gm3: _late, ...others } = allReady(day);
	room.ready = others;
	await server(room).wake();
	assert.equal(room.versions.length, 0);
	assert(lastTold(room).waiting);
	room.ready = allReady(day);
	await server(room).wake();
	assert.isAtLeast(room.versions.length, 1);
	assert.isAbove((await season.getSchedule())[0]!.day, day);
	assert.isUndefined(lastTold(room).waiting);
	assert.equal(await differing(room, await sharedRows()), 0);
}, 60_000);

test("free agency goes on as teams ready up, and settles what they are after", async () => {
	const mostWanted = async () => {
		const free = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.FREE_AGENT,
		);
		return free.toSorted((a, b) => b.value - a.value)[0]!.pid;
	};
	let pid = -1;
	const room = await quietRoom(undefined, async () => {
		for (const pids of rosters.values()) {
			for (const pid of pids.slice(0, 4)) {
				const p = (await idb.cache.players.get(pid))!;
				await player.release(p, false);
			}
		}
		await league.setGameAttributes({
			phase: PHASE.FREE_AGENCY,
			daysLeft: 30,
			salaryCapType: "none",
		});
		pid = await mostWanted();
	});
	room.boards = {
		gm5: {
			season: g.get("season"),
			tid: 5,
			pids: [pid],
			at: Date.now(),
			name: "",
		},
	};
	// (Two days: the third isn't agreed to.)
	room.ready = allReady(1000 - 28);
	await server(room).wake();
	assert.equal(g.get("daysLeft"), 28);
	assert.equal((await idb.cache.players.get(pid))!.tid, 5);
	assert(lastTold(room).waiting);
	assert.equal(await differing(room, await sharedRows()), 0);
}, 60_000);

test("a commissioner sets auto play, and a day held by the clock ends with it", async () => {
	const room = new MemoryRoom();
	await server(room).wake();
	// (Past the last tip, before midnight.)
	await runTill(room, START + 59 * 60_000);
	assert(g.get("dayCloseDue") !== undefined);
	const { rules, timeZone } = room.host.autoPlay!;
	const off = room.ask("autoPlay", { enabled: false, rules, timeZone });
	await server(room).wake();
	assert.deepEqual(room.answer(off), { ok: true });
	assert.equal(g.get("dayCloseDue"), undefined);
	const told = room.told.at(-1)!.autoPlay!;
	assert.equal(told.enabled, false);
	assert.deepEqual(told.scheduleRules, rules);

	const every = [{ ...rules[0]!, mode: "every" as const, everyMinutes: 20 }];
	room.ask("autoPlay", { enabled: true, rules: every, timeZone });
	await server(room).wake();
	const next = room.told.at(-1)!.autoPlay!.nextRunAt!;
	assert.isAtMost(next - Date.now(), 20 * 60_000);
	const played = room.versions.length;
	// (A move as it comes due doesn't make it miss its turn.)
	vi.setSystemTime(next);
	room.move(5, "main.releasePlayer", rosterMove(5), next - 1);
	await server(room).wake();
	assert.deepEqual(
		room.versions.slice(played).map(({ action }) => action),
		["server.moves", "server.sim"],
	);
}, 60_000);

test("auto play through the season goes a step at a time", async () => {
	const room = await quietRoom(2);
	const phases = { season: `${g.get("season")}`, phase: `${PHASE.PLAYOFFS}` };
	const auto = room.call("toolsMenu", "autoPlaySeasons", phases);
	await runUntilDone(room);
	assert(room.answer(auto).ok);
	assert.equal(g.get("phase"), PHASE.PLAYOFFS);
	assert.equal(
		room.versions.filter(({ action }) => action === "server.sim").length > 1,
		true,
	);
	assert(
		room.told.some(({ server }) =>
			server.simming?.startsWith("Auto play until"),
		),
	);
	assert.deepEqual(lastTold(room), {});
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
}, 60_000);

test("the All-Stars are the server's, there for everybody once their game is next", async () => {
	const room = await quietRoom(undefined, async () => {
		const schedule = await season.getSchedule();
		const allStarDay = schedule.find((game) =>
			isAllStarGame(game.homeTid, game.awayTid),
		)!.day;
		for (const { gid, day } of schedule) {
			if (day !== schedule[0]!.day && day < allStarDay) {
				await idb.cache.schedule.delete(gid);
			}
		}
	});
	const year = () => idb.cache.allStars.get(g.get("season"));
	room.call("playMenu", "day");
	await server(room).wake();
	await followed(room);
	const picked = (await year())!;
	assert.isAtLeast(picked.teams[0].length, 1);
	assert.isUndefined(picked.dunk!.winner);

	const dunks = room.call("main", "dunkSimNext", "all");
	await server(room).wake();
	assert.equal(room.why(dunks), undefined);
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
	const now = (await year())!;
	assert.isDefined(now.dunk!.winner);
	assert.deepEqual(now.teams, picked.teams);
}, 60_000);

test("a game a GM's device is playing isn't played by the server", async () => {
	const room = await quietRoom();
	const now = await followed(room);
	const schedule = await season.getSchedule(true);
	const { day, gid } = schedule[0]!;
	const games = schedule.length;
	const claim: SimDayClaimDoc = {
		holderId: "a device",
		stageKey: `sim:${g.get("season")}`,
		day,
		maxDay: day,
		gids: [gid],
		at: START,
	};

	// Its result, as the device has it a few seconds later.
	const theirs = await play(async () => {
		await game.play(1, conditions, gid);
	});
	assert.equal(theirs.payloads.length, 1);
	assert.notDeepEqual(await sharedRows(), now);

	// It claims the game just as the server saves the day with it.
	const press = room.call("playMenu", "day");
	let saves = 0;
	room.trouble = ({ simDay }) => {
		if (simDay) {
			saves += 1;
			if (saves === 1) {
				assert.sameMembers(
					simDay.completedGids!.filter((gid) => gid >= 0),
					schedule.map(({ gid }) => gid),
				);
				room.simDay = claim;
			}
		}
		return undefined;
	};
	let waited = 0;
	const host = new LeagueHost(room, undefined, async (ms) => {
		vi.setSystemTime(Date.now() + ms);
		waited += 1;
		if (waited === 3) {
			room.versions.push({
				action: "playMenu.simGame",
				serialized: theirs.payloads[0]!,
			});
			room.simDay = { ...claim, completed: true, completedGids: [gid] };
		}
	});
	await host.wake();
	assert.equal(waited, 3);
	assert.equal(saves, 2);
	assert.equal(room.answer(press).ok, true);
	assert.deepEqual(
		room.versions.map(({ action }) => action),
		["playMenu.simGame", "playMenu.day"],
	);
	assert.isAtLeast(room.simDay!.completedGids!.length, games);
	assert.equal(await eachTeamOnceADay(), games);
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
}, 60_000);

test("a device that went away with its game doesn't stop the day for long", async () => {
	const room = await quietRoom();
	await openCopy(first);
	const [{ day, gid }] = (await season.getSchedule(true)) as any;
	room.simDay = {
		holderId: "a device",
		stageKey: `sim:${g.get("season")}`,
		day,
		gids: [gid],
		at: START,
	};
	const press = room.call("playMenu", "day");
	await server(room).wake();
	assert.equal(room.answer(press).ok, true);
	assert.isAtMost(Date.now(), START + 100_000);
	await eachTeamOnceADay();
}, 60_000);

// ---- A league put online (LeagueHost.begin) --------------------------------

// The room as the device that made the league leaves it: its copy, and maybe
// more it has done since.
const roomJustMade = async (since: () => Promise<void> = async () => {}) => {
	await openCopy(first);
	const room = new MemoryRoom();
	room.begun = false;
	room.atDoor = { version: 0, pieces: await packLeague(idb.league) };
	const { payloads } = await play(since);
	for (const serialized of payloads) {
		room.versions.push({ action: "main.releasePlayer", serialized });
	}
	return room;
};

test("a league starts on the server from the copy its device made, once", async () => {
	const room = await roomJustMade(async () => {
		const [pid] = rosters.get(2)!;
		await player.release((await idb.cache.players.get(pid!))!, false);
	});
	const made = await followed(room);
	const key = hashOfKey("the key");
	assert.equal(await server(room).begin(key, 2), undefined);
	assert.equal(room.host.commissioner, key);
	// (Its device asks again; and somebody who isn't its commissioner does.)
	assert.equal(await server(room).begin(key, 2), undefined);
	assert.equal(
		await server(room).begin(hashOfKey("another"), 3),
		"somebody else's",
	);
	assert.equal(room.host.commissioner, key);
	assert.equal(room.copies.size, 2);

	const host = server(room);
	await host.wake();
	assert.equal(g.get("userTid"), 2);
	assert.deepEqual(await sharedRows(), made);
	assert.equal(room.abouts.length, 1);
	const day = room.call("playMenu", "day");
	await host.wake();
	assert(room.answer(day).ok);
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
}, 60_000);

test("there is nothing to start from before the device's copy is up", async () => {
	const room = await roomJustMade();
	delete room.atDoor;
	assert.equal(
		await server(room).begin(hashOfKey("the key"), 0),
		"not here yet",
	);
	assert(!room.begun);
});

test("once a day both copies are made anew, for whoever comes much later", async () => {
	const room = await roomJustMade();
	await server(room).begin(hashOfKey("the key"), 0, allSeats()[0]);
	assert.deepEqual(Object.keys(room.shownGms!), ["0"]);
	assert.equal(room.shownGms![0]!.seat, await seatOf(teamKey(0)));
	await server(room).wake();
	assert.equal(room.wakeUps.length, 1);
	const move = room.move(0, "main.releasePlayer", rosterMove(0));
	await server(room).wake();
	assert(room.answer(move).ok);
	assert.equal(room.atDoor!.version, 0);
	await runTill(room, START + 36 * 60 * 60_000);
	const { version } = room.atDoor!;
	assert.equal(version, room.versions.length);
	assert.equal(room.host.copy.version, version);
	const mine = await sharedRows();

	// (Nobody has the changes any more.)
	room.since = version + 1;
	room.host.copy = { version: 0, path: "first" };
	room.call("playMenu", "day");
	await server(room).wake();
	assert.isAbove(room.versions.length, version);
	assert.equal(await differing(room, await sharedRows()), 0);
	assert.notDeepEqual(await sharedRows(), mine);
	// Nothing new, nothing made.
	const { copies, atDoor } = room;
	const kept = [...copies.keys()];
	room.host.door = {
		version: room.versions.length,
		at: Date.now(),
		made: DEVICES_COPY,
	};
	await server(room).wake();
	assert.deepEqual([...copies.keys()], kept);
	assert.equal(room.atDoor, atDoor);
	// (By a server with another version of the game, it is.)
	room.host.door.made = "older";
	const cleared = room.cleared.length;
	await server(room).wake();
	assert.notEqual(room.atDoor, atDoor);
	assert.equal(room.host.door.made, DEVICES_COPY);
	assert.equal(room.cleared.length, cleared + 1);
}, 60_000);

test("a long sim lets another league have its turn", async () => {
	const room = await quietRoom();
	const month = room.call("playMenu", "month");
	const host = server(room);
	host.othersWait = () => true;
	room.trouble = ({ action }) => {
		if (action === "server.sim") {
			vi.setSystemTime(Date.now() + 4000);
		}
		return undefined;
	};
	const { nextAt } = await host.wake();
	assert(room.answer(month).ok);
	assert.isDefined(room.host.sim);
	assert.isBelow(room.versions.length, 8);
	assert.isAtMost(nextAt!, Date.now() + 1000);
	const before = room.versions.length;
	host.othersWait = () => false;
	await runUntilDone(room);
	assert.isAbove(room.versions.length, before + 10);
}, 60_000);

test("a server that is shut in the middle of a sim goes on with it later", async () => {
	const room = await quietRoom();
	const month = room.call("playMenu", "month");
	const host = server(room);
	host.mustStop = () => room.versions.length >= 4;
	await host.wake();
	assert(room.answer(month).ok);
	assert.equal(room.versions.length, 4);
	assert.isDefined(room.host.sim);
	await server(room).wake();
	await runUntilDone(room);
	assert.isUndefined(room.host.sim);
	assert.isAbove(room.versions.length, 20);
	assert.equal(await differing(room, await sharedRows()), 0);
}, 60_000);

// ---- One game, for a GM to watch (sync/gameOnServer.ts) --------------------

test("a GM has their own team's next game played, and it's there to watch", async () => {
	const room = await quietRoom();
	await openCopy(first);
	const [mine, theirs] = await season.getSchedule(true);
	const { gid, homeTid } = mine!;
	const watched = room.move(homeTid, "actions.liveGame", gid);
	const others = room.move(homeTid, "actions.liveGame", theirs!.gid);
	const none = room.move(homeTid, "actions.simGame", 123_456);
	await server(room).wake();
	assert.isUndefined(room.why(watched));
	assert.isDefined(room.why(others));
	assert.isDefined(room.why(none));
	const mate = await sharedRows();
	assert.equal(await differing(room, mate), 0);
	assert.equal(await eachTeamOnceADay(), 1);
	assert(await idb.cache.games.get(gid));

	const again = room.move(homeTid, "actions.liveGame", gid);
	await server(room).wake();
	assert.isDefined(room.why(again));

	const { gid: next } = (await season.getSchedule(true))[0]!;
	const pressed = room.call("actions", "liveGame", next);
	await server(room).wake();
	assert.isUndefined(room.why(pressed));
	assert.equal(await eachTeamOnceADay(), 2);
	// (Then the day, with what is left of it.)
	const day = room.call("playMenu", "day");
	await server(room).wake();
	assert.isUndefined(room.why(day));
	assert.equal(await differing(room, await sharedRows()), 0);
}, 60_000);
