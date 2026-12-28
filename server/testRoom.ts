import { afterAll, assert, beforeAll, beforeEach, vi } from "vitest";
import { PHASE } from "../src/common/constants.ts";
import type {
	OnlineAbout,
	OnlineGms,
	OnlineSaves,
} from "../src/common/onlineLeague.ts";
import { makeSeededRandom } from "../src/common/random.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { createArenaLeague } from "../src/test/arena/runLeague.ts";
import { league, phase, season } from "../src/worker/core/index.ts";
import { env } from "../src/worker/util/env.ts";
import { g } from "../src/worker/util/index.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectMeta, idb } from "../src/worker/db/index.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { clearRoomAutoPlay } from "../src/worker/core/sync/roomAutoPlayClock.ts";
import { serializeChangeset } from "../src/worker/core/sync/serialize.ts";
import type { SimDayClaimDoc } from "../src/worker/core/sync/simDayClaimPolicy.ts";
import {
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { setDraftBoardsAsker } from "../src/worker/core/sync/draftBoard.ts";
import { setFaBoardsAsker } from "../src/worker/core/sync/faBoard.ts";
import { packLeague } from "../src/worker/core/sync/leagueCopy.ts";
import type {
	DraftReadyEntry,
	DraftBoardEntry,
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
	openCopy,
	packCopy,
	play,
	sharedRows,
	takeOverHooks,
	type DevicesCopy,
} from "./league.ts";
import type { OrderAnswer, PhonePush } from "../src/common/leagueServer.ts";
import type { DiscordRoom } from "../src/worker/core/sync/discord.ts";
import type { Order } from "./calls.ts";
import type { OnlinePeople, Part } from "../src/common/leaguePeople.ts";
import { deviceIdOf } from "./key.ts";
import type { People } from "./people.ts";

// THE SERVER'S ROOM, in memory, and a league in it, for the tests of the server
// (host.league.test.ts, saves.league.test.ts).

// (Any day will do. 7 PM in New York.)
export const START = Date.parse("2026-12-26T00:00:00Z");
const realRandom = Math.random;
export const conditions = {} as any;

export let first: Uint8Array;
export let rosters: Map<number, number[]>;

export const teamKey = (tid: number) => hashOfKey(`team ${tid}`);
const person = (name: string, key: string, uid: string, part: Part) => ({
	id: uid,
	name,
	devices: [{ key: hashOfKey(key), uid }],
	...part,
});
// These teams have their GMs, and the commissioner has none.
export const peopleOn = (tids: number[]): People => ({
	list: [
		person("Boss", "the key", "boss", { level: "commissioner" }),
		...tids.map((tid) =>
			person(`GM ${tid}`, teamKey(tid), `gm${tid}`, { team: { tid } }),
		),
	],
	passwords: [],
	wrong: [],
});
const ALL_TIDS = Array.from({ length: 30 }, (_, tid) => tid);

export class MemoryRoom implements Room {
	readonly code = "room";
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
		people: peopleOn(ALL_TIDS),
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
	async begin(host: HostState, people: OnlinePeople, saves: OnlineSaves) {
		if (this.begun) {
			return false;
		}
		this.begun = true;
		this.list = saves;
		this.host = structuredClone(host);
		this.shown = people;
		return true;
	}
	// The league's saves, and those of others that have ended.
	list: OnlineSaves = { saves: [], rewinds: [] };
	files = new Map<string, Uint8Array>();
	ended = new Map<string, OnlineSaves>();
	async saves() {
		return structuredClone(this.list);
	}
	async putSave(id: string, packed: Uint8Array) {
		this.files.set(id, packed);
	}
	async fetchSave(id: string) {
		return this.files.get(id);
	}
	async dropSave(id: string) {
		this.files.delete(id);
	}
	async savesOfEnded(code: string) {
		return this.ended.get(code);
	}
	async takeOverSaves(code: string) {
		this.ended.delete(code);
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
		this.shown = structuredClone(save.people ?? this.shown);
		this.list = structuredClone(save.saves ?? this.list);
		Object.assign(this.ready, save.boards?.ready);
		Object.assign(this.boards, save.boards?.wanted);
		Object.assign(this.picks, save.boards?.picks);
		Object.assign(this.readers, structuredClone(save.readers));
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
		// (Every league mate here goes on from the first.)
		if (path !== "first") {
			this.copies.delete(path);
		}
	}
	async wakeAt(at: number) {
		this.wakeUps.push(at);
	}
	// Who is who, as the devices are told, and whose team was whose before.
	shown: OnlinePeople | undefined;
	seen: OnlineGms = {};
	async gms() {
		return this.seen;
	}
	// The devices in it: what each says it goes by.
	members = new Map<string, unknown>();
	async devicesCalled(id: string) {
		return [...this.members]
			.filter(([uid]) => deviceIdOf(uid) === id)
			.map(([uid, name]) => ({ uid, name }));
	}
	// When each of them last had the game open.
	lookedIn: Record<string, number> = {};
	async lastSeen(uids: string[]) {
		return Object.fromEntries(
			uids.flatMap((uid) =>
				this.lookedIn[uid] === undefined ? [] : [[uid, this.lookedIn[uid]]],
			),
		);
	}
	// What only the server sees, and who is in the middle of a game.
	pushes: Record<string, PhonePush | undefined> = {};
	inGame = new Set<string>();
	watching: Record<string, number> = {};
	async phones(uids: string[]) {
		return Object.fromEntries(
			uids.map((uid) => [
				uid,
				{
					push: this.pushes[uid],
					inGame: this.inGame.has(uid),
					gid: this.watching[uid],
				},
			]),
		);
	}
	async putPhone(uid: string, push: PhonePush | undefined) {
		this.pushes[uid] = push;
	}
	discordRoom: DiscordRoom | undefined;
	async discord() {
		return this.discordRoom;
	}
	async putDiscord(discord: DiscordRoom | undefined) {
		this.discordRoom = discord;
	}
	async name() {
		return "Test league";
	}
	ready: Record<string, DraftReadyEntry | null> = {};
	async readyUps() {
		return this.ready;
	}
	boards: Record<string, FaBoardEntry | null> = {};
	async faBoards() {
		return this.boards;
	}
	// Which devices may read each team's.
	readers: Record<string, string[]> = {};
	picks: Record<string, DraftBoardEntry | null> = {};
	async draftBoards() {
		return this.picks;
	}
}

export const server = (room: Room) =>
	new LeagueHost(room, undefined, async (ms) => {
		vi.setSystemTime(Date.now() + ms);
	});

// Woken whenever it asked to be, up to a time - by a new server each time.
export const runTill = async (room: MemoryRoom, till: number) => {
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
export const runUntilDone = async (room: MemoryRoom) => {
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
export const followed = async (room: MemoryRoom) => {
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
export const differing = async (
	room: MemoryRoom,
	mine: Map<string, string>,
) => {
	const theirs = await followed(room);
	return [...new Set([...mine.keys(), ...theirs.keys()])].filter(
		(key) => mine.get(key) !== theirs.get(key),
	).length;
};

export const eachTeamOnceADay = async () => {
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

// The league they are all of, and the clock at its start: for a test file to
// call first.
export const setUp = () => {
	beforeAll(async () => {
		await import(/* @vite-ignore */ "fake-indexeddb/auto" as string);
		Math.random = makeSeededRandom(47);
		(idb as any).league = undefined;
		(idb as any).meta = await connectMeta();
		takeOverHooks();
		await createArenaLeague(1);
		await league.setGameAttributes({
			nbaCalendar: true,
			simStopDays: "",
		} as any);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await league.setGameAttributes({
			userTids: Array.from({ length: 30 }, (_, i) => i),
			spectator: false,
		});
		rosters = new Map();
		for (const t of await idb.cache.teams.getAll()) {
			t.simAtTip = true;
			await idb.cache.teams.put(t);
			const players = await idb.cache.players.indexGetAll(
				"playersByTid",
				t.tid,
			);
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
		env.onServer = false;
		vi.useRealTimers();
		idb.cache.stopAutoFlush();
		setAfterActionHook(async () => false);
		setClockGamesSimmedHook(async () => {});
		setLiveHoldHook(undefined);
		setTradeDeadlineGateActive(false);
		setRoomAgreedToStopCheck(undefined);
		setRoomReadyRefresher(undefined, undefined);
		setFaBoardsAsker(undefined);
		setDraftBoardsAsker(undefined);
		clearRoomAutoPlay();
		changeTracker.disable();
		changeTracker.reset();
	});
};

// The room with auto play off, and what's left of its league's schedule cut to
// so many days.
export const quietRoom = async (
	days?: number,
	change?: () => Promise<void>,
) => {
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
export const rosterMove = (tid: number) => ({ pids: [rosters.get(tid)![0]] });
// (But for its key for phones, which it always says.)
export const lastTold = (room: MemoryRoom) => {
	const { pushKey: _, ...server } = room.told.at(-1)!.server;
	return server;
};

// Every team's ready-up, through a step of the part of the season it is in.
export const allReady = (untilPick: number): Record<string, DraftReadyEntry> =>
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

// The room as the device that made the league leaves it: its copy, and maybe
// more it has done since.
export const roomJustMade = async (
	since: () => Promise<void> = async () => {},
) => {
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
