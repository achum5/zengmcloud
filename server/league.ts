// THE SERVER'S OWN COPY OF THE LEAGUE, in memory.
//
// It is opened from a full copy kept in the room's storage, brought up to date
// with the versions saved since, and changed only by playing something on it
// (play), whose changes come back ready to be saved as the next versions. A
// copy whose changes couldn't be saved is thrown away and opened again.

import { gunzip, gzip } from "node:zlib";
import { promisify } from "node:util";
import { openDB } from "@dumbmatter/idb";
import { roomNow } from "../src/common/roomClock.ts";
import { LEAGUE_DATABASE_VERSION, PHASE } from "../src/common/constants.ts";
import type { SyncedAutoPlay } from "../src/common/types.ts";
import Cache from "../src/worker/db/Cache.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectLeague, connectMeta, idb } from "../src/worker/db/index.ts";
import { league } from "../src/worker/core/index.ts";
import {
	captureChangeset,
	isDeviceLocal,
	type SyncChange,
} from "../src/worker/core/sync/changeset.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
	type ClockGameSimmed,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import { setRoomAutoPlay } from "../src/worker/core/sync/roomAutoPlayClock.ts";
import { setTradeDeadlineGateActive } from "../src/worker/core/sync/tradeDeadlineGate.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import { applyVersionedChangeset } from "../src/worker/core/sync/v2/applyVersion.ts";
import {
	firstPart,
	queuePieces,
} from "../src/worker/core/sync/v2/payloadParts.ts";
import { APPLIED_VERSION_KEY } from "../src/worker/core/sync/v2/protocol.ts";
import {
	liveClockGames,
	setClockGamesListener,
} from "../src/worker/util/clockGames.ts";
import { env } from "../src/worker/util/env.ts";
import { g } from "../src/worker/util/index.ts";

const LID = 1;

let captured: SyncChange[] = [];
let simmed: ClockGameSimmed[] = [];

// (The game's own sync layer, imported with its worker, has set these to a
// device's. Here everything a play writes is gathered up in play, below.)
export const takeOverHooks = () => {
	setAfterActionHook(async () => {
		captured.push(...(await captureChangeset()).changes);
		return true;
	});
	setClockGamesSimmedHook(async (games) => {
		simmed.push(...games);
	});
	setLiveHoldHook(() => {
		const live = liveClockGames(roomNow()).filter(
			(game) => g.get("phase") === PHASE.PLAYOFFS || game.playoffs,
		);
		return live.length > 0
			? { till: Math.max(...live.map(({ endsAt }) => endsAt)) }
			: undefined;
	});
	// Nobody's screen hangs on this: no scores bar, ticker or pop-ups to work
	// out, and no live games to keep moving on one.
	env.onServer = true;
	setClockGamesListener(undefined);
	// Stops the league has set wait for every team to be ready.
	setTradeDeadlineGateActive(true);
};

const stores = () => [...(idb.league as any).objectStoreNames] as string[];

// The league's database as it is laid out: which version of the game's, and its
// stores. A copy says so of its own, and is opened as that first, so that the
// game's upgrade steps find what they expect (connectLeague).
type Layout = {
	db: number;
	stores: {
		name: string;
		keyPath: string | string[] | null;
		autoIncrement: boolean;
		indexes: {
			name: string;
			keyPath: string | string[];
			unique: boolean;
			multiEntry: boolean;
		}[];
	}[];
};

const layout = (): Layout => {
	const db = idb.league as any;
	return {
		db: db.version,
		stores: stores().map((name) => {
			const store = db.transaction(name).store;
			return {
				name,
				keyPath: store.keyPath,
				autoIncrement: store.autoIncrement,
				indexes: [...store.indexNames].map((index) => {
					const { name, keyPath, unique, multiEntry } = store.index(index);
					return { name, keyPath, unique, multiEntry };
				}),
			};
		}),
	};
};

const layOut = ({ db, stores }: Layout) =>
	openDB(`league${LID}`, db, {
		upgrade(database) {
			for (const { name, keyPath, autoIncrement, indexes } of stores) {
				const store = database.createObjectStore(name, {
					keyPath,
					autoIncrement,
				});
				for (const { name, keyPath, ...options } of indexes) {
					store.createIndex(name, keyPath, options);
				}
			}
		},
	});

const emptyDatabase = async () => {
	idb.cache?.stopAutoFlush();
	(idb.league as any)?.close();
	(idb as any).league = undefined;
	await new Promise<void>((resolve, reject) => {
		const request = indexedDB.deleteDatabase(`league${LID}`);
		request.onsuccess = () => resolve();
		request.onerror = () => reject(request.error);
	});
};

// A full copy: a line on how it's laid out, then one a store ("name", keys in
// the rows or beside them) and one a record, gzipped - what a browser can read
// as well.
export const packCopy = async (version: number) => {
	await idb.cache.flush();
	const lines = [JSON.stringify(layout())];
	for (const store of stores()) {
		const tx = (idb.league as any).transaction(store);
		const inline = tx.store.keyPath !== null;
		const rows = await tx.store.getAll();
		if (rows.length === 0) {
			continue;
		}
		const keys = inline ? undefined : await tx.store.getAllKeys();
		lines.push(JSON.stringify({ store, rows: rows.length, inline }));
		for (const [i, row] of rows.entries()) {
			lines.push(serializeChangeset(keys ? [keys[i], row] : row));
		}
	}
	lines.push(JSON.stringify({ version }));
	return promisify(gzip)(lines.join("\n"), { level: 3 });
};

export const openCopy = async (packed: Uint8Array): Promise<number> => {
	await emptyDatabase();
	(idb as any).meta ??= await connectMeta();
	await idb.meta.put("leagues", {
		lid: LID,
		name: "",
		tid: 0,
		phaseText: "",
		teamName: "",
		teamRegion: "",
	});
	const lines = (await promisify(gunzip)(packed)).toString("utf8").split("\n");
	const laidOut: Layout = JSON.parse(lines[0]!);
	if (laidOut.db > LEAGUE_DATABASE_VERSION) {
		throw new Error("The league's copy is from a newer version of the game");
	}
	const old: any = await layOut(laidOut);
	let version = 0;
	for (let at = 1; at < lines.length;) {
		const head = JSON.parse(lines[at]!);
		at += 1;
		if (head.version !== undefined) {
			version = head.version;
			break;
		}
		const tx = old.transaction(head.store, "readwrite");
		for (const end = at + head.rows; at < end; at += 1) {
			const row = deserializeChangeset(lines[at]!);
			void (head.inline ? tx.store.put(row) : tx.store.put(row[1], row[0]));
			lines[at] = "";
		}
		await tx.done;
	}
	old.close();
	const db: any = await connectLeague(LID);
	const tx = db.transaction("gameAttributes", "readwrite");
	void tx.store.put({ key: APPLIED_VERSION_KEY, value: version });
	await tx.done;

	idb.league = db;
	g.setWithoutSavingToDB("lid", LID);
	idb.cache = new Cache();
	await idb.cache.fill();
	await league.loadGameAttributes();
	idb.cache.stopAutoFlush();
	changeTracker.enable();
	changeTracker.reset();
	captured = [];
	simmed = [];
	return version;
};

export const applyVersion = async (
	version: number,
	action: string,
	serialized: string,
) => {
	const changeset = deserializeChangeset(
		await decompressSerialized(serialized),
	);
	const outcome = await applyVersionedChangeset({
		version,
		action,
		changeset,
	} as any);
	if (outcome !== "apply") {
		throw new Error(`Version ${version} did not apply: ${outcome}`);
	}
	changeTracker.reset();
};

// What the room has been told about auto play, for the parts of the game that
// go by it (whether a day waits for the clock's midnight).
export const setAutoPlay = (autoPlay: SyncedAutoPlay | undefined) => {
	setRoomAutoPlay(autoPlay);
};

export type Played = {
	// The payloads of the versions to save, in order.
	payloads: string[];
	records: number;
	// Play-by-play of the games simmed at their tips, packed, by gid, with
	// when each is over.
	games: { gid: number; packed: string; until: number }[];
};

export const play = async (action: () => Promise<void>): Promise<Played> => {
	captured = [];
	simmed = [];
	await changeTracker.runCaptured(action);
	captured.push(...(await captureChangeset()).changes);
	await idb.cache.flush();

	const payloads: string[] = [];
	const records = captured.length;
	if (records > 0) {
		for (const piece of queuePieces(captured)) {
			let rest = piece.changes;
			while (rest.length > 0) {
				const part = await firstPart(rest);
				payloads.push(part.serialized);
				rest = part.rest;
			}
		}
	}

	const live = new Map(liveClockGames().map((game) => [game.gid, game]));
	const games: Played["games"] = [];
	for (const { gid, ...plays } of simmed) {
		const until = live.get(gid)?.endsAt;
		if (until !== undefined) {
			games.push({
				gid,
				packed: await compressSerialized(serializeChangeset(plays)),
				until,
			});
		}
	}
	captured = [];
	simmed = [];
	return { payloads, records, games };
};

// The changes just played are in the room, as versions up to this one.
export const noteSaved = async (version: number) => {
	await (idb.league as any).put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: version,
	});
};

// Every record league mates share, for telling two copies apart.
export const sharedRows = async (): Promise<Map<string, string>> => {
	await idb.cache.flush();
	const sorted = (_key: string, v: any) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v;
	const out = new Map<string, string>();
	for (const store of stores()) {
		const rows = await (idb.league as any).getAll(store);
		const keys = await (idb.league as any).getAllKeys(store);
		for (const [i, row] of rows.entries()) {
			if (!isDeviceLocal(store as any, keys[i])) {
				out.set(
					`${store} ${JSON.stringify(keys[i])}`,
					JSON.stringify(row, sorted),
				);
			}
		}
	}
	return out;
};
