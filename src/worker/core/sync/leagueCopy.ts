import type { IDBPDatabase } from "@dumbmatter/idb";
import { LEAGUE_DATABASE_VERSION } from "../../../common/constants.ts";
import connectLeague from "../../db/connectLeague.ts";
import type { LeagueDB } from "../../db/connectLeague.ts";
import { layOut, layoutOf } from "../../db/layout.ts";
import { rowsAsKept } from "../../db/packedStores.ts";
import {
	isStoredPacked,
	storedFromText,
	storedToText,
} from "../../../common/packedRow/storedRow.ts";
import {
	DEVICE_LOCAL_GAME_ATTRIBUTES,
	DEVICE_LOCAL_STORES,
	OWN_PLAYER_MARKS,
} from "./changeset.ts";
import { deserializeChangeset, serializeChangeset } from "./serialize.ts";
import { APPLIED_VERSION_KEY } from "./v2/protocol.ts";

// THE LEAGUE'S COPY: how the league gets onto a device that doesn't have it.
//
// Every league mate has the whole league, and what travels between them is
// only what changed. A device new to the league needs somewhere to start: a
// copy of the league as it was at one version, kept in the league's own online
// space, in pieces. It takes the copy, then every change since, like everybody
// else.
//
// The copy is the records themselves, not a league file: put into an empty
// league they are the league exactly, under the same keys the changes since
// name them by. (A league file is read as a NEW league: what it holds is
// checked, filled in and numbered again.)
//
// It is read a little at a time and packed as it is read, so neither making
// nor taking it ever holds a league in memory: what's in memory is the packed
// copy (a few MB) on the way out, and one piece of it on the way in.

// What a copy looks like. A game that doesn't know a copy's format asks for a
// newer game rather than guess.
export const COPY_FORMAT = 1;

// Under Firestore's 1 MiB for a document, with room for the rest of it.
export const COPY_PIECE_BYTES = 900_000;

// About how much is read, or written, in one go.
const BATCH_CHARS = 1_000_000;

// Not in it: what each device keeps for itself, and recordings of games
// watched, by far the most of a league's size and nothing to play on with.
const LEFT_OUT = new Set<string>([
	...DEVICE_LOCAL_STORES,
	"liveGamePlayByPlay",
]);

type AnyDb = IDBPDatabase<LeagueDB>;

// (The game's own typed stores, by any name.)
const storeOf = (db: AnyDb, store: string, mode: "readonly" | "readwrite") =>
	(db as any).transaction(store, mode).store;

// This device's own marks on a shared record stay here, as they do when the
// record changes (preserveOwnMarks).
const shared = (store: string, row: any) => {
	if (isStoredPacked(row)) {
		return storedToText(row);
	}
	if (
		store === "players" &&
		OWN_PLAYER_MARKS.some((mark) => row[mark] !== undefined)
	) {
		const { watch: _, untouchableTid: _2, ...rest } = row;
		return rest;
	}
	return row;
};

// The copy as text: a line saying what follows, then a line a record. Old box
// scores that are packed go packed.
export async function* readLeague(league: AnyDb): AsyncGenerator<string> {
	const db = rowsAsKept(league);
	yield `${JSON.stringify({
		format: COPY_FORMAT,
		database: LEAGUE_DATABASE_VERSION,
		layout: layoutOf(db),
	})}\n`;
	for (const store of [...db.objectStoreNames] as string[]) {
		if (LEFT_OUT.has(store)) {
			continue;
		}
		yield `${JSON.stringify({ store })}\n`;
		let after: IDBValidKey | undefined;
		// (How many records make a batch isn't known until some are read.)
		let count = 20;
		while (true) {
			const range =
				after === undefined ? undefined : IDBKeyRange.lowerBound(after, true);
			const records = storeOf(db, store, "readonly");
			const [keys, rows]: [IDBValidKey[], unknown[]] = await Promise.all([
				records.getAllKeys(range, count),
				records.getAll(range, count),
			]);
			if (rows.length === 0) {
				break;
			}
			let text = "";
			for (const [i, row] of rows.entries()) {
				if (
					store === "gameAttributes" &&
					DEVICE_LOCAL_GAME_ATTRIBUTES.has(String(keys[i]))
				) {
					continue;
				}
				text += `${serializeChangeset(shared(store, row))}\n`;
			}
			if (text !== "") {
				yield text;
			}
			if (rows.length < count) {
				break;
			}
			after = keys.at(-1);
			count = Math.max(
				1,
				Math.min(
					2000,
					Math.floor((rows.length * BATCH_CHARS) / Math.max(text.length, 1)),
				),
			);
		}
	}
	yield `${JSON.stringify({ end: true })}\n`;
}

const streamOf = <T>(values: AsyncIterator<T>) =>
	new ReadableStream<T>({
		async pull(controller) {
			const { done, value } = await values.next();
			if (done) {
				controller.close();
			} else {
				controller.enqueue(value);
			}
		},
	});

// Packed, in pieces small enough to keep online.
export const packLeague = async (db: AnyDb): Promise<Uint8Array[]> => {
	const packed = streamOf(readLeague(db))
		.pipeThrough(new TextEncoderStream())
		.pipeThrough(new CompressionStream("gzip"));
	const pieces: Uint8Array[] = [];
	let piece = new Uint8Array(COPY_PIECE_BYTES);
	let used = 0;
	const reader = packed.getReader();
	while (true) {
		const { done, value } = await reader.read();
		if (done) {
			break;
		}
		let from = 0;
		while (from < value.length) {
			const taken = Math.min(value.length - from, COPY_PIECE_BYTES - used);
			piece.set(value.subarray(from, from + taken), used);
			used += taken;
			from += taken;
			if (used === COPY_PIECE_BYTES) {
				pieces.push(piece);
				piece = new Uint8Array(COPY_PIECE_BYTES);
				used = 0;
			}
		}
	}
	if (used > 0) {
		pieces.push(piece.slice(0, used));
	}
	return pieces;
};

export class CopyUnusableError extends Error {}

// What a device keeps for itself in a league, from the copy of it that is
// already here (getting a league again): by store, as they are.
export const readOwn = async (db: AnyDb) => {
	const own: Record<string, unknown[]> = {};
	for (const store of DEVICE_LOCAL_STORES) {
		own[store] = await (db as any).getAll(store);
	}
	own.gameAttributes = (await (db as any).getAll("gameAttributes")).filter(
		(row: { key: string }) => DEVICE_LOCAL_GAME_ATTRIBUTES.has(row.key),
	);
	return own;
};

// Pieces of a copy, laid down as the league `lid` (which must not be there
// yet), with what this device keeps for itself in it: its team, and which
// version of which room's league this is, if it's to follow one.
export const layLeague = async ({
	lid,
	pieces,
	version,
	room,
	userTid,
	own,
}: {
	lid: number;
	pieces: AsyncIterator<Uint8Array>;
	version?: number;
	room?: string;
	userTid: number;
	own?: Record<string, unknown[]>;
}): Promise<void> => {
	const lines = streamOf(pieces)
		.pipeThrough(new DecompressionStream("gzip") as any)
		.pipeThrough(new TextDecoderStream())
		.getReader() as ReadableStreamDefaultReader<string>;

	let db: AnyDb | undefined;
	let old = false;
	try {
		let store: string | undefined;
		let ended = false;
		let rows: unknown[] = [];
		let size = 0;

		const save = async () => {
			if (rows.length === 0) {
				return;
			}
			// (One from an older version of the game may not have it.)
			if (db!.objectStoreNames.contains(store as any)) {
				const transaction = (db as any).transaction(store, "readwrite", {
					durability: "relaxed",
				});
				for (const row of rows) {
					transaction.store.put(row);
				}
				await transaction.done;
			}
			rows = [];
			size = 0;
		};

		const take = async (line: string) => {
			// (A line about what follows is never a record: records have keys.)
			const value = deserializeChangeset(line);
			if (!db) {
				if (value.format !== COPY_FORMAT) {
					throw new CopyUnusableError("format");
				}
				if (value.database === LEAGUE_DATABASE_VERSION) {
					db = await connectLeague(lid);
				} else if (value.database < LEAGUE_DATABASE_VERSION && value.layout) {
					// (One kept since before the game's last update. As it was then:
					// the update's own steps bring it up to date below.)
					db = await layOut(lid, value.layout);
					old = true;
				} else {
					throw new CopyUnusableError("database");
				}
			} else if (typeof value.store === "string" && line.length < 100) {
				await save();
				store = value.store;
			} else if (value.end === true && line.length < 100) {
				await save();
				ended = true;
			} else {
				rows.push(storedFromText(value));
				size += line.length;
				if (size >= BATCH_CHARS) {
					await save();
				}
			}
		};

		let rest = "";
		while (true) {
			const { done, value } = await lines.read();
			if (done) {
				break;
			}
			const parts = (rest + value).split("\n");
			rest = parts.pop()!;
			for (const part of parts) {
				await take(part);
			}
		}
		if (!ended) {
			throw new CopyUnusableError("incomplete");
		}

		// (One store at a time is all `save` does too: nothing reads this league
		// till all of it is here.)
		const trade = {
			rid: 0,
			teams: [userTid, userTid === 0 ? 1 : 0].map((tid) => ({
				tid,
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			})),
		};
		const mine: Record<string, unknown[]> = {
			trade: [trade],
			...own,
			gameAttributes: [
				...(own?.gameAttributes ?? []),
				...(own ? [] : [{ key: "userTid", value: userTid }]),
				...(room === undefined
					? []
					: [
							{ key: APPLIED_VERSION_KEY, value: version },
							{ key: "syncV2Room", value: room },
						]),
			],
		};
		for (const [name, records] of Object.entries(mine)) {
			store = name;
			rows = records;
			await save();
		}
	} finally {
		db?.close();
	}
	if (old) {
		(await connectLeague(lid)).close();
	}
};
