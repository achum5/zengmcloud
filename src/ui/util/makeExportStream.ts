import { openDB } from "@dumbmatter/idb";
import type { IDBPDatabase } from "@dumbmatter/idb";
import { LEAGUE_DATABASE_VERSION } from "../../common/constants.ts";
import {
	gameAttributesCache,
	gameAttributesKeysOtherSports,
} from "../../common/defaultGameAttributes.ts";
import { local } from "./local.ts";
import { toWorker } from "./toWorker.ts";
import { pushSyncDebugEntry } from "./syncDebugStore.ts";
import { openRow } from "../../common/packedRow/packRow.ts";
import {
	isStoredPacked,
	storedToText,
} from "../../common/packedRow/storedRow.ts";
import type {
	LeagueDB,
	LeagueDBStoreNames,
} from "../../worker/db/connectLeague.ts";
import { gameAttributesArrayToObject } from "../../common/gameAttributesArrayToObject.ts";

// Rows are read, and handed on as text, about this much at a time.
const BATCH_LENGTH = 4 * 1024 * 1024;

// How many rows that is: a store's first batch, till their size is known (a
// saved replay can be a MB), and at most.
const FIRST_BATCH_ROWS = 8;
const MAX_BATCH_ROWS = 5000;

export const nextBatchRows = (rows: number, length: number) =>
	Math.max(
		1,
		Math.min(
			MAX_BATCH_ROWS,
			rows * 4,
			Math.floor((rows * BATCH_LENGTH) / Math.max(1, length)),
		),
	);

// A read cut off (an iPhone put away for a moment aborts it, and can drop the
// connection to the database altogether) is made again.
const RETRY_DELAYS = [50, 250, 1000, 3000, 8000];

// Packed rows are opened for this long before the page gets a turn.
const MOST_BUSY_MS = 30;

const NUM_SPACES_IN_TAB = 2;

type ProcessStores<ReturnType> = Partial<{
	[K in LeagueDBStoreNames]?: (a: LeagueDB[K]["value"]) => ReturnType;
}>;

const makeExportStream = async (
	storesInput: LeagueDBStoreNames[],
	{
		abortSignal,
		compressed = false,
		filter = {},
		forEach = {},
		map = {},
		name,
		onPercentDone,
		onProcessingStore,
		signal,
	}: {
		abortSignal?: AbortSignal;
		compressed?: boolean;
		filter?: ProcessStores<boolean>;
		forEach?: ProcessStores<void>;
		map?: ProcessStores<any>;
		name?: string;
		onPercentDone?: (percentDone: number) => void;
		onProcessingStore?: (processingStore: string) => void;
		signal?: AbortSignal;
	},
) => {
	const lid = local.getState().lid;
	if (lid === undefined) {
		throw new Error("Missing lid");
	}

	// Don't worry about upgrades or anything, because this function will only be called if the league database already exists
	const connect = async () => {
		// (Asked for each time: it can have moved.)
		const name = await toWorker("main", "getLeagueDatabaseName", lid);
		const db = await openDB<LeagueDB>(name, LEAGUE_DATABASE_VERSION, {
			upgrade(db, oldVersion, newVersion, transaction) {
				// It doesn't exist anymore, so don't make it
				transaction.abort();
			},
			blocking() {
				db.close();
			},
		});
		return db;
	};
	let leagueDB: IDBPDatabase<LeagueDB> | undefined = await connect();

	let stopped = false;
	const stop = () => {
		stopped = true;
		leagueDB?.close();
	};

	const read = async <T>(
		readRows: (db: IDBPDatabase<LeagueDB>) => Promise<T>,
	): Promise<T> => {
		for (let tries = 0; ; tries++) {
			try {
				leagueDB ??= await connect();
				return await readRows(leagueDB);
			} catch (error) {
				const delay = RETRY_DELAYS[tries];
				if (delay === undefined || stopped) {
					throw error;
				}
				console.log("Reading the league was cut off, trying again", error);
				await new Promise<void>((resolve) => {
					setTimeout(resolve, delay);
				});
				leagueDB?.close();
				leagueDB = undefined;
			}
		}
	};

	// Always flush before export, so export is current!
	await toWorker("main", "idbCacheFlush", undefined);

	// A FULL export of a synced league gets a sync checkpoint in its meta: the
	// room fingerprint plus the change-log position this file's data already
	// includes. Re-importing it can then join the room and catch up from the
	// checkpoint instead of replaying the whole room history. Partial exports
	// must not claim it - their state is not what the checkpoint describes.
	let syncCheckpoint: { leagueId: string; watermark: number } | undefined;
	// Saved replays are exempt from the completeness test. A replay is a
	// rewatchable recording of a game, not league STATE - the checkpoint
	// describes where this file's data sits in the room's history, and leaving
	// the recordings out doesn't make that claim any less true. They are also
	// far and away the largest thing in a league and never pruned, so counting
	// them would force anyone making a handoff file to choose between a sync
	// checkpoint and a file small enough to import on a phone.
	const CHECKPOINT_OPTIONAL_STORES = new Set(["liveGamePlayByPlay"]);
	const missingStores = Array.from(
		await read(async (db) => db.objectStoreNames),
	).filter(
		(store) =>
			!(storesInput as string[]).includes(store) &&
			!CHECKPOINT_OPTIONAL_STORES.has(store),
	);
	const isFullExport = missingStores.length === 0;
	// Mirrored to the sync debug overlay so a checkpoint-less export is never
	// silent again (a store missing from the export = re-imports replay the
	// whole room history from zero).
	pushSyncDebugEntry({
		at: new Date().toISOString(),
		event: "export:full-check",
		isFullExport,
		missingStores,
	});
	if (isFullExport) {
		try {
			syncCheckpoint = await toWorker("main", "getSyncCheckpoint", undefined);
		} catch {
			// Not synced / worker refused - just export without a checkpoint.
		}
	}

	const space = compressed ? "" : " ";
	const tab = compressed ? "" : " ".repeat(NUM_SPACES_IN_TAB);
	const newline = compressed ? "" : "\n";

	const jsonStringify = (object: unknown, indentationLevels: number) => {
		if (compressed) {
			return JSON.stringify(object);
		}

		const json = JSON.stringify(object, null, NUM_SPACES_IN_TAB);

		return json.replaceAll("\n", `\n${tab.repeat(indentationLevels)}`);
	};

	const stores = storesInput.filter(
		(store) => store !== "teamSeasons" && store !== "teamStats",
	);
	const includeTeamSeasonsAndStats = stores.length !== storesInput.length;

	const rootObject = (name: string, object: unknown) =>
		`,${newline}${tab}"${name}":${space}${jsonStringify(object, 1)}`;

	let numRecordsSeen = 0;
	let numRecordsTotal = 0;
	let prevPercentDone = 0;
	const incrementNumRecordsSeen = (count: number = 1) => {
		numRecordsSeen += count;
		if (onPercentDone) {
			const percentDone = Math.round((numRecordsSeen / numRecordsTotal) * 100);
			if (percentDone !== prevPercentDone) {
				onPercentDone(percentDone);
				prevPercentDone = percentDone;
			}
		}
	};

	const gameAttributesText = async (store: "gameAttributes") => {
		// gameAttributes is special because we need to convert it into an object
		let rows = (await read((db) => db.getAll(store))).filter(
			(row) => !gameAttributesCache.includes(row.key),
		);

		if (filter[store]) {
			rows = rows.filter(filter[store]);
		}

		// No need to include settings that don't apply to this sport
		rows = rows.filter((row) => !gameAttributesKeysOtherSports.has(row.key));

		if (forEach[store]) {
			for (const row of rows) {
				forEach[store](row);
			}
		}

		if (map[store]) {
			rows = rows.map(map[store]);
		}

		return rootObject("gameAttributes", gameAttributesArrayToObject(rows));
	};

	const addSeasonsAndStats = async (t: any) => {
		const { tid } = t;
		const { seasons, stats } = await read(async (db) => {
			const tx = db.transaction(["teamSeasons", "teamStats"]);
			const seasons = tx
				.objectStore("teamSeasons")
				.index("tid, season")
				.getAll(IDBKeyRange.bound([tid], [tid, ""]));
			const stats = tx
				.objectStore("teamStats")
				.index("tid")
				.getAll(IDBKeyRange.only(tid));
			return { seasons: await seasons, stats: await stats };
		});
		t.seasons = seasons;
		t.stats = stats;
		incrementNumRecordsSeen(seasons.length + stats.length);
	};

	// A store's rows, as text, some at a time
	const storeText = async function* (store: LeagueDBStoreNames) {
		let first = true;
		let text = "";
		// A compressed file has the replays as they are kept: they aren't for
		// reading, and take a third of what they would zipped.
		const keepPacked =
			compressed &&
			store === "liveGamePlayByPlay" &&
			!filter[store] &&
			!forEach[store] &&
			!map[store];
		let range: IDBKeyRange | undefined;
		let numRows = FIRST_BATCH_ROWS;

		while (true) {
			const { keyPath, rows } = await read(async (db) => {
				const objectStore = db.transaction(store).store;
				return {
					// (Every store's is one property.)
					keyPath: objectStore.keyPath as unknown as string,
					rows: (await objectStore.getAll(range, numRows)) as any[],
				};
			});
			if (rows.length === 0) {
				break;
			}
			range = IDBKeyRange.lowerBound(rows.at(-1)[keyPath], true);

			// (Rows left out are as big as the ones written, as far as reading them
			// goes.)
			const lastRow = rows.at(-1);
			let length = filter[store]
				? (isStoredPacked(lastRow)
						? lastRow.packedRow.length
						: JSON.stringify(lastRow).length) * rows.length
				: 0;
			let busySince = performance.now();
			for (const row of rows) {
				let value = row;
				if (isStoredPacked(row)) {
					value = keepPacked ? storedToText(row) : openRow(row.packedRow);
					if (performance.now() - busySince > MOST_BUSY_MS) {
						await new Promise((resolve) => {
							setTimeout(resolve);
						});
						busySince = performance.now();
					}
				}
				if (!filter[store] || filter[store](value)) {
					forEach[store]?.(value);

					if (store === "players" && value.imgURL) {
						delete value.face;
					}

					if (map[store]) {
						value = map[store](value);
					}

					if (store === "teams" && includeTeamSeasonsAndStats) {
						await addSeasonsAndStats(value);
					}

					const json = jsonStringify(value, 2);
					text += `${first ? `,${newline}${tab}"${store}": [` : ","}${newline}${tab.repeat(2)}${json}`;
					first = false;
					length += json.length;

					if (text.length >= BATCH_LENGTH) {
						yield text;
						text = "";
					}
				}
			}
			incrementNumRecordsSeen(rows.length);

			if (rows.length === numRows) {
				numRows = nextBatchRows(numRows, length);
			}

			if (text) {
				yield text;
				text = "";
			}
		}

		if (!first) {
			yield `${newline}${tab}]`;
		}
	};

	const exportText = async function* () {
		numRecordsTotal = await read(async (db) => {
			const tx = db.transaction(storesInput);
			let total = 0;
			for (const store of storesInput) {
				total +=
					store === "gameAttributes" ? 1 : await tx.objectStore(store).count();
			}
			return total;
		});

		let start = `{${newline}${tab}"version":${space}${LEAGUE_DATABASE_VERSION}`;

		// The meta object is only read when importing: name sets the league
		// name, syncCheckpoint fast-forwards the room catch-up (see above).
		if (name || syncCheckpoint) {
			start += rootObject("meta", {
				...(name ? { name } : {}),
				...(syncCheckpoint ? { syncCheckpoint } : {}),
			});
		}
		yield start;

		for (const store of stores) {
			onProcessingStore?.(store);
			if (store === "gameAttributes") {
				yield await gameAttributesText(store);
				incrementNumRecordsSeen();
			} else {
				yield* storeText(store);
			}
		}

		yield `${newline}}${newline}`;
	};

	const text = exportText();

	return new ReadableStream<string>(
		{
			start(controller) {
				signal?.addEventListener("abort", () => {
					stop();
					controller.error(new DOMException("Aborted", "AbortError"));
				});
			},

			async pull(controller) {
				try {
					const next = abortSignal?.aborted ? undefined : await text.next();
					if (stopped) {
						return;
					}
					if (!next || next.done) {
						stop();
						controller.close();
					} else {
						controller.enqueue(next.value);
					}
				} catch (error) {
					if (!stopped) {
						stop();
						throw error;
					}
				}
			},

			cancel: stop,
		},
		// The next batch is read while one is saved
		{ highWaterMark: 1 },
	);
};

export default makeExportStream;
