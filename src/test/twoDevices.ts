import { connectLeague, idb } from "../worker/db/index.ts";
import Cache from "../worker/db/Cache.ts";
import { changeTracker } from "../worker/db/changeTracker.ts";
import { league } from "../worker/core/index.ts";
import { g } from "../worker/util/index.ts";
import {
	applyChangeset,
	captureChangeset,
	type SyncChange,
} from "../worker/core/sync/changeset.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../worker/core/sync/serialize.ts";
import { firstPart, queuePieces } from "../worker/core/sync/v2/payloadParts.ts";
import { setAfterActionHook } from "../worker/core/sync/afterActionHook.ts";

// TWO DEVICES OF A SHARED LEAGUE IN ONE TEST: a league each (copyInto makes
// the second the first's copy), one loaded at a time (loadLeague). What an
// action writes on one goes up the way a shared league sends it (captured,
// split into payloads, gzipped - captureWrites) and is applied on the other
// (applyPayloads), and then every record of the two is compared (dump,
// differences).

const storeNames = (db: any): string[] => [...db.objectStoreNames];

export const dump = async (db: any) => {
	const out = new Map<string, Map<string, unknown>>();
	for (const store of storeNames(db)) {
		const tx = db.transaction(store);
		const rows = new Map<string, unknown>();
		let cursor = await tx.store.openCursor();
		while (cursor) {
			rows.set(JSON.stringify(cursor.key), cursor.value);
			cursor = await cursor.continue();
		}
		out.set(store, rows);
	}
	return out;
};

export const copyInto = async (from: any, to: any) => {
	for (const store of storeNames(from)) {
		const rows = await from.getAll(store);
		const keys = await from.getAllKeys(store);
		const tx = to.transaction(store, "readwrite");
		await tx.store.clear();
		const inline = tx.store.keyPath !== null;
		for (let i = 0; i < rows.length; i++) {
			if (inline) {
				await tx.store.put(rows[i]);
			} else {
				await tx.store.put(rows[i], keys[i]);
			}
		}
		await tx.done;
	}
};

// What goes up for a changeset (engine.ts publish + payloadParts.ts).
const payloadsOf = async (changes: SyncChange[]) => {
	const pieces = queuePieces(changes).map((piece) => piece.changes);
	const payloads: string[] = [];
	for (const piece of pieces) {
		let rest = piece;
		while (rest.length > 0) {
			const part = await firstPart(rest);
			payloads.push(part.serialized);
			rest = part.rest;
		}
	}
	return payloads;
};

export const loadLeague = async (lid: number) => {
	idb.cache.stopAutoFlush();
	idb.league = await connectLeague(lid);
	g.setWithoutSavingToDB("lid", lid);
	idb.cache = new Cache();
	await idb.cache.fill();
	await league.loadGameAttributes();
};

// Same JSON, keys in any order.
const canonical = (value: unknown): string =>
	JSON.stringify(value, (_key, v) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v,
	);

// Every record of one league against another's.
export const differences = (
	a: Map<string, Map<string, unknown>>,
	b: Map<string, Map<string, unknown>>,
) => {
	const problems: string[] = [];
	for (const [store, rows] of a) {
		const other = b.get(store) ?? new Map();
		for (const [key, value] of rows) {
			if (!other.has(key)) {
				problems.push(`${store} ${key}: only on the first`);
			} else if (canonical(value) !== canonical(other.get(key))) {
				problems.push(`${store} ${key}: differs`);
			}
		}
		for (const key of other.keys()) {
			if (!rows.has(key)) {
				problems.push(`${store} ${key}: only on the second`);
			}
		}
	}
	return problems;
};

// What an action writes, as it goes up (a sim window's end, through the
// hook, and after).
export const captureWrites = async (action: () => Promise<unknown>) => {
	changeTracker.enable();
	changeTracker.reset();
	const captured: SyncChange[] = [];
	setAfterActionHook(async () => {
		captured.push(...(await captureChangeset()).changes);
		return true;
	});
	await changeTracker.runCaptured(action);
	captured.push(...(await captureChangeset()).changes);
	await idb.cache.flush();
	changeTracker.disable();
	return payloadsOf(captured);
};

export const applyPayloads = async (payloads: string[]) => {
	for (const payload of payloads) {
		const changeset = deserializeChangeset(await decompressSerialized(payload));
		await applyChangeset(changeset, { refreshUI: false });
	}
	await idb.cache.flush();
};
