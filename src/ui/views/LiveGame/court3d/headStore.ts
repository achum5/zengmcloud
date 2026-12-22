import type { HeadDeep } from "./headGeo.ts";
import { castOf } from "./headCast.ts";
import type { HeadAsk } from "./faceLayers.ts";
import { workerScript } from "./here.ts";

// HEADS WITH DEPTH KEPT ON THIS DEVICE, made once. Making one is the heavy
// part of a head: a dozen of his face's drawings painted on the page, then
// his shape built from them in a worker (see faces.ts, headWorker.ts) - a
// few tenths of a second each on a laptop, a second or more on a phone, and
// on a phone the pictures painted for it all in the page's memory at once
// with the game's. And it is the same head every time: the same man, the
// same face, the same colors - his own team's every game, the officials
// from a pool of forty, each building's own crew. So each head is kept as
// the worker made it, in the browser's own database, and read back the
// next time it is asked for (see faces.ts): no drawing painted, no worker,
// his head in at once (Alex, 2026-12-21: on a phone, every head drawn the
// same way, with depth - "cache the hair and whatever else is heavy").
//
// Kept by everything it is made from (see faces.ts HeadAsk) and by what
// makes it: the heads worker's own code (see headsMade) - a build that makes
// heads otherwise makes them again, and the old ones are let go of. Kept up
// to HEADS_KEPT_MB, the ones last used kept longest.

const DB_NAME = "court3dHeads";
const HEADS = "heads";
const ROWS = "rows";
// (Each head's cast by itself - see headCast.ts: read without the rest.)
const CASTS = "casts";
export const HEADS_KEPT_MB = 300;
// (What the page itself does to make a head - its drawings painted at
// their sizes, see faces.ts tilePixels: bumped with any change to it.)
const PAGE_MAKES = 1;

type Row = { id: string; bytes: number; at: number };

// (cyrb53: a key's long text hashed into its name.)
const hash = (s: string) => {
	let h1 = 0xdeadbeef;
	let h2 = 0x41c6ce57;
	for (let i = 0; i < s.length; i++) {
		const c = s.charCodeAt(i);
		h1 = Math.imul(h1 ^ c, 2654435761);
		h2 = Math.imul(h2 ^ c, 1597334677);
	}
	h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507);
	h1 ^= Math.imul(h2 ^ (h2 >>> 13), 3266489909);
	h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507);
	h2 ^= Math.imul(h1 ^ (h1 >>> 13), 3266489909);
	return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(36);
};

// WHAT MAKES THEM: the heads worker's code, as served - its own text, less
// the line naming its build (every build's worker is named for it, the code
// in it the same till what makes heads changes). Undefined where it can't
// be read (no worker here: a test): nothing kept.
let made: Promise<string | undefined> | undefined;
export const headsMade = (): Promise<string | undefined> => {
	made ??= (async () => {
		if (typeof indexedDB === "undefined" || typeof fetch === "undefined") {
			return undefined;
		}
		try {
			const r = await fetch(workerScript("heads"));
			if (!r.ok) {
				return undefined;
			}
			const text = (await r.text()).replace(/\/\/# sourceMappingURL=.*$/gm, "");
			return text.length > 0 ? `${PAGE_MAKES}.${hash(text)}` : undefined;
		} catch {
			return undefined;
		}
	})();
	return made;
};

// A head's key: what makes heads, and everything this one is made from.
const keyOf = (v: string, ask: HeadAsk) => `${v}|${hash(JSON.stringify(ask))}`;

let db: IDBDatabase | undefined;
let opening: Promise<IDBDatabase | undefined> | undefined;
const openHeads = (): Promise<IDBDatabase | undefined> => {
	if (db) {
		return Promise.resolve(db);
	}
	opening ??= new Promise<IDBDatabase | undefined>((resolve) => {
		try {
			const req = indexedDB.open(DB_NAME, 2);
			req.onupgradeneeded = () => {
				const has = req.result.objectStoreNames;
				if (!has.contains(HEADS)) {
					req.result.createObjectStore(HEADS);
					req.result.createObjectStore(ROWS, { keyPath: "id" });
				}
				if (!has.contains(CASTS)) {
					req.result.createObjectStore(CASTS);
				}
			};
			req.onsuccess = () => {
				db = req.result;
				db.onversionchange = () => {
					db?.close();
					db = undefined;
					opening = undefined;
				};
				resolve(db);
			};
			req.onerror = () => resolve(undefined);
			req.onblocked = () => resolve(undefined);
		} catch {
			resolve(undefined);
		}
	});
	return opening;
};

const asked = <T>(req: IDBRequest<T>) =>
	new Promise<T>((resolve, reject) => {
		req.onsuccess = () => resolve(req.result);
		req.onerror = () => reject(req.error);
	});

// WHERE A HEAD IS KEPT, if heads can be here at all (the database open,
// what makes them known): asked for once with the head, before anything of
// it is made.
export type HeadPlace = { db: IDBDatabase; id: string; ask: string };
export const headPlace = async (
	ask: HeadAsk,
): Promise<HeadPlace | undefined> => {
	const v = await headsMade();
	const d = v ? await openHeads() : undefined;
	return v && d
		? { db: d, id: keyOf(v, ask), ask: JSON.stringify(ask) }
		: undefined;
};

// HIS HEAD READ BACK, if this device has it.
export const storedHead = async (
	at: HeadPlace,
): Promise<HeadDeep | undefined> => {
	try {
		const tx = at.db.transaction([HEADS, ROWS], "readwrite");
		const got = (await asked(tx.objectStore(HEADS).get(at.id))) as
			| { ask: string; deep: HeadDeep; bytes: number }
			| undefined;
		if (!got || got.ask !== at.ask) {
			return undefined;
		}
		// (Used: kept the longer.)
		const row: Row = { id: at.id, bytes: got.bytes, at: Date.now() };
		tx.objectStore(ROWS).put(row);
		return got.deep;
	} catch {
		return undefined;
	}
};

// ITS CAST ALONE (see headCast.ts castOf).
export const storedCast = async (
	at: HeadPlace,
): Promise<HeadDeep | undefined> => {
	try {
		const got = (await asked(
			at.db.transaction(CASTS).objectStore(CASTS).get(at.id),
		)) as { ask: string; deep: HeadDeep } | undefined;
		return got?.ask === at.ask ? got.deep : undefined;
	} catch {
		return undefined;
	}
};

// HIS HEAD KEPT, as the worker made it - copied by the database there and
// then, so called before anything on the page has touched it. (Not kept, too
// big for what the browser lets it have, say: made again next time.)
let trimmed = false;
export const storeHead = (at: HeadPlace, deep: HeadDeep, bytes: number) => {
	try {
		const tx = at.db.transaction([HEADS, ROWS, CASTS], "readwrite");
		tx.objectStore(HEADS).put({ ask: at.ask, deep, bytes }, at.id);
		if (deep.cast) {
			tx.objectStore(CASTS).put({ ask: at.ask, deep: castOf(deep) }, at.id);
		}
		const row: Row = { id: at.id, bytes, at: Date.now() };
		tx.objectStore(ROWS).put(row);
		tx.oncomplete = () => {
			void trim(at);
		};
	} catch (error) {
		console.error("3D: a head not kept", error);
	}
};

// ANOTHER MAKER'S HEADS, AND PAST HEADS_KEPT_MB THE LONGEST UNUSED: let go
// of. (Another maker's: once a page.)
const trim = async (at: HeadPlace) => {
	try {
		const rows = (await asked(
			at.db.transaction(ROWS).objectStore(ROWS).getAll(),
		)) as Row[];
		const v = `${at.id.split("|")[0]}|`;
		const gone: string[] = [];
		const mine: Row[] = [];
		for (const row of rows) {
			if (!row.id.startsWith(v)) {
				if (!trimmed) {
					gone.push(row.id);
				}
			} else {
				mine.push(row);
			}
		}
		trimmed = true;
		mine.sort((a, b) => b.at - a.at);
		let total = 0;
		for (const row of mine) {
			total += row.bytes;
			if (total > HEADS_KEPT_MB * 2 ** 20) {
				gone.push(row.id);
			}
		}
		if (gone.length === 0) {
			return;
		}
		const tx = at.db.transaction([HEADS, ROWS, CASTS], "readwrite");
		for (const id of gone) {
			tx.objectStore(CASTS).delete(id);
			tx.objectStore(HEADS).delete(id);
			tx.objectStore(ROWS).delete(id);
		}
	} catch {
		// (Kept a while longer.)
	}
};
