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
// makes it: the heads worker's code for it (see headsMade) - a build that makes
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

// WHAT MAKES THEM: named in the heads worker's script as it was built (see
// tools/lib/rolldownPlugins/headsMade.ts) - the code of what makes a head,
// not of all else in there: it was, and nearly every update made every head
// again on every device. (Not named there - another build's, a test's: all of
// its text, less the line naming its build.) Undefined where it can't be read
// (no worker here: a test): nothing kept.
const MADE_BY = /heads made by ([\da-f]{16})\./;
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
			return text.length > 0
				? `${PAGE_MAKES}.${MADE_BY.exec(text)?.[1] ?? hash(text)}`
				: undefined;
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

// (Whether it has it.)
export const headKept = async (at: HeadPlace): Promise<boolean> => {
	try {
		const key = await asked(
			at.db.transaction(HEADS).objectStore(HEADS).getKey(at.id),
		);
		return key !== undefined;
	} catch {
		return false;
	}
};

// ITS CAST ALONE (see headCast.ts castOf) - all those asked for at once read
// in one go: a game's forty men, one at a time, were three seconds of a phone's
// start, each waiting on the one before it.
type CastWait = {
	at: HeadPlace;
	resolve: (deep: HeadDeep | undefined) => void;
};
let castWaits: CastWait[] = [];
const readCasts = () => {
	const waits = castWaits;
	castWaits = [];
	const { db } = waits[0]!.at;
	const none = () => {
		for (const { resolve } of waits) {
			resolve(undefined);
		}
	};
	try {
		const tx = db.transaction([CASTS, ROWS], "readwrite");
		const casts = tx.objectStore(CASTS);
		const rows = tx.objectStore(ROWS);
		const now = Date.now();
		for (const { at, resolve } of waits) {
			const req = casts.get(at.id) as IDBRequest<
				{ ask: string; deep: HeadDeep } | undefined
			>;
			req.onsuccess = () => {
				const got = req.result;
				resolve(got?.ask === at.ask ? got.deep : undefined);
				if (!got) {
					return;
				}
				// (Used: kept the longer.)
				const row = rows.get(at.id) as IDBRequest<Row | undefined>;
				row.onsuccess = () => {
					if (row.result) {
						rows.put({ ...row.result, at: now });
					}
				};
			};
		}
		// (Those answered already keep what they were told.)
		tx.onerror = none;
		tx.onabort = none;
	} catch {
		none();
	}
};
export const storedCast = (at: HeadPlace): Promise<HeadDeep | undefined> =>
	new Promise((resolve) => {
		castWaits.push({ at, resolve });
		if (castWaits.length === 1) {
			setTimeout(readCasts, 0);
		}
	});
// (Whether it has it.)
export const castKept = async (at: HeadPlace): Promise<boolean> => {
	try {
		const key = await asked(
			at.db.transaction(CASTS).objectStore(CASTS).getKey(at.id),
		);
		return key !== undefined;
	} catch {
		return false;
	}
};

// HIS HEAD KEPT, as the worker made it - copied by the database there and
// then, so called before anything on the page has touched it. (Not kept, too
// big for what the browser lets it have, say: made again next time.)
let trimmed = false;
const store = (
	at: HeadPlace,
	{ head, cast }: { head?: HeadDeep; cast?: HeadDeep },
	bytes: number,
) => {
	try {
		const tx = at.db.transaction([HEADS, ROWS, CASTS], "readwrite");
		if (head) {
			tx.objectStore(HEADS).put({ ask: at.ask, deep: head, bytes }, at.id);
		}
		if (cast) {
			tx.objectStore(CASTS).put({ ask: at.ask, deep: cast }, at.id);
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

export const storeHead = (at: HeadPlace, deep: HeadDeep, bytes: number) => {
	store(at, { head: deep, cast: deep.cast && castOf(deep) }, bytes);
};
// (Its cast alone: the head it is of never wanted here - see faces.ts
// HeadsHow "whole".)
export const storeCast = (at: HeadPlace, cast: HeadDeep, bytes: number) => {
	store(at, { cast }, bytes);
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
