import { coarseHere } from "./here.ts";
import type { CourtPart } from "./parts.ts";

// A GAME'S PARTS, SAVED ON THIS DEVICE. Staging a game is the heaviest
// thing the 3D game does - a worker of its own, 300-500 MB of a phone's
// memory at its most - and done while the game is watched, the two came to
// more than an iPhone lets a page have: Ben's iPhone 15 closed the page
// halfway through a first quarter, the worker staging the next piece beside
// the picture (12-16). So each part is kept as it comes from the worker, in
// the browser's own database, and a page that comes up for a game already
// staged here reads its parts back instead of starting a worker at all (see
// stageCourt.ts) - the game staged ahead, while nothing else is on (see
// ahead.ts), or watched before.
//
// Kept as the worker sent it, before anything on the page has touched it:
// the database copies it the moment it is handed over (put), so what is
// read back is the very part the worker sent - the same game to the bit.
// Each build its own: another build's court may stage the game otherwise,
// so parts saved by one are never read by another (and let go of).

const DB_NAME = "court3dSaved";
const PARTS = "parts";
const GAMES = "games";
// Games kept, the last used first. A whole game's parts come to about 25
// MB; the ones that matter are the next one watched - and on a computer the
// four up at once (one always let go of for the others as it was built, none
// of it there to be read back once the page was come back to), and the ones
// they were swapped for. (Staged ahead whole on a phone, no more than
// GAMES_KEPT - see ahead.ts. Of those a phone goes between by itself, a piece
// of each: see nextUp.ts.)
export const GAMES_KEPT = 3;
const GAMES_KEPT_PHONE = 6;
const GAMES_KEPT_COMPUTER = 8;
export const gamesKept = () =>
	coarseHere() ? GAMES_KEPT_PHONE : GAMES_KEPT_COMPUTER;

type GameRow = { id: string; gid: number | undefined; at: number };
export type SavedPart = {
	tl: unknown;
	bytes: number;
	starts: unknown;
	startsBytes: number;
	// Its director as he stood at its end (see director.ts's HANDED ON), if
	// saved: the next part, not saved, staged on from there.
	goOn?: unknown;
};

const buildHere = () =>
	(globalThis as { bbgmVersion?: string }).bbgmVersion ?? "dev";

// (A game's key - everything it is staged from, see stageCourt.ts keyOf - is
// long: hashed into its name here. cyrb53.)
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

// A game as saved: its build, its gid and its key.
// (`rough`: its parts only laid out, kept beside those staged whole - see
// director.ts's ROUGH.)
export type SavedGame = { id: string; gid: number | undefined; rough?: true };
export const savedGameOf = (
	key: string,
	gid: number | undefined,
): SavedGame => ({
	id: `${buildHere()}|${gid ?? "?"}|${hash(key)}`,
	gid,
});
const partId = (game: SavedGame, part: CourtPart) =>
	`${game.id}|${part.from}-${part.to}${game.rough ? "~" : ""}`;
const rangeOf = (game: SavedGame) =>
	IDBKeyRange.bound(`${game.id}|`, `${game.id}|￿`);

// The database, once open - saving needs it there and then (see savePart).
let db: IDBDatabase | undefined;
let opening: Promise<IDBDatabase | undefined> | undefined;
let broken = false;
export const openSaved = (): Promise<IDBDatabase | undefined> => {
	if (db || broken || typeof indexedDB === "undefined") {
		return Promise.resolve(db);
	}
	opening ??= new Promise<IDBDatabase | undefined>((resolve) => {
		try {
			const req = indexedDB.open(DB_NAME, 1);
			req.onupgradeneeded = () => {
				req.result.createObjectStore(PARTS);
				req.result.createObjectStore(GAMES, { keyPath: "id" });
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
			req.onerror = () => {
				broken = true;
				resolve(undefined);
			};
			req.onblocked = () => {
				resolve(undefined);
			};
		} catch {
			broken = true;
			resolve(undefined);
		}
	});
	return opening;
};

const done = (tx: IDBTransaction) =>
	new Promise<void>((resolve, reject) => {
		tx.oncomplete = () => resolve();
		tx.onerror = () => reject(tx.error);
		tx.onabort = () => reject(tx.error);
	});
const asked = <T>(req: IDBRequest<T>) =>
	new Promise<T>((resolve, reject) => {
		req.onsuccess = () => resolve(req.result);
		req.onerror = () => reject(req.error);
	});

// Games saved to this session, let go of past gamesKept once each is first
// saved to (see letGoOfOld).
const touched = new Set<string>();

// A PART SAVED, as it is handed over (`which`: the part itself, or what
// comes after it - its strides, see starts.ts). Copied by the database
// there and then - so called straight as it comes from the worker, before
// the page has touched it. (Not saved, the database not open yet: staged
// again next time, that is all.) Whether it is there, once it is.
export const savePart = (
	game: SavedGame,
	part: CourtPart,
	which: "tl" | "starts" | "goOn",
	value: unknown,
	bytes: number,
): Promise<boolean> => {
	if (!db) {
		return Promise.resolve(false);
	}
	try {
		const tx = db.transaction([PARTS, GAMES], "readwrite");
		tx.objectStore(PARTS).put(
			{ value: value ?? null, bytes },
			`${partId(game, part)}|${which}`,
		);
		const row: GameRow = { id: game.id, gid: game.gid, at: Date.now() };
		tx.objectStore(GAMES).put(row);
		const first = !touched.has(game.id);
		touched.add(game.id);
		return done(tx).then(
			() => {
				if (first) {
					void letGoOfOld(game);
				}
				return true;
			},
			() => false,
		);
	} catch (error) {
		// (Too big for what the browser lets it keep, say: staged again next
		// time.)
		console.error("3D: a staged part not saved", error);
		return Promise.resolve(false);
	}
};

// A PART READ BACK, if this device has it - and what comes after it, if it
// has that too (its page may still have been at it: see starts.ts's
// startsBy) - or undefined, to be staged.
export const savedPart = async (
	game: SavedGame,
	part: CourtPart,
): Promise<SavedPart | undefined> => {
	const d = await openSaved();
	if (!d) {
		return undefined;
	}
	try {
		const tx = d.transaction([PARTS, GAMES], "readwrite");
		const parts = tx.objectStore(PARTS);
		const id = partId(game, part);
		const [tl, starts, goOn] = await Promise.all([
			asked(parts.get(`${id}|tl`)),
			asked(parts.get(`${id}|starts`)),
			asked(parts.get(`${id}|goOn`)),
		]);
		if (!tl) {
			return undefined;
		}
		// (Used: kept the longer - see letGoOfOld.)
		const row: GameRow = { id: game.id, gid: game.gid, at: Date.now() };
		tx.objectStore(GAMES).put(row);
		return {
			tl: tl.value,
			bytes: tl.bytes,
			starts: starts?.value ?? undefined,
			startsBytes: starts?.bytes ?? 0,
			goOn: goOn?.value ?? undefined,
		};
	} catch {
		return undefined;
	}
};

// Those of these parts that are not saved here, with what comes after each.
export const notSaved = async (
	game: SavedGame,
	parts: readonly CourtPart[],
): Promise<readonly CourtPart[]> => {
	const d = await openSaved();
	if (!d) {
		return parts;
	}
	try {
		const keys = new Set(
			(await asked(
				d.transaction(PARTS).objectStore(PARTS).getAllKeys(rangeOf(game)),
			)) as string[],
		);
		return parts.filter((part) => !keys.has(`${partId(game, part)}|tl`));
	} catch {
		return parts;
	}
};

export const allSaved = async (
	game: SavedGame,
	parts: readonly CourtPart[],
): Promise<boolean> => (await notSaved(game, parts)).length === 0;

// ANOTHER BUILD'S GAMES, AND ALL BUT THE LAST FEW: let go of.
const letGoOfOld = async (keep: SavedGame) => {
	const d = db;
	if (!d) {
		return;
	}
	try {
		const rows = (await asked(
			d.transaction(GAMES).objectStore(GAMES).getAll(),
		)) as GameRow[];
		const build = `${buildHere()}|`;
		const mine = rows
			.filter((row) => row.id.startsWith(build) || row.id === keep.id)
			.sort((a, b) => b.at - a.at);
		const kept = new Set(
			[...new Set([keep.id, ...mine.map((row) => row.id)])].slice(
				0,
				gamesKept(),
			),
		);
		const gone = rows.filter((row) => !kept.has(row.id));
		if (gone.length === 0) {
			return;
		}
		const tx = d.transaction([PARTS, GAMES], "readwrite");
		for (const row of gone) {
			tx.objectStore(PARTS).delete(rangeOf(row));
			tx.objectStore(GAMES).delete(row.id);
			touched.delete(row.id);
		}
		await done(tx);
	} catch {
		// Let go of next time.
	}
};

// THE PAGE'S OWN STORAGE, STILL THERE? Asked when the league's worker is
// shut down by the browser (promiseWorker.ts): WebKit keeps a page's storage
// in a process of its own (its network process), not the page's or the
// worker's - so this failing too says that one went, not the worker alone.
export const savedAnswers = async (): Promise<string> => {
	const t0 = performance.now();
	const d = await openSaved();
	if (!d) {
		return broken ? "won't open" : "not open";
	}
	try {
		await asked(d.transaction(GAMES).objectStore(GAMES).count());
		return `answers (${Math.round(performance.now() - t0)} ms)`;
	} catch (error) {
		return `fails (${error instanceof Error ? error.name : String(error)})`;
	}
};
