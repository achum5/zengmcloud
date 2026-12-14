import { deleteDB, openDB } from "@dumbmatter/idb";
import { readZip } from "../../../../util/readZip.ts";
import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";
import {
	SLOTS,
	decodeBytes,
	longestOf,
	rateOf,
	type PackTakes,
	type Slot,
} from "./bank.ts";

// A SOUND PACK (Global Settings, "Sound Pack"): somebody's own recordings in
// place of the game's, kept on this device and nowhere else - never synced,
// never sent anywhere. A .zip (or the files themselves) named for the sound
// each is, its takes numbered: cheer-0.mp3, cheer-1.mp3, bed2.wav. Any
// sound it hasn't keeps the game's own (see bank.ts loadBank).

// How many takes of one sound, and how much all of it may hold decoded
// (twice the game's own): a phone has only so much to spare.
export const TAKES_MOST = 8;
export const PACK_MOST_MB = 32;

const SLOT_OF = new Map(SLOTS.map((slot) => [slot.toLowerCase(), slot]));
// (A file's own name, out of the folders it was in.)
const fileOf = (path: string) => path.split(/[/\\]/).at(-1) ?? path;

// A file's sound, and which take of it, from its name: the sound's own name
// (any case), then the take's number, if any (cheer-1, cheer_1, cheer 1 or
// cheer1; bed1 is the crowd's second layer, bed1-2 a take of it).
export const slotOfName = (
	path: string,
): { slot: Slot; take: number } | undefined => {
	const base = fileOf(path)
		.replace(/\.[^.]*$/, "")
		.trim()
		.toLowerCase();
	const exact = SLOT_OF.get(base);
	if (exact) {
		return { slot: exact, take: 0 };
	}
	let digits = base.length;
	while (digits > 0 && /\d/.test(base[digits - 1]!)) {
		digits--;
	}
	// (The longest name it could be: bed12 is bed1's take 2.)
	for (let at = base.length - 1; at >= digits; at--) {
		const slot = SLOT_OF.get(base.slice(0, at).replace(/[\s_-]+$/, ""));
		if (slot) {
			return { slot, take: Number(base.slice(at)) };
		}
	}
	return undefined;
};

// What a zip tool leaves in besides (a Mac's, hidden files): passed over.
const junk = (path: string) =>
	path.startsWith("__MACOSX/") ||
	path.includes("/__MACOSX/") ||
	fileOf(path).startsWith(".");

// WHAT THIS DEVICE HAS: kept beside its recordings (see packAbout), so the
// game asks for them only when there are some.
export type PackAbout = {
	id: number;
	name: string;
	sounds: number;
	mb: number;
};
const ABOUT_KEY = "gameSoundPack";
export const packAbout = (): PackAbout | undefined => {
	try {
		const about = JSON.parse(safeLocalStorage.getItem(ABOUT_KEY) ?? "null");
		return about && typeof about.id === "number" ? about : undefined;
	} catch {
		return undefined;
	}
};

const DB_NAME = "gameSoundPack";
const STORE = "sounds";
const openPack = () =>
	openDB(DB_NAME, 1, {
		upgrade(db) {
			db.createObjectStore(STORE);
		},
	});

type Found = { name: string; slot: Slot; take: number; data: ArrayBuffer };

// Read, each recording heard as the game would (one that won't play here
// isn't kept), and kept on this device in place of any pack before. Which
// files went unused comes back with it.
export const importPack = async (
	files: File[],
): Promise<{ about: PackAbout; unused: string[] }> => {
	const unused: string[] = [];
	const found: Found[] = [];
	const wanted = (path: string) => {
		if (junk(path)) {
			return false;
		}
		if (!slotOfName(path)) {
			unused.push(fileOf(path));
			return false;
		}
		return true;
	};
	for (const file of files) {
		if (/\.zip$/i.test(file.name) || file.type.includes("zip")) {
			for (const { name, data } of await readZip(
				await file.arrayBuffer(),
				wanted,
			)) {
				found.push({ name, ...slotOfName(name)!, data: data.buffer });
			}
		} else if (wanted(file.name)) {
			found.push({
				name: file.name,
				...slotOfName(file.name)!,
				data: await file.arrayBuffer(),
			});
		}
	}

	const order = new Map(SLOTS.map((slot, i) => [slot, i]));
	found.sort(
		(a, b) =>
			order.get(a.slot)! - order.get(b.slot)! ||
			a.take - b.take ||
			a.name.localeCompare(b.name),
	);
	const kept = new Map<Slot, ArrayBuffer[]>();
	let held = 0;
	for (const f of found) {
		const takes = kept.get(f.slot) ?? [];
		if (takes.length >= TAKES_MOST) {
			unused.push(fileOf(f.name));
			continue;
		}
		let secs;
		try {
			secs = (await decodeBytes(f.data.slice(0), f.slot)).duration;
		} catch {
			unused.push(fileOf(f.name));
			continue;
		}
		held += Math.min(secs, longestOf(f.slot)) * rateOf(f.slot) * 4;
		takes.push(f.data);
		kept.set(f.slot, takes);
	}
	if (kept.size === 0) {
		throw new Error(
			"No sounds in it: name each file for its sound, like cheer-0.mp3",
		);
	}
	const mb = held / 1e6;
	if (mb > PACK_MOST_MB) {
		throw new Error(
			`Too much sound: ${Math.ceil(mb)} MB, ${PACK_MOST_MB} MB at most`,
		);
	}

	const db = await openPack();
	try {
		const tx = db.transaction(STORE, "readwrite");
		await tx.store.clear();
		for (const [slot, takes] of kept) {
			await tx.store.put(takes, slot);
		}
		await tx.done;
	} finally {
		db.close();
	}
	const about: PackAbout = {
		id: Date.now(),
		name:
			files.length === 1
				? files[0]!.name.replace(/\.zip$/i, "")
				: `${files.length} files`,
		sounds: kept.size,
		mb: Math.round(mb * 10) / 10,
	};
	safeLocalStorage.setItem(ABOUT_KEY, JSON.stringify(about));
	return { about, unused };
};

export const removePack = async () => {
	safeLocalStorage.removeItem(ABOUT_KEY);
	try {
		await deleteDB(DB_NAME);
	} catch {
		// (Gone with the note of it all the same: never asked for again.)
	}
};

// For a game (see loadBank): none, unless this device has one.
export const readPack = async (): Promise<PackTakes | undefined> => {
	const about = packAbout();
	if (!about) {
		return undefined;
	}
	try {
		const db = await openPack();
		try {
			const takes = new Map<Slot, ArrayBuffer[]>();
			let cursor = await db.transaction(STORE).store.openCursor();
			while (cursor) {
				const slot = SLOT_OF.get(String(cursor.key).toLowerCase());
				const value: unknown = cursor.value;
				if (slot && Array.isArray(value)) {
					takes.set(
						slot,
						value.filter((x): x is ArrayBuffer => x instanceof ArrayBuffer),
					);
				}
				cursor = await cursor.continue();
			}
			return takes.size > 0 ? { id: about.id, takes } : undefined;
		} finally {
			db.close();
		}
	} catch {
		return undefined;
	}
};
