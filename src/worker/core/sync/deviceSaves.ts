import { openDB, type IDBPDatabase } from "@dumbmatter/idb";
import type { DeviceSave } from "../../../common/onlineLeague.ts";
import { syncDebugLog } from "./debugLog.ts";

// THE SAVES A DEVICE KEEPS OF AN ONLINE LEAGUE, besides its server's: should
// the league online be wiped or wrecked, every GM has it as it was. The last
// few days of it, and the last few season ends (roomKeeper.ts says when), each
// a copy of the league (leagueCopy.ts) that opens as a league of its own
// (joinLeague.ts).
//
// In a database of their own, apart from the leagues', by which league here
// they are of. They go when that is deleted here, and by nothing online.

const KEPT = 3;

const DB_NAME = "bbgm-league-saves";
const ABOUT = "about";
const PIECES = "pieces";

let opening: Promise<IDBPDatabase> | undefined;
const open = () => {
	opening ??= openDB(DB_NAME, 1, {
		upgrade(db) {
			db.createObjectStore(ABOUT, { keyPath: "id" }).createIndex("lid", "lid");
			db.createObjectStore(PIECES);
		},
	}).catch((error) => {
		opening = undefined;
		throw error;
	});
	return opening;
};

export const deviceSaves = {
	// (The newest first.)
	async of(lid: number): Promise<DeviceSave[]> {
		const saves = await (await open()).getAllFromIndex(ABOUT, "lid", lid);
		return saves.sort((a, b) => b.at - a.at);
	},

	// In place of the oldest of its kind.
	async add(save: Omit<DeviceSave, "id">, pieces: Uint8Array[]) {
		const id = `${save.lid}/${save.at}`;
		const saves = await this.of(save.lid);
		const old = saves
			.filter(
				({ season }) => (season === undefined) === (save.season === undefined),
			)
			.slice(KEPT - 1);
		const tx = (await open()).transaction([ABOUT, PIECES], "readwrite");
		await Promise.all([
			tx.objectStore(ABOUT).put({ ...save, id }),
			tx.objectStore(PIECES).put(pieces, id),
			...old.flatMap(({ id }) => [
				tx.objectStore(ABOUT).delete(id),
				tx.objectStore(PIECES).delete(id),
			]),
			tx.done,
		]);
	},

	async get(id: string) {
		const db = await open();
		const save: DeviceSave | undefined = await db.get(ABOUT, id);
		const pieces: Uint8Array[] | undefined = await db.get(PIECES, id);
		return save && pieces && { save, pieces };
	},

	// The league is another one here now (downloaded again), or none. (Which goes
	// on, whatever becomes of its saves.)
	async move(from: number, to: number | undefined) {
		try {
			const saves = await this.of(from);
			const tx = (await open()).transaction([ABOUT, PIECES], "readwrite");
			await Promise.all([
				...saves.flatMap((save): Promise<unknown>[] =>
					to === undefined
						? [
								tx.objectStore(ABOUT).delete(save.id),
								tx.objectStore(PIECES).delete(save.id),
							]
						: [tx.objectStore(ABOUT).put({ ...save, lid: to })],
				),
				tx.done,
			]);
		} catch (error) {
			syncDebugLog("device-saves:not-moved", {
				from,
				to,
				error: String(error),
			});
		}
	},
};
