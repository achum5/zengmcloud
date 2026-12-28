import { storageLeft } from "../../common/storageRoom.ts";

// How much room a league takes up in each browser's IndexedDB, for each byte
// of it in a file without white space (measured with one of 11 GB, 2026-12-28).
// Chrome compresses it.
const FIREFOX = navigator.userAgent.includes("Firefox/");
const ROOM_PER_BYTE = FIREFOX
	? 1
	: navigator.userAgent.includes("Chrome/")
		? 0.5
		: 1.3;

const inGB = (bytes: number) => `${(bytes / 1024 ** 3).toFixed(1)} GB`;

// Before a league of so many bytes in a file is imported: an error if the
// browser says it won't keep that much. It counts by the size of the disk, not
// what else is on it: a device that turns out to be full stops the import
// itself.
export const makeRoom = async (bytes: number) => {
	const needed = bytes * ROOM_PER_BYTE;
	let left = await storageLeft();
	if (left !== undefined && left < needed && FIREFOX) {
		// It keeps far more for a site allowed persistent storage (it asks the
		// user)
		try {
			await navigator.storage.persist();
		} catch {}
		left = await storageLeft();
	}
	if (left !== undefined && left < needed) {
		throw new Error(
			`This league needs about ${inGB(needed)} on this device, and there is only room for ${inGB(left)}. Delete old leagues or free up space, then try again.`,
		);
	}
};
