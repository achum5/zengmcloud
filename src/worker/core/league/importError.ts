import {
	isStorageFullError,
	storageLeft,
} from "../../../common/storageRoom.ts";

const NEARLY_FULL_BYTES = 50 * 1024 * 1024;

// The browser's own words for a full phone are "Quota exceeded", or that some
// record couldn't be stored.
export const importError = async (error: unknown): Promise<Error> => {
	if (error instanceof Error && error.name === "LeagueSaveError") {
		return error;
	}

	// (Safari on a device without any room left stops saving and gives no reason,
	// which is an AbortError here, after several tries.)
	const full =
		isStorageFullError(error) ||
		(error as any)?.name === "AbortError" ||
		((await storageLeft()) ?? Infinity) < NEARLY_FULL_BYTES;
	if (!full) {
		return error instanceof Error ? error : new Error(String(error));
	}

	const friendly = new Error(
		"There is not enough room left on this device for this league. Delete old leagues or free up space, then try again.",
		{ cause: error },
	);
	friendly.name = "LeagueSaveError";
	return friendly;
};
