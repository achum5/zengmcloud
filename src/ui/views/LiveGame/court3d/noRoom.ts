import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";

// ROOM FOR SOMETHING OF THE 3D'S ON THIS PHONE, as far as is known: one whose
// page went with it on (see buildFirst.ts THE PAGE GONE) goes without for a
// day (`key`: when it last did).
const NO_ROOM_MS = 24 * 60 * 60 * 1000;
export const makeRoom = (key: string) => ({
	none: () => {
		safeLocalStorage.setItem(key, String(Date.now()));
	},
	again: () => {
		safeLocalStorage.removeItem(key);
	},
	now: (): boolean => {
		const at = Number(safeLocalStorage.getItem(key) ?? Number.NaN);
		const since = Date.now() - at;
		return !(since >= 0 && since < NO_ROOM_MS);
	},
});
