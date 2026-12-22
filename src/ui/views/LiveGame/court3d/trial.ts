import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";

// A TRIAL, ON A PHONE THAT ASKS FOR IT: something of the 3D's off on every
// device but the ones it is turned on on (`key`, kept there). And one whose
// page went with it on (see buildFirst.ts THE PAGE GONE) goes without for a
// day (`noRoomKey`: when it last did) - till it is asked for again.
const NO_ROOM_MS = 24 * 60 * 60 * 1000;
export const makeTrial = (key: string, noRoomKey: string) => {
	const told = new Set<() => void>();
	const here = (): boolean => safeLocalStorage.getItem(key) === "1";
	const listen = (tell: () => void) => {
		told.add(tell);
		return () => {
			told.delete(tell);
		};
	};
	return {
		here,
		// (From the next game opened.)
		set: (on: boolean) => {
			if (on) {
				safeLocalStorage.setItem(key, "1");
				safeLocalStorage.removeItem(noRoomKey);
			} else {
				safeLocalStorage.removeItem(key);
			}
			for (const tell of told) {
				tell();
			}
		},
		use: (): boolean => useSyncExternalStore(listen, here),
		noRoom: () => {
			safeLocalStorage.setItem(noRoomKey, String(Date.now()));
		},
		// (On, and room for it as far as is known.)
		now: (): boolean => {
			if (!here()) {
				return false;
			}
			const at = Number(safeLocalStorage.getItem(noRoomKey) ?? Number.NaN);
			const since = Date.now() - at;
			return !(since >= 0 && since < NO_ROOM_MS);
		},
	};
};
