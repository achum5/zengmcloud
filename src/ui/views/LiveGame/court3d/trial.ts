import { useSyncExternalStore } from "react";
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

// A TRIAL, ON A PHONE THAT ASKS FOR IT: something of the 3D's off on every
// device but the ones it is turned on on (`key`, kept there), and there only
// with room for it (`noRoomKey`, where it needs any) - till it is asked for
// again. (`usual`: on, on every device but the ones it is turned off on.)
export const makeTrial = (key: string, noRoomKey?: string, usual = false) => {
	const room = noRoomKey === undefined ? undefined : makeRoom(noRoomKey);
	const told = new Set<() => void>();
	const here = (): boolean =>
		(safeLocalStorage.getItem(key) ?? (usual ? "1" : "0")) === "1";
	// (On, and room for it as far as is known.)
	const now = (): boolean => here() && (room?.now() ?? true);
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
			if (on === usual) {
				safeLocalStorage.removeItem(key);
			} else {
				safeLocalStorage.setItem(key, on ? "1" : "0");
			}
			if (on) {
				room?.again();
			}
			for (const tell of told) {
				tell();
			}
		},
		// (As it is: off while it has turned itself off for want of room - and
		// turned on again there, tried again.)
		use: (): boolean => useSyncExternalStore(listen, now),
		noRoom: () => room?.none(),
		now,
	};
};
