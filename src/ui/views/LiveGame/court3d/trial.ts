import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";
import { makeRoom } from "./noRoom.ts";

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
