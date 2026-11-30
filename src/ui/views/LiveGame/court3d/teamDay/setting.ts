import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";

// THE TEAM'S DAY IN 3D ON THIS DEVICE OR NOT (Global Settings, "Team Day
// 3D"): what a team is doing today - on its plane, in its locker room - over
// its pages (see TeamDay.tsx). Off until somebody turns it on, so it can be
// tried while it is built: off, nothing of it is fetched or drawn.

const KEY = "teamDay3d";

// (Read once and kept.)
let now: boolean | undefined;
export const teamDayHere = (): boolean => {
	if (now === undefined) {
		try {
			now = safeLocalStorage.getItem(KEY) === "1";
		} catch {
			now = false;
		}
	}
	return now;
};

const told = new Set<() => void>();
export const setTeamDay = (on: boolean) => {
	now = on;
	try {
		if (on) {
			safeLocalStorage.setItem(KEY, "1");
		} else {
			safeLocalStorage.removeItem(KEY);
		}
	} catch {
		// (Nowhere to keep it: on or off for this visit all the same.)
	}
	for (const tell of told) {
		tell();
	}
};
const listen = (tell: () => void) => {
	told.add(tell);
	return () => {
		told.delete(tell);
	};
};
export const useTeamDay = (): boolean =>
	useSyncExternalStore(listen, teamDayHere);
