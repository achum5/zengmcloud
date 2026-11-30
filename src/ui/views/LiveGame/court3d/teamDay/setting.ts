import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";

// THE TEAM'S DAY IN 3D ON THIS DEVICE OR NOT (Global Settings, "Team Day
// 3D"): what a team is doing today - on its plane, in its locker room - over
// its pages (see TeamDay.tsx). Off until somebody turns it on, so it can be
// tried while it is built: off, nothing of it is fetched or drawn.

const KEY = "teamDay3d";

// Off; on - each team's day as its schedule has it; or, to look at what is
// built so far, the plane on every team's pages whatever its day is.
export type TeamDayMode = "off" | "on" | "plane";

// (Read once and kept.)
let now: TeamDayMode | undefined;
export const teamDayMode = (): TeamDayMode => {
	if (now === undefined) {
		try {
			const kept = safeLocalStorage.getItem(KEY);
			now = kept === "1" ? "on" : kept === "plane" ? "plane" : "off";
		} catch {
			now = "off";
		}
	}
	return now;
};
export const teamDayHere = (): boolean => teamDayMode() !== "off";

const told = new Set<() => void>();
export const setTeamDay = (mode: TeamDayMode) => {
	now = mode;
	try {
		if (mode === "off") {
			safeLocalStorage.removeItem(KEY);
		} else {
			safeLocalStorage.setItem(KEY, mode === "on" ? "1" : mode);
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
export const useTeamDay = (): TeamDayMode =>
	useSyncExternalStore(listen, teamDayMode);
