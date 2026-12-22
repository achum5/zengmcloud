import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";
import { meterHere } from "./gpu/setting.ts";
import { coarseHere } from "./here.ts";

// A TRIAL, ON A PHONE THAT ASKS FOR IT (the owner, 2026-12-22): a game's 3D
// up once the first of it is built, the rest built beside its picture - in
// place of all of it built first, what every phone does (see buildFirst.ts).
// Held back everywhere else: on the machine that deploys it, the phone's
// memory test (tools/court3d-memory/budget.ts gate) had the tab at 1,611 to
// 2,058 MB at most over nine runs of it - its line 1,780 - and 1,437 to 1,570
// with the game built whole first. (Safari made to clear up as they go took
// 300 MB off here and nothing there: a builder holds some 220 MB of its own
// cleared up in full.) What a real iPhone makes of the two at once is what
// the trial is for: its log says (see runLog.ts), so it is offered by the log
// in Global Settings - and in a game's gear with the frame rate shown, or once
// it is on.
const KEY = "court3dFastStart";
// (When this phone's page last went with a builder up beside the picture:
// see buildFirst.ts. Asked for again, it is tried again.)
export const NO_ROOM_KEY = "court3dNoRoomBeside";

export const fastStartHere = (): boolean =>
	safeLocalStorage.getItem(KEY) === "1";

export const fastStartOffered = (): boolean =>
	coarseHere() && (meterHere() || fastStartHere());

const told = new Set<() => void>();
// (From the next game opened.)
export const setFastStart = (on: boolean) => {
	if (on) {
		safeLocalStorage.setItem(KEY, "1");
		safeLocalStorage.removeItem(NO_ROOM_KEY);
	} else {
		safeLocalStorage.removeItem(KEY);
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
export const useFastStart = (): boolean =>
	useSyncExternalStore(listen, fastStartHere);
