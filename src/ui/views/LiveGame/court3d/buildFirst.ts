import { detailAt, onDetailChange } from "./detail.ts";
import { fastStartHere, NO_ROOM_KEY } from "./fastStart.ts";
import { onWorkersUp, workersUpAs } from "./held.ts";
import { coarseHere } from "./here.ts";
import { logLine } from "./runLog.ts";

// A PHONE BUILDS ENOUGH OF A GAME TO START ON BEFORE ITS 3D COMES UP. The
// two heaviest things a 3D game does are its picture made ready on the page
// and the builder staging the game (see stageCourt.ts), and at the same
// moment they were what an iPhone 15 let go of the page over, about a second
// after its builder began (Ben's logs, 12-18). So on a phone one follows the
// other: first the part the page is on, nothing of the 3D on the page (see
// Court3D's useBuiltFirst, stageCourt.ts stageFirst); then the picture made
// ready, no builder up. All of the game built first, no builder ever beside
// its picture: the two at once are more than the phone's memory line has
// room for (see fastStart.ts).
//
// ON TRIAL, a phone that asks for it: the picture up after the first part,
// then the rest of the game, one builder beside the picture, its men's heads
// with depth waiting till it is done (detail.ts headsHeldNow). One whose page
// went with both up (see THE PAGE GONE, below) builds each game whole first
// again, from its very next game on, for a day. (Only the wait is different:
// nothing it draws is - Alex, 2026-12-20.)
//
// A computer plays at once, as ever.

// THE PAGE GONE IN A 3D GAME: a 3D picture up on it, the page visible, and
// the page not left, hidden or loaded again - iOS let go of it for its
// memory. Told by a note kept on the device while a picture is up (UP_KEY),
// found still there by the page that comes up after: said in the log, with
// the step of detail it was drawn at then - nothing drawn differently for
// it (see detail.ts: none of it kept) - and whether a builder was up beside
// the picture: no room for the two at once (see above).
const UP_KEY = "court3dUp";
// (What builds before 2026-12-20 kept of a phone found to have run out:
// read no more, and taken off the device once.)
const RAN_OUT_KEY = "court3dBuildFirst";
const NO_ROOM_MS = 24 * 60 * 60 * 1000;
type UpNote = { what: string; step?: number; building?: boolean };
const upNoteOf = (kept: string): UpNote => {
	try {
		const v = JSON.parse(kept) as Partial<UpNote> | null;
		if (v && typeof v.what === "string") {
			return {
				what: v.what,
				step: typeof v.step === "number" ? v.step : undefined,
				building: v.building === true,
			};
		}
	} catch {
		// (A note from before the step was kept: what it was, alone.)
	}
	return { what: kept };
};
let looked = false;
const lookForGone = () => {
	if (looked) {
		return;
	}
	looked = true;
	try {
		localStorage.removeItem(RAN_OUT_KEY);
		const up = localStorage.getItem(UP_KEY);
		if (up !== null) {
			localStorage.removeItem(UP_KEY);
			const note = upNoteOf(up);
			if (note.building) {
				localStorage.setItem(NO_ROOM_KEY, String(Date.now()));
			}
			logLine(
				`the page before went with a 3D picture up (${note.what}${note.step !== undefined ? `, detail step ${note.step + 1}` : ""}${note.building ? ", a builder beside it: games built whole first for a day" : ""})`,
			);
		}
	} catch {
		// (Nowhere to keep it.)
	}
};

// Whether this device builds enough of a game first, and why - undefined:
// its 3D comes up at once.
export const buildFirstHere = (): string | undefined => {
	if (!coarseHere()) {
		return undefined;
	}
	lookForGone();
	return "every phone does";
};

// Whether this phone builds the rest of a game beside its picture: only one
// on trial (see fastStart.ts), and not for a while after its page went doing
// so.
export const buildsBesideHere = (): boolean => {
	lookForGone();
	if (!fastStartHere()) {
		return false;
	}
	try {
		const at = Number(localStorage.getItem(NO_ROOM_KEY) ?? Number.NaN);
		const since = Date.now() - at;
		return !(since >= 0 && since < NO_ROOM_MS);
	} catch {
		return true;
	}
};

// WHILE A 3D PICTURE IS UP ON A PHONE: the note kept (only while the page
// is visible - a page iOS lets go of in the background is not the 3D's
// doing). `what`: which picture, for the note (kept again at each step of
// detail taken, and as a builder goes up or down beside it).
let upNow = 0;
let upWhat = "";
let offs: (() => void)[] = [];
const noteUp = () => {
	try {
		if (upNow > 0 && document.visibilityState === "visible") {
			const note: UpNote = {
				what: upWhat,
				step: detailAt().at,
				...(workersUpAs("builder") > 0 ? { building: true } : {}),
			};
			localStorage.setItem(UP_KEY, JSON.stringify(note));
		} else {
			localStorage.removeItem(UP_KEY);
		}
	} catch {
		// (Nowhere to keep it.)
	}
};
const leaving = () => {
	try {
		localStorage.removeItem(UP_KEY);
	} catch {
		// (Nowhere to keep it.)
	}
};
export const watchPageGone = (what: string): (() => void) => {
	if (!coarseHere() || typeof document === "undefined") {
		return () => {};
	}
	lookForGone();
	upNow += 1;
	upWhat = what;
	noteUp();
	if (upNow === 1) {
		offs = [onDetailChange(noteUp), onWorkersUp(noteUp)];
		document.addEventListener("visibilitychange", noteUp);
		window.addEventListener("pagehide", leaving);
		window.addEventListener("pageshow", noteUp);
	}
	let off = false;
	return () => {
		if (off) {
			return;
		}
		off = true;
		upNow -= 1;
		noteUp();
		if (upNow === 0) {
			for (const stop of offs) {
				stop();
			}
			offs = [];
			document.removeEventListener("visibilitychange", noteUp);
			window.removeEventListener("pagehide", leaving);
			window.removeEventListener("pageshow", noteUp);
		}
	};
};
