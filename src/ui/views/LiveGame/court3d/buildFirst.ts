import { detailAt, onDetailChange } from "./detail.ts";
import { coarseHere } from "./here.ts";
import { logLine } from "./runLog.ts";

// EVERY PHONE BUILDS EACH GAME WHOLE BEFORE ITS 3D COMES UP. The two
// heaviest things a 3D game does are its picture on the page and the
// builder staging the game beside it (see stageCourt.ts): measured at an
// iPhone's size (WebKit, 12-20), the builder is 300-400 MB of the tab
// whenever it is up, more than anything left of the page to cut - and an
// iPhone 15 let go of the page about a second after its builder began, the
// picture up (Ben's logs, 12-18). So a phone builds the game first, nothing
// of the 3D on the page meanwhile, then plays it with no builder beside it
// (see Court3D's BuildingFirst, stageCourt.ts stageFirst) - every phone,
// every game: not only one found to have run out, remembered for a month
// (2026-12-20 to the same day: one bad moment and a phone with room to
// spare built first for a month - Alex, 2026-12-20, wants a phone to play
// every time, the same way, nothing learned from a bad moment kept). A
// computer plays at once, as ever.

// THE PAGE GONE IN A 3D GAME: a 3D picture up on it, the page visible, and
// the page not left, hidden or loaded again - iOS let go of it for its
// memory. Told by a note kept on the device while a picture is up (UP_KEY),
// found still there by the page that comes up after: said in the log, with
// the step of detail it was drawn at then - for the log alone, nothing
// drawn differently for it (see detail.ts: none of it kept).
const UP_KEY = "court3dUp";
// (What builds before 2026-12-20 kept of a phone found to have run out:
// read no more, and taken off the device once.)
const RAN_OUT_KEY = "court3dBuildFirst";
type UpNote = { what: string; step?: number };
const upNoteOf = (kept: string): UpNote => {
	try {
		const v = JSON.parse(kept) as Partial<UpNote> | null;
		if (v && typeof v.what === "string") {
			return {
				what: v.what,
				step: typeof v.step === "number" ? v.step : undefined,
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
			logLine(
				`the page before went with a 3D picture up (${note.what}${note.step !== undefined ? `, detail step ${note.step + 1}` : ""})`,
			);
		}
	} catch {
		// (Nowhere to keep it.)
	}
};

// Whether this device builds a game whole first, and why - undefined: it
// plays at once.
export const buildFirstHere = (): string | undefined => {
	if (!coarseHere()) {
		return undefined;
	}
	lookForGone();
	return "every phone does";
};

// WHILE A 3D PICTURE IS UP ON A PHONE: the note kept (only while the page
// is visible - a page iOS lets go of in the background is not the 3D's
// doing). `what`: which picture, for the note (kept again at each step of
// detail taken).
let upNow = 0;
let upWhat = "";
let offStep: (() => void) | undefined;
const noteUp = () => {
	try {
		if (upNow > 0 && document.visibilityState === "visible") {
			const note: UpNote = { what: upWhat, step: detailAt().at };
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
		offStep = onDetailChange(noteUp);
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
			offStep?.();
			offStep = undefined;
			document.removeEventListener("visibilitychange", noteUp);
			window.removeEventListener("pagehide", leaving);
			window.removeEventListener("pageshow", noteUp);
		}
	};
};
