import { detailAt, onDetailChange } from "./detail.ts";
import { coarseHere } from "./here.ts";
import { logLine } from "./runLog.ts";

// A PHONE BUILDS ENOUGH OF A GAME TO START ON BEFORE ITS 3D COMES UP. The
// two heaviest things a 3D game does are its picture made ready on the page
// and the builder staging the game (see stageCourt.ts), and at the same
// moment they were what an iPhone 15 let go of the page over, about a second
// after its builder began (Ben's logs, 12-18). So on a phone one follows the
// other: first the part the page is on, nothing of the 3D on the page (see
// Court3D's useBuiltFirst, stageCourt.ts stageFirst); then the picture made
// ready, no builder up; then the rest of the game, one builder beside the
// picture, its men's heads with depth waiting till it is done (faces.ts).
//
// (The whole game was built first from 2026-12-20 to 12-22, the builder
// then 300-400 MB of the tab: half a minute and more from the tap to the
// picture on Alex's iPhone. A builder holds far less since. Measured at an
// iPhone's size (WebKit, tools/court3d-memory/budget.ts gate, 12-22): the
// tab 1,460 MB at most with the rest built beside the picture, 1,443 with
// the game built whole first, the line 1,780 - the picture up 22 s after
// the tap, not 92, in a box several times slower than a phone.)
//
// Every phone, every game: nothing learned from a bad moment kept (Alex,
// 2026-12-20). A computer plays at once, as ever.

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

// Whether this device builds enough of a game first, and why - undefined:
// its 3D comes up at once.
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
