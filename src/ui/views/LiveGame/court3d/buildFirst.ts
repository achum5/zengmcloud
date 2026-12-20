import { detailAt, detailPageGone, onDetailChange } from "./detail.ts";
import { coarseHere } from "./here.ts";
import { onMemoryShort } from "./memory.ts";
import { logLine } from "./runLog.ts";

// A PHONE THAT RAN OUT BUILDS EACH GAME WHOLE BEFORE ITS 3D COMES UP. The
// two heaviest things a 3D game does are its picture on the page and the
// builder staging the game beside it (see stageCourt.ts): measured at an
// iPhone's size (WebKit, 12-20), the builder is 300-400 MB of the tab
// whenever it is up, more than anything left of the page to cut - and an
// iPhone 15 let go of the page about a second after its builder began, the
// picture up (Ben's logs, 12-18). Phones with room for both play at once,
// as ever; a phone found to have none - its page gone in a 3D game, or the
// 3D short of memory on it - builds the game first, nothing of the 3D on
// the page meanwhile, then plays it with no builder beside it (see
// Court3D's BuildingFirst, stageCourt.ts stageFirst). Remembered on the
// device for RAN_OUT_KEPT_MS from the last time.
//
// (EVERY_PHONE: every phone does, found short or not.)
const EVERY_PHONE = false;
const KEY = "court3dBuildFirst";
const RAN_OUT_KEPT_MS = 30 * 24 * 60 * 60_000;
type RanOut = { at: number; why: string };

const read = (): RanOut | undefined => {
	try {
		const v = JSON.parse(localStorage.getItem(KEY) ?? "null") as unknown;
		if (
			v &&
			typeof v === "object" &&
			typeof (v as RanOut).at === "number" &&
			typeof (v as RanOut).why === "string"
		) {
			return v as RanOut;
		}
	} catch {
		// (Nothing kept, or nowhere to keep it.)
	}
	return undefined;
};

const ranOut = (why: string) => {
	if (!coarseHere()) {
		return;
	}
	const was = read();
	try {
		localStorage.setItem(KEY, JSON.stringify({ at: Date.now(), why }));
	} catch {
		// (Kept nowhere: found again next time.)
	}
	if (!was || Date.now() - was.at >= RAN_OUT_KEPT_MS) {
		logLine(
			`this phone builds each game whole before its 3D from now on: ${why}`,
		);
	}
};

// THE PAGE GONE IN A 3D GAME: a 3D picture up on it, the page visible, and
// the page not left, hidden or loaded again - iOS let go of it for its
// memory. Told by a note kept on the device while a picture is up (UP_KEY),
// found still there by the page that comes up after - with the step of
// detail it was drawn at then, too much for this phone's memory (see
// detail.ts).
const UP_KEY = "court3dUp";
type UpNote = { what: string; step: number };
const upNoteOf = (kept: string): UpNote | undefined => {
	try {
		const v = JSON.parse(kept) as Partial<UpNote> | null;
		if (v && typeof v.what === "string" && typeof v.step === "number") {
			return { what: v.what, step: v.step };
		}
	} catch {
		// (A note from before the step was kept: what it was, alone.)
	}
	return undefined;
};
let looked = false;
const lookForGone = () => {
	if (looked) {
		return;
	}
	looked = true;
	try {
		const up = localStorage.getItem(UP_KEY);
		if (up !== null) {
			localStorage.removeItem(UP_KEY);
			const note = upNoteOf(up);
			ranOut(`the page went with a 3D picture up (${note?.what ?? up})`);
			if (note) {
				detailPageGone(note.step);
			}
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
	if (EVERY_PHONE) {
		return "every phone does";
	}
	const r = read();
	if (!r || Date.now() - r.at >= RAN_OUT_KEPT_MS) {
		return undefined;
	}
	return `this phone ran out ${new Date(r.at).toISOString().slice(0, 16)}Z: ${r.why}`;
};

// WHILE A 3D PICTURE IS UP ON A PHONE: the note kept (only while the page
// is visible - a page iOS lets go of in the background is not the 3D's
// doing), and the 3D found short of memory remembered. `what`: which
// picture, for the note (kept again at each step of detail taken).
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
export const watchRanOut = (what: string): (() => void) => {
	if (!coarseHere() || typeof document === "undefined") {
		return () => {};
	}
	lookForGone();
	upNow += 1;
	upWhat = what;
	noteUp();
	const offShort = onMemoryShort(() => {
		ranOut("the 3D short of memory");
	});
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
		offShort();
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
