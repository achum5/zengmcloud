// THE DEVICE AS THE COURT HAS IT: how many of the screen's pixels to each of
// the page's (CSS px), whether it is pointed at by a finger, the build of
// the app it is on. On the page, read off the page as they are wanted; on
// a thread of its own (the court in a worker - see courtThread.ts), where
// there is no page to read them off, as the page told it them (see
// tellHere) - before anything of the court is loaded there, as some of it
// goes by them from the moment it is (see sprite.ts MAX_K).

export type Here = {
	dpr: number;
	coarse: boolean;
	build: string;
	// One of several games up side by side, on a thread of its own: a small
	// picture (see detail.ts BESIDE_STEPS, pace.ts).
	beside?: boolean;
};

let told: Here | undefined;

// The page's word on them, on a thread of its own (the screen's pixels
// again whenever they change - see courtEnd.ts, the controls).
export const tellHere = (here: Partial<Here>) => {
	told = { ...(told ?? hereNow()), ...here };
};

// (Whether it is pointed at by a finger: asked of the page once, and told if
// it changes - not asked again each time, several times a frame, the page
// working it out anew.)
let finger:
	| { of: typeof matchMedia; query: MediaQueryList; is: boolean }
	| undefined;
const fingerNow = (): boolean => {
	if (typeof matchMedia === "undefined") {
		return false;
	}
	if (finger?.of !== matchMedia) {
		const query = matchMedia("(pointer: coarse)");
		const now = { of: matchMedia, query, is: query.matches };
		query.addEventListener?.("change", () => {
			now.is = query.matches;
		});
		finger = now;
	}
	return finger.is;
};

// Read off the page.
const hereNow = (): Here => ({
	dpr: typeof devicePixelRatio === "number" ? devicePixelRatio : 1,
	coarse: fingerNow(),
	build: (globalThis as { bbgmVersion?: string }).bbgmVersion ?? "?",
});

// The page's own (for the court on its own thread to be told).
export const pageHere = (): Here => hereNow();

// The screen's pixels to each of the page's (CSS px).
export const dprHere = (): number => {
	if (told) {
		return told.dpr;
	}
	return typeof devicePixelRatio === "number" ? devicePixelRatio || 1 : 1;
};

// Pointed at by a finger (a phone, a tablet).
export const coarseHere = (): boolean => (told ? told.coarse : fingerNow());

// One of several games up, on a thread of its own.
export const besideHere = (): boolean => told?.beside ?? false;

// This build (see tools/build/generateVersionNumber.ts).
export const buildHere = (): string =>
	told?.build ?? (globalThis as { bbgmVersion?: string }).bbgmVersion ?? "?";

// A module worker sees its script's URL, not the game's. Capture the
// same preview selection as the page before either loads a cached bowl.
export const previewBarn = typeof location !== "undefined" &&
	new URLSearchParams(location.search).get("barnDeck") === "1";

// One of the app's own workers' scripts, as this build has it (see
// tools/lib/rolldownConfig.ts).
export const workerScript = (name: string): string => {
	const script = __NODE_ENV === "production"
		? `/gen/${name}-${buildHere()}.js`
		: `/gen/${name}.js`;
	return name === "court" && previewBarn ? `${script}?barnDeck=1` : script;
};
