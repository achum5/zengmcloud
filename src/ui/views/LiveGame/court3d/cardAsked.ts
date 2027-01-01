// WHAT IS ASKED OF THE CARD ON THIS DEVICE, and what became of it: of a file
// with nothing else in it, as the page asks too where it draws no man itself
// (the court on a thread of its own) and is to be without what does (see
// sculptGl.ts).

// What the browser was told (for whoever looks into a device that draws
// him wrong): "0" never, "1" whatever the card is.
// (A hand off the page has no storage of its own: it is told what the page
// was - see farm.ts.)
let told: string | null | undefined;
export const glTold = (v: string | null) => {
	told = v;
};
export const glAsked = (): string | null => {
	if (told !== undefined) {
		return told;
	}
	try {
		return globalThis.localStorage?.getItem("court3dGl") ?? null;
	} catch {
		return null;
	}
};
export const glForced = () => glAsked() === "1";

// What became of the card on this device, in a line (see broadcast's
// capture of it): in use, never there, or given up - and why - and how it
// timed against the page.
let says = () => "not tried";
export const cardSays = (f: () => string) => {
	says = f;
};
export const glReport = (): string => says();
