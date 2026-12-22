// CLEARED UP SOONER, on an iPhone. Safari lets what a page or a worker is done
// with pile up till it holds some three times what it has a use for, then
// clears it all: a game's page 230 MB of its own up to 680, a builder's 70 up
// to 230 - and the two of them on top of each other, a part of the game built
// beside its picture, the tab at its very fullest (WebKit on the phone gate,
// tools/court3d-memory/budget.ts, 2026-12-22: 2,013 MB; 1,160 the moment
// after the page's own was cleared). Nothing asks it to clear up sooner - but
// it goes by how much is said to be held, and room set aside and never written
// to is said to be held and takes none: some of it held as it looks for what
// is new (it looks through all of it the next time, that much held), then let
// go of, and the next of it asked for.
const HELD_MB = 128;
const ASKED_MB = 48;
const setAside = (mb: number): ArrayBuffer => {
	const bytes = mb * 2 ** 20;
	return new (ArrayBuffer as new (
		bytes: number,
		o: { maxByteLength: number },
	) => ArrayBuffer)(bytes, { maxByteLength: bytes + 2 ** 16 });
};
// (Trials, this branch's only: which of them, set by the workflow.)
export const TIDY_BUILDER: string = "old";
export const TIDY_PAGE: string = "old";
const small = (n: number) => {
	for (let i = 0; i < n; i++) {
		setAside(4);
	}
};
const holding = () => {
	const h = setAside(HELD_MB);
	small(50);
	return h.byteLength;
};
export const clearUp = (how: string) => {
	if (how === "none") {
		return;
	}
	// (One that can grow: room for it kept, never written to - an older
	// Safari's others are filled with noughts.)
	if (!("resize" in ArrayBuffer.prototype)) {
		return;
	}
	try {
		if (how === "new") {
			if (holding() > 0) {
				small(50);
			}
			return;
		}
		const first = setAside(HELD_MB);
		const next = setAside(HELD_MB);
		// (The first held till the next is had.)
		if (first.byteLength === next.byteLength) {
			setAside(ASKED_MB);
			setAside(ASKED_MB);
		}
	} catch {
		// (No room for it.)
	}
};
