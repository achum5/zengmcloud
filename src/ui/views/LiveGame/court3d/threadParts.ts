import type { Staged } from "./parts.ts";
import {
	handedOver,
	isLight,
	partsIn,
	stridesLeft,
	wholeOf,
} from "./stageCourt.ts";

// THE GAME AS FAR AS IT IS STAGED, SAID TO A COURT ON A THREAD OF ITS OWN A
// PART AT A TIME. What the page has is the game so far, a new one each time a
// part comes in: said whole, all of it was copied across again with each part
// - and was another game to the court there, every man's strides and all it
// had worked out of the parts before gone with the last copy. So each part
// crosses once, its men's strides with it (see starts.ts), and is put on the
// end of the game so far there as it is on the page (see parts.ts mergeCourt)
// - or without them, none to be had from its builder: worked out there, a
// little between frames, as a page's own court does (see stageCourt.ts STRIDES
// AHEAD).
export type PartsSaid = {
	t: "parts";
	// (The first of another run of them - the game staged afresh from where the
	// page went on to, or another game.)
	again: boolean;
	staging: number | undefined;
	parts: readonly Staged[];
	// (Which of these came without their strides.)
	left: readonly number[];
};

// THE PAGE'S SIDE: the game so far, each time there is more of it (none: a
// new game coming). (The court's is apart, in partsHeard.ts: it has all of how
// the players move with it, which the page has no use for.)
export const partsTeller = (send: (m: PartsSaid) => void) => {
	let told: readonly Staged[] = [];
	const tell = (tl: Staged | undefined) => {
		const now = tl ? partsIn(tl) : [];
		const again =
			told.length === 0 ||
			now.length < told.length ||
			told.some((part, k) => now[k] !== part);
		const parts = now.slice(again ? 0 : told.length);
		// (Said to another court's thread before this one's: see stageCourt.ts's
		// handedOver.)
		if (tl && parts.some(isLight)) {
			void wholeOf(tl).then(
				(whole) => {
					if (whole) {
						tell(whole);
					}
				},
				() => undefined,
			);
			return;
		}
		told = now;
		if (tl && parts.length > 0) {
			send({
				t: "parts",
				again,
				staging: tl.staging,
				parts,
				left: parts.flatMap((part, k) => (stridesLeft(part) ? [k] : [])),
			});
			void handedOver(tl);
		}
	};
	return tell;
};
