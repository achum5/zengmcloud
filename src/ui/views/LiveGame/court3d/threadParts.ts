import { mergeCourt, type Staged } from "./parts.ts";
import {
	leftIn,
	partsIn,
	strideAhead,
	stridesTo,
	type StridesAhead,
} from "./stageCourt.ts";
import { withStarts, type Starts } from "./starts.ts";

// THE GAME AS FAR AS IT IS STAGED, SAID TO A COURT ON A THREAD OF ITS OWN A
// PART AT A TIME. What the page has is the game so far, a new one each time a
// part comes in: said whole, all of it was copied across again with each part
// - and was another game to the court there, every man's strides and all it
// had worked out of the parts before gone with the last copy. So each part
// crosses once, as it came, and is put on the end of the game so far there as
// it is on the page (see parts.ts mergeCourt) - its strides after it, once
// they are in (see starts.ts), or none to be had: worked out there, a little
// between frames, as a page's own court does (see stageCourt.ts STRIDES
// AHEAD).
export type PartsSaid =
	// (`n`: which run of parts. `again`: the first of another - the game
	// staged afresh from where the page went on to, or another game.)
	| {
			t: "parts";
			n: number;
			again: boolean;
			staging: number | undefined;
			parts: readonly Staged[];
	  }
	// The `k`th part's.
	| { t: "strides"; n: number; k: number; s: Starts | undefined };

// THE PAGE'S SIDE: the game so far, each time there is more of it (none: a
// new game coming).
export const partsTeller = (send: (m: PartsSaid) => void) => {
	let told: readonly Staged[] = [];
	let n = 0;
	return (tl: Staged | undefined) => {
		const now = tl ? partsIn(tl) : [];
		const again =
			told.length === 0 ||
			now.length < told.length ||
			told.some((part, k) => now[k] !== part);
		const from = again ? 0 : told.length;
		told = now;
		if (!tl) {
			n += 1;
			return;
		}
		const parts = now.slice(from);
		if (parts.length === 0) {
			return;
		}
		if (again) {
			n += 1;
		}
		const run = n;
		send({ t: "parts", n: run, again, staging: tl.staging, parts });
		parts.forEach((part, i) => {
			void stridesTo(part)?.then((s) => {
				if (run === n) {
					send({ t: "strides", n: run, k: from + i, s });
				}
			});
		});
	};
};

// THE COURT'S SIDE: `more`, the game so far there.
export const partsHearer = (more: (sofar: Staged) => void) => {
	let n: number | undefined;
	let sofar: Staged | undefined;
	let parts: Staged[] = [];
	let left: StridesAhead[] = [];
	return (m: PartsSaid) => {
		if (m.t === "parts") {
			if (m.again) {
				n = m.n;
				sofar = undefined;
				parts = [];
				left = [];
			}
			if (m.n !== n) {
				return;
			}
			for (const part of m.parts) {
				parts.push(part);
				sofar = sofar ? mergeCourt(sofar, part) : part;
			}
			if (sofar) {
				sofar.staging = m.staging;
				leftIn(sofar, left);
				more(sofar);
			}
			return;
		}
		const part = m.n === n ? parts[m.k] : undefined;
		if (!part) {
			return;
		}
		if (m.s) {
			withStarts(part, m.s);
		} else {
			const into = left;
			strideAhead(
				() => into,
				part,
				() => {},
			);
		}
	};
};
