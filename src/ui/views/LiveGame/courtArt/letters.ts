import type { CourtLettering } from "../../../../common/courtArt.ts";
import { LETTERS } from "./letters.data.ts";

type Font = Record<string, [number, string]>;

// (Written small after the first letter of each word: a script or a
// blackletter in capitals can't be read.)
const SMALL = new Set<CourtLettering>(["script", "blackletter"]);
// How far apart its letters stand, of a capital's height.
const TRACKING: Partial<Record<CourtLettering, number>> = {
	script: -0.01,
	blackletter: 0.02,
	tall: 0.09,
	comic: 0.06,
	roman: 0.08,
	deco: 0.08,
	tech: 0.1,
};

// Text as an outline, its middle at 0, 0: so high (feet, a capital's), and
// no wider than so much - squeezed a little first, then made smaller.
// Nothing if the font has not every letter of it.
export const letterPath = (
	lettering: CourtLettering,
	text: string,
	high: number,
	widest: number,
):
	| {
			scale: [number, number];
			at: [number, number][];
			parts: string[];
			w: number;
			h: number;
	  }
	| undefined => {
	const font = (LETTERS as Record<string, Font>)[lettering];
	if (!font) {
		return undefined;
	}
	const said = SMALL.has(lettering)
		? text.toLowerCase().replace(/(^|[^'a-z])[a-z]/g, (c) => c.toUpperCase())
		: text.toUpperCase();
	const parts: string[] = [];
	const at: [number, number][] = [];
	const space = (TRACKING[lettering] ?? 0.05) * 100;
	let x = 0;
	for (const c of said) {
		if (c === " ") {
			x += 38;
			continue;
		}
		const glyph = font[c];
		if (!glyph) {
			return undefined;
		}
		parts.push(glyph[1]);
		at.push([x, 0]);
		x += glyph[0] + space;
	}
	const wide = x - space;
	if (wide <= 0) {
		return undefined;
	}
	// (Room left under it for the tails of its small letters.)
	const small = SMALL.has(lettering);
	let sy = (high / 100) * (small ? 0.9 : 1);
	let sx = sy;
	if (wide * sx > widest) {
		sx = widest / wide;
		// (No letter squeezed past four fifths of its own width.)
		sy = Math.min(sy, sx / 0.8);
	}
	return {
		scale: [sx, sy],
		at: at.map(([a]) => [a - wide / 2, small ? 40 : 50]),
		parts,
		w: wide * sx,
		h: sy * 100,
	};
};
