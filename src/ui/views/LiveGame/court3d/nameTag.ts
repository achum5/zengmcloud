import {
	canvasHere,
	fontsHere,
	type PicCanvas,
	pen2d,
	workCanvas,
} from "./canvases.ts";
import type { Look } from "./figure.ts";

// WHO HAS THE BALL, NAMED UNDER HIS FEET as a broadcast names him: his
// number on his team's color, his name in the condensed bold of TV graphics
// on a dark plate, the team's trim along its foot. Painted once each, the
// size it is seen at, and laid on the picture as it is - one small picture
// sent to the card the first time he has the ball, not a square for each
// speck of each letter every frame.

const NEXT = '"Arial Narrow", system-ui, sans-serif';
const FAMILY = `"Recap Condensed", ${NEXT}`;
// Of the plate's height: the lettering's size (its capitals two thirds of
// it), the room either side of it, the trim.
const SIZE = 0.92;
const ROOM = 0.3;
const TRIM = 0.09;

// HOW BIG IT IS: a share of the picture's width, like the score bug, over
// what it takes to be read at all (CSS pixels, its height) - so it grows with
// the picture, and on a phone, or one of several games up at once, it takes
// up more of it.
const LEAST = 12;
const SHARE = 0.01;
// What its parts and the room round it are measured in, to its height.
const UNITS = 13;

// One of its units, in picture pixels: for a picture so many of them across,
// so many of them to a CSS pixel. (Never fewer than it takes to letter it,
// on a picture drawn coarse.)
export const tagScale = (viewW: number, cssPx: number): number =>
	Math.max(1, (LEAST * cssPx + SHARE * viewW) / UNITS);

export type NameTag = {
	pic: PicCanvas;
	w: number;
	h: number;
	// Lettered in the font it is meant to be in (see fontIn).
	fontIn: boolean;
};

// (As many as the men a few trips take in; the one longest unused let go.)
const KEPT = 12;
const tags = new Map<string, NameTag>();

// Whether the lettering's font is in for these words - asked for if not (the
// tag in the next font meanwhile, and painted again once it is).
const fontIn = (font: string, words: string): boolean => {
	const fonts = fontsHere();
	if (!fonts || fonts.check(font, words)) {
		return true;
	}
	fonts.load(font, words).catch(() => {});
	return false;
};

// His tag, at this scale (see tagScale); none if he has no name (or there is
// nothing to paint on).
export const nameTag = (
	look: Pick<Look, "name" | "jerseyNumber" | "kit">,
	scale: number,
): NameTag | undefined => {
	const h = Math.round(UNITS * scale);
	const name = look.name.trim().toUpperCase();
	if (name === "" || !canvasHere()) {
		return undefined;
	}
	const num = look.jerseyNumber ?? "";
	const { jersey, number, trim } = look.kit;
	const size = `700 ${Math.round(h * SIZE)}px`;
	const full = `${size} ${FAMILY}`;
	const key = [name, num, jersey, number, trim, h].join("\n");
	const had = tags.get(key);
	// (Whether the font is in asked only till it is: the page looks through
	// all of its fonts for it, and this is asked every frame.)
	const inNow = had?.fontIn || fontIn(full, num + name);
	if (had?.fontIn === inNow) {
		// (The last used last.)
		tags.delete(key);
		tags.set(key, had);
		return had;
	}
	// (In plain memory: a little picture, sent to the card once.)
	const pic = workCanvas(1, 1);
	const pen = pen2d(pic, { willReadFrequently: true });
	if (!pen) {
		return undefined;
	}
	// (Not in yet: not named - see pictureFonts.ts lettersWith.)
	const font = inNow ? full : `${size} ${NEXT}`;
	pen.font = font;
	const room = Math.round(h * ROOM);
	const nw = num ? Math.ceil(pen.measureText(num).width) + 2 * room : 0;
	const w = nw + Math.ceil(pen.measureText(name).width) + 2 * room;
	pic.width = w;
	pic.height = h;
	pen.fillStyle = "rgba(10, 10, 14, 0.86)";
	pen.fillRect(nw, 0, w - nw, h);
	pen.fillStyle = jersey;
	pen.fillRect(0, 0, nw, h);
	const line = Math.max(1, Math.round(h * TRIM));
	pen.fillStyle = trim;
	pen.fillRect(0, h - line, w, line);
	// (Sized, a canvas forgets its font.)
	pen.font = font;
	pen.textBaseline = "alphabetic";
	const caps = pen.measureText("H").actualBoundingBoxAscent;
	const foot = Math.round((h - line + caps) / 2);
	pen.fillStyle = number;
	pen.fillText(num, room, foot);
	pen.fillStyle = "#ffffff";
	pen.fillText(name, nw + room, foot);
	const tag = { pic, w, h, fontIn: inNow };
	tags.set(key, tag);
	for (const old of tags.keys()) {
		if (tags.size <= KEPT) {
			break;
		}
		tags.delete(old);
	}
	return tag;
};
