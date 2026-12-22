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

const FAMILY = '"Recap Condensed", "Arial Narrow", system-ui, sans-serif';
// Of the plate's height: the lettering's size (its capitals two thirds of
// it), the room either side of it, the trim.
const SIZE = 0.92;
const ROOM = 0.3;
const TRIM = 0.09;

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

// His tag, so many picture pixels high; none if he has no name (or there is
// nothing to paint on).
export const nameTag = (
	look: Pick<Look, "name" | "jerseyNumber" | "kit">,
	h: number,
): NameTag | undefined => {
	const name = look.name.trim().toUpperCase();
	if (name === "" || !canvasHere()) {
		return undefined;
	}
	const num = look.jerseyNumber ?? "";
	const { jersey, number, trim } = look.kit;
	const font = `700 ${Math.round(h * SIZE)}px ${FAMILY}`;
	const key = [name, num, jersey, number, trim, h].join("\n");
	const had = tags.get(key);
	// (Whether the font is in asked only till it is: the page looks through
	// all of its fonts for it, and this is asked every frame.)
	const inNow = had?.fontIn || fontIn(font, num + name);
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
