import type { PicPen } from "./canvases.ts";

// LETTERS OF ROUND BULBS, five across and seven down, square at their corners:
// what the message boards of the 1960s to the 1990s spelled words in. (A row a
// digit, 32 to a row's five bulbs, the left one 16.)
const LETTERS: Record<string, readonly number[]> = {
	A: [31, 17, 17, 31, 17, 17, 17],
	B: [30, 17, 17, 30, 17, 17, 30],
	C: [31, 16, 16, 16, 16, 16, 31],
	D: [30, 17, 17, 17, 17, 17, 30],
	E: [31, 16, 16, 30, 16, 16, 31],
	F: [31, 16, 16, 30, 16, 16, 16],
	G: [31, 16, 16, 23, 17, 17, 31],
	H: [17, 17, 17, 31, 17, 17, 17],
	I: [4, 4, 4, 4, 4, 4, 4],
	J: [1, 1, 1, 1, 17, 17, 31],
	K: [17, 18, 20, 24, 20, 18, 17],
	L: [16, 16, 16, 16, 16, 16, 31],
	M: [17, 27, 21, 21, 17, 17, 17],
	N: [17, 25, 25, 21, 19, 19, 17],
	O: [31, 17, 17, 17, 17, 17, 31],
	P: [31, 17, 17, 31, 16, 16, 16],
	Q: [31, 17, 17, 17, 21, 19, 31],
	R: [31, 17, 17, 31, 20, 18, 17],
	S: [31, 16, 16, 31, 1, 1, 31],
	T: [31, 4, 4, 4, 4, 4, 4],
	U: [17, 17, 17, 17, 17, 17, 31],
	V: [17, 17, 17, 17, 17, 10, 4],
	W: [17, 17, 17, 21, 21, 27, 17],
	X: [17, 17, 10, 4, 10, 17, 17],
	Y: [17, 17, 10, 4, 4, 4, 4],
	Z: [31, 1, 2, 4, 8, 16, 31],
	"0": [31, 17, 17, 17, 17, 17, 31],
	"1": [4, 12, 4, 4, 4, 4, 4],
	"2": [31, 1, 1, 31, 16, 16, 31],
	"3": [31, 1, 1, 15, 1, 1, 31],
	"4": [17, 17, 17, 31, 1, 1, 1],
	"5": [31, 16, 16, 31, 1, 1, 31],
	"6": [31, 16, 16, 31, 17, 17, 31],
	"7": [31, 1, 1, 1, 1, 1, 1],
	"8": [31, 17, 17, 31, 17, 17, 31],
	"9": [31, 17, 17, 31, 1, 1, 31],
	"-": [0, 0, 0, 14, 0, 0, 0],
	".": [0, 0, 0, 0, 0, 0, 4],
	"'": [4, 4, 0, 0, 0, 0, 0],
	"&": [12, 18, 20, 8, 21, 18, 13],
};
// So many bulbs a letter, the dark one after it among them.
export const DOT_WIDE = 6;

// A line of them, its bulbs `step` px apart, its middle at x (any sign it has
// none for left dark; accents off its letters).
export const drawDots = (
	ctx: PicPen,
	text: string,
	x: number,
	top: number,
	step: number,
	color: string,
) => {
	const signs = [...text.normalize("NFD").replace(/\p{M}/gu, "").toUpperCase()];
	const x0 = x - ((signs.length * DOT_WIDE - 1) * step) / 2;
	ctx.fillStyle = color;
	for (const [i, sign] of signs.entries()) {
		for (const [row, bits] of (LETTERS[sign] ?? []).entries()) {
			for (let col = 0; col < 5; col++) {
				if (bits & (16 >> col)) {
					ctx.beginPath();
					ctx.arc(
						x0 + (i * DOT_WIDE + col + 0.5) * step,
						top + (row + 0.5) * step,
						step * 0.54,
						0,
						2 * Math.PI,
					);
					ctx.fill();
				}
			}
		}
	}
};
// As big as they come in so much room.
export const dotStep = (text: string, wide: number, most: number) =>
	Math.min(most, wide / Math.max(1, text.length * DOT_WIDE - 1));

// Words on two lines of at most `long` letters each: the first as full as it
// goes, the rest under it (cut off where it is still too long).
export const twoLines = (text: string, long: number): [string, string] => {
	const lines: [string, string] = ["", ""];
	let at = 0;
	for (const word of text.split(/\s+/)) {
		const next = lines[at] ? `${lines[at]} ${word}` : word;
		if (at === 0 && next.length > long) {
			at = 1;
			lines[1] = word;
		} else {
			lines[at] = next;
		}
	}
	return [lines[0].slice(0, long), lines[1].slice(0, long).trimEnd()];
};
