import type { CardPiece } from "./cardTemplate.ts";

// WHERE A PLAYER'S HEAD CAN BE ON A CARD. A card never prints over a head:
// not over the tallest hair, not over the longest beard. This file says where
// a head can reach inside a picture piece, so the designs can be checked
// against it (cardTemplate.test.ts) and laid out around it.

// The face drawing is 2 wide and 3 tall. A picture piece draws it `zoom`
// times its own width, across the middle of its box, standing on the box's
// bottom edge (lowered by `padding`, raised by `lift`).
export const pictureBox = (piece: CardPiece) => {
	const w = piece.w * (piece.zoom ?? 1);
	const h = w * 1.5;
	return {
		x: piece.x + (piece.w - w) / 2,
		y: piece.y + piece.h + (piece.padding ?? 0) - (piece.lift ?? 0) - h,
		w,
		h,
	};
};

// How far left and right a head reaches in each of 40 rows down the face
// drawing, as fractions of its width: every hair, beard, head, ear, pair of
// glasses and headband faces.js has, on thin faces and fat ones, laid one
// over the other, and the same on both sides, since hair is worn either way
// round (tools/cards/head-reach.mjs measures it). Down to the chin the
// women's hair counts too; under it only what grows on a face does, since
// long hair there lies on the shoulders. The last row is the jersey.
export const HEAD_REACH: ([number, number] | undefined)[] = [
	[0.4, 0.6],
	[0.28, 0.72],
	[0.28, 0.72],
	[0.26, 0.74],
	[0.21, 0.79],
	[0.12, 0.88],
	[0.07, 0.93],
	[0.08, 0.92],
	[0.07, 0.93],
	[0.01, 0.99],
	[0, 1],
	[0.01, 0.99],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0, 1],
	[0.01, 0.99],
	[0.01, 0.99],
	[0, 1],
	[0.24, 0.76],
	[0.27, 0.73],
	[0.35, 0.65],
	[0.41, 0.59],
	[0.45, 0.55],
	undefined,
];

// Whether a head can reach the spot (x, y), in card units, of a card whose
// picture is `picture`.
export const headReaches = (picture: CardPiece, x: number, y: number) => {
	const box = pictureBox(picture);
	const row = Math.floor(((y - box.y) / box.h) * HEAD_REACH.length);
	const reach = HEAD_REACH[row];
	if (!reach) {
		return false;
	}
	const across = (x - box.x) / box.w;
	return across >= reach[0] && across <= reach[1];
};
