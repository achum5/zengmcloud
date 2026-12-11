import { cardPixelsMost } from "../resolution.ts";

// PICTURES ON THE CARD NO FINER THAN ANY FRAME IT DRAWS. A picture seen at
// most across the whole of the frame wants no more of its pixels across
// than the frame has: on a phone, frames of 0.8 million pixels at the most
// (see resolution.ts cardPixelsMost) - some 1,200 across, at a broadcast's
// shape - and pictures of 2,048 across made for a laptop's frames, the
// crowd's, the building's light, the people in the seats on the floor,
// sent its card as they were: four times the pixels it could ever show, and
// a phone's browser counts what its card keeps against what the page may
// have. (Alex's friend's iPhone 15, 2026-12-10: 300 MB on the card a game
// in, and the page closed by the phone as the game came on, game after
// game.) So those are made smaller as they go onto the card - and as they
// are first made, where they are made there (see bowlGl.ts BAKE_SCALE).
const WIDEST = 16 / 9;
let most: number | undefined;
// The most pixels across a picture is sent the card with, here.
export const pictureMost = (): number => {
	if (most === undefined) {
		const touch =
			typeof matchMedia !== "undefined" &&
			matchMedia("(pointer: coarse)").matches;
		most = Math.ceil(Math.sqrt(cardPixelsMost(touch) * WIDEST));
	}
	return most;
};
// (For a test: as a phone, or as it is - undefined.)
export const pictureMostIs = (px: number | undefined) => {
	most = px;
};

export type CardPic = HTMLCanvasElement | HTMLImageElement | ImageBitmap;
const sizeOf = (src: CardPic) =>
	src instanceof HTMLImageElement
		? { w: src.naturalWidth, h: src.naturalHeight }
		: { w: src.width, h: src.height };
// How much smaller a picture of w x h is sent: 1, as it is.
export const pictureScale = (w: number, h: number): number =>
	Math.min(1, pictureMost() / Math.max(w, h, 1));

// A picture sent the card (`send` given what to send: the picture, or a
// smaller copy of it, let go of again as soon as it is sent).
export const sendSized = (src: CardPic, send: (pic: CardPic) => void) => {
	const { w, h } = sizeOf(src);
	const s = pictureScale(w, h);
	const c =
		s < 1 && typeof document !== "undefined"
			? document.createElement("canvas")
			: undefined;
	const ctx = c?.getContext("2d");
	if (!c || !ctx) {
		send(src);
		return;
	}
	c.width = Math.max(1, Math.round(w * s));
	c.height = Math.max(1, Math.round(h * s));
	ctx.imageSmoothingEnabled = true;
	ctx.imageSmoothingQuality = "high";
	ctx.drawImage(src, 0, 0, c.width, c.height);
	send(c);
	c.width = 0;
	c.height = 0;
};
