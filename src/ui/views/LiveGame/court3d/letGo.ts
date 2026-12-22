import type { PicCanvas, PicSource } from "./canvases.ts";
// PICTURES LET GO OF ONCE THEY ARE DONE WITH - sent to the card, or read
// into what is made from them - not kept all game. A phone's browser
// counts all the page holds as its memory, and past a quarter of the
// phone's memory it clears through ALL of the page's memory every other
// time it clears any: each a stop of the page's frames (see gpu/meter.ts,
// "through all of it"). A phone that had the page out of sight a while
// (letting go of pictures like these, as it does for a page out of sight)
// played on smooth after.

// A picture's pixels let go of now - not held till the picture itself is
// collected, which can be a long while.
export const letGoOf = (img: PicSource) => {
	if ("naturalWidth" in img) {
		img.onload = null;
		img.onerror = null;
		img.removeAttribute("src");
	} else if ("close" in img) {
		img.close();
	}
};

// Something let go of (`go`) once it has not been used for `ms` - each
// call of what this gives back is a use, putting it off. (Wanted again
// after, it is fetched again: from the browser's own store, as a rule.)
export const unusedFor = (ms: number, go: () => void): (() => void) => {
	let at = 0;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const check = () => {
		timer = undefined;
		const left = at + ms - performance.now();
		if (left > 0) {
			timer = setTimeout(check, left);
			return;
		}
		go();
	};
	return () => {
		at = performance.now();
		timer ??= setTimeout(check, ms);
	};
};

// How long a picture is kept after it was last wanted: past a building
// put up again (the crowd's faces in - see crowdFaces.ts) and the like,
// all near the start - never needed again in the middle of a game.
export const KEEP_MS = 60_000;

// PICTURES ONLY EVER DRAWN FROM THE CARD'S COPY: the page's own let go of
// once the card has it (see gpu/floor.ts) - the people in the seats on the
// floor, 26 MB of them on a phone, kept twice over all game. Wanted again
// where no card has them (the page's own drawing, a card lost), painted
// again (see arena.ts Courtside.again).
const cardOnly = new WeakSet<PicCanvas>();
const sentAs = new WeakMap<PicCanvas, { w: number; h: number }>();
export const cardOnlyOnceSent = (c: PicCanvas) => {
	cardOnly.add(c);
};
// Sent to the card: its pixels let go of now, if it is one of those.
export const sentToCard = (c: PicCanvas) => {
	if (!cardOnly.has(c) || c.width === 0 || c.height === 0) {
		return;
	}
	sentAs.set(c, { w: c.width, h: c.height });
	c.width = 0;
	c.height = 0;
};
// AND THOSE THAT CAN BE PAINTED AGAIN: a picture only ever drawn from the
// card's copy, with what paints it (`paint`: its size and its pixels, into
// the picture itself) - so nothing more has to be kept of it, and wanted
// again it is there again (see drawableNow). The boards round the floor and
// their shine in it, one of each for every message they show: 14 MB of a
// phone's page by the end of a game, each looked at by the page once.
const painters = new WeakMap<PicCanvas, () => void>();
export const paintedAgain = (c: PicCanvas, paint: () => void) => {
	painters.set(c, paint);
	cardOnlyOnceSent(c);
};
export const canPaintAgain = (c: PicCanvas) => painters.has(c);
// Whether it is there to draw from now: painted again, if it was let go of
// and can be.
export const drawableNow = (c: PicCanvas): boolean => {
	if (!drawable(c)) {
		painters.get(c)?.();
	}
	return drawable(c);
};
// Its pixels read by `read`, and let go of again after if they already were.
export const withPixels = (c: PicCanvas, read: () => void) => {
	const gone = !drawable(c);
	drawableNow(c);
	read();
	if (gone) {
		sentToCard(c);
	}
};
// AND THE CARD'S COPIES, LET GO OF WITH THEM: a picture the page is done
// with for good (a set of the people in the seats on the floor no longer
// drawn from - see arena.ts Courtside.using) let go of on each card that
// has it too. Kept by the card all game till 2026-12-07 - the page's own
// picture of it still held somewhere, the card's with it: 33 MB on the card
// never drawn from, and a phone's page over the browser's line for
// clearing up through all of its memory every time (Alex's iPhone log).
//
// Kept per card, and the cards only weakly: kept by the picture till
// 2026-12-09, a picture the page keeps for good (the rim's glint) held every
// closed card with it - its canvas, the crowd's 12 MB picture, all kept for
// it - one more for each game on the page (Alex's iPhone, a crash loading
// the next game).
const onCards = new WeakMap<
	WebGL2RenderingContext,
	WeakMap<PicCanvas, Map<object, () => void>>
>();
let cards: WeakRef<WebGL2RenderingContext>[] = [];
// (A card's copy of it, and how that card lets go of it: one for each part
// of the card's that keeps one - `by`.)
export const onCard = (
	gl: WebGL2RenderingContext,
	c: PicCanvas,
	drop: () => void,
	by: object = gl,
) => {
	let drops = onCards.get(gl);
	if (!drops) {
		drops = new WeakMap();
		onCards.set(gl, drops);
		cards = cards.filter((card) => card.deref());
		cards.push(new WeakRef(gl));
	}
	const its = drops.get(c);
	if (its) {
		its.set(by, drop);
	} else {
		drops.set(c, new Map([[by, drop]]));
	}
};
export const letGoOfCards = (c: PicCanvas) => {
	for (const card of cards) {
		const gl = card.deref();
		const drops = gl && onCards.get(gl);
		const its = drops?.get(c);
		if (its) {
			drops!.delete(c);
			for (const drop of its.values()) {
				drop();
			}
		}
	}
};
// A PICTURE DONE WITH, and whatever was made from it (its shine in the
// floor): the page's pixels, how to paint it again, the cards' copies.
const madeFrom = new WeakMap<PicCanvas, PicCanvas[]>();
export const isMadeFrom = (c: PicCanvas, from: PicCanvas) => {
	madeFrom.set(from, [...(madeFrom.get(from) ?? []), c]);
};
export const doneWithPicture = (c: PicCanvas) => {
	for (const made of madeFrom.get(c) ?? []) {
		doneWithPicture(made);
	}
	madeFrom.delete(c);
	letGoOfCards(c);
	painters.delete(c);
	c.width = 0;
	c.height = 0;
};
// Its size as it was painted, let go of or not.
export const paintedSize = (c: PicCanvas) =>
	sentAs.get(c) ?? { w: c.width, h: c.height };
// Whether it is there to draw from (not let go of, nor never painted).
export const drawable = (c: PicCanvas) => c.width > 0 && c.height > 0;
