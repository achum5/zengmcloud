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
export const letGoOf = (img: HTMLImageElement) => {
	img.onload = null;
	img.onerror = null;
	img.removeAttribute("src");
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
const cardOnly = new WeakSet<HTMLCanvasElement>();
const sentAs = new WeakMap<HTMLCanvasElement, { w: number; h: number }>();
export const cardOnlyOnceSent = (c: HTMLCanvasElement) => {
	cardOnly.add(c);
};
// Sent to the card: its pixels let go of now, if it is one of those.
export const sentToCard = (c: HTMLCanvasElement) => {
	if (!cardOnly.has(c) || c.width === 0 || c.height === 0) {
		return;
	}
	sentAs.set(c, { w: c.width, h: c.height });
	c.width = 0;
	c.height = 0;
};
// AND THE CARD'S COPIES, LET GO OF WITH THEM: a picture the page is done
// with for good (a set of the people in the seats on the floor no longer
// drawn from - see arena.ts Courtside.using) let go of on each card that
// has it too. Kept by the card all game till 2026-12-07 - the page's own
// picture of it still held somewhere, the card's with it: 33 MB on the card
// never drawn from, and a phone's page over the browser's line for
// clearing up through all of its memory every time (Alex's iPhone log).
const onCards = new WeakMap<HTMLCanvasElement, (() => void)[]>();
// (A card's copy of it, and how that card lets go of it.)
export const onCard = (c: HTMLCanvasElement, drop: () => void) => {
	const drops = onCards.get(c);
	if (drops) {
		drops.push(drop);
	} else {
		onCards.set(c, [drop]);
	}
};
export const letGoOfCards = (c: HTMLCanvasElement) => {
	const drops = onCards.get(c);
	onCards.delete(c);
	for (const drop of drops ?? []) {
		drop();
	}
};
// Its size as it was painted, let go of or not.
export const paintedSize = (c: HTMLCanvasElement) =>
	sentAs.get(c) ?? { w: c.width, h: c.height };
// Whether it is there to draw from (not let go of, nor never painted).
export const drawable = (c: HTMLCanvasElement) => c.width > 0 && c.height > 0;
