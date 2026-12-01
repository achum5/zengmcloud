// HOW FINE THE PICTURE IS.
//
// The court is drawn small and blown up without smoothing, each of its
// pixels a whole number of the screen's (see Court3D) - as fine as about
// ROWS of them top to bottom. A device that can't draw that many fast
// enough steps a size coarser, never to fewer than MIN_ROWS of them, and
// back finer once it has time to spare. (On past that to the next whole
// number of screen pixels - 234 rows on a picture 936 screen pixels tall -
// the players were blocks.)
//
// It is judged a few seconds at a time, on the typical frame of each
// stretch - not the odd long one - and changes only when two stretches in a
// row agree. Long frames come in bursts that say nothing of how fast the
// device draws: every man's new pose at a cut or a jump to the next key
// play, the teams coming out, the page busy elsewhere for a moment. Judged
// a frame at a time, a burst like that every few seconds stepped a picture
// drawn easily at 60 frames a second coarser and coarser, to the coarsest,
// for the rest of the game.

export const ROWS = 760;
const MIN_ROWS = 300;
// Settling in (faces loading, the first sprites drawn) before judging, and
// between steps.
const SETTLE_MS = 2500;
const MAX_CHANGES = 6;
// How long a stretch is judged over, and how many in a row must agree.
const STRETCH_MS = 3000;
const AGREE = 2;

export type Resolution = {
	// Steps coarser than the finest.
	coarser: number;
	// The time drawing a frame, smoothed (ms) - what Court3D goes by for
	// finer poses.
	drawMs?: number;
	// This stretch so far, frame by frame: the time since the last frame,
	// drawing it, and making new pictures of the players for it (ms).
	stretch: { from: number; frame: number[]; draw: number[]; sprite: number[] };
	// The stretches judged since the last change: too slow (1), time to
	// spare for a size finer (-1), or neither (0).
	said: number[];
	// When it last changed, and how many times it has.
	since: number;
	changes: number;
};

const freshStretch = (from: number): Resolution["stretch"] => ({
	from,
	frame: [],
	draw: [],
	sprite: [],
});

export const makeResolution = (now: number): Resolution => ({
	coarser: 0,
	stretch: freshStretch(now),
	said: [],
	since: now,
	changes: 0,
});

const bounds = (deviceRows: number) => {
	const finest = Math.max(1, Math.ceil(deviceRows / ROWS));
	return {
		finest,
		coarsest: Math.max(finest, Math.floor(deviceRows / MIN_ROWS)),
	};
};

// Screen pixels to one of the picture's, for a picture `deviceRows` screen
// pixels tall.
export const artFor = (deviceRows: number, res: Resolution): number => {
	const { finest, coarsest } = bounds(deviceRows);
	return Math.min(coarsest, finest + res.coarser);
};

// A frame drawn in under this (ms, typically) is not what keeps frames
// apart.
const SPARE_DRAW_MS = 6;
// Held to thirty frames a second, too slow once its frames come further
// apart than this (ms, typically - under about 27 a second) with this much
// of each spent drawing: a phone held to thirty, drawing its finest picture
// at 18 frames a second, stayed there, never a size coarser for it.
const HELD_SLOW_FRAME_MS = 37;
const HELD_SLOW_DRAW_MS = 16;

const median = (xs: number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	return s[s.length >> 1] ?? 0;
};

// A frame took `drawMs` to draw - `spriteMs` of it on new pictures of the
// players - and came `frameMs` after the last: true if the picture should
// now change size.
// (`fixed`: how much of making a player's new picture no coarser picture
// makes any quicker - posing a man drawn as one, all his points, however few
// pixels he comes to. Taken to be time a coarser picture would not win back,
// that much of the players' time is not counted against the picture: a
// phone drawing men as one went a size coarser, and coarser, its picture to
// blocks, hardly any quicker for it.)
// (`paceMs`: how far apart its frames are meant to come - a sixtieth of a
// second, or a thirtieth on a device held to that, see pace.ts. A frame
// every thirtieth of a second by choice is not a device falling behind: it
// is too slow only if it can't hold that, and it has time to spare if a
// frame leaves room in that. Read as falling behind, every device held to
// thirty went a size coarser - a phone's picture to blocks - and, its
// frames never again under a fiftieth of a second apart, stayed there.)
const FAST_MS = 1000 / 60;
export const adjust = (
	res: Resolution,
	deviceRows: number,
	frameMs: number,
	drawMs: number,
	now: number,
	spriteMs = 0,
	paceMs = FAST_MS,
	fixed = 0,
): boolean => {
	res.drawMs =
		res.drawMs === undefined ? drawMs : res.drawMs * 0.94 + drawMs * 0.06;
	if (now - res.since < SETTLE_MS || res.changes >= MAX_CHANGES) {
		res.stretch = freshStretch(now);
		return false;
	}
	const st = res.stretch;
	st.frame.push(frameMs);
	st.draw.push(drawMs);
	st.sprite.push(Math.min(spriteMs, drawMs));
	if (now - st.from < STRETCH_MS) {
		return false;
	}
	const frame = median(st.frame);
	const draw = median(st.draw);
	const sprite = Math.min(draw, median(st.sprite));
	res.stretch = freshStretch(now);
	const art = artFor(deviceRows, res);
	const { finest, coarsest } = bounds(deviceRows);
	const held = Math.max(1, paceMs / FAST_MS);
	let verdict = 0;
	const slowFrame = held > 1 ? HELD_SLOW_FRAME_MS : 26;
	const slowDraw = held > 1 ? HELD_SLOW_DRAW_MS : 12;
	if (frame > slowFrame && draw - sprite * fixed > slowDraw && art < coarsest) {
		// Under about 40 frames a second - and the picture the reason: if
		// drawing it is not what takes the time (something else on the page,
		// the browser cleaning up after itself), a coarser one would only look
		// worse, no faster.
		verdict = 1;
	} else if (
		art > finest &&
		// (On time - or late for no fault of the drawing, which takes next to
		// nothing: a screen that only refreshes thirty times a second.)
		(frame < 18.5 * held || draw < SPARE_DRAW_MS) &&
		// A size finer, the players' new pictures have that many more pixels
		// to them; the rest of the drawing - working out where everyone is,
		// handing the floor and the stands to the graphics card - hardly
		// changes.
		draw - sprite + sprite * (art / (art - 1)) ** 2 < (held > 1 ? 14 : 11)
	) {
		verdict = -1;
	}
	res.said.push(verdict);
	const last = res.said.slice(-AGREE);
	if (verdict === 0 || last.length < AGREE || last.some((v) => v !== verdict)) {
		return false;
	}
	res.coarser += verdict;
	res.since = now;
	res.changes += 1;
	res.said = [];
	res.drawMs = undefined;
	return true;
};

// THE CANVAS, SIZED TO THE PICTURE, any sport's: as fine as `res` has it,
// each of its pixels a whole number (`art`) of the screen's, for a picture
// laid on the page `size` (CSS px). And laid there that many screen pixels
// to each of its own exactly - not stretched to the box it is in, which is
// a fraction of a pixel off that (831.5 x 467.7, say): stretched, a column
// and a row of the picture came out a screen pixel narrower than the rest,
// a seam everything crawled across as the camera moved. (The sliver past
// the box's edge is cut off by it.) `laid`: the size it was last laid at.
// The picture's size (`fw` x `fh`), and how fine it is.
export const sizeCanvas = (
	canvas: HTMLCanvasElement,
	size: { w: number; h: number },
	res: Resolution,
	laid: { w: number; h: number },
): { art: number; dpr: number; fw: number; fh: number } => {
	const dpr = Math.min(3, window.devicePixelRatio || 1);
	const art = artFor(size.h * dpr, res);
	const fw = Math.ceil((size.w * dpr) / art);
	const fh = Math.ceil((size.h * dpr) / art);
	if (canvas.width !== fw || canvas.height !== fh) {
		canvas.width = fw;
		canvas.height = fh;
	}
	const cssW = (fw * art) / dpr;
	const cssH = (fh * art) / dpr;
	if (cssW !== laid.w || cssH !== laid.h) {
		laid.w = cssW;
		laid.h = cssH;
		canvas.style.width = `${cssW}px`;
		canvas.style.height = `${cssH}px`;
	}
	return { art, dpr, fw, fh };
};

// FINER POSES, any sport's: drawing a frame in under `onMs` (smoothed), at
// the finest picture and the fastest pace, there is time for the players'
// poses in finer steps (see sprite.ts); over OFF_MS, back to the usual ones
// - well before that costs a size - and not tried again for a while.
const FINE_OFF_MS = 11;
const FINE_RETRY_MS = 20_000;
// (Not given up over the first few seconds of them: every pose is new then,
// and drawn for the first time.)
const FINE_SETTLE_MS = 3000;
export type Fine = { onAt: number; offAt: number };
export const makeFine = (): Fine => ({ onAt: -Infinity, offAt: -Infinity });
export const fineNow = (
	fine: boolean,
	f: Fine,
	res: Resolution,
	fastest: boolean,
	now: number,
	onMs: number,
): boolean => {
	const spare = res.drawMs;
	if (res.coarser > 0 || spare === undefined || !fastest) {
		return false;
	}
	if (!fine && spare < onMs && now - f.offAt > FINE_RETRY_MS) {
		f.onAt = now;
		return true;
	}
	if (fine && spare > FINE_OFF_MS && now - f.onAt > FINE_SETTLE_MS) {
		f.offAt = now;
		return false;
	}
	return fine;
};

// THE PICTURE ON THE GRAPHICS CARD: not pixel art blown up in blocks, but as
// fine as the screen itself - each of the screen's pixels one of the
// picture's, its edges smoothed by the card (see gpu/scene.ts antialias) -
// where the card draws that many in time. Not, past this many pixels in
// all, at first (a phone's whole screen at 3x, 1506 x 1131 laid on its
// side, is 1.7 million): drawn a size coarser and laid on the page
// smoothly, the edges still smooth, not blocks. A size coarser again when
// the card is what keeps frames apart; back finer when it isn't, never
// finer than a size it was too slow at.
export const CARD_SCALES = [1, 0.85, 0.72, 0.6, 0.5, 0.42, 0.35] as const;
const CARD_BUDGET = 2.6e6;
const CARD_BUDGET_TOUCH = 0.8e6;
// (Frames further apart than this - ms, typically - and the page's own work
// on each this much under that: the card, not the page, keeps them apart.
// On time, this close.)
const CARD_SLOW_MS = 19.5;
const CARD_IDLE_MS = 4;
const CARD_ON_TIME_MS = 17.6;

export type CardRes = {
	// Its size: of CARD_SCALES (-1: not yet picked, for this device - see
	// cardTop); the finest it may be made (once too slow there, no finer).
	level: number;
	top: number;
	// The screen pixels it is picked for (the picture made full size, or the
	// phone turned: picked again).
	px: number;
	// This stretch so far, frame by frame: the time since the last frame,
	// and the page's own work on it (ms).
	stretch: { from: number; frame: number[]; work: number[] };
	said: number[];
	since: number;
	changes: number;
	// The size it was just made finer to (and when), till it holds there.
	tried?: number;
};

export const makeCardRes = (now: number): CardRes => ({
	level: -1,
	top: 0,
	px: 0,
	stretch: { from: now, frame: [], work: [] },
	said: [],
	since: now,
	changes: 0,
});

// The finest size for a picture of `px` screen pixels in all.
export const cardTop = (px: number, touch: boolean): number => {
	const budget = touch ? CARD_BUDGET_TOUCH : CARD_BUDGET;
	const at = CARD_SCALES.findIndex((s) => px * s * s <= budget);
	return at < 0 ? CARD_SCALES.length - 1 : at;
};

// A frame came `frameMs` after the last, the page's own work on it `workMs`
// (all of it: worked out ahead and in the frame): true if the picture
// should now change size.
export const adjustCard = (
	res: CardRes,
	frameMs: number,
	workMs: number,
	now: number,
): boolean => {
	if (
		res.level < 0 ||
		now - res.since < SETTLE_MS ||
		res.changes >= MAX_CHANGES
	) {
		res.stretch = { from: now, frame: [], work: [] };
		return false;
	}
	const st = res.stretch;
	st.frame.push(frameMs);
	st.work.push(workMs);
	if (now - st.from < STRETCH_MS) {
		return false;
	}
	const frame = median(st.frame);
	const work = median(st.work);
	res.stretch = { from: now, frame: [], work: [] };
	let verdict = 0;
	if (
		frame > CARD_SLOW_MS &&
		work < frame - CARD_IDLE_MS &&
		res.level < CARD_SCALES.length - 1
	) {
		verdict = 1;
	} else if (frame < CARD_ON_TIME_MS && res.level > res.top) {
		verdict = -1;
	}
	// (Made finer, and too slow at it: never that fine again. Holding it:
	// fine.)
	if (verdict !== 1 && frame < CARD_ON_TIME_MS) {
		res.tried = undefined;
	}
	if (verdict === 1 && res.tried === res.level) {
		res.top = res.level + 1;
		res.tried = undefined;
		verdict = 2;
	}
	res.said.push(Math.sign(verdict));
	const last = res.said.slice(-AGREE);
	if (
		verdict === 0 ||
		(verdict !== 2 && (last.length < AGREE || last.some((v) => v !== verdict)))
	) {
		return false;
	}
	const step = Math.sign(verdict);
	res.level += step;
	res.tried = step < 0 ? res.level : undefined;
	res.since = now;
	res.changes += 1;
	res.said = [];
	return true;
};

// THE CARD'S CANVAS, SIZED TO ITS PICTURE: `res`'s size of the screen's
// pixels, laid over the whole box (`size`, CSS px) and smoothed to it -
// as `sizeCanvas` has it otherwise: `art` the screen's pixels to each of
// its own (a fraction, now).
export const sizeCard = (
	canvas: HTMLCanvasElement,
	size: { w: number; h: number },
	res: CardRes,
	laid: { w: number; h: number },
	touch: boolean,
): { art: number; dpr: number; fw: number; fh: number } => {
	const dpr = Math.min(3, window.devicePixelRatio || 1);
	const px = size.w * dpr * size.h * dpr;
	if (res.level < 0 || Math.abs(px - res.px) > res.px * 0.1) {
		res.px = px;
		res.level = cardTop(px, touch);
		res.top = 0;
		res.tried = undefined;
		res.said = [];
	}
	const scale = CARD_SCALES[res.level]!;
	const fw = Math.max(1, Math.round(size.w * dpr * scale));
	const fh = Math.max(1, Math.round(size.h * dpr * scale));
	if (canvas.width !== fw || canvas.height !== fh) {
		canvas.width = fw;
		canvas.height = fh;
	}
	if (size.w !== laid.w || size.h !== laid.h) {
		laid.w = size.w;
		laid.h = size.h;
		canvas.style.width = `${size.w}px`;
		canvas.style.height = `${size.h}px`;
	}
	return { art: 1 / scale, dpr, fw, fh };
};
