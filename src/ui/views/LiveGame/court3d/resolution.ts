import { detailNow, detailTop } from "./detail.ts";
import { besideHere, dprHere } from "./here.ts";
import {
	askBeat,
	beatKnown,
	type ScreenBeat,
	USUAL_BEAT_MS,
} from "./screenBeat.ts";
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

// A canvas laid on the page: the page's own, or one drawn off it (an
// OffscreenCanvas - the court on a thread of its own, see courtThread.ts),
// laid by the page as it is told (`lay`) where it stands in for it.
type Laid = { width: number; height: number; style?: CSSStyleDeclaration };
export const layAt = (
	canvas: Laid,
	w: number,
	h: number,
	lay: ((w: number, h: number) => void) | undefined,
) => {
	if (canvas.style) {
		canvas.style.width = `${w}px`;
		canvas.style.height = `${h}px`;
	} else {
		lay?.(w, h);
	}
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
	canvas: Laid,
	size: { w: number; h: number },
	res: Resolution,
	laid: { w: number; h: number },
	lay?: (w: number, h: number) => void,
): { art: number; dpr: number; fw: number; fh: number } => {
	const dpr = Math.min(3, dprHere() || 1);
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
		layAt(canvas, cssW, cssH, lay);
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
// where the card draws that many in time, on its busiest moments too. Not,
// past this many pixels in all, at first (a phone's whole screen at 3x,
// 1506 x 1131 laid on its side, is 1.7 million): drawn a size coarser and
// laid on the page smoothly, the edges still smooth, not blocks.
// A size coarser within a second or two of frames coming late with the
// card what holds them up - two at once, very late - and never again as
// fine as a size found too slow, on this device (kept a few days: see
// ceilKept). Finer only once frames have been on time a while and the
// card's own time on a whole frame, the most of it over the last few times
// it was looked at (see gpu/scene.ts whole), would leave a good part of a
// frame to spare at the finer size.
// (Alex's iPhone, 2026-12-01: frames on time were no sign of time to spare
// - with the floor seen whole it went finer and finer, to 1.2 and 1.7
// million pixels, and once the camera closed in on the men, frames came
// 23 to 42 a second; a size coarser took 8 s of slow frames at the least,
// a size at a time, and the size it fell from was tried again the moment
// the picture changed shape.)
export const CARD_SCALES = [1, 0.85, 0.72, 0.6, 0.5, 0.42, 0.35] as const;
// AND NEVER COARSER THAN THIS MANY PIXELS (or the picture's own, if it has
// fewer): under about a fifth of a million pixels, what the card spends a
// frame on is the shapes in it, not how many pixels they cover - fewer is
// only blurrier (Alex's iPhone, 2026-12-01/02: 0.21 and 0.18 million pixels,
// the card no quicker for it). A game on a phone may still go all the way
// down (1.7 million at 3x, at 35%: 0.21 million); a small picture on a page
// - the team's day on its roster, 281 x 211 - never a size under its own,
// whatever was found slow there: at 35% on a screen at 1x it was 98 x 74
// pixels blown up to that, a smear (Alex's desktop, 2026-12-16).
export const CARD_FEWEST = 0.2e6;
// The coarsest size for a picture of `px` screen pixels in all.
export const cardCoarsest = (px: number, touch = false): number => {
	const fewest = Math.min(px, CARD_FEWEST);
	const sizes = sizesOf(px, touch);
	let at = 0;
	while (at < sizes.length - 1 && px * sizes[at + 1]! ** 2 >= fewest) {
		at += 1;
	}
	return at;
};
const CARD_BUDGET = 2.6e6;
const CARD_BUDGET_TOUCH = 0.8e6;
// Settling in after a change (a canvas of a new size, made for the first
// time on the card), ms.
const CARD_SETTLE_MS = 1500;
// Frames judged so long at a time (ms): too slow if a quarter of them come
// further apart than CARD_LATE_MS (under about 50 frames a second) with the
// page's own work on each well under that - under CARD_PAGE_MS, and
// CARD_IDLE_MS short of the gap - and not waited for a second time if half
// of them come over CARD_VERY_LATE_MS apart (under about 40 a second), two
// sizes coarser at once over CARD_HALF_MS (about 33 a second); on time if
// nine in ten come under CARD_ON_TIME_MS.
const CARD_WINDOW_MS = 1000;
// (And no fewer frames than this in it: a window begun before a pause, say,
// not judged on the one frame after it.)
const CARD_WINDOW_FRAMES = 6;
const CARD_LATE_MS = 20;
const CARD_VERY_LATE_MS = 24;
const CARD_HALF_MS = 30;
const CARD_PAGE_MS = 11;
const CARD_IDLE_MS = 4;
const CARD_ON_TIME_MS = 18.5;
// Finer: after this many windows on time in a row, if the card's time on a
// whole frame - the most of the last CARD_READINGS, each as it would be at
// the finer size - would be under CARD_FINER_MS (ms; the rest of the frame
// for a moment busier than any of them), and no more than CARD_MAX_FINER
// times a game.
const CARD_FINER_WINDOWS = 3;
const CARD_READINGS = 8;
const CARD_MIN_READINGS = 2;
const CARD_FINER_MS = 9.5;
const CARD_MAX_FINER = 6;
// (A size this much under the pixels found too slow, or less: not too slow.)
const CEIL_UNDER = 0.97;
// A size coarser held to - and kept for the next time - only once the page
// has been in sight this long after it (ms): a step made just before the
// page went out of sight is undone (see cardAway). (Alex's iPhone,
// 2026-12-01: frames 32 ms apart for a second as he went to another app, a
// picture drawn at 57 frames a second stepped two sizes coarser 0.6 s before
// the page went out of sight - and his next game, and every game for days,
// began that much coarser.)
export const CARD_KEEP_MS = 5000;
// A SIZE COARSER ON TRIAL: the card's time on a whole frame looked at
// (every CARD_LOOK_MS - see gpu/scene.ts soon) from the first slow second,
// and again once it is coarser: if it did not come down by TRIAL_SHARE of
// what fewer pixels alone would save, the pixels were not what held frames
// up - back to the size it was, none coarser again this game, and nothing
// kept. (Alex's iPhone, 2026-12-01: zoomed in on the players, frames 22 ms
// apart and the card 14 ms a frame at 0.43 million pixels; two sizes
// coarser, at 0.21 million, the card was 13 to 26 ms a frame, the picture
// blurred for nothing - and kept so for days. In his Test a quarter of the
// pixels saved the card 0.8 ms of 9: its time goes on the players' shapes,
// not on how many pixels they cover.) Judged on TRIAL_WINDOWS slow seconds
// in a row and the card's time over all of them, not a moment's: a moment
// the card is slow, then not, is no sign the pixels were what did it.
// (Alex's iPhone, 2026-12-01: on one look before and three after, it went
// coarser twice in a game, warm, where it was no faster for it.)
export const CARD_LOOK_MS = 1000;
// THE CARD TIMED: now and then a frame waited for, once all of it is handed
// over - the page stood still till the card is through with it, and the next
// frame late for it, most likely. So only as often as there is something to
// learn: the first few looks at a picture this size CARD_EVERY apart (what it
// has time for is decided on them, see adjustCard), each after that twice as
// far from the one before, up to CARD_EVERY_MOST. Frames coming late with the
// card a likely cause of it: looked at sooner (see CARD_LOOK_MS). (Every 5 s
// all game, and at each fifth of those every part of the picture waited for
// too: a frame or more lost at every look, one in 25 of all that were on
// Alex's iPhone, 2026-12-24, the card's time the same 9 ms at each.)
const CARD_EVERY = 5000;
const CARD_EVERY_MOST = 120_000;
const CARD_LOOKS_FIRST = 3;
export const lookAfter = (n: number): number =>
	Math.min(
		CARD_EVERY_MOST,
		CARD_EVERY * 2 ** Math.max(0, n - CARD_LOOKS_FIRST),
	);
const TRIAL_FRESH_MS = 3000;
const TRIAL_WINDOWS = 3;
const TRIAL_BEFORE = 2;
const TRIAL_READINGS = 4;
const TRIAL_SHARE = 0.5;
// And none at all where the card's time on a frame, over those slow
// seconds, left a good part of a frame to spare (under this, ms): what
// held the frames up was not the card - the browser putting the page
// together, say - and fewer pixels would not bring them back. (Alex's
// iPhone, 2026-12-02: his team's day before a game, frames 21 ms apart and
// the card 7.5 ms a frame - two sizes coarser, to 0.18 million pixels, the
// card a little quicker for it and the frames no closer.)
const CARD_BUSY_MS = 12;
// And kept for the next time only if the frames came closer for it: late
// (over KEEP_LATE_MS apart) no more often in the KEEP_JUDGE_MS after it
// than in the BEATS_S before they were first slow - or back to the size it
// was, none coarser again this game, and nothing kept. (Alex's iPhone,
// 2026-12-04: a second or two of slow frames mid-game, the card 15 ms a
// frame and 13 at fewer pixels - but frames late more often after it than
// before, and the picture kept that soft for days.) Where it was slow from
// the first (fewer than KEEP_BASE frames before), kept as it was. And
// late clearly less often - KEEP_BETTER of what it was, or less - not by
// a frame or two either way. (Alex's iPhone, 2026-12-04, 12:30 PM: a step
// mid-game to 0.43 million pixels, late a frame or two less in the 20 s
// after it, kept - and late 3.6% of the time at it, the rest of the game,
// as at the finer size before.)
const KEEP_LATE_MS = 25;
const KEEP_JUDGE_MS = 30_000;
const KEEP_BETTER = 0.75;
const KEEP_BASE = 600;
const BEATS_S = 40;

// THE PIXELS FOUND TOO SLOW ON THIS DEVICE, kept a few days: begun no finer
// than that the next time, and the time after, not a second or two of slow
// frames to find it again each game. (Infinity: none found.) Each place's
// own - the game's, or a scene's of its own (see Court3D's cardPlace): a
// small picture on a page scrolled under it, slow, is no guide to how fine
// a game can be drawn. (Alex's iPhone, 2026-12-01: the team's war room on
// its roster stepped down to 0.23 million pixels, and his next game was
// drawn at 0.21 million - not 0.61 - for days, with time to spare.)
const CEIL_KEY = "court3dCardBeat";
const CEIL_KEEP_MS = 3 * 24 * 3600 * 1000;
// ON A COMPUTER, ONLY WHAT THE CARD'S OWN TIME HAS SHOWN: no size coarser on
// frames late alone, the card not looked at yet - and none judged at all
// while a game is being built beside the page (see courtFrames.ts): four
// builders at work, and it is they that keep frames apart. (Alex's Mac,
// 2026-12-22: a game on the league's clock opened on its page, a frame in
// four 25 ms after the last with the builders five seconds up - "never again
// 0.31 million pixels", the card never asked. And the same game full size,
// 1.6 million of the screen's pixels, was drawn at 0.29 million from then on,
// that game and every one after it for three days, a smear.) What was kept
// before that is let go of: its own name here.
const CEIL_KEY_COMPUTER = "court3dCardProven";
// (Kept before, for every place at once and then each place's own, a step
// made as the page went out of sight kept with the rest - and then any step
// coarser, whether the card was any faster for it or not, and then on too
// few looks at it, and then with the card's time to spare, and then one
// made a second before the browser let go of the page, short of memory -
// Alex's iPhone, 2026-12-03: drawn at 0.21 million pixels for days after,
// "foggy", the card 7 ms a frame: let go of - and then one whose frames
// were no closer for it, and then one whose frames were a frame or two
// closer: see KEEP_JUDGE_MS - and then one made as the phone woke up after
// the page was out of sight: see CARD_WAKE_MS - and then one made as the
// phone itself held the screen to 30 frames a second: see screenBeat.ts.)
const CEIL_KEYS_WAS = [
	"court3dCardCeil",
	"court3dCardCeiling",
	"court3dCardSlow",
	"court3dCardTried",
	"court3dCardBusy",
	"court3dCardKept",
	"court3dCardHelped",
	"court3dCardBetter",
	"court3dCardAwake",
];
// (Found with several games' pictures drawn at once, theirs alone: kept with
// the rest, one big game's was drawn no finer than four small ones could be,
// for days.)
const CEIL_KEY_BESIDE = "court3dCardBeside";
const ceilKey = (touch: boolean) =>
	touch ? CEIL_KEY : besideHere() ? CEIL_KEY_BESIDE : CEIL_KEY_COMPUTER;
export const ceilKept = (place: string, touch = true): number => {
	try {
		for (const was of touch ? CEIL_KEYS_WAS : [...CEIL_KEYS_WAS, CEIL_KEY]) {
			localStorage.removeItem(was);
			localStorage.removeItem(`${was}:${place}`);
		}
		const kept = JSON.parse(
			localStorage.getItem(`${ceilKey(touch)}:${place}`) ?? "null",
		) as {
			px?: unknown;
			at?: unknown;
		} | null;
		if (
			kept &&
			typeof kept.px === "number" &&
			typeof kept.at === "number" &&
			kept.px > 0 &&
			Date.now() - kept.at < CEIL_KEEP_MS
		) {
			return kept.px;
		}
	} catch {
		// (No storage: none kept.)
	}
	return Infinity;
};
const ceilKeep = (place: string, px: number, touch: boolean) => {
	try {
		localStorage.setItem(
			`${ceilKey(touch)}:${place}`,
			JSON.stringify({ px, at: Date.now() }),
		);
	} catch {
		// (No storage: kept for this page only.)
	}
};

export type CardRes = {
	// Its size: of CARD_SCALES (-1: not yet picked, for this device - see
	// cardTop); the finest it may be made, for this picture (finer is as
	// many pixels as were found too slow, or more).
	level: number;
	top: number;
	// The screen pixels it is picked for (the picture made full size, or the
	// phone turned: picked again).
	px: number;
	// The pixels found too slow on this device (Infinity: none yet), and
	// the place it is kept for, for the next time (false: not kept - see
	// ceilKept).
	ceil: number;
	keep: string | false;
	// A phone's or a tablet's - or a computer's: see CEIL_KEY_COMPUTER.
	touch: boolean;
	// This window so far, frame by frame: the time since the last frame,
	// and the page's own work on it (ms).
	window: { from: number; frame: number[]; work: number[] };
	// The windows judged since the last change: too slow (1), on time (-1),
	// or neither (0).
	said: number[];
	// The card's own time on a whole frame lately (ms), the picture's
	// pixels then, and when.
	readings: { ms: number; px: number; at: number }[];
	since: number;
	changes: number;
	finer: number;
	// Why it last changed, for the log.
	why: string;
	// A step coarser not yet held to (see CARD_KEEP_MS): when it was made,
	// and the size and pixels found too slow before it.
	step?: {
		at: number;
		level: number;
		ceil: number;
		before: { n: number; late: number };
	};
	// Its frames lately, a second at a time: how many, and how many late
	// (see KEEP_LATE_MS).
	beats: { at: number; n: number; late: number }[];
	// When frames were last too slow, and since when in a row; a step
	// coarser on trial (see TRIAL_SHARE): when it was made, the size and
	// pixels found too slow before it, and the card's time on a frame then,
	// at so many pixels; none again this game, once one was no faster; and
	// whether the card's time has been looked at at all here.
	slowAt: number;
	slowFrom: number;
	trial?: { at: number; level: number; ceil: number; ms: number; px: number };
	stay: boolean;
	seen: boolean;
	// Until when the phone is waking up after the page was out of sight
	// (see CARD_WAKE_MS): its card's times then not taken.
	wake: number;
	// The size the step of detail last held it to (see sizeCard).
	cap?: number;
	// FOUND: THE CARD WHAT HOLDS FRAMES UP, AND NOT ITS PIXELS - a size
	// coarser on trial no faster for it, or frames still slow with the card
	// busy where no coarser size is to be had (the coarsest, or none again
	// this game): when, and the card's time on a frame then (ms) at so many
	// pixels. What it is slow on is what it draws - the step of detail's to
	// answer (see detail.ts detailCardSlow).
	notPixels?: { at: number; ms: number; px: number };
};

export const makeCardRes = (
	now: number,
	place: string | false = "game",
	touch = true,
): CardRes => ({
	level: -1,
	top: 0,
	px: 0,
	ceil: place === false ? Infinity : ceilKept(place, touch),
	keep: place,
	touch,
	window: { from: now, frame: [], work: [] },
	said: [],
	readings: [],
	since: now,
	changes: 0,
	finer: 0,
	why: "",
	beats: [],
	slowAt: -Infinity,
	slowFrom: -Infinity,
	stay: false,
	seen: false,
	wake: -Infinity,
});

// Whether the card's time on a whole frame is wanted soon (see
// CARD_LOOK_MS): a step coarser on trial, or frames slow just now with one
// still to be had. (Each look a wait for the card: not every second for
// nothing.)
export const cardLooking = (res: CardRes, now: number): boolean =>
	!!res.trial ||
	(!res.stay &&
		res.level < cardCoarsest(res.px, res.touch) &&
		now - res.slowAt < TRIAL_FRESH_MS);

// A PHONE'S FINEST, AS FINE AS IT MAY BE: the first of CARD_SCALES within the
// pixels a frame may have here is short of them by as much as a quarter, by
// nothing but the shape of the phone's screen. (Alex's iPhone, 2026-12-23:
// 777 x 584, 0.45 million, where it may have 0.6.) So on a phone those pixels
// exactly are a size too, over that one - which a card they are too many for
// goes back to, as it was. (Or in its place, all but as many as they are.)
// What more of them cost a phone is little - a quarter of them, 0.8 ms of 9
// (see TRIAL_SHARE) - and only them: what is in the picture is made no finer
// for it (see seenPx). (Not a computer's, whose card is not known to be so.)
let sized: { px: number; most: number; sizes: readonly number[] } | undefined;
// ONE OF SEVERAL GAMES UP AT ONCE ON A COMPUTER (on a thread of its own, see
// courtHost.ts), FINER THAN THE SCREEN: a man in a picture 423 x 317 is some
// 35 of a 1x screen's pixels tall, his number four of them wide - each drawn
// once, whatever fell in the middle of it. So it is drawn with up to twice
// the screen's pixels each way and laid on the page smoothed down: each of the
// screen's the whole of what is in it. As many as a quarter of what one big
// game's picture may have - four of them no more than that one - and none
// over a screen that has two to each of the page's already. What is in it is
// made no finer for it (see seenAt), and a card they are too many for goes
// back to the screen's own, a size at a time (see adjustCard).
const BESIDE_FINEST = 2;
const BESIDE_SHARE = 1 / 4;
// (Not worth it for less.)
const BESIDE_LEAST = 1.15;
let sizedBeside:
	| { px: number; dpr: number; most: number; sizes: readonly number[] }
	| undefined;
const besideSizes = (px: number): readonly number[] => {
	const dpr = dprHere();
	const most = cardPixelsMost(false) * BESIDE_SHARE;
	if (
		sizedBeside?.px !== px ||
		sizedBeside.dpr !== dpr ||
		sizedBeside.most !== most
	) {
		const finest = Math.min(BESIDE_FINEST / dpr, Math.sqrt(most / px));
		sizedBeside = {
			px,
			dpr,
			most,
			sizes:
				finest < BESIDE_LEAST
					? CARD_SCALES
					: finest > BESIDE_LEAST ** 2
						? [finest, Math.sqrt(finest), ...CARD_SCALES]
						: [finest, ...CARD_SCALES],
		};
	}
	return sizedBeside.sizes;
};
const sizesOf = (px: number, touch: boolean): readonly number[] => {
	if (!touch) {
		return besideHere() ? besideSizes(px) : CARD_SCALES;
	}
	const most = cardPixelsMost(touch);
	if (sized?.px !== px || sized.most !== most) {
		const at = CARD_SCALES.findIndex((s) => px * s * s <= most);
		const near = px * (CARD_SCALES[at] ?? 0) ** 2 >= most * CEIL_UNDER;
		sized = {
			px,
			most,
			sizes:
				at > 0
					? [
							...CARD_SCALES.slice(0, at),
							Math.sqrt(most / px),
							...CARD_SCALES.slice(near ? at + 1 : at),
						]
					: CARD_SCALES,
		};
	}
	return sized.sizes;
};
// The size it is drawn at now, to the screen's pixels.
export const cardScale = (res: CardRes): number =>
	sizesOf(res.px, res.touch)[res.level]!;
// The finest size for a picture of `px` screen pixels in all that is no
// slower than `ceil` pixels were found to be.
const topFor = (px: number, ceil: number, touch: boolean): number => {
	const at = sizesOf(px, touch).findIndex(
		(s) => px * s * s < ceil * CEIL_UNDER,
	);
	const coarsest = cardCoarsest(px, touch);
	return at < 0 ? coarsest : Math.min(at, coarsest);
};
// The finest size no more than the pixels a frame may begin with here.
const budgetAt = (px: number, touch: boolean) => {
	const budget = cardPixelsMost(touch);
	// (One of a phone's is as many: to the last figure of it.)
	const at = sizesOf(px, touch).findIndex((s) => px * s * s <= budget + 1);
	const coarsest = cardCoarsest(px, touch);
	return at < 0 ? coarsest : Math.min(at, coarsest);
};
// The size to begin at for a picture of `px` screen pixels in all.
export const cardTop = (px: number, touch: boolean, ceil = Infinity): number =>
	Math.max(budgetAt(px, touch), topFor(px, ceil, touch));
// The most pixels a frame on the card begins with here (see cardTop) - no
// more than the step of detail has it (see detail.ts).
export const cardPixelsMost = (touch: boolean) =>
	Math.min(touch ? CARD_BUDGET_TOUCH : CARD_BUDGET, detailNow().frame);
// Below the top step of detail, no finer than that either, the while (see
// sizeCard): the size it may be no finer than now (0: as fine as it can).
const detailCap = (px: number, touch: boolean) =>
	detailNow().frame < detailTop().frame ? budgetAt(px, touch) : 0;
// The picture's pixels at a size.
const pxAt = (res: CardRes, level: number) =>
	res.px * sizesOf(res.px, res.touch)[level]! ** 2;
const millions = (px: number) => `${(px / 1e6).toFixed(2)} million pixels`;

const quantile = (xs: readonly number[], q: number) => {
	const s = [...xs].sort((a, b) => a - b);
	return s[Math.min(s.length - 1, Math.floor(s.length * q))] ?? 0;
};
const mean = (xs: readonly number[]) =>
	xs.reduce((a, b) => a + b, 0) / xs.length;
// (The card's times on a frame at so many pixels - give or take its
// rounding to whole rows - since `from`.)
const readAt = (res: CardRes, px: number, from: number) =>
	res.readings
		.filter((r) => r.at >= from && Math.abs(r.px - px) <= px * 0.03)
		.map((r) => r.ms);

// Its frames from `from` to `to` (ms), whole seconds of them: how many, and
// how many late.
const beatsIn = (res: CardRes, from: number, to: number) => {
	let n = 0;
	let late = 0;
	for (const b of res.beats) {
		if (b.at * 1000 >= from && (b.at + 1) * 1000 <= to) {
			n += b.n;
			late += b.late;
		}
	}
	return { n, late };
};
const share = (b: { n: number; late: number }) => b.late / Math.max(1, b.n);
const percent = (b: { n: number; late: number }) =>
	`${(share(b) * 100).toFixed(1)}%`;

// A frame came `frameMs` after the last, the page's own work on it `workMs`
// (all of it: worked out ahead and in the frame) - and, now and then, the
// card's own time on a whole frame just drawn (`reading`, ms, at so many
// pixels): true if the picture should now change size (and `why`).
// (`beat`: how often the screen asks for a frame - see screenBeat.ts. Late
// is later than that, not than a sixtieth of a second: on a phone holding
// its screen to 30, frames 33 ms apart are every one of them on time. And
// frames all of them late, no size coarser before the screen was asked.
// `paceMs`: how far apart its frames are meant to come, as in adjust above
// - a game drawn 30 times a second is not one whose card is slow.)
export const adjustCard = (
	res: CardRes,
	frameMs: number,
	workMs: number,
	now: number,
	reading?: { ms: number; px: number },
	beat?: ScreenBeat,
	paceMs = USUAL_BEAT_MS,
): boolean => {
	const slower = Math.max(beat?.ms ?? USUAL_BEAT_MS, paceMs) / USUAL_BEAT_MS;
	if (reading && reading.px > 0 && now >= res.wake) {
		res.seen = true;
		res.readings.push({ ms: reading.ms, px: reading.px, at: now });
		if (res.readings.length > CARD_READINGS) {
			res.readings.shift();
		}
	}
	// A step coarser on trial: back if the card was no faster for it.
	const tr = res.trial;
	if (tr && res.level >= 0) {
		const px = pxAt(res, res.level);
		const after = readAt(res, px, tr.at + CARD_SETTLE_MS);
		if (after.length >= TRIAL_READINGS) {
			res.trial = undefined;
			const ms = mean(after);
			if (tr.ms - ms < tr.ms * (1 - px / tr.px) * TRIAL_SHARE) {
				res.level = tr.level;
				res.ceil = tr.ceil;
				res.top = topFor(res.px, res.ceil, res.touch);
				res.stay = true;
				res.window = { from: now, frame: [], work: [] };
				res.notPixels = { at: now, ms: tr.ms, px: tr.px };
				res.why = `the card ${ms.toFixed(1)} ms a frame there, ${tr.ms.toFixed(1)} before: not its pixels`;
				res.since = now;
				res.changes += 1;
				res.said = [];
				return true;
			}
		}
	}
	const st = res.step;
	if (st && !res.trial && now - st.at >= CARD_KEEP_MS) {
		const based = st.before.n >= KEEP_BASE;
		const after = beatsIn(res, st.at + CARD_SETTLE_MS, now);
		if (based && now - st.at < KEEP_JUDGE_MS) {
			// (Still to be judged.)
		} else if (based && share(after) > share(st.before) * KEEP_BETTER) {
			res.step = undefined;
			res.level = st.level;
			res.ceil = st.ceil;
			res.top = topFor(res.px, res.ceil, res.touch);
			res.stay = true;
			res.window = { from: now, frame: [], work: [] };
			// (The card's time at the size it is back to, lately, if it was
			// busy: what it draws is what is slow.)
			const back = pxAt(res, res.level);
			const busy = readAt(res, back, -Infinity);
			if (busy.length > 0 && mean(busy) >= CARD_BUSY_MS) {
				res.notPixels = { at: now, ms: mean(busy), px: back };
			}
			res.why = `frames late ${percent(after)} of the time there, ${percent(st.before)} before: not its pixels`;
			res.since = now;
			res.changes += 1;
			res.said = [];
			return true;
		} else {
			if (res.keep !== false && res.ceil < st.ceil) {
				ceilKeep(res.keep, res.ceil, res.touch);
			}
			res.step = undefined;
		}
	}
	if (res.level < 0 || now - res.since < CARD_SETTLE_MS) {
		res.window = { from: now, frame: [], work: [] };
		return false;
	}
	// (Each frame counted, but for those just after a change.)
	const sec = Math.floor(now / 1000);
	const second = res.beats.at(-1);
	const missed = frameMs > KEEP_LATE_MS * slower ? 1 : 0;
	if (second?.at === sec) {
		second.n += 1;
		second.late += missed;
	} else {
		res.beats.push({ at: sec, n: 1, late: missed });
		while (res.beats[0]!.at < sec - BEATS_S) {
			res.beats.shift();
		}
	}
	const w = res.window;
	w.frame.push(frameMs);
	w.work.push(workMs);
	if (now - w.from < CARD_WINDOW_MS || w.frame.length < CARD_WINDOW_FRAMES) {
		return false;
	}
	const soonest = quantile(w.frame, 0.1);
	const mid = quantile(w.frame, 0.5);
	const late = quantile(w.frame, 0.75);
	const most = quantile(w.frame, 0.9);
	const work = quantile(w.work, 0.5);
	res.window = { from: now, frame: [], work: [] };
	const last = cardCoarsest(res.px, res.touch);
	// (Not a tenth of them on time: the screen asked how often it wants one.)
	const allLate = beat !== undefined && soonest > CARD_LATE_MS * slower;
	if (allLate) {
		askBeat(beat, now);
	}
	const pageBound = work > CARD_PAGE_MS * slower || work > late - CARD_IDLE_MS;
	const verdict =
		!pageBound && late > CARD_LATE_MS * slower
			? 1
			: most < CARD_ON_TIME_MS * slower
				? -1
				: 0;
	res.said.push(verdict);
	const was = res.level;
	if (verdict === 1) {
		if (res.said.at(-2) !== 1) {
			res.slowFrom = now - CARD_WINDOW_MS;
		}
		res.slowAt = now;
		if (allLate && !beatKnown(beat, res.slowFrom)) {
			return false;
		}
	}
	if (verdict === 1 && was < last && !res.stay && !res.trial) {
		const before = res.said.at(-2) === 1;
		const slow = pxAt(res, was);
		let run = 0;
		while (res.said.at(-1 - run) === 1) {
			run += 1;
		}
		// (The card's time on a frame at this size over these slow seconds:
		// where it has been looked at, judged on that, and a few seconds of
		// it - see TRIAL_WINDOWS.)
		const fresh = readAt(res, slow, res.slowFrom);
		if (
			res.seen || !res.touch
				? run < TRIAL_WINDOWS ||
					fresh.length < TRIAL_BEFORE ||
					mean(fresh) < CARD_BUSY_MS * slower
				: !before && mid <= CARD_VERY_LATE_MS * slower
		) {
			return false;
		}
		// Too slow at this many pixels: never again on this device, a while
		// (once the page has stayed in sight after it, and the card was
		// faster for it).
		res.step = {
			at: now,
			level: res.step?.level ?? was,
			ceil: res.step?.ceil ?? res.ceil,
			before:
				res.step?.before ??
				beatsIn(res, -Infinity, res.slowFrom - CARD_WINDOW_MS),
		};
		if (fresh.length >= TRIAL_BEFORE) {
			res.trial = {
				at: now,
				level: was,
				ceil: res.ceil,
				ms: mean(fresh),
				px: slow,
			};
		}
		res.ceil = Math.min(res.ceil, slow);
		res.top = Math.max(res.top, topFor(res.px, res.ceil, res.touch));
		res.level = Math.min(last, was + (mid > CARD_HALF_MS * slower ? 2 : 1));
		res.why = `frames ${Math.round(mid)} ms apart (a quarter ${Math.round(late)}), the page's ${Math.round(work)}: never again ${millions(slow)}`;
	} else if (verdict === 1 && !res.trial && (res.stay || was >= last)) {
		// Slow, and no size coarser to be had (none again this game, or the
		// coarsest already): the card busy over these slow seconds is busy
		// on what it draws (see notPixels) - said once for so many of them.
		let run = 0;
		while (res.said.at(-1 - run) === 1) {
			run += 1;
		}
		const slow = pxAt(res, was);
		const fresh = readAt(res, slow, res.slowFrom);
		if (
			run >= TRIAL_WINDOWS &&
			fresh.length >= TRIAL_BEFORE &&
			mean(fresh) >= CARD_BUSY_MS * slower
		) {
			res.notPixels = { at: now, ms: mean(fresh), px: slow };
			res.said = [];
		}
		return false;
	} else if (verdict === -1 && was > res.top) {
		const next = was - 1;
		const onTime =
			res.said.length >= CARD_FINER_WINDOWS &&
			res.said.slice(-CARD_FINER_WINDOWS).every((v) => v === -1);
		if (
			!onTime ||
			res.finer >= CARD_MAX_FINER ||
			res.readings.length < CARD_MIN_READINGS ||
			pxAt(res, next) >= res.ceil * CEIL_UNDER
		) {
			return false;
		}
		const nextPx = pxAt(res, next);
		const there = Math.max(...res.readings.map((r) => (r.ms * nextPx) / r.px));
		if (there > CARD_FINER_MS) {
			return false;
		}
		res.level = next;
		res.finer += 1;
		res.why = `the card ${there.toFixed(1)} ms a frame there at the most`;
	} else {
		return false;
	}
	res.since = now;
	res.changes += 1;
	res.said = [];
	return true;
};

// THE PAGE OUT OF SIGHT since the frame before (another app, the phone
// locked): its first CARD_WAKE_MS back not judged, and the card's times on
// a frame then not taken - the phone coming back up to speed, not how fast
// it draws (Alex's iPhone, 2026-12-01: back after 41 s, frames 44 ms apart
// and the card 38 ms on one, a picture drawn at 59 frames a second stepped
// two sizes coarser 0.1 s after; and 2026-12-05, a league mate's game: back
// after 7 s, the whole page put together again in a second, the card 124 ms
// on a frame and the phone's own speed a tenth of what it was - frames 17
// to 21 ms apart for eight seconds after, a size coarser, and the whole
// game drawn at 0.21 million pixels, the card no faster for it). And a step
// coarser made just before it went (`stepWent`: within CARD_KEEP_MS of it)
// undone and not kept: the slow frames before it were the page going, not
// the card. True if one was.
const CARD_WAKE_MS = 15_000;
export const cardAway = (
	res: CardRes,
	now: number,
	stepWent: boolean,
): boolean => {
	res.wake = now + CARD_WAKE_MS;
	res.since = Math.max(res.since, now + CARD_WAKE_MS - CARD_SETTLE_MS);
	res.said = [];
	res.window = { from: now, frame: [], work: [] };
	const s = res.step;
	if (!s || !stepWent) {
		return false;
	}
	res.step = undefined;
	res.trial = undefined;
	res.ceil = s.ceil;
	res.top = topFor(res.px, res.ceil, res.touch);
	res.level = Math.max(res.top, Math.min(res.level, s.level));
	return true;
};

// THE SCREEN'S BEAT CHANGED (see screenBeat.ts): the frames so far judged
// against another, let go of - the slow seconds with them.
export const cardBeat = (res: CardRes, now: number) => {
	res.window = { from: now, frame: [], work: [] };
	res.said = [];
	res.beats = [];
	res.slowAt = -Infinity;
};

// Frames not judged (paused, under a test of the card - see gpu/bench.ts):
// the window begun again from the next one judged.
export const cardHeld = (res: CardRes, now: number) => {
	res.window = { from: now, frame: [], work: [] };
};

// HOW FINE WHAT IS IN A PHONE'S PICTURE IS MADE: by how big it is to look at,
// not by the picture's own pixels - a picture finer for its pixels' sake
// (see sizesOf) does not have every man and chair in it made of more faces,
// which are what a phone's card is slow on. As if it had no more than this
// many of its pixels to each of the page's (CSS px: three of a phone's
// screen's), however many it has. So many of the picture's pixels, as they
// count for that.
const SEEN_FINEST = 1.8;
// (And a computer's finer than its screen, as if it had the screen's - see
// besideSizes. `finer`: how many of its pixels to each of the screen's.)
let seen = 1;
export const seenPx = (px: number): number => px * seen;
export const seenAt = (cssPx: number, touch: boolean, finer = 1) => {
	seen = touch ? Math.min(1, SEEN_FINEST / cssPx) : 1 / Math.max(1, finer);
};

// THE CARD'S CANVAS, SIZED TO ITS PICTURE: `res`'s size of the screen's
// pixels, laid over the whole box (`size`, CSS px) and smoothed to it -
// as `sizeCanvas` has it otherwise: `art` the screen's pixels to each of
// its own (a fraction, now).
export const sizeCard = (
	canvas: Laid,
	size: { w: number; h: number },
	res: CardRes,
	laid: { w: number; h: number },
	touch: boolean,
	lay?: (w: number, h: number) => void,
): { art: number; dpr: number; fw: number; fh: number } => {
	const dpr = Math.min(3, dprHere() || 1);
	const px = size.w * dpr * size.h * dpr;
	if (res.level < 0 || Math.abs(px - res.px) > res.px * 0.1) {
		res.px = px;
		res.top = topFor(px, res.ceil, res.touch);
		res.level = cardTop(px, touch, res.ceil);
		res.said = [];
		res.trial = undefined;
		res.cap = undefined;
	}
	// The step of detail (see detail.ts): no finer than it has frames below
	// its top - and, a step up from a size it was held to, as fine as the
	// new step has it.
	const cap = detailCap(res.px, touch);
	if (cap !== res.cap) {
		if (res.cap !== undefined && cap < res.cap && res.level === res.cap) {
			res.level = Math.max(cap, cardTop(res.px, touch, res.ceil));
		}
		res.cap = cap;
	}
	res.top = Math.max(topFor(res.px, res.ceil, res.touch), cap);
	res.level = Math.min(
		Math.max(res.level, res.top),
		cardCoarsest(res.px, res.touch),
	);
	const scale = cardScale(res);
	const fw = Math.max(1, Math.round(size.w * dpr * scale));
	const fh = Math.max(1, Math.round(size.h * dpr * scale));
	if (canvas.width !== fw || canvas.height !== fh) {
		canvas.width = fw;
		canvas.height = fh;
	}
	if (size.w !== laid.w || size.h !== laid.h) {
		laid.w = size.w;
		laid.h = size.h;
		layAt(canvas, size.w, size.h, lay);
	}
	seenAt(dpr * scale, touch, scale);
	return { art: 1 / scale, dpr, fw, fh };
};
