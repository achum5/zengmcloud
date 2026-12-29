import { afterEach, assert, describe, test } from "vitest";
import { tellHere } from "./here.ts";
import {
	adjust,
	adjustCard,
	artFor,
	CARD_FEWEST,
	CARD_SCALES,
	cardAway,
	cardCoarsest,
	cardHeld,
	cardLooking,
	cardScale,
	type CardRes,
	cardTop,
	makeCardRes,
	makeResolution,
	seenPx,
	sizeCard,
} from "./resolution.ts";

// Frames for `ms` of screen time, each drawn in `drawMs` and `frameMs` apart.
const run = (
	res: ReturnType<typeof makeResolution>,
	rows: number,
	from: number,
	ms: number,
	frameMs: number,
	drawMs: number,
	// Of the drawing, making new pictures of the players.
	spriteMs = 0,
) => {
	let t = from;
	for (; t < from + ms; t += frameMs) {
		adjust(res, rows, frameMs, drawMs, t, spriteMs);
	}
	return t;
};

describe("3D picture resolution", () => {
	test("as fine as a whole number of screen pixels allows", () => {
		const res = makeResolution(0);
		// A 720-pixel-tall picture: one screen pixel each.
		assert.strictEqual(artFor(720, res), 1);
		// A phone's 4:3 picture at 3x: two screen pixels each.
		assert.strictEqual(artFor(877, res), 2);
		// A big 2x screen: still about as fine.
		assert.strictEqual(artFor(1620, res), 3);
		assert.strictEqual(artFor(300, res), 1);
	});

	test("a slow device steps coarser, never past the old pixel art, and back when it can", () => {
		const res = makeResolution(0);
		// Struggling (under 40 frames a second): coarser, a step at a time.
		let t = run(res, 1620, 0, 20_000, 45, 30);
		assert.isAbove(artFor(1620, res), 3);
		assert.isAtLeast(1620 / artFor(1620, res), 300);
		const coarse = artFor(1620, res);
		// Now with time to spare: finer again.
		t = run(res, 1620, t, 20_000, 16.7, 2);
		assert.isBelow(artFor(1620, res), coarse);
		// But never a flicker back and forth for good.
		run(res, 1620, t, 60_000, 45, 30);
		assert.isAtMost(res.changes, 6);
	});

	// A device held to thirty frames a second (see pace.ts) is not falling
	// behind: its picture stays as fine as it draws in time.
	test("held to thirty frames a second, the picture is not made coarser for it", () => {
		const paced = (
			res: ReturnType<typeof makeResolution>,
			from: number,
			ms: number,
			frameMs: number,
			drawMs: number,
			spriteMs = 0,
		) => {
			let t = from;
			for (; t < from + ms; t += frameMs) {
				adjust(res, 960, frameMs, drawMs, t, spriteMs, 1000 / 30);
			}
			return t;
		};
		// A phone's picture, 960 screen rows: two screen pixels each at its
		// finest. Drawn in 18 ms, every thirtieth of a second: on time.
		const res = makeResolution(0);
		let t = paced(res, 0, 30_000, 33.3, 18);
		assert.strictEqual(artFor(960, res), 2);
		// (Taken for a device at sixty, the same frames are a slow one's.)
		const mistaken = makeResolution(0);
		run(mistaken, 960, 0, 30_000, 33.3, 18);
		assert.strictEqual(artFor(960, mistaken), 3);
		// Not holding even thirty: coarser.
		t = paced(res, t, 20_000, 60, 40);
		assert.strictEqual(artFor(960, res), 3);
		// (Nor just short of it - 20 frames a second, most of each drawing,
		// as a phone held to thirty drew its finest picture: coarser too.)
		const short = makeResolution(0);
		paced(short, 0, 20_000, 50, 24, 6);
		assert.strictEqual(artFor(960, short), 3);
		// And back, once a frame at thirty leaves room to spare.
		paced(res, t, 20_000, 33.3, 6, 2);
		assert.strictEqual(artFor(960, res), 2);
	});

	test("a screen that refreshes thirty times a second is no reason to stay coarse", () => {
		// Gone coarse over a heavy stretch...
		const res = makeResolution(0);
		let t = run(res, 960, 0, 20_000, 45, 30);
		assert.strictEqual(artFor(960, res), 3);
		// ...then drawing in next to no time, its frames still a thirtieth of
		// a second apart (the screen's doing, not the drawing's): finer again.
		t = run(res, 960, t, 20_000, 33.3, 3, 1);
		assert.strictEqual(artFor(960, res), 2);
	});

	test("as coarse as it gets, never fewer than 300 rows - not blocks for players", () => {
		for (const rows of [675, 936, 1124, 1350, 1620, 2160]) {
			const res = makeResolution(0);
			run(res, rows, 0, 60_000, 60, 50);
			assert.isAtLeast(rows / artFor(rows, res), 300, `${rows}`);
		}
		// A Retina laptop's 936 rows: 468, then 312 - not on to 234.
		const res = makeResolution(0);
		run(res, 936, 0, 60_000, 60, 50);
		assert.strictEqual(artFor(936, res), 3);
	});

	test("slow frames that are not the drawing's doing leave it as fine as it is", () => {
		const res = makeResolution(0);
		run(res, 1620, 0, 30_000, 45, 5);
		assert.strictEqual(artFor(1620, res), 3);
		assert.strictEqual(res.changes, 0);
	});

	test("a hitch every few seconds - new poses at each cut - leaves it as fine as it is", () => {
		const res = makeResolution(0);
		// A Retina picture drawn in 7 ms at 60 frames a second - and every
		// 3 s, at the jump to the next key play, two frames of 100 ms.
		let t = 0;
		for (let k = 0; k < 40; k++) {
			t = run(res, 1350, t, 3000, 16.7, 7);
			for (let i = 0; i < 2; i++) {
				t += 100;
				adjust(res, 1350, 100, 95, t);
			}
		}
		assert.strictEqual(artFor(1350, res), 2);
		assert.strictEqual(res.changes, 0);
		// The page's own first frames of a game, longer still.
		for (const ms of [420, 250, 180, 100]) {
			t += ms;
			adjust(res, 1350, ms, ms - 5, t);
		}
		t = run(res, 1350, t, 5000, 16.7, 7);
		assert.strictEqual(res.changes, 0);
	});

	test("a few seconds of new poses for everybody - the teams coming out - leave it as fine as it is", () => {
		const res = makeResolution(0);
		let t = run(res, 1350, 0, 4000, 16.7, 7, 3);
		t = run(res, 1350, t, 4000, 40, 30, 25);
		run(res, 1350, t, 30_000, 16.7, 7, 3);
		assert.strictEqual(artFor(1350, res), 2);
		assert.strictEqual(res.changes, 0);
	});

	test("coarser while the players' new pictures took too long, back finer once they don't", () => {
		const res = makeResolution(0);
		// Slow for a good while: a size coarser.
		let t = run(res, 1350, 0, 12_000, 40, 30, 25);
		assert.strictEqual(artFor(1350, res), 3);
		// Then a frame in 5.5 ms, 4 of it the players' new pictures: a size
		// finer would take about 10.5 ms (the pictures 2.25 times the
		// pixels, the rest as it is) - room for it.
		run(res, 1350, t, 15_000, 16.7, 5.5, 4);
		assert.strictEqual(artFor(1350, res), 2);
		// But not if nearly all of it was the players' pictures (about
		// 12 ms a size finer).
		const busy = makeResolution(0);
		t = run(busy, 1350, 0, 12_000, 40, 30, 25);
		run(busy, 1350, t, 15_000, 16.7, 5.5, 5);
		assert.strictEqual(artFor(1350, busy), 3);
	});

	// Players drawn as men (see meshBody.ts): most of the time on each new
	// picture is posing him - all his points - however few pixels he comes
	// to; a coarser picture wins little of it back, so it is not made
	// coarser for that - only for the rest of the drawing.
	test("slow posing men drawn as one is no reason to go coarser", () => {
		const posing = makeResolution(0);
		for (let t = 0; t < 20_000; t += 40) {
			adjust(posing, 1350, 40, 18, t, 14, 1000 / 60, 0.6);
		}
		assert.strictEqual(artFor(1350, posing), 2);
		// (The rest of the drawing slow too: coarser all the same.)
		const slow = makeResolution(0);
		for (let t = 0; t < 20_000; t += 40) {
			adjust(slow, 1350, 40, 30, t, 14, 1000 / 60, 0.6);
		}
		assert.isAbove(artFor(1350, slow), 2);
	});

	test("a device keeping up stays as fine as it gets", () => {
		const res = makeResolution(0);
		run(res, 720, 0, 30_000, 16.7, 9);
		assert.strictEqual(artFor(720, res), 1);
		assert.strictEqual(res.changes, 0);
	});
});

// Frames on the card for `ms` of screen time, `frameMs` apart, the page's
// own work on each `workMs` - and, every `everyMs`, the card's time on a
// whole frame (`cardMs`, or so much for so many pixels) at the size it is
// then.
const runCard = (
	res: CardRes,
	from: number,
	ms: number,
	frameMs: number,
	workMs: number,
	cardMs?: number | ((px: number) => number),
	everyMs = 2000,
) => {
	let t = from;
	let readAt = from;
	for (; t < from + ms; t += frameMs) {
		let reading: { ms: number; px: number } | undefined;
		if (cardMs !== undefined && t - readAt >= everyMs) {
			readAt = t;
			const s = cardScale(res);
			const px = res.px * s * s;
			reading = {
				ms: typeof cardMs === "number" ? cardMs : cardMs(px),
				px,
			};
		}
		adjustCard(res, frameMs, workMs, t, reading);
	}
	return t;
};
// Frames on time but every `nth`, a frame missed (33 ms after the last).
const mixed = (
	res: CardRes,
	from: number,
	ms: number,
	nth: number,
	cardMs: (px: number) => number,
) => {
	let t = from;
	let readAt = from;
	for (let i = 1; t < from + ms; i++) {
		const frameMs = i % nth === 0 ? 33.4 : 16.7;
		t += frameMs;
		let reading: { ms: number; px: number } | undefined;
		if (t - readAt >= 1000) {
			readAt = t;
			const s = cardScale(res);
			const px = res.px * s * s;
			reading = { ms: cardMs(px), px };
		}
		adjustCard(res, frameMs, 3, t, reading);
	}
	return t;
};
// A phone's picture laid on its side, full size, at 3x: 1.7 million pixels.
const SIDE = 1506 * 1131;
const started = (level: number, px = SIDE) => {
	const res = makeCardRes(0, false);
	res.px = px;
	res.level = level;
	return res;
};
const pixels = (res: CardRes) => res.px * cardScale(res) ** 2;

describe("3D picture on the graphics card", () => {
	test("as fine as the screen, up to so many pixels to begin with", () => {
		// A big desktop picture at 2x: all of it.
		assert.strictEqual(cardTop(1664 * 936, false), 0);
		// A phone's 4:3 picture at 3x: a size coarser; laid on its side, full
		// size, coarser again - never blocks, and never past a million pixels.
		const phone = cardTop(1122 * 841, true);
		const side = cardTop(SIDE, true);
		assert.strictEqual(phone, 1);
		assert.isAbove(side, phone);
		const s = CARD_SCALES[side]!;
		assert.isAtMost(SIDE * s * s, 1e6);
	});

	test("never coarser than a fifth of a million pixels, or its own", () => {
		// A phone's game laid on its side may go all the way down.
		assert.strictEqual(cardCoarsest(SIDE), CARD_SCALES.length - 1);
		// A desktop game at 2x: no coarser than that many pixels.
		const desk = 1664 * 936;
		const at = cardCoarsest(desk);
		assert.isAtLeast(desk * CARD_SCALES[at]! ** 2, CARD_FEWEST);
		assert.isBelow(desk * CARD_SCALES[at + 1]! ** 2, CARD_FEWEST);
		// The team's day on its roster at 1x: its own size, whatever was
		// found too slow there - kept, or found again now.
		const small = 281 * 211;
		assert.strictEqual(cardCoarsest(small), 0);
		assert.strictEqual(cardTop(small, false, 1000), 0);
		const res = makeCardRes(0, false);
		res.ceil = 1000;
		const canvas = { width: 0, height: 0 };
		sizeCard(canvas, { w: 281, h: 211 }, res, { w: 0, h: 0 }, false);
		assert.strictEqual(canvas.width, 281);
		assert.strictEqual(canvas.height, 211);
	});

	test("begun no finer than a size found too slow on this device", () => {
		// Too slow at 0.88 million pixels (72% of it): the next game begins
		// a size under that, picture laid on its side or not, desktop too.
		const slow = SIDE * 0.72 * 0.72;
		const side = cardTop(SIDE, true, slow);
		assert.isBelow(SIDE * CARD_SCALES[side]! ** 2, slow);
		assert.strictEqual(CARD_SCALES[side], 0.6);
		const desk = cardTop(1664 * 936, false, slow);
		assert.isBelow(1664 * 936 * CARD_SCALES[desk]! ** 2, slow);
	});

	test("a game drawn 30 times a second by choice: as fine as it began", () => {
		const paced = (paceMs: number | undefined, ms: number) => {
			const res = started(2);
			for (let t = 0; t < 5000; t += ms) {
				adjustCard(res, ms, 3, t, undefined, undefined, paceMs);
			}
			return res.level;
		};
		assert.isAtMost(paced(1000 / 30, 33.3), 2);
		// (Meant to be 60: the card what keeps them apart. Nor held to 30, and
		// not even that kept: the same.)
		assert.isAbove(paced(undefined, 33.3), 2);
		assert.isAbove(paced(1000 / 30, 50), 2);
	});

	test("the card keeping frames apart: a size coarser within a couple of seconds", () => {
		// 50 frames a second (a frame in four 33 ms after the last), the
		// page's own work on each only 3 ms.
		const res = started(2);
		let t = 0;
		for (let i = 0; t < 3700; i++) {
			const ms = i % 4 === 3 ? 33.3 : 16.7;
			t += ms;
			adjustCard(res, ms, 3, t);
		}
		assert.strictEqual(res.level, 3);
		// ...and never again as many pixels as that, on this device.
		assert.isAtMost(res.ceil, SIDE * 0.72 * 0.72 + 1);
		assert.strictEqual(res.top, 3);
	});

	test("a phone slow at as many pixels as it may have: back to the size it had before them", () => {
		const px = 1554 * 1168;
		const res = started(cardTop(px, true), px);
		assert.closeTo(pixels(res), 0.8e6, 1);
		runCard(res, 0, 2600, 25, 3);
		assert.strictEqual(cardScale(res), 0.6);
		// (All but that many as it is: no size of its own beside it.)
		const near = 0.79e6 / 0.6 ** 2;
		const res2 = started(cardTop(near, true), near);
		assert.closeTo(pixels(res2), 0.8e6, 1);
		runCard(res2, 0, 2600, 25, 3);
		assert.strictEqual(cardScale(res2), 0.5);
	});

	test("much too slow: coarser at once, two sizes at under 33 frames a second", () => {
		// 40 a second: a size, a second after settling.
		const res = started(1);
		runCard(res, 0, 2600, 25, 3);
		assert.strictEqual(res.level, 2);
		const res2 = started(1);
		runCard(res2, 0, 2600, 34, 3);
		assert.strictEqual(res2.level, 3);
		// The card's time looked at (every second, as it is once frames are
		// slow - see cardLooking): three slow seconds of it first.
		const res3 = started(1);
		let t = runCard(res3, 0, 3600, 34, 3, 30, 1000);
		assert.strictEqual(res3.level, 1);
		t = runCard(res3, t, 1000, 34, 3, 30, 1000);
		assert.strictEqual(res3.level, 3);
	});

	test("the page keeping frames apart: no coarser for it", () => {
		const res = started(1);
		// 40 frames a second, all of each frame the page's own work.
		runCard(res, 0, 20_000, 25, 23);
		assert.strictEqual(res.level, 1);
		assert.strictEqual(res.changes, 0);
		// Or most of it: the page alone too slow for 60.
		runCard(res, 20_000, 20_000, 33.3, 14);
		assert.strictEqual(res.level, 1);
	});

	test("a frame or two after a pause is not a second of frames", () => {
		const res = started(1);
		let t = runCard(res, 0, 3000, 16.7, 3);
		// Paused 20 s (frames not judged), then a slow frame or two as it
		// goes on: no coarser for them.
		cardHeld(res, t);
		t += 20_000;
		adjustCard(res, 45, 3, t);
		adjustCard(res, 45, 3, t + 45);
		assert.strictEqual(res.level, 1);
		// Not judged on a lone frame long after the window began either.
		const res2 = started(1);
		runCard(res2, 0, 3000, 16.7, 3);
		adjustCard(res2, 300, 3, 60_000);
		assert.strictEqual(res2.level, 1);
		// A slow device, its frames far apart: judged once it has a few.
		const res3 = started(1);
		runCard(res3, 0, 6000, 250, 3);
		assert.isAbove(res3.level, 1);
	});

	test("on time is no sign of time to spare: no finer with the card's time unknown", () => {
		const res = started(3);
		runCard(res, 0, 30_000, 16.7, 3);
		assert.strictEqual(res.level, 3);
		assert.strictEqual(res.changes, 0);
	});

	test("on time, the card busy on a whole frame: no finer", () => {
		// 9 ms a frame at 0.8 million pixels: 10 ms at the next size up.
		const res = started(3);
		runCard(res, 0, 30_000, 16.7, 3, 9);
		assert.strictEqual(res.level, 3);
	});

	test("time to spare: finer, but never back to a size it was too slow at", () => {
		// 4 ms a frame at 0.8 million pixels: up a size, and another.
		const res = started(3);
		let t = runCard(res, 0, 12_000, 16.7, 3, 4);
		assert.isBelow(res.level, 3);
		const fine = res.level;
		// The camera in close, too slow there: back a size, kept there,
		// however light the card's frames are after.
		t = runCard(res, t, 4500, 25, 3, 12, 1000);
		assert.strictEqual(res.level, fine + 1);
		assert.strictEqual(res.top, fine + 1);
		runCard(res, t, 60_000, 16.7, 3, 2);
		assert.strictEqual(res.level, fine + 1);
		assert.isBelow(pixels(res), res.ceil);
	});

	test("the card's busiest frame of late is what counts", () => {
		// Light frames, and one in four at 9 ms (the camera in close): no
		// finer for the light ones.
		const res = started(3);
		let t = 0;
		for (let i = 0; i < 20; i++) {
			t = runCard(res, t, 1500, 16.7, 3, i % 4 === 0 ? 9 : 3, 1400);
		}
		assert.strictEqual(res.level, 3);
	});

	test("never a flicker back and forth for good", () => {
		const res = started(4);
		let t = 0;
		for (let i = 0; i < 10; i++) {
			t = runCard(res, t, 8_000, 16.7, 3, 2);
			t = runCard(res, t, 4_000, 25, 3);
		}
		assert.isAtMost(res.finer, 6);
		// Each finer it was made, too slow there: never back to it, so it
		// settles.
		const settled = res.level;
		runCard(res, t, 30_000, 16.7, 3, 2);
		assert.strictEqual(res.level, settled);
	});
});

// This device's storage, for the length of `f`.
const storing = (f: (kept: Map<string, string>) => void) => {
	const kept = new Map<string, string>();
	const was = (globalThis as { localStorage?: unknown }).localStorage;
	(globalThis as { localStorage?: unknown }).localStorage = {
		getItem: (k: string) => kept.get(k) ?? null,
		setItem: (k: string, v: string) => kept.set(k, v),
		removeItem: (k: string) => kept.delete(k),
	};
	try {
		f(kept);
	} finally {
		(globalThis as { localStorage?: unknown }).localStorage = was;
	}
};

describe("the pixels found too slow, kept", () => {
	test("each place its own: a scene's slow frames are no guide to a game's", () => {
		storing((kept) => {
			// (Those kept before, for every place at once and each place's
			// own.)
			const old = JSON.stringify({ px: 1, at: Date.now() });
			kept.set("court3dCardCeil", old);
			kept.set("court3dCardCeil:game", old);
			const room = makeCardRes(0, "scene 4");
			room.px = SIDE / 6;
			room.level = 0;
			const t = runCard(room, 2000, 4000, 34, 2);
			assert.isAbove(room.level, 0);
			runCard(room, t, 6000, 16.7, 2);
			assert.isBelow(makeCardRes(0, "scene 4").ceil, Infinity);
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			assert.isFalse(kept.has("court3dCardCeil"));
			assert.isFalse(kept.has("court3dCardCeil:game"));
		});
	});

	test("on a computer: no coarser on late frames alone, nor held to what was kept so", () => {
		storing((kept) => {
			// Alex's Mac, 2026-12-22: 0.31 million pixels "too slow", kept -
			// and the same game full size drawn at 0.29 million.
			const at = JSON.stringify({ px: 0.31e6, at: Date.now() });
			kept.set("court3dCardBeat:game", at);
			const full = { w: 1692, h: 959 };
			const res = makeCardRes(0, "game", false);
			assert.isFalse(kept.has("court3dCardBeat:game"));
			const canvas = { width: 0, height: 0 };
			sizeCard(canvas, full, res, { w: 0, h: 0 }, false);
			assert.deepEqual([canvas.width, canvas.height], [full.w, full.h]);
			// Late, the card not looked at yet: as it is.
			let t = runCard(res, 2000, 10_000, 34, 3);
			assert.strictEqual(res.level, 0);
			// Looked at, and with time to spare: as it is.
			t = runCard(res, t, 10_000, 34, 3, 5, 1000);
			assert.strictEqual(res.level, 0);
			// The card what holds them up, and faster for fewer pixels: coarser,
			// and kept.
			const card = (px: number) => (30 * px) / (full.w * full.h);
			t = runCard(res, t, 3000, 16.7, 3);
			t = runCard(res, t, 6000, 34, 3, card, 500);
			assert.isAbove(res.level, 0);
			runCard(res, t, 40_000, 16.7, 3, card, 500);
			assert.isBelow(makeCardRes(0, "game", false).ceil, Infinity);
			assert.isFalse(kept.has("court3dCardBeat:game"));
		});
	});

	test("slow frames as the page goes out of sight: not the card's, undone and not kept", () => {
		storing(() => {
			// Two sizes coarser, frames 32 ms apart for a second - and the page
			// out of sight 0.6 s later (another app).
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = runCard(res, 0, 3000, 16.7, 3);
			t = runCard(res, t, 3600, 32, 3, 30, 500);
			assert.strictEqual(res.level, 3);
			assert.isTrue(cardAway(res, t + 30_000, true));
			assert.strictEqual(res.level, 1);
			assert.strictEqual(res.top, 0);
			assert.strictEqual(res.ceil, Infinity);
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			// Too slow with the page in sight after, the card faster for
			// fewer pixels: held to, and kept.
			const card = (px: number) => (30 * px) / (SIDE * 0.85 * 0.85);
			// (Once the phone has woken up: see the next test.)
			t = runCard(res, t + 46_500, 6000, 32, 3, card, 500);
			assert.strictEqual(res.level, 3);
			runCard(res, t, 6000, 16.7, 3, card, 500);
			assert.isFalse(cardAway(res, t + 6000, true));
			assert.strictEqual(res.level, 3);
			assert.isBelow(makeCardRes(0, "game").ceil, Infinity);
		});
	});

	test("a size coarser the card is no faster at: back, none again this game, nothing kept", () => {
		storing(() => {
			// Alex's iPhone zoomed in on the players, 2026-12-01: frames 22 ms
			// apart, the card 14 ms a frame whatever the pixels.
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = runCard(res, 0, 3000, 16.7, 3, 9, 1000);
			assert.isFalse(cardLooking(res, t));
			t = runCard(res, t, 3000, 22, 3, 14, 1000);
			assert.strictEqual(res.level, 2);
			assert.isTrue(cardLooking(res, t));
			// A few seconds there, the card no faster: back.
			assert.isUndefined(res.notPixels);
			t = runCard(res, t, 5000, 22, 3, 14, 1000);
			assert.strictEqual(res.level, 1);
			assert.include(res.why, "not its pixels");
			// (Said for the step of detail: the card slow on what it draws,
			// its time at the size it was - see detail.ts detailCardSlow.)
			// (Read as the governor left it: assert.isUndefined above narrowed
			// res.notPixels for the type checker.)
			const said = (res as CardRes).notPixels;
			assert.strictEqual(said?.ms, 14);
			assert.strictEqual(said?.px, SIDE * CARD_SCALES[1]! ** 2);
			// Slow a good while after: as fine as it is, and the card not
			// looked at every second for it - and said again, the card still
			// busy on what it draws.
			t = runCard(res, t, 20_000, 22, 3, 14, 1000);
			assert.strictEqual(res.level, 1);
			assert.isFalse(cardLooking(res, t));
			assert.strictEqual(res.ceil, Infinity);
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			assert.notStrictEqual((res as CardRes).notPixels, said);
			assert.strictEqual((res as CardRes).notPixels?.px, said?.px);
		});
	});

	test("slow at a size coarser that helped, or the card not busy: nothing said for the step of detail", () => {
		storing(() => {
			// The card faster for fewer pixels: the pixels it was.
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			const card = (px: number) => (20 * px) / (SIDE * 0.85 * 0.85);
			let t = runCard(res, 0, 3000, 16.7, 3, card, 1000);
			t = runCard(res, t, 8000, 22, 3, card, 1000);
			assert.isAbove(res.level, 1);
			assert.isUndefined(res.notPixels);
			// Frames slow with the card hardly busy (the page, the browser):
			// not the card's either.
			const idle = makeCardRes(0, "game");
			idle.px = SIDE;
			idle.level = 1;
			idle.stay = true;
			runCard(idle, 0, 20_000, 22, 3, 7, 1000);
			assert.isUndefined(idle.notPixels);
		});
	});

	test("the card slow a moment, then not: no coarser for it", () => {
		// Two slow seconds (a crowd shot, say), the card 18 ms a frame, then
		// on time again at 9.
		const res = started(1);
		let t = runCard(res, 0, 3000, 16.7, 3, 9, 1000);
		t = runCard(res, t, 2000, 22, 3, 18, 1000);
		runCard(res, t, 10_000, 16.7, 3, 9, 1000);
		assert.strictEqual(res.level, 1);
		assert.strictEqual(res.changes, 0);
	});

	test("slow frames with the card's time to spare: no coarser for them", () => {
		// Alex's iPhone, 2026-12-02: frames 21 ms apart, the page's work 3 ms
		// a frame and the card's 7.5 - something else holding them up.
		const res = started(1);
		const card = (px: number) => (7.5 * px) / (SIDE * 0.85 * 0.85);
		runCard(res, 0, 20_000, 21, 3, card, 1000);
		assert.strictEqual(res.level, 1);
		assert.strictEqual(res.changes, 0);
	});

	test("a size coarser the card is faster at: held to, and kept", () => {
		storing((kept) => {
			// (Kept before, whether the card was faster for it or not, or on
			// too few looks at it.)
			for (const was of [
				"court3dCardCeiling:game",
				"court3dCardSlow:game",
				"court3dCardTried:game",
				"court3dCardHelped:game",
			]) {
				kept.set(was, JSON.stringify({ px: 1, at: Date.now() }));
			}
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			// A card slow for its pixels: 25 ms a frame at 1.2 million.
			const card = (px: number) => (25 * px) / (SIDE * 0.85 * 0.85);
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = runCard(res, 0, 5000, 25, 3, card, 1000);
			assert.strictEqual(res.level, 2);
			t = runCard(res, t, 8000, 16.7, 3, card, 1000);
			assert.strictEqual(res.level, 2);
			assert.isUndefined(res.trial);
			assert.isBelow(makeCardRes(0, "game").ceil, Infinity);
		});
	});

	test("a size coarser the frames come no closer at: back after a while, nothing kept", () => {
		storing(() => {
			// Alex's iPhone, 2026-12-04: a frame in 50 late all game, a couple
			// of slow seconds (the card 16 ms a frame, fewer for fewer pixels)
			// - and as many late after a size coarser as before.
			const card = (px: number) => (16 * px) / (SIDE * 0.85 * 0.85);
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = mixed(res, 0, 30_000, 50, card);
			t = runCard(res, t, 4000, 25, 3, card, 1000);
			assert.strictEqual(res.level, 2);
			t = mixed(res, t, 20_000, 40, card);
			assert.strictEqual(res.level, 2);
			t = mixed(res, t, 12_000, 40, card);
			assert.strictEqual(res.level, 1);
			assert.include(res.why, "not its pixels");
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			// (None coarser again this game.)
			runCard(res, t, 5000, 25, 3, card, 1000);
			assert.strictEqual(res.level, 1);
		});
	});

	test("a size coarser the frames come only a little closer at: back", () => {
		storing(() => {
			// Alex's iPhone, 2026-12-04, 12:30 PM: late a frame in 30 before
			// and a frame in 34 after.
			const card = (px: number) => (16 * px) / (SIDE * 0.85 * 0.85);
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = mixed(res, 0, 30_000, 30, card);
			t = runCard(res, t, 4000, 25, 3, card, 1000);
			assert.strictEqual(res.level, 2);
			mixed(res, t, 32_000, 34, card);
			assert.strictEqual(res.level, 1);
			assert.include(res.why, "not its pixels");
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
		});
	});

	test("a size coarser the frames come closer at: kept", () => {
		storing(() => {
			const card = (px: number) => (16 * px) / (SIDE * 0.85 * 0.85);
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = mixed(res, 0, 30_000, 50, card);
			t = runCard(res, t, 4000, 25, 3, card, 1000);
			assert.strictEqual(res.level, 2);
			mixed(res, t, 32_000, 200, card);
			assert.strictEqual(res.level, 2);
			assert.isBelow(makeCardRes(0, "game").ceil, Infinity);
		});
	});

	test("back in sight, the phone waking up for seconds: no step, nothing kept", () => {
		storing(() => {
			// (A league mate's game, 2026-12-05: back after 7 s, the card 124 ms
			// on a frame at first, frames 17 to 21 ms apart for eight seconds.)
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = runCard(res, 0, 3000, 16.7, 3, 9, 1000);
			t += 7000;
			assert.isFalse(cardAway(res, t, false));
			t = runCard(res, t, 3000, 49, 3, 124, 1000);
			t = runCard(res, t, 9000, 21, 3, 11, 1000);
			assert.strictEqual(res.level, 1);
			assert.isUndefined(res.step);
			assert.isFalse(res.readings.some((r) => r.ms > 100));
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
		});
	});

	test("back in sight, the phone's card slow a moment: not judged on it", () => {
		storing(() => {
			const res = makeCardRes(0, "game");
			res.px = SIDE;
			res.level = 1;
			let t = runCard(res, 0, 3000, 16.7, 3);
			// Away 41 s, then frames 44 ms apart for two seconds.
			t += 41_000;
			assert.isFalse(cardAway(res, t, false));
			t = runCard(res, t, 2000, 44, 2);
			assert.strictEqual(res.level, 1);
			assert.strictEqual(makeCardRes(0, "game").ceil, Infinity);
			// (And for as long as the phone wakes up: 15 s.)
			t = runCard(res, t, 13_000, 44, 2);
			assert.strictEqual(res.level, 1);
			// Slow still after that: the card's doing - coarser.
			runCard(res, t, 3000, 44, 2);
			assert.isAbove(res.level, 1);
		});
	});
});

describe("one of several games up at once on a computer", () => {
	afterEach(() => {
		tellHere({ beside: false, dpr: 1 });
	});
	const drawn = (w: number, h: number, dpr: number, res?: CardRes) => {
		tellHere({ beside: true, coarse: false, dpr });
		const canvas = { width: 0, height: 0 };
		sizeCard(
			canvas,
			{ w, h },
			res ?? makeCardRes(0, false, false),
			{ w: 0, h: 0 },
			false,
		);
		return canvas;
	};

	test("finer than the screen, four of them no more than one big picture", () => {
		// The quad box on the page at 1x: twice the screen's each way - and what
		// is in it as if it were the screen's.
		assert.deepEqual(drawn(423, 317, 1), { width: 846, height: 634 });
		assert.closeTo(seenPx(100), 50, 1e-6);
		// All over a 1459 x 941 window: as many as its share.
		const wide = drawn(724, 465, 1);
		assert.isAbove(wide.width, 724 * 1.3);
		assert.isAtMost(wide.width * wide.height * 4, 2.6e6 * 1.01);
		// A screen with two to each of the page's: its own.
		assert.deepEqual(drawn(423, 317, 2), { width: 846, height: 634 });
		assert.strictEqual(seenPx(100), 100);
	});

	test("too many for the card: back to the screen's own, never under it when small", () => {
		tellHere({ beside: true, coarse: false, dpr: 1 });
		const res = makeCardRes(0, false, false);
		drawn(423, 317, 1, res);
		const card = (px: number) => (34 * px) / (846 * 634);
		let t = runCard(res, 2000, 3000, 16.7, 3, card, 500);
		t = runCard(res, t, 20_000, 34, 3, card, 500);
		assert.isAbove(res.level, 0);
		runCard(res, t, 60_000, 34, 3, card, 500);
		const now = drawn(423, 317, 1, res);
		assert.isBelow(now.width, 846);
		assert.isAtLeast(now.width, 423);
	});

	test("what is too many beside others is no guide to one big game", () => {
		storing(() => {
			tellHere({ beside: true, coarse: false, dpr: 1 });
			const res = makeCardRes(0, "game", false);
			drawn(724, 465, 1, res);
			const card = (px: number) => (34 * px) / 0.65e6;
			let t = runCard(res, 2000, 3000, 16.7, 3, card, 500);
			t = runCard(res, t, 6000, 34, 3, card, 500);
			assert.isAbove(res.level, 0);
			runCard(res, t, 40_000, 16.7, 3, card, 500);
			assert.isBelow(makeCardRes(0, "game", false).ceil, Infinity);
			tellHere({ beside: false });
			assert.strictEqual(makeCardRes(0, "game", false).ceil, Infinity);
		});
	});
});
