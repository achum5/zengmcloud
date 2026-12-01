import { assert, describe, test } from "vitest";
import {
	adjust,
	adjustCard,
	artFor,
	CARD_SCALES,
	type CardRes,
	cardTop,
	makeCardRes,
	makeResolution,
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
// own work on each `workMs`.
const runCard = (
	res: CardRes,
	from: number,
	ms: number,
	frameMs: number,
	workMs: number,
) => {
	let t = from;
	for (; t < from + ms; t += frameMs) {
		adjustCard(res, frameMs, workMs, t);
	}
	return t;
};
const started = (level: number) => {
	const res = makeCardRes(0);
	res.level = level;
	return res;
};

describe("3D picture on the graphics card", () => {
	test("as fine as the screen, up to so many pixels to begin with", () => {
		// A big desktop picture at 2x: all of it.
		assert.strictEqual(cardTop(1664 * 936, false), 0);
		// A phone's 4:3 picture at 3x: a size coarser; laid on its side, full
		// size, coarser again - never blocks, and never past a million pixels.
		const phone = cardTop(1122 * 841, true);
		const side = cardTop(1506 * 1131, true);
		assert.strictEqual(phone, 1);
		assert.isAbove(side, phone);
		const s = CARD_SCALES[side]!;
		assert.isAtMost(1506 * 1131 * s * s, 1e6);
	});

	test("the card keeping frames apart: coarser, a size at a time", () => {
		const res = started(1);
		// 40 frames a second, the page's own work on each only 6 ms.
		runCard(res, 0, 20_000, 25, 6);
		assert.isAbove(res.level, 1);
	});

	test("the page keeping frames apart: no coarser for it", () => {
		const res = started(1);
		// 40 frames a second, all of each frame the page's own work.
		runCard(res, 0, 20_000, 25, 23);
		assert.strictEqual(res.level, 1);
		assert.strictEqual(res.changes, 0);
	});

	test("on time: finer, but never back to a size it was too slow at", () => {
		const res = started(2);
		let t = runCard(res, 0, 12_000, 16.7, 6);
		assert.strictEqual(res.level, 1);
		// Too slow there: back a size, and kept there.
		t = runCard(res, t, 10_000, 25, 6);
		assert.strictEqual(res.level, 2);
		assert.strictEqual(res.top, 2);
		runCard(res, t, 30_000, 16.7, 6);
		assert.strictEqual(res.level, 2);
	});

	test("never a flicker back and forth for good", () => {
		const res = started(3);
		let t = 0;
		for (let i = 0; i < 10; i++) {
			t = runCard(res, t, 8_000, 16.7, 6);
			t = runCard(res, t, 8_000, 25, 6);
		}
		assert.isAtMost(res.changes, 6);
	});
});
