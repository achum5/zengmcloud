import { assert, describe, expect, test } from "vitest";
import {
	adjustCard,
	cardBeat,
	cardScale,
	makeCardRes,
	sizeCard,
} from "./resolution.ts";
import {
	askBeat,
	beatFrame,
	makeScreenBeat,
	makeScreenTurns,
	restNow,
	turnsOn,
	USUAL_BEAT_MS,
} from "./screenBeat.ts";

// A phone's screen, `ms` of it from `from`: a frame every `beat` ms at the
// soonest, and `drawing` ms after the last one drawn - judged as the court
// judges it: `cardMs` the card's part of that, by its pixels. (How many were rested, and when it ended.)
const phone = (
	s: ReturnType<typeof start>,
	ms: number,
	beat: number,
	drawing: number,
	cardMs = 13,
) => {
	const to = s.t + ms;
	let rested = 0;
	while (s.t < to) {
		const share = (cardScale(s.res) / s.from) ** 2;
		const busy = s.drew ? Math.max(beat, drawing * share) : beat;
		// (Frames come on the screen's own refreshes.)
		s.t += Math.ceil(busy / beat - 1e-6) * beat;
		if (beatFrame(s.beat, s.t) !== undefined) {
			cardBeat(s.res, s.t);
		}
		if (restNow(s.beat)) {
			s.drew = false;
			rested += 1;
			continue;
		}
		s.drew = true;
		s.n += 1;
		const px = s.res.px * cardScale(s.res) ** 2;
		const reading = s.n % 20 === 0 ? { ms: cardMs * share, px } : undefined;
		if (adjustCard(s.res, s.t - s.shown, 7, s.t, reading, s.beat)) {
			s.changes.push(s.res.why);
		}
		s.shown = s.t;
	}
	return rested;
};
const start = () => {
	const res = makeCardRes(0, false);
	sizeCard(
		{ width: 0, height: 0 },
		{ w: 1000, h: 700 },
		res,
		{ w: 0, h: 0 },
		true,
	);
	return {
		res,
		beat: makeScreenBeat(),
		from: cardScale(res),
		t: 0,
		shown: 0,
		n: 0,
		drew: true,
		changes: [] as string[],
	};
};

describe("the screen's own beat", () => {
	test("a screen held to 30 is no slow card: no size coarser", () => {
		const s = start();
		const level = s.res.level;
		const rested = phone(s, 60_000, 1000 / 30, 12);
		assert.approximately(s.beat.ms, 1000 / 30, 0.5);
		assert.strictEqual(s.res.level, level);
		assert.deepEqual(s.changes, []);
		// (Asked once, a frame at a time.)
		assert.strictEqual(rested, 3);
	});

	test("a card too slow at 60 is found out as ever", () => {
		const s = start();
		const level = s.res.level;
		const rested = phone(s, 8000, 1000 / 60, 28, 28);
		assert.strictEqual(s.beat.ms, USUAL_BEAT_MS);
		assert.isAbove(s.res.level, level);
		assert.isAtMost(rested, 3);
	});

	test("too slow even for a screen held to 30: coarser", () => {
		const s = start();
		const level = s.res.level;
		phone(s, 20_000, 1000 / 30, 50, 45);
		assert.isAbove(s.res.level, level);
	});

	test("held in the middle of a game, and let go of again", () => {
		const s = start();
		const level = s.res.level;
		assert.strictEqual(phone(s, 20_000, 1000 / 60, 12, 12), 0);
		phone(s, 20_000, 1000 / 30, 12, 13);
		assert.isAbove(s.beat.ms, 30);
		phone(s, 2000, 1000 / 60, 12, 12);
		assert.strictEqual(s.beat.ms, USUAL_BEAT_MS);
		assert.isAtMost(s.res.level, level);
	});

	test("the page busy just after a frame rested is not the screen's beat", () => {
		const b = makeScreenBeat();
		askBeat(b, 0);
		let t = 0;
		let rests = 0;
		let late = false;
		for (let i = 0; i < 200; i++) {
			t += late ? 40 : 1000 / 60;
			late = false;
			beatFrame(b, t);
			if (restNow(b)) {
				rests += 1;
				late = rests < 3;
			}
		}
		assert.strictEqual(rests, 3);
		assert.strictEqual(b.ms, USUAL_BEAT_MS);
	});
});

describe("the screen's turns, counted", () => {
	const count = (at: number[]) => {
		const t = makeScreenTurns();
		return at.map((x) => turnsOn(t, x, 1000 / 60));
	};
	test("one after another, told to the ms: one each", () => {
		const at = Array.from({ length: 600 }, (_, i) =>
			Math.round((i * 1000) / 60),
		);
		expect(count(at).every((n) => n === 1)).toBe(true);
	});
	test("one begun late, the next on its time: none lost between them", () => {
		expect(count([0, 16.7, 33.3, 61, 66.7, 83.3])).toEqual([1, 1, 1, 1, 1, 1]);
	});
	test("one never given: two on", () => {
		expect(count([0, 16.7, 50, 66.7])).toEqual([1, 1, 2, 1]);
	});
	test("so late it reads as the next one: made good by that", () => {
		expect(count([0, 16.7, 49, 50.5, 66.7]).reduce((a, n) => a + n)).toBe(5);
	});
	test("a screen a little quicker or slower than reckoned: as many as it gives", () => {
		for (const beat of [16.6, 16.75]) {
			const at = Array.from({ length: 1200 }, (_, i) => i * beat);
			expect(count(at).reduce((a, n) => a + n)).toBe(1200);
		}
	});
});
