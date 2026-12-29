import { assert, describe, test } from "vitest";
import {
	drawn,
	due,
	FAST,
	lateNow,
	makeEvenPace,
	makePace,
	rateOf,
	slotOf,
	SLOW,
} from "./pace.ts";

// Frames on a screen refreshing every `refreshMs`, for `ms`: each drawn when
// due, taking `workMs` - the screen's next frame after one that took longer
// than its refresh is the first one after it is done.
const run = (
	pace: ReturnType<typeof makePace>,
	from: number,
	ms: number,
	refreshMs: number,
	workMs: number,
	paused = false,
) => {
	let frames = 0;
	let t = from;
	while (t < from + ms) {
		let next = t + refreshMs;
		if (due(pace, t, paused)) {
			drawn(pace, t, workMs, paused);
			frames += 1;
			while (next < t + workMs) {
				next += refreshMs;
			}
		}
		t = next;
	}
	return { t, frames };
};

describe("3D frame pacing", () => {
	test("a 120 Hz screen gets 60 frames a second, a 60 Hz one every frame", () => {
		const fast = makePace(0);
		assert.closeTo(run(fast, 0, 10_000, 1000 / 120, 4).frames / 10, 60, 2);
		const sixty = makePace(0);
		assert.closeTo(run(sixty, 0, 10_000, 1000 / 60, 4).frames / 10, 60, 2);
		assert.strictEqual(sixty.fps, FAST);
	});

	test("a device that can't keep up draws a steady 30", () => {
		const pace = makePace(0);
		// Frames taking 24 ms: about 40 a second, unevenly.
		let { t } = run(pace, 0, 15_000, 1000 / 60, 24);
		assert.strictEqual(pace.fps, SLOW);
		const { frames } = run(pace, t, 10_000, 1000 / 60, 24);
		assert.closeTo(frames / 10, 30, 2);
		// And back to 60 once it has time to spare - not straight away.
		t += 10_000;
		({ t } = run(pace, t, 5_000, 1000 / 60, 3));
		assert.strictEqual(pace.fps, SLOW);
		run(pace, t, 30_000, 1000 / 60, 3);
		assert.strictEqual(pace.fps, FAST);
	});

	// Flat out at 60, a phone got hot - dimmed its screen and slowed to under
	// 20 frames a second.
	test("a phone drawing 60 only by doing little else draws 30; a computer keeps 60", () => {
		const phone = makePace(0, true);
		run(phone, 0, 15_000, 1000 / 60, 13);
		assert.strictEqual(phone.fps, SLOW);
		const computer = makePace(0);
		run(computer, 0, 15_000, 1000 / 60, 13);
		assert.strictEqual(computer.fps, FAST);
		// Plenty of room: a phone stays at 60 too.
		const easy = makePace(0, true);
		run(easy, 0, 15_000, 1000 / 60, 5);
		assert.strictEqual(easy.fps, FAST);
		// And with a few ms to spare: 60, as fluid as it draws.
		const some = makePace(0, true);
		run(some, 0, 15_000, 1000 / 60, 10);
		assert.strictEqual(some.fps, FAST);
	});

	test("a device that draws 60 with little to spare keeps 60", () => {
		const pace = makePace(0);
		run(pace, 0, 15_000, 1000 / 60, 13);
		assert.strictEqual(pace.fps, FAST);
	});

	// One of several games up at once: frames late whatever its own work takes
	// (the card, the browser putting four pictures up).
	const uneven = (
		pace: ReturnType<typeof makePace>,
		from: number,
		ms: number,
		lateAt: (k: number) => boolean,
		workMs = 5,
	) => {
		const refresh = 1000 / 60;
		const drawnAt: number[] = [];
		let k = 0;
		for (let t = from; t < from + ms; t += refresh) {
			if (due(pace, t)) {
				k += 1;
				if (pace.fps === FAST && lateAt(k)) {
					// (Come a turn late.)
					t += refresh;
				}
				drawn(pace, t, workMs);
				drawnAt.push(t);
			}
		}
		return drawnAt;
	};
	test("one of several games, a frame in four late at 60: an even 30, tried at 60 less and less often", () => {
		const alone = makePace(0);
		uneven(alone, 0, 20_000, (k) => k % 4 === 0);
		assert.strictEqual(alone.fps, FAST);

		const pace = makeEvenPace(0);
		uneven(pace, 0, 10_000, (k) => k % 4 === 0);
		assert.strictEqual(pace.fps, SLOW);
		const at = uneven(pace, 10_000, 8000, (k) => k % 4 === 0);
		for (let i = 2; i < at.length; i++) {
			assert.closeTo(at[i]! - at[i - 1]!, 1000 / 30, 1);
		}
		const tries: number[] = [];
		let was: number = pace.fps;
		for (let t = 18_000; t < 400_000; t += 1000) {
			uneven(pace, t, 1000, (k) => k % 4 === 0);
			if (pace.fps === FAST && was === SLOW) {
				tries.push(t);
			}
			was = pace.fps;
		}
		assert.isAtLeast(tries.length, 3);
		assert.isAtMost(tries.length, 6);
		assert.isAbove(tries[2]! - tries[1]!, 1.5 * (tries[1]! - tries[0]!));
	});

	test("one of several games, slow only while they come up: back to 60 for good", () => {
		const pace = makeEvenPace(0);
		uneven(pace, 0, 10_000, (k) => k % 3 === 0);
		assert.strictEqual(pace.fps, SLOW);
		uneven(pace, 10_000, 30_000, () => false, 9);
		assert.strictEqual(pace.fps, FAST);
		// (A frame late now and then says nothing.)
		uneven(pace, 40_000, 60_000, (k) => k % 20 === 0, 9);
		assert.strictEqual(pace.fps, FAST);
	});

	test("paused, 30 a second - and the pause says nothing about the device", () => {
		const pace = makePace(0);
		const { frames } = run(pace, 0, 15_000, 1000 / 60, 12, true);
		assert.closeTo(frames / 15, 30, 2);
		assert.strictEqual(pace.fps, FAST);
		assert.strictEqual(rateOf(pace, true), SLOW);
		assert.strictEqual(rateOf(pace), FAST);
	});

	// Safari times an animation frame from when the page gets round to it,
	// not from the screen's refresh: one begun a few ms late (the page busy
	// a moment) made the next look early - and it was dropped, two frames
	// 25-30 ms apart (Alex's iPhone, 12-18).
	test("a frame begun late drops none after it", () => {
		for (const hz of [60, 120]) {
			const refresh = 1000 / hz;
			const pace = makePace(0, true);
			let frames = 0;
			const n = Math.round(10 * hz);
			for (let k = 0; k < n; k++) {
				// (Every fourth frame's refresh begun 3-8 ms late.)
				const late = k % (4 * (hz / 60)) === 0 ? 3 + ((k * 7) % 6) : 0;
				const t = k * refresh + late;
				if (due(pace, t)) {
					drawn(pace, t, 4);
					frames += 1;
				}
			}
			assert.closeTo(frames / 10, 60, 1, `${hz} Hz`);
		}
	});

	test("each turn a frame on from the last: late keeps the beat, early moves it, a frame behind begins it again", () => {
		const gap = 1000 / 60;
		assert.closeTo(slotOf(0, gap + 6, gap), gap, 1e-9);
		assert.closeTo(slotOf(0, gap - 2, gap), gap - 2, 1e-9);
		assert.closeTo(slotOf(0, 2 * gap + 1, gap), 2 * gap + 1, 1e-9);
		assert.strictEqual(slotOf(-Infinity, 5, gap), 5);
	});

	test("after a late frame the moment shown moves on by about the time between frames, never by two at once", () => {
		const gap = 1000 / 60;
		// (Every fifth frame a turn late, then all of them on time.)
		let now = 0;
		let at = 0;
		let shown = 0;
		for (let k = 1; k < 200; k++) {
			now += k < 100 && k % 4 === 0 ? 2 * gap : gap;
			// (Drawn now: the moment it was worked out for.)
			const step = at - shown;
			shown = at;
			if (k > 1) {
				assert.isAbove(step, 0);
				assert.isBelow(step, gap * 1.5, `frame ${k}`);
			}
			const late = lateNow(now - at);
			assert.isBelow(now - shown, 70);
			at = now + gap - late;
		}
		// (And caught up again.)
		assert.closeTo(at, now + gap, 0.01);
		// (On time, or early: right on time next.)
		assert.strictEqual(lateNow(0), 0);
		assert.strictEqual(lateNow(-3), 0);
	});

	test("a long break in drawing (off the screen) is not a slow frame", () => {
		const pace = makePace(0);
		let { t } = run(pace, 0, 5_000, 1000 / 60, 4);
		for (let k = 0; k < 10; k++) {
			t += 2000;
			({ t } = run(pace, t, 100, 1000 / 60, 4));
		}
		assert.strictEqual(pace.fps, FAST);
	});
});

test("told to draw no more than 30 a second: 30, however much time to spare", () => {
	const pace = makePace(0, true, SLOW);
	assert.strictEqual(rateOf(pace), SLOW);
	const { t, frames } = run(pace, 0, 60_000, 1000 / 60, 1);
	assert.closeTo(frames / 60, 30, 0.5);
	assert.strictEqual(pace.fps, SLOW);
	// (One of several up the same.)
	const even = makeEvenPace(t, SLOW);
	run(even, t, 60_000, 1000 / 60, 1);
	assert.strictEqual(even.fps, SLOW);
});
