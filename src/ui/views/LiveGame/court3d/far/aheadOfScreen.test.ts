import { expect, test, vi } from "vitest";
import type { Seen } from "../broadcastFrames.ts";
import { makePace } from "../pace.ts";
import {
	makeHand,
	makeLow,
	makeScreen,
	makeTaken,
	nextSeen,
	runAhead,
	slipAfter,
} from "./aheadOfScreen.ts";
import type { ScreenSays } from "./cardWire.ts";

const BEAT = 1000 / 60;
const says = (seen: number, more: Partial<ScreenSays> = {}): ScreenSays => ({
	at: seen + 3,
	seen,
	work: 1,
	late: false,
	beat: BEAT,
	asked: undefined,
	...more,
});

test("hardly keeping up: after a while with few in hand, not one stop - and over once there are plenty", () => {
	const low = makeLow();
	let now = 0;
	const go = (left: number, ms: number) => {
		for (const to = now + ms; now < to; now += BEAT) {
			low.left(now, left);
		}
		return low.on;
	};
	expect(go(400, 3000)).toBe(false);
	// (A stop, made good.)
	expect(go(20, 250)).toBe(false);
	expect(go(300, 1000)).toBe(false);
	expect(go(20, 3000)).toBe(true);
	expect(go(200, 3000)).toBe(true);
	expect(go(400, 3000)).toBe(false);
	go(20, 3000);
	low.afresh();
	expect(low.on).toBe(false);
});

test("each frame to be seen a frame's time after the last", () => {
	const none = { at: Number.NaN, beat: BEAT };
	expect(nextSeen(1000, BEAT, none, 900)).toBeCloseTo(1000 + BEAT, 6);
});

test("moved, a little a frame, to the screen's own turns", () => {
	// (The screen's turns: 5 ms after each of these to begin with.)
	const screen = { at: 1005, beat: BEAT };
	let t = 1000;
	const off = () => {
		const d = (((screen.at - t) % BEAT) + BEAT) % BEAT;
		return Math.min(d, BEAT - d);
	};
	let was = off();
	expect(was).toBeCloseTo(5, 6);
	for (let k = 0; k < 120; k++) {
		const next = nextSeen(t, BEAT, screen, t - 150);
		expect(Math.abs(next - t - BEAT)).toBeLessThan(0.3);
		t = next;
		expect(off()).toBeLessThanOrEqual(was + 1e-6);
		was = off();
	}
	expect(was).toBeLessThan(0.1);
});

test("that moment gone by: the screen's next turn, not one before now", () => {
	const t = nextSeen(1000, BEAT, { at: 1004, beat: BEAT }, 1300);
	expect(t).toBeGreaterThanOrEqual(1300);
	expect(t).toBeLessThan(1300 + BEAT);
	const turns = (t - 1004) / BEAT;
	expect(turns).toBeCloseTo(Math.round(turns), 6);
});

test("a frame seen told of, those before it never seen", () => {
	const screen = makeScreen();
	const came = [0, 1, 2, 3].map(() => vi.fn());
	const at = [100, 116, 133, 150];
	at.forEach((t, k) => screen.sent.push({ at: t, came: came[k] }));
	// (The page's clock 1000 behind this one's.)
	screen.hear(says(100 - 1000), 1000);
	expect(came[0]).toHaveBeenCalledTimes(1);
	expect(came[0]!.mock.calls[0]![0]).toBe(103);
	expect(screen.sent.length).toBe(3);
	screen.hear(says(133 - 1000, { late: true }), 1000);
	expect(came[1]).not.toHaveBeenCalled();
	expect(came[2]!.mock.calls[0]![1].late).toBe(true);
	expect(screen.sent.map((f) => f.at)).toEqual([150]);
	expect(screen.at).toBe(136);
});

test("one stop, however many went by in it: as often as ever", () => {
	const taken = makeTaken();
	for (let k = 0; k < 200; k++) {
		// (A stop of a third of a second, every couple of seconds.)
		taken.seen(k * BEAT + Math.floor(k / 60) * 300, k % 60 === 0 ? 18 : 0);
		expect(taken.every).toBe(0);
	}
});

test("a screen that gets to one in a while: hardly any worked out for nothing, and as often as ever once it is quick again", () => {
	const taken = makeTaken();
	let at = 0;
	// (`takes`: how long it is at each. The frames in between go by unseen.)
	const show = (takes: number) => {
		const every = Math.max(BEAT, taken.every);
		const n = Math.max(1, Math.ceil(takes / every - 1e-6));
		at += n * every;
		taken.seen(at, n - 1);
		return n - 1;
	};
	const shown = (many: number, takes: number) =>
		Array.from({ length: many }, () => show(takes)).reduce((a, b) => a + b, 0);
	expect(shown(4, 300)).toBeGreaterThan(50);
	// (Seen about as often as it can.)
	const from = at;
	expect(shown(40, 300)).toBeLessThan(30);
	expect((at - from) / 40).toBeLessThan(300 * 1.6);
	// (Soon, by the clock: not so many frames on, each as long after the last
	// as on the slow one.)
	const quick = at;
	while (taken.every > 0) {
		show(1);
	}
	expect(at - quick).toBeLessThan(2000);
	shown(4, 300);
	expect(taken.every).toBeGreaterThan(200);
	taken.afresh();
	expect(taken.every).toBe(0);
});

test("how often the screen comes: told as it changes", () => {
	const screen = makeScreen();
	const beatIs = vi.fn();
	screen.beatIs = beatIs;
	screen.hear(says(0, { beat: 1000 / 120 }), 0);
	screen.hear(says(8, { beat: 1000 / 120 }), 0);
	expect(beatIs).toHaveBeenCalledTimes(1);
	expect(screen.beat.ms).toBeCloseTo(1000 / 120, 6);
});

test("a stop while the picture is up: gone on from where it held, made good a little at a time", () => {
	let slip = slipAfter(0, BEAT + 120, BEAT, false, false);
	expect(slip).toBeCloseTo(120, 6);
	const was = slip;
	slip = slipAfter(slip, BEAT, BEAT, false, false);
	expect(was - slip).toBeGreaterThan(0);
	expect(was - slip).toBeLessThan(2);
});

test("one while it is black: made good at once, a few frames' worth a frame", () => {
	// (The black up 200 ms longer, to have as many in hand as ever.)
	let slip = slipAfter(0, 200, BEAT, false, true);
	expect(slip).toBeCloseTo(150, 6);
	let n = 0;
	for (; slip > 0; n++) {
		slip = slipAfter(slip, BEAT, BEAT, false, true);
	}
	expect(n).toBeLessThan(6);
});

test("out of the black: as many frames in hand as ever before anything is seen", async () => {
	const screen = makeScreen();
	screen.at = performance.now();
	const sent: { t: number; hand: number; moment: number }[] = [];
	let moment = 0;
	const stop = runAhead({
		seen: { hidden: false, onScreen: true } as Seen,
		screen,
		pacing: makePace(performance.now()),
		still: () => false,
		held: () => false,
		resumed: () => {},
		tick: (t, slip) => {
			moment = t - slip;
			// (Too dear to have any in hand till the one the light comes up on,
			// the dearest of them.)
			const n = sent.length;
			const till = performance.now() + (n < 8 ? 30 : n === 8 ? 150 : 5);
			while (performance.now() < till) {}
			screen.dark = n >= 3 && n < 8;
			screen.sent.length = 0;
		},
		send: (t) => {
			if (t !== undefined) {
				sent.push({ t, hand: t - performance.now(), moment });
			}
		},
	});
	await vi.waitFor(() => expect(sent.length).toBeGreaterThan(14));
	stop();
	expect(sent[3]!.hand).toBeLessThan(40);
	for (const k of [4, 5, 6, 7, 8, 9, 10, 11, 12, 13]) {
		expect(sent[k]!.hand).toBeGreaterThan(170);
		// (More of them only little by little once it is seen.)
		expect(sent[k]!.hand).toBeLessThan(k <= 8 ? 230 : 300);
	}
	// (No moment of what is seen left out: gone on evenly from the first.)
	for (const k of [10, 11, 12, 13]) {
		const on = sent[k]!.moment - sent[k - 1]!.moment;
		expect(on).toBeGreaterThan(BEAT * 0.9);
		expect(on).toBeLessThan(BEAT * 1.6);
	}
});

test("the first of them, under black, nobody to see them: no more in hand than it takes - and as many as ever before the light", async () => {
	const screen = makeScreen();
	screen.at = performance.now();
	const hands: number[] = [];
	const stop = runAhead({
		seen: { hidden: false, onScreen: true } as Seen,
		screen,
		pacing: makePace(performance.now()),
		still: () => false,
		held: () => false,
		resumed: () => {},
		tick: () => {
			screen.dark = hands.length < 20;
			screen.unseen = screen.dark;
			screen.sent.length = 0;
		},
		send: (t) => {
			if (t !== undefined) {
				hands.push(t - performance.now());
			}
		},
	});
	await vi.waitFor(() => expect(hands.length).toBeGreaterThan(24));
	stop();
	expect(Math.max(...hands.slice(1, 20))).toBeLessThan(45);
	for (const hand of hands.slice(20, 24)) {
		expect(hand).toBeGreaterThan(170);
	}
});

// (A frame begun every so often, from `at` on, with as many in hand as asked
// for.)
const going = (
	hand: ReturnType<typeof makeHand>,
	at: number,
	till: number,
): number => {
	for (; at < till; at += BEAT) {
		hand.left(at, hand.wanted(at));
	}
	return at;
};

test("enough in hand for a full clear of memory, till a minute goes by with none", () => {
	const hand = makeHand();
	expect(hand.wanted(0)).toBe(450);
	let at = going(hand, 0, 59_000);
	expect(hand.wanted(at)).toBe(450);
	at = going(hand, at, 61_000);
	expect(hand.wanted(at)).toBe(200);
});

test("as many in hand as the longest stop of the last minute used up", () => {
	const hand = makeHand();
	let at = going(hand, 0, 70_000);
	// (All of them gone and 100 ms late; made good again.)
	hand.left(at, -100);
	expect(hand.wanted(at)).toBe(360);
	for (let left = -90; left < 360; left += 10) {
		at += BEAT;
		hand.left(at, left);
	}
	expect(hand.wanted(at)).toBe(360);
	// (A shorter one after: not for that one, till the longer is long ago.)
	at = going(hand, at, 100_000);
	hand.left(at, hand.wanted(at) - 200);
	at = going(hand, at, 132_000);
	expect(hand.wanted(at)).toBe(260);
	at = going(hand, at, 162_000);
	expect(hand.wanted(at)).toBe(200);
});

test("not on the move, or not seen: no stop", () => {
	const hand = makeHand();
	const at = going(hand, 0, 70_000);
	hand.afresh();
	hand.left(at, -5000);
	hand.left(at + BEAT, 100);
	hand.left(at + 2 * BEAT, 200);
	expect(hand.wanted(at)).toBe(200);
});

test("everything stopped for a third of a second, a phone's full clear of memory: none of it seen", async () => {
	const screen = makeScreen();
	screen.at = performance.now();
	const left: number[] = [];
	const stop = runAhead({
		seen: { hidden: false, onScreen: true } as Seen,
		screen,
		pacing: makePace(performance.now()),
		still: () => false,
		held: () => false,
		resumed: () => {},
		tick: () => {
			// (Three frames of over a tenth of a second, once those before them
			// have had time to get as far ahead as they go: as on Alex's iPhone,
			// where the rest take 5 ms.)
			const n = left.length;
			const till = performance.now() + (n >= 90 && n < 93 ? 115 : 5);
			while (performance.now() < till) {}
			screen.sent.length = 0;
		},
		send: (t) => {
			if (t !== undefined) {
				left.push(t - performance.now());
			}
		},
	});
	await vi.waitFor(() => expect(left.length).toBeGreaterThan(110), {
		timeout: 8000,
	});
	stop();
	expect(Math.min(...left.slice(90, 110))).toBeGreaterThan(20);
});
