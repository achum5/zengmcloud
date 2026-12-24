import { expect, test, vi } from "vitest";
import { makeScreen, nextSeen } from "./aheadOfScreen.ts";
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

test("how often the screen comes: told as it changes", () => {
	const screen = makeScreen();
	const beatIs = vi.fn();
	screen.beatIs = beatIs;
	screen.hear(says(0, { beat: 1000 / 120 }), 0);
	screen.hear(says(8, { beat: 1000 / 120 }), 0);
	expect(beatIs).toHaveBeenCalledTimes(1);
	expect(screen.beat.ms).toBeCloseTo(1000 / 120, 6);
});
