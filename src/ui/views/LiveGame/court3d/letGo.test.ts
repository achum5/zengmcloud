import { afterEach, describe, expect, test, vi } from "vitest";
import {
	cardOnlyOnceSent,
	drawable,
	drawableNow,
	paintedAgain,
	paintedSize,
	sentToCard,
	unusedFor,
	withPixels,
} from "./letGo.ts";

describe("unusedFor", () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	test("let go of once not used for so long, each use putting it off", () => {
		vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
		let gone = 0;
		const used = unusedFor(1000, () => {
			gone += 1;
		});
		used();
		vi.advanceTimersByTime(600);
		used();
		vi.advanceTimersByTime(600);
		expect(gone).toBe(0);
		vi.advanceTimersByTime(500);
		expect(gone).toBe(1);
		// (Used again after: let go of again, once.)
		used();
		vi.advanceTimersByTime(5000);
		expect(gone).toBe(2);
	});

	test("never, while it is used", () => {
		vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
		let gone = 0;
		const used = unusedFor(1000, () => {
			gone += 1;
		});
		for (let i = 0; i < 100; i++) {
			used();
			vi.advanceTimersByTime(100);
		}
		expect(gone).toBe(0);
	});
});

describe("sentToCard", () => {
	const canvas = (w: number, h: number) =>
		({ width: w, height: h }) as HTMLCanvasElement;

	test("lets go of only what is drawn from the card alone, its size kept", () => {
		const mine = canvas(560, 1691);
		const other = canvas(300, 40);
		cardOnlyOnceSent(mine);
		sentToCard(mine);
		sentToCard(other);
		expect(drawable(mine)).toBe(false);
		expect(paintedSize(mine)).toEqual({ w: 560, h: 1691 });
		expect(drawable(other)).toBe(true);
		expect(paintedSize(other)).toEqual({ w: 300, h: 40 });
		// (Sent again - to another card: its size as painted, still.)
		sentToCard(mine);
		expect(paintedSize(mine)).toEqual({ w: 560, h: 1691 });
	});
});

describe("paintedAgain", () => {
	const board = () => {
		const c = { width: 0, height: 0 } as HTMLCanvasElement;
		const paint = vi.fn(() => {
			c.width = 2088;
			c.height = 43;
		});
		paint();
		paintedAgain(c, paint);
		return { c, paint };
	};

	test("let go of once sent, and there again when wanted", () => {
		const { c, paint } = board();
		expect(drawableNow(c)).toBe(true);
		expect(paint).toHaveBeenCalledTimes(1);
		sentToCard(c);
		expect(drawable(c)).toBe(false);
		expect(paintedSize(c)).toEqual({ w: 2088, h: 43 });
		expect(drawableNow(c)).toBe(true);
		expect(paint).toHaveBeenCalledTimes(2);
		expect(paintedSize(c)).toEqual({ w: 2088, h: 43 });
	});

	test("read by another picture: let go of again after, if it was", () => {
		const { c } = board();
		const seen: number[] = [];
		const read = () => {
			seen.push(c.width);
		};
		withPixels(c, read);
		expect(drawable(c)).toBe(true);
		sentToCard(c);
		withPixels(c, read);
		expect(drawable(c)).toBe(false);
		expect(seen).toEqual([2088, 2088]);
	});

	test("one nothing paints again stays gone", () => {
		const c = { width: 10, height: 10 } as HTMLCanvasElement;
		cardOnlyOnceSent(c);
		sentToCard(c);
		expect(drawableNow(c)).toBe(false);
	});
});
