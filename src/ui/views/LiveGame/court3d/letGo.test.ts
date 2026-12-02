import { afterEach, describe, expect, test, vi } from "vitest";
import {
	cardOnlyOnceSent,
	drawable,
	paintedSize,
	sentToCard,
	unusedFor,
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
