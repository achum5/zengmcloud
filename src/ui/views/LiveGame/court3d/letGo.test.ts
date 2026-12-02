import { afterEach, describe, expect, test, vi } from "vitest";
import { unusedFor } from "./letGo.ts";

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
