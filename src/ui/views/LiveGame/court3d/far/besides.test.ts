import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { detailTest, headsHeldNow } from "../detail.ts";
import { tellHere } from "../here.ts";
import { buildingNow, pageRoom, workersUpAs, workerUp } from "../held.ts";
import { memoryShort, memoryTest, whenMemoryEases } from "../memory.ts";
import { courtBeside, type PageBeside, pageBeside } from "./besides.ts";

// (Each side is a module's own in a thread of its own: here, one side at a
// time.)
const page: PageBeside = {
	builders: 0,
	waits: false,
	bytes: 0,
	short: false,
	clip: false,
	bare: false,
};
beforeEach(() => {
	vi.useFakeTimers();
	tellHere({ coarse: true });
	memoryTest.reset();
	// (Tests of other files may have been here before, on a computer.)
	detailTest.reset();
});
afterEach(() => {
	tellHere({ coarse: false });
	detailTest.reset();
	vi.useRealTimers();
});

test("a game built beside the page: known to the court on its thread", () => {
	const court = courtBeside(() => {});
	expect(headsHeldNow()).toBe(false);
	court.hear({ ...page, builders: 1, waits: true });
	expect(workersUpAs("builder")).toBe(1);
	expect(headsHeldNow()).toBe(true);
	court.hear({ ...page, waits: true });
	expect(buildingNow()).toBe(true);
	court.hear(page);
	expect(headsHeldNow()).toBe(false);
	court.stop();
});

test("what the page holds: out of the room the court has", () => {
	const court = courtBeside(() => {});
	const before = pageRoom();
	court.hear({ ...page, bytes: 5_000_000 });
	expect(before - pageRoom()).toBe(5_000_000);
	court.stop();
	expect(pageRoom()).toBe(before);
});

test("short of memory there: short here, till it no longer is", () => {
	const court = courtBeside(() => {});
	const then = vi.fn();
	court.hear({ ...page, short: true });
	expect(memoryShort()).toBe(true);
	whenMemoryEases(then);
	expect(then).not.toHaveBeenCalled();
	court.hear(page);
	expect(memoryShort()).toBe(false);
	expect(then).toHaveBeenCalledTimes(1);
	court.stop();
});

test("the page says so as a builder goes up, and every so often", () => {
	const say = vi.fn();
	const held = vi.fn();
	const it = pageBeside(say, held);
	expect(say).toHaveBeenCalledTimes(1);
	workerUp({}, "builder");
	expect(say).toHaveBeenCalledTimes(2);
	expect(say.mock.calls[1]![0].builders).toBe(1);
	vi.advanceTimersByTime(4000);
	expect(say).toHaveBeenCalledTimes(4);
	it.hear({ held: { heads: 3 }, short: false, step: { at: 0, of: 3 } });
	expect(held).toHaveBeenCalledWith({ heads: 3 });
	it.stop();
	vi.advanceTimersByTime(10_000);
	expect(say).toHaveBeenCalledTimes(4);
});
