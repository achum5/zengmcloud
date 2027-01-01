import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { workerAtWork, workerDown, workerUp } from "./held.ts";
import { tellHere } from "./here.ts";
import { tellMemoryShort } from "./memory.ts";
import { goesOut, whenAlone } from "./oneAtATime.ts";

beforeEach(() => {
	vi.useFakeTimers();
	tellHere({ coarse: true });
});
afterEach(async () => {
	tellMemoryShort(false);
	await vi.advanceTimersByTimeAsync(20_000);
	vi.useRealTimers();
});

// How long the next court is held, ms (looked at every 10).
const heldFor = async () => {
	let up = false;
	void whenAlone().then(() => {
		up = true;
	});
	let ms = 0;
	await vi.advanceTimersByTimeAsync(0);
	while (!up && ms < 10_000) {
		await vi.advanceTimersByTimeAsync(10);
		ms += 10;
	}
	return ms;
};

test("nothing on its way out: the next court at once", async () => {
	expect(await heldFor()).toBe(0);
});

test("the next court only once both threads of the one before are put down", async () => {
	const down: string[] = [];
	const court = goesOut(() => down.push("court"), 1000);
	const shows = goesOut(() => down.push("shows"), 1000);
	setTimeout(court, 40);
	setTimeout(shows, 90);
	const ms = await heldFor();
	expect(down).toEqual(["court", "shows"]);
	expect(ms).toBeGreaterThanOrEqual(90);
	expect(ms).toBeLessThan(400);
});

test("no word from one: put down all the same, once, and the next court up", async () => {
	const down = vi.fn();
	const gone = goesOut(down, 1000);
	const ms = await heldFor();
	expect(ms).toBeGreaterThanOrEqual(1000);
	expect(ms).toBeLessThan(1400);
	gone();
	expect(down).toHaveBeenCalledTimes(1);
});

test("short of memory just before: longer for it to be had back", async () => {
	tellMemoryShort(true);
	tellMemoryShort(false);
	goesOut(() => {}, 1000)();
	expect(await heldFor()).toBeGreaterThanOrEqual(1000);
});

test("its game's builders only just put down: what they held had back first", async () => {
	// (One hardly begun holds little; one still up is nobody's to wait for.)
	const fresh = {};
	workerUp(fresh, "builder");
	await vi.advanceTimersByTimeAsync(3000);
	expect(await heldFor()).toBe(0);
	workerDown(fresh);
	expect(await heldFor()).toBe(0);
	// (Nor does one started ahead of its game, however long before.)
	const ahead = {};
	workerUp(ahead, "builder");
	await vi.advanceTimersByTimeAsync(30_000);
	workerAtWork(ahead);
	await vi.advanceTimersByTimeAsync(4000);
	workerDown(ahead);
	expect(await heldFor()).toBe(0);
	const builders = [{}, {}];
	for (const b of builders) {
		workerUp(b, "builder");
		workerAtWork(b);
	}
	await vi.advanceTimersByTimeAsync(20_000);
	for (const b of builders) {
		workerDown(b);
	}
	expect(await heldFor()).toBe(1000);
	// (Had back by now: the next at once.)
	expect(await heldFor()).toBe(0);
});

test("a computer waits for none", async () => {
	tellHere({ coarse: false });
	const b = {};
	workerUp(b, "builder");
	workerAtWork(b);
	await vi.advanceTimersByTimeAsync(20_000);
	workerDown(b);
	goesOut(() => {}, 1000);
	expect(await heldFor()).toBe(0);
});
