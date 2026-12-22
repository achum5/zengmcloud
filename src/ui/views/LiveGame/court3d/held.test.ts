import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { describe, expect, test } from "vitest";
import {
	canvasBytes,
	heldNow,
	heldText,
	holdSize,
	letGoHeld,
	sizeCarried,
	sizedAs,
	sizeOf,
	workerDown,
	workerSaid,
	workerUp,
} from "./held.ts";

describe("held", () => {
	test("a buffer and a string are counted once, however often they're in it", () => {
		const xs = new Float64Array(1000);
		const one = sizeOf({ a: xs });
		const twice = sizeOf({ a: xs, b: new Float32Array(xs.buffer, 0, 10) });
		expect(one).toBeGreaterThanOrEqual(8000);
		expect(twice - one).toBeLessThan(100);
		const s = "x".repeat(500);
		expect(sizeOf([s, s, s]) - sizeOf([s])).toBe(16);
	});

	test("what it grows by, near enough", () => {
		const small = sizeOf(Array.from({ length: 10 }, (_, i) => ({ i, j: i })));
		const big = sizeOf(Array.from({ length: 1000 }, (_, i) => ({ i, j: i })));
		expect(big / small).toBeGreaterThan(50);
	});

	test("counted under a key: in place of what it had, till let go of", () => {
		const key = {};
		const a = { n: 1 };
		const b = { n: 2 };
		const before = heldNow().staged?.bytes ?? 0;
		holdSize("staged", a, 1000, key);
		holdSize("staged", b, 3000, key);
		expect((heldNow().staged?.bytes ?? 0) - before).toBe(3000);
		letGoHeld(key);
		expect((heldNow().staged?.bytes ?? 0) - before).toBe(0);
		// (Kept alive till here.)
		expect(a.n + b.n).toBe(3);
	});

	test("a canvas as big as it is now; the same thing once", () => {
		const c = { width: 100, height: 50 };
		const before = heldNow().canvases?.bytes ?? 0;
		holdSize("canvases", c, canvasBytes);
		holdSize("canvases", c, canvasBytes);
		expect((heldNow().canvases?.bytes ?? 0) - before).toBe(20_000);
		c.width = 0;
		expect((heldNow().canvases?.bytes ?? 0) - before).toBe(0);
	});

	test("counting a thing never keeps it, even sized by a function that holds it", async () => {
		setFlagsFromString("--expose-gc");
		const gc = runInNewContext("gc") as () => void;
		const make = () => {
			const it = { sounds: new Float32Array(1000) };
			holdSize("sound", it, () => it.sounds.byteLength);
			return new WeakRef(it);
		};
		const before = heldNow().sound?.bytes ?? 0;
		const ref = make();
		expect((heldNow().sound?.bytes ?? 0) - before).toBe(4000);
		await new Promise((resolve) => {
			setTimeout(resolve, 0);
		});
		gc();
		expect(ref.deref()).toBe(undefined);
		expect((heldNow().sound?.bytes ?? 0) - before).toBeLessThanOrEqual(0);
	});

	test("a size carried out of sight", () => {
		const tl = { moves: [1, 2, 3] };
		sizedAs(tl, 12_345);
		expect(sizeCarried(tl)).toBe(12_345);
		expect(Object.keys(tl)).toEqual(["moves"]);
		expect(JSON.stringify(tl)).toBe('{"moves":[1,2,3]}');
		expect(sizeCarried({})).toBe(0);
	});

	test("the log line: each holder, the workers up and what they say", () => {
		const w = {};
		workerUp(w, "builder");
		workerSaid(w, { staged: 5 * 2 ** 20, data: 2 ** 20 });
		const { text } = heldText();
		expect(text).toContain("card ");
		expect(text).toContain("canvases ");
		expect(text).toContain("staged game ");
		expect(text).toContain("builders 6 MB (1 up, their own counts)");
		expect(text).toMatch(/counted \d+ MB$/);
		workerDown(w);
		expect(heldText().text).toContain("builders 0 MB (0 up");
	});
});
