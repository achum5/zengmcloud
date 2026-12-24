import { expect, test } from "vitest";
import { spareFor } from "./onScreen.ts";

const list = (length: number) => ({ words: { i: { length } } });
const long = (k: ReturnType<typeof list> | undefined) => k?.words.i.length;

test("a frame in the shortest list with room for it, or the longest there is", () => {
	const spare = [100, 900, 300, 400].map(list);
	expect(long(spareFor(spare, 250))).toBe(300);
	expect(long(spareFor(spare, 1000))).toBe(900);
	expect(long(spareFor(spare, 50))).toBe(100);
	expect(spareFor(spare, 50)).toBe(undefined);
	expect(long(spareFor(spare, 450))).toBe(400);
});

test("a few long frames among many short ones: only so many long lists", () => {
	const spare: ReturnType<typeof list>[] = [];
	const queue: ReturnType<typeof list>[] = [];
	for (let t = 0; t < 2000; t++) {
		const n = t % 100 < 4 ? 1000 : 300;
		const k = spareFor(spare, n) ?? list(0);
		k.words.i.length = Math.max(k.words.i.length, n);
		queue.push(k);
		if (queue.length > 27) {
			spare.push(queue.shift()!);
		}
	}
	const all = [...queue, ...spare].map((k) => long(k)!);
	expect(all.filter((n) => n > 300).length).toBeLessThanOrEqual(5);
});
