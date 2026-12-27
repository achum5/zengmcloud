import { expect, test } from "vitest";
import { doneWith, makeSpare } from "./onScreen.ts";

const K = 1024;
const list = (length: number) => ({ words: { i: { length } } });
type List = ReturnType<typeof list>;
const long = (k: List | undefined) => k?.words.i.length;

test("a frame in the shortest list with room for it, or the longest there is", () => {
	const spare = makeSpare<List>();
	for (const n of [16, 144, 48, 64]) {
		spare.give(list(n * K));
	}
	expect(long(spare.take(40 * K))).toBe(48 * K);
	expect(long(spare.take(160 * K))).toBe(144 * K);
	expect(long(spare.take(200))).toBe(16 * K);
	expect(spare.take(200)).toBe(undefined);
	expect(long(spare.take(70 * K))).toBe(64 * K);
});

// The frames of a game, `n` words each, seen in turn: every list there is after.
const played = (
	frames: number,
	n: (t: number) => number,
	spare = makeSpare<List>(),
) => {
	const queue: List[] = [];
	let made = 0;
	for (let t = 0; t < frames; t++) {
		const k = spare.take(n(t)) ?? (made++, list(16 * K));
		k.words.i.length = Math.max(k.words.i.length, n(t));
		queue.push(k);
		if (queue.length > 27) {
			spare.give(queue.shift()!);
		}
	}
	return { lists: [...queue, ...spare.all].map((k) => long(k)!), made };
};

test("a few long frames among many short ones: only so many long lists", () => {
	const { lists } = played(2000, (t) => (t % 100 < 4 ? 150 * K : 50 * K));
	expect(lists.filter((n) => n > 50 * K).length).toBeLessThanOrEqual(5);
});

test("frames of next to nothing, a break in the game: no list made for them", () => {
	const spare = makeSpare<List>();
	played(600, () => 55 * K, spare);
	const { lists, made } = played(3600, () => 200, spare);
	expect(lists.length).toBeLessThanOrEqual(27 + 40);
	expect(made).toBeLessThanOrEqual(28);
	// And whatever the frames are, however they turn: only so many.
	const any = played(5000, (t) => ((t * 7919) % 150) * K, spare);
	expect(any.lists.length).toBeLessThanOrEqual(27 + 40);
	expect(any.lists.reduce((a, b) => a + b, 0) * 4).toBeLessThan(40 * K * K);
});

test("many in hand for a moment, few after: the lists of that moment let go of", () => {
	const spare = makeSpare<List>();
	for (let k = 0; k < 27; k++) {
		spare.give(list(55 * K));
	}
	expect(spare.all.length).toBeGreaterThan(20);
	for (let k = 0; k < 100; k++) {
		spare.give(spare.take(55 * K)!);
	}
	expect(spare.all.length).toBeLessThanOrEqual(1);
});

test("what came with a frame: its memory gone once it is read", () => {
	const words = new ArrayBuffer(64);
	const picture = new Uint8Array(32);
	for (const x of [words, picture, "a name", undefined]) {
		doneWith(x);
	}
	expect(words.byteLength).toBe(0);
	expect(picture.length).toBe(0);
});
