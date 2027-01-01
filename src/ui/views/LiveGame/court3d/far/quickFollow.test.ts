import { expect, test } from "vitest";
import { makeKept, mostWords, readMoved, viewsOf } from "./follow.ts";
import { plainSums, quickSums } from "./quickFollow.ts";

// (The court's end of a list, both ways side by side.)
const both = () => {
	const quick = quickSums();
	if (!quick) {
		throw new Error("No WebAssembly here");
	}
	const a = plainSums.make();
	const b = quick.make();
	return {
		quick,
		begin: (list: Float32Array, n: number) => {
			const w = viewsOf(new ArrayBuffer(n * 4 + 8));
			w.f.set(list.subarray(0, n), 2);
			plainSums.keep(a, w, 2, n);
			quick.keep(b, w, 2, n);
		},
		same: (list: Float32Array, n: number) => {
			const room = (mostWords(n) + 3) * 4;
			const wa = viewsOf(new ArrayBuffer(room));
			const wb = viewsOf(new ArrayBuffer(room));
			const end = plainSums.put(a, list, n, wa, 3);
			expect(quick.put(b, list, n, wb, 3)).toBe(end);
			expect(unlike(wa.i, wb.i)).toBe(-1);
			return end;
		},
	};
};
const unlike = (a: Int32Array, b: Int32Array) =>
	a.findIndex((x, i) => x !== b[i]);
const some = (seed: number) => () =>
	(seed = (seed * 48271) % 2147483647) / 2147483647;

test("word for word what it is plainly, whatever moves, however much of it there is", () => {
	const r = some(11);
	const { begin, same } = both();
	const list = Float32Array.from({ length: 9000 }, () => (r() - 0.5) * 120);
	const whole = new Int32Array(list.buffer);
	begin(list, 2000);
	for (let t = 0; t < 120; t++) {
		// (Most blocks still, some easing along, some off at a jump, a few numbers
		// written in as whole ones or none at all.)
		for (let k = 0; k < list.length; k += 16) {
			const how = r();
			for (let i = k; i < k + 16 && i < list.length; i++) {
				if (how < 0.3) {
					list[i]! += Math.sin(t / 9 + i) * 0.05;
				} else if (how < 0.34) {
					list[i] = (r() - 0.5) * 3000;
				} else if (how < 0.36 && r() < 0.2) {
					whole[i] = Math.floor(r() * 4);
				} else if (how < 0.38) {
					list[i] = [Number.NaN, -0, 0, 1e-39, 3][Math.floor(r() * 5)]!;
				}
			}
		}
		same(list, [2000, 2600, 1501, 9000, 8999, 1500, 3007][(t >> 2) % 7]!);
	}
});

test("begun again, and many lists at once as its memory grows: each its own", () => {
	const lists = Array.from({ length: 6 }, (_, k) =>
		Float32Array.from({ length: 30_000 }, (_, i) => Math.sin(i + k) * 40),
	);
	const quick = quickSums()!;
	const ends = lists.map(() => ({ a: plainSums.make(), b: quick.make() }));
	for (let t = 0; t < 12; t++) {
		for (const [k, list] of lists.entries()) {
			const n = 1500 + ((t * 7001 + k * 2999) % 28_000);
			const { a, b } = ends[k]!;
			if (t % 5 === 0) {
				const w = viewsOf(list.buffer as ArrayBuffer);
				plainSums.keep(a, w, 0, n);
				quick.keep(b, w, 0, n);
			}
			for (let i = k; i < n; i += 5) {
				list[i]! += 0.013 * (t + 1);
			}
			const wa = viewsOf(new ArrayBuffer(mostWords(n) * 4));
			const wb = viewsOf(new ArrayBuffer(mostWords(n) * 4));
			expect(quick.put(b, list, n, wb, 0)).toBe(
				plainSums.put(a, list, n, wa, 0),
			);
			expect(unlike(wa.i, wb.i)).toBe(-1);
		}
	}
});

// (Past any counting the two count otherwise, and may send one block as it is
// where the other sends how far it has moved.)
test("numbers past any counting, and back: as they are at the other end", () => {
	const r = some(5);
	const quick = quickSums()!;
	const here = quick.make();
	const there = makeKept();
	const list = Float32Array.from({ length: 2048 }, () => (r() - 0.5) * 9);
	for (let t = 0; t < 200; t++) {
		for (let i = 0; i < list.length; i += 9) {
			list[i] =
				r() < 0.01
					? [Infinity, -1e35, 7e4, -7e4, 1e20, Number.NaN][Math.floor(r() * 6)]!
					: Math.sin(i + t / 50);
		}
		const w = viewsOf(new ArrayBuffer(mostWords(2048) * 4));
		const end = quick.put(here, list, 2048, w, 0);
		expect(readMoved(there, w, 0, 2048)).toBe(end);
		for (let i = 0; i < list.length; i++) {
			const a = list[i]!;
			const b = there.f[i]!;
			if (Math.abs(a) < 30_000 ? Math.abs(a - b) > 0.00003 : !Object.is(a, b)) {
				expect(b).toBe(a);
			}
		}
	}
});
