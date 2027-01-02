import { assert, describe, test } from "vitest";
import { footfalls } from "./footfalls.ts";

// His feet, a letter a frame: r, l, b (both), . (off the floor) - and back.
const LETTERS = ".rlb";
const feetOf = (s: string) =>
	Uint8Array.from(
		[...s].flatMap((c) => {
			const k = LETTERS.indexOf(c);
			return [k & 1, k >> 1];
		}),
	);
const said = (down: Uint8Array) =>
	Array.from(
		{ length: down.length / 2 },
		(_, t) => LETTERS[down[t * 2]! + 2 * down[t * 2 + 1]!],
	).join("");

// `known` .. `known`: the first `past` frames and those from `last` on. What is said of
// each between: as sure as `by` of what `says` has, and of the feet named in `more`.
const falls = (
	says: string,
	past: number,
	last: number,
	by: number,
	more: Record<string, number> = {},
	runs = 1,
) => {
	const down = feetOf(says);
	const n = says.length;
	const sure = Array.from(
		down,
		(d, i) => more[`${i >> 1}${"rl"[i & 1]}`] ?? (d ? by : -by),
	);
	footfalls(
		down,
		n,
		past,
		last,
		sure,
		new Float64Array(n).fill(0.8),
		new Float64Array(n).fill(runs),
	);
	return said(down);
};

describe("which foot is next", () => {
	test("sure of every step, he takes them as they are", () => {
		for (const s of [
			"rr.ll.rr.ll.rr.ll",
			"rrbllbrrbllbrrbll",
			"bbbbbbbbrr.ll.rrr",
			"rr..ll..rr..ll..r",
		]) {
			assert.strictEqual(falls(s, 4, s.length, 1.5), s);
		}
	});

	test("neither foot said to be down, the other than the last comes down, and then that one", () => {
		const s = falls("rr.ll.........", 5, 14, 0.4);
		assert.match(s, /^rr\.ll\.{1,2}r{1,3}\.{0,2}l/);
		assert.notMatch(s, /\.{4}/);
	});

	test("as like the one as the other, it is the one that goes with where he is next", () => {
		// (Off his right; he is on his right again, or on his left, as he is known next.)
		for (const gap of [".....", "......", ".......", "........"]) {
			for (const next of ["r", "l"]) {
				const s = falls(`ll.rr${gap}${next}${next}`, 5, 5 + gap.length, 0.3);
				assert.notMatch(s, /\.{4}/, s);
				assert.notMatch(s, /r\.+r|l\.+l/, s);
			}
		}
	});

	test("on one foot no longer than till it is behind him", () => {
		// (At 12 ft/s: three frames and a bit.)
		const s = falls("ll.rrrrrrrr.ll", 3, 14, 0.4);
		assert.notMatch(s, /r{5}/, s);
		assert.match(s, /r\.{0,2}[bl]+\.{0,2}r/, s);
	});

	test("sure of a hop, he hops; not sure of it, he takes the other foot", () => {
		const s = "ll.rr..rr.ll.rr";
		assert.strictEqual(falls(s, 4, 15, 2), s);
		const more = { "7l": -0.1, "8l": -0.1, "7r": 0.1, "8r": 0.1 };
		assert.match(falls(s, 4, 15, 0.5, more), /rr\.*l/);
	});

	test("stood still, or up in a leap, his feet are his own", () => {
		const s = "bbbb........bb";
		assert.strictEqual(falls(s, 4, 12, 0.3, {}, 0), s);
	});

	test("what is known of him stays as it is", () => {
		const s = "r.r.r.r.......l.l";
		const is = falls(s, 8, 14, 0.2);
		assert.strictEqual(is.slice(0, 8), s.slice(0, 8));
		assert.strictEqual(is.slice(14), s.slice(14));
	});

	test("told his steps, he takes those, and goes on from them", () => {
		const told = feetOf("rr.ll....rrrr..........");
		const n = told.length / 2;
		// (As sure as it can be of quicker ones.)
		const says = feetOf("rr.ll.rr.ll.rr.ll.rr.ll");
		const is = Uint8Array.from({ length: n * 2 }, (_, i) =>
			i < 26 ? told[i]! : 0,
		);
		footfalls(
			is,
			n,
			5,
			n,
			Array.from(says, (d) => (d ? 2 : -2)),
			new Float64Array(n).fill(0.8),
			new Float64Array(n).fill(1),
			Uint8Array.from({ length: n }, (_, t) => Number(t >= 5 && t < 13)),
		);
		const s = said(is);
		assert.strictEqual(s.slice(0, 13), "rr.ll....rrrr");
		assert.match(s.slice(13), /^[.r]*l/);
	});
});
