import { assert, describe, test } from "vitest";
import { printRound, sidesEndOf } from "./clothPrint.ts";
import { ART_W, artWrap, ART_JERSEY } from "./kitArt.ts";

// A tube of cloth: `a` wide and `b` deep either side of its middle, points
// all round it at each of many heights.
const tube = (a: (u: number) => number, b: (u: number) => number) => {
	const points: number[] = [];
	const ways: { u: number; way: number }[] = [];
	for (let k = 0; k <= 20; k++) {
		const u = k / 20;
		for (let j = 0; j < 72; j++) {
			const way = ((j + 0.5) / 72) * 2 * Math.PI - Math.PI;
			points.push(u, a(u) * Math.sin(way), b(u) * Math.cos(way));
			ways.push({ u, way });
		}
	}
	return { points, ways };
};
const wrap = artWrap(0.73, 0.34, 1, 0, ART_JERSEY);

// So far from the middle of his front, round to his left, of the picture's
// pixels: -128 to 128.
const fromFront = (at: number) => {
	const x = at * ART_W - 80;
	return x > ART_W / 2 ? x - ART_W : x;
};

describe("where his uniform's picture is on its cloth", () => {
	test("all the way round once, never back on itself, no part of it run on", () => {
		// (Wider and deeper than the picture is made for, then narrower.)
		const { points, ways } = tube(
			(u) => 0.6 + 0.25 * u,
			(u) => 0.3 + 0.1 * u,
		);
		const at = printRound(points, wrap);
		for (let k = 0; k <= 20; k++) {
			const row = ways
				.map((w, i) => ({ ...w, x: fromFront(at[i]!) }))
				.slice(k * 72, (k + 1) * 72);
			for (let j = 1; j < 72; j++) {
				const step = row[j]!.x - row[j - 1]!.x;
				assert.isAbove(step, 0.4, `${row[j]!.u} ${row[j]!.way}`);
				assert.isBelow(step, 12, `${row[j]!.u} ${row[j]!.way}`);
			}
			// His left and his right alike.
			for (let j = 0; j < 36; j++) {
				assert.closeTo(row[j]!.x, -row[71 - j]!.x, 0.01);
			}
			// (The seams down his sides the middles of the sides' panels.)
			const side = row.find((r) => r.way > Math.PI / 2 - 0.05)!;
			assert.closeTo(side.x, 64, 3);
		}
	});

	test("flat across the middle of his front and back, as his number lies", () => {
		const { points, ways } = tube(
			() => 0.75,
			() => 0.34,
		);
		const at = printRound(points, wrap);
		for (const [i, { way }] of ways.entries()) {
			const s = 0.75 * Math.sin(way);
			if (Math.abs(s) < wrap.frontS * 0.45) {
				const x = fromFront(at[i]!);
				const flat = (48 * s) / wrap.frontS;
				assert.closeTo(
					Math.abs(way) < Math.PI / 2 ? x : Math.sign(x) * (128 - Math.abs(x)),
					flat,
					0.5,
				);
			}
		}
	});

	test("over his armholes, his front and his back only", () => {
		const { points, ways } = tube(
			() => 0.6,
			() => 0.3,
		);
		const at = printRound(points, wrap, sidesEndOf(1));
		for (const [i, { u, way }] of ways.entries()) {
			if (u > sidesEndOf(1).at) {
				const x = Math.abs(fromFront(at[i]!));
				if (Math.abs(way) < Math.PI / 2) {
					assert.isAtMost(x, 48.01);
				} else {
					assert.isAtLeast(x, 79.99);
				}
			}
		}
	});
});
