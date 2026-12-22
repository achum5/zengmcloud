import { assert, describe, test } from "vitest";
import { courtStrips, midStripsClear } from "./courtStrips.ts";
import { boardColor, boardsOf } from "./floorBoards.ts";

describe("midStripsClear", () => {
	test("the lines through center court stop at the logo, the rest left whole", () => {
		const whole = courtStrips(false).filter((s) => s.mid);
		assert.lengthOf(whole, 2);
		assert.deepStrictEqual(
			midStripsClear(() => false),
			whole,
		);
		// (A logo ten feet round: all of the circle, the middle of the line.)
		const cut = midStripsClear((x, y) => Math.hypot(x - 47, y - 25) < 10);
		assert.lengthOf(cut, 2);
		for (const s of cut) {
			assert.strictEqual(s.part, "edge");
			for (const p of s.pts) {
				assert.isAtLeast(Math.hypot(p.x - 47, p.y - 25), 10);
			}
		}
		// (One over the left half of it: the circle's right half in one piece.)
		const half = midStripsClear((x) => x < 46).filter(
			(s) => s.part === "center",
		);
		assert.lengthOf(half, 1);
		assert.isTrue(half[0]!.pts.every((p) => p.x >= 46));
	});
});

describe("floor boards", () => {
	test("each laying covers its piece of floor once over", () => {
		for (const laying of ["planks", "parquet"] as const) {
			const { w, h, shades } = boardsOf(laying);
			let area = 0;
			for (const { d } of shades) {
				for (const [, long, high] of d.matchAll(/h([\d.]+)v([\d.]+)/g)) {
					area += Number(long) * Number(high);
				}
			}
			// (Planks: the ends that wrap are drawn at both.)
			assert.isAtLeast(area, w * h * 0.98, laying);
			assert.isAtMost(area, w * h * 1.15, laying);
		}
	});
	test("the floor's own stain in the middle, darker and paler either side", () => {
		assert.strictEqual(boardColor("#edd5a9", 0), "#edd5a9");
		assert.isTrue(boardColor("#c98f45", -1) < boardColor("#c98f45", 1));
	});
});
