import { assert, describe, test } from "vitest";
import { FAN_MODELS } from "./bowlFanModels.ts";
import { COURTSIDE_SHEET } from "./courtsideFanSheet.ts";
import { type FanSheet, fanModelOf, fanPicture } from "./fanPictures.ts";

// (No ImageData outside a page: one as plain as it is.)
class FakeImageData {
	data: Uint8ClampedArray;
	width: number;
	height: number;
	constructor(width: number, height: number) {
		this.width = width;
		this.height = height;
		this.data = new Uint8ClampedArray(width * height * 4);
	}
}

describe("the people rendered in Blender, as pictures", () => {
	test("the seats on the floor: each way they are, from in front and from behind, a block of them, none over another", () => {
		const [W, H] = COURTSIDE_SHEET.size;
		const { gap, px } = COURTSIDE_SHEET;
		const n = FAN_MODELS.length;
		const names = COURTSIDE_SHEET.cells.map((c) => c.cell as string);
		for (const name of [
			"sat",
			"up",
			"wave",
			"clap",
			"still",
			"upTowel",
			"waveTowel",
			"satPhone",
		]) {
			assert.include(names, name);
			assert.include(names, `${name}Back`);
		}
		assert.include(names, "satHeadset");
		assert.include(names, "satTable");
		const boxes = COURTSIDE_SHEET.cells.map((c) => {
			assert.closeTo(c.w, c.wPx / px, 1e-3);
			assert.closeTo(c.h, c.hPx / px, 1e-3);
			// (Down to the floor: taller than his chair's seat by a head
			// and body at least.)
			assert.isAbove(c.h, COURTSIDE_SHEET.under + 3);
			return [
				c.x,
				c.top,
				c.x + Math.min(n, c.cols) * (c.wPx + gap) - gap,
				c.top + Math.ceil(n / c.cols) * (c.hPx + gap) - gap,
			] as const;
		});
		for (const [x0, y0, x1, y1] of boxes) {
			assert.isAtLeast(x0, 0);
			assert.isAtLeast(y0, 0);
			assert.isAtMost(x1, W);
			assert.isAtMost(y1, H);
		}
		boxes.forEach((a, i) => {
			boxes.slice(i + 1).forEach((b) => {
				assert.isTrue(
					a[2] <= b[0] || b[2] <= a[0] || a[3] <= b[1] || b[3] <= a[1],
				);
			});
		});
	});

	test("a suit a suit, a woman a woman, as near as there is", () => {
		for (const r of [0, 0.4, 0.999]) {
			const m =
				FAN_MODELS[
					fanModelOf(
						{ kid: false, female: false, outfit: "suit", cap: false },
						r,
					)
				]!;
			assert.strictEqual(m.outfit, "suit");
			assert.notStrictEqual(m.build, "kid");
			const w =
				FAN_MODELS[
					fanModelOf({ kid: false, female: true, outfit: "tee", cap: false }, r)
				]!;
			assert.include(["long", "bun"], w.hair);
		}
	});

	test("lit as it was rendered: all of him his skin, his skin's own color; none of him, nothing", () => {
		const g = globalThis as { ImageData?: unknown };
		const had = g.ImageData;
		g.ImageData = FakeImageData;
		try {
			const sheet: FanSheet = {
				size: [2, 1],
				version: "t",
				gap: 0,
				px: 1,
				under: 0,
				shadeMax: 1,
				cells: [
					{ cell: "sat", x: 0, top: 0, wPx: 2, hPx: 1, cols: 1, w: 2, h: 1 },
				],
			};
			// (Alpha, then skin .. extra, three to a picture.)
			const l0 = new Uint8ClampedArray([255, 255, 0, 255, 0, 0, 0, 255]);
			const l1 = new Uint8ClampedArray(8);
			const l2 = new Uint8ClampedArray(8);
			const pic = fanPicture(
				{ w: 2, layers: [l0, l1, l2] },
				sheet,
				"sat",
				0,
				{
					skin: "#c08060",
					top: "#000000",
					top2: "#000000",
					pants: "#000000",
					hair: "#000000",
					shoes: "#000000",
					cap: "#000000",
					extra: "#000000",
				},
				1,
			)!;
			const d = Array.from(pic.data);
			assert.closeTo(d[0]!, 0xc0, 1);
			assert.closeTo(d[1]!, 0x80, 1);
			assert.closeTo(d[2]!, 0x60, 1);
			assert.strictEqual(d[3], 255);
			assert.deepEqual(d.slice(4), [0, 0, 0, 0]);
			assert.isUndefined(
				fanPicture(
					{ w: 2, layers: [l0, l1, l2] },
					sheet,
					"nowhere",
					0,
					{} as never,
					1,
				),
			);
		} finally {
			g.ImageData = had;
		}
	});
});
