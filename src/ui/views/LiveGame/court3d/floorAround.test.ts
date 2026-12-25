import { assert, describe, test } from "vitest";
import { FLOOR_EDGE } from "./arena.ts";
import {
	AROUND_PX,
	bandCells,
	cleanSide,
	paintAround,
	shadeAlpha,
	type Sides,
	smoothSide,
} from "./floorAround.ts";

type RGB = [number, number, number];
const GREEN: RGB = [44, 82, 54];
const CREAM: RGB = [222, 200, 160];
const WHITE: RGB = [250, 250, 250];

const near = (a: ArrayLike<number>, b: ArrayLike<number>, by = 2) =>
	[0, 1, 2].every((i) => Math.abs(a[i]! - b[i]!) <= by);

describe("the floor round the court", () => {
	test("a building's own floor from where the court ends, the court's edge carried that far", () => {
		const rect = { x0: -13, y0: -12, x1: 107, y1: 62 };
		const W = Math.round((rect.x1 - rect.x0) * AROUND_PX);
		const out = new Uint8ClampedArray(
			W * Math.round((rect.y1 - rect.y0) * AROUND_PX) * 4,
		);
		const n = 104 * AROUND_PX;
		const sides = [n, n, n, n].map((k) =>
			new Array<RGB>(k).fill(GREEN),
		) as Sides;
		paintAround(
			out,
			rect,
			{ x: -5, y: -2.5, w: 104, h: 55 },
			sides,
			AROUND_PX,
			{
				side: 4.4,
				end: 12,
				color: "#17181b",
			},
		);
		const at = (x: number, y: number) => {
			const o =
				(Math.floor((y - rect.y0) * AROUND_PX) * W +
					Math.floor((x - rect.x0) * AROUND_PX)) *
				4;
			return out.slice(o, o + 3);
		};
		for (const y of [-8, 58]) {
			assert.isTrue(near(at(47, y), [23, 24, 27]));
		}
		assert.isTrue(near(at(47, -4), GREEN));
		assert.isTrue(near(at(47, 54), GREEN));
		assert.isTrue(near(at(-10, 25), GREEN));
		assert.isTrue(near(at(-12.5, 25), [23, 24, 27]));
	});

	test("reads each cell of an edge band as its middle color, what of it is there", () => {
		// 8 px along, 2 down: green but for one white pixel, then nothing.
		const w = 8;
		const h = 2;
		const data = new Uint8ClampedArray(w * h * 4);
		for (let j = 0; j < h; j++) {
			for (let i = 0; i < w; i++) {
				const o = (j * w + i) * 4;
				const c = i === 1 && j === 0 ? WHITE : GREEN;
				data.set([...c, i < 6 ? 255 : 0], o);
			}
		}
		const cells = bandCells(data, w, h, true, 4);
		assert.deepEqual(cells[0], GREEN);
		assert.deepEqual(cells[1], GREEN);
		assert.deepEqual(cells[2], GREEN);
		assert.isUndefined(cells[3]);
		// Down a band instead.
		const down = bandCells(data, 2, 8, false, 2);
		assert.equal(down.length, 2);
	});

	test("fills a hole in a side from either side of it", () => {
		const side = smoothSide([GREEN, undefined, GREEN, CREAM], 1)!;
		assert.equal(side.length, 4);
		assert.deepEqual(side[1], GREEN);
		assert.isUndefined(smoothSide([undefined, undefined]));
	});

	test("drops lettering cut off by the picture's edge, keeps where the color really changes", () => {
		const px = AROUND_PX;
		// 60 ft of cream with green lettering in it here and there (a foot or
		// two of it at a time), then 30 ft of green.
		const cells: RGB[] = [];
		for (let i = 0; i < 90 * px; i++) {
			const ft = i / px;
			const letter = ft >= 20 && ft < 40 && Math.floor(ft) % 3 === 0;
			cells.push(ft < 60 ? (letter ? GREEN : CREAM) : GREEN);
		}
		const out = cleanSide(cells, px);
		for (let i = 0; i < out.length; i++) {
			assert.ok(
				near(out[i]!, i / px < 60 ? CREAM : GREEN),
				`${i / px} ft: ${out[i]}`,
			);
		}
	});

	test("takes a stretch too short for one of its own into the side beside it", () => {
		const px = AROUND_PX;
		// Green, 2 ft of cream at the very end (a picture's own filler).
		const cells: RGB[] = [];
		for (let i = 0; i < 50 * px; i++) {
			cells.push(i / px < 48 ? GREEN : CREAM);
		}
		cells[10] = WHITE;
		const out = cleanSide(cells, px);
		assert.ok(out.every((c) => near(c, GREEN)));
	});

	test("carries each side of the picture straight out, and round the corners from one to the other", () => {
		const rect = FLOOR_EDGE;
		const pic = { x: -5, y: -2.5, w: 104, h: 55 };
		const along = pic.w * AROUND_PX;
		const down = pic.h * AROUND_PX;
		// The far side green, the near cream; the ends green to halfway down,
		// cream after.
		const end = Array.from({ length: down }, (_, i) =>
			i < down / 2 ? GREEN : CREAM,
		);
		const sides: Sides = [
			new Array<RGB>(along).fill(GREEN),
			new Array<RGB>(along).fill(CREAM),
			end,
			end,
		];
		const W = Math.round((rect.x1 - rect.x0) * AROUND_PX);
		const H = Math.round((rect.y1 - rect.y0) * AROUND_PX);
		const out = new Uint8ClampedArray(W * H * 4);
		paintAround(out, rect, pic, sides);
		const at = (x: number, y: number) => {
			const i = Math.floor((x - rect.x0) * AROUND_PX);
			const j = Math.floor((y - rect.y0) * AROUND_PX);
			const o = (j * W + i) * 4;
			return out.slice(o, o + 3);
		};
		// Past the far side, out to the far stands.
		assert.ok(near(at(47, -11.5), GREEN));
		assert.ok(near(at(10, -4), GREEN));
		// Past the near side.
		assert.ok(near(at(47, 61), CREAM));
		// Past each end: as the end is across from it.
		assert.ok(near(at(-12, 5), GREEN));
		assert.ok(near(at(-12, 45), CREAM));
		assert.ok(near(at(106, 45), CREAM));
		// Round a corner: straight out past the end, the end's; straight out
		// past the side, the side's; between, between.
		assert.ok(near(at(-12.9, -2.6), GREEN));
		assert.ok(near(at(-12.9, 52.6), CREAM));
		assert.ok(near(at(-5.1, 61.9), CREAM));
		const mid = at(-11, 59);
		assert.ok(near(mid, CREAM));
		assert.equal(out[3], 255);
	});

	test("darkens the floor only toward the foot of the stands, rounded as they are", () => {
		const rect = FLOOR_EDGE;
		// Right at them, as dark as it goes; out on the floor, not at all.
		const atWall = shadeAlpha(47, rect.y0 + 0.01, rect, 8);
		assert.isAbove(atWall, 0.25);
		assert.equal(shadeAlpha(47, 25, rect, 8), 0);
		assert.equal(shadeAlpha(47, rect.y0 + 3.5, rect, 8), 0);
		// Darker the nearer the stands.
		assert.isAbove(
			shadeAlpha(47, rect.y0 + 1, rect, 8),
			shadeAlpha(47, rect.y0 + 2, rect, 8),
		);
		// A rounded corner: the square corner of the floor is past the
		// stands' front, the middle of the curve right at it.
		const c = 8;
		const cx = rect.x0 + c - c * Math.SQRT1_2;
		const cy = rect.y0 + c - c * Math.SQRT1_2;
		assert.isAbove(shadeAlpha(cx + 0.02, cy + 0.02, rect, c), 0.25);
		assert.isAbove(shadeAlpha(rect.x0 + 1, rect.y0 + 1, rect, c), 0.3);
		// Square, the same point is well in.
		assert.isBelow(
			shadeAlpha(cx + 1.5, cy + 1.5, rect, 0),
			shadeAlpha(cx + 1.5, cy + 1.5, rect, c),
		);
	});
});
