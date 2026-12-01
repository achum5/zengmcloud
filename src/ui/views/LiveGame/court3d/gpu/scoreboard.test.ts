import { assert, describe, test } from "vitest";
import { arenaSpecFor } from "../arenaSpec.ts";
import {
	BOARD_MATERIALS,
	BOARD_STYLES,
	type BoardData,
	type BoardStyle,
	parseBoard,
} from "./scoreboard.ts";

// A board as scoreboard.py exports it.
const load = async (style: BoardStyle): Promise<BoardData> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(
		`public/img/arena/board-${style}.bin`,
	);
	return parseBoard(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

// The pictures jumbotron.ts's boardPicture paints, by the region's name.
const NAMES = new Set([
	"mainLong",
	"mainEnd",
	"wrap",
	"barLong",
	"barEnd",
	"barRound",
	"cornerBar",
	"cornerMain",
	"topSide",
	"lower",
	"belly",
]);

describe("the boards over center court built in Blender", () => {
	for (const style of BOARD_STYLES) {
		test(`${style}: read as the card draws it`, async () => {
			const b = await load(style);
			assert.strictEqual(b.style, style);
			assert.isAbove(b.points, 0);
			assert.isAbove(b.count, 0);
			assert.strictEqual(b.count % 3, 0);
			assert.isAbove(b.brightest, 0);
			for (const i of b.index) {
				assert.isBelow(i, b.points);
			}
			for (let k = 0; k < b.points; k++) {
				assert.isBelow(b.mat[k * 4]!, BOARD_MATERIALS.length);
			}
		});

		test(`${style}: hung over center court, above the baskets`, async () => {
			const b = await load(style);
			const [x0, y0, z0, x1, y1, z1] = b.box;
			assert.isBelow(x0, 47);
			assert.isAbove(x1, 47);
			assert.isBelow(y0, 25);
			assert.isAbove(y1, 25);
			// (Its bottom well over the rims; the cables up to the roof.)
			assert.isAbove(z0, 20);
			assert.isAbove(z1, z0 + 15);
		});

		test(`${style}: each screen inside its own picture`, async () => {
			const b = await load(style);
			const [w, h] = b.atlas;
			assert.isAtMost(w, 2048);
			assert.isAtMost(h, 2048);
			const regions = Object.values(b.regions);
			assert.isAbove(regions.length, 0);
			for (const name of Object.keys(b.regions)) {
				assert.isTrue(NAMES.has(name), name);
			}
			for (const r of regions) {
				assert.isAtLeast(r.x, 0);
				assert.isAtLeast(r.y, 0);
				assert.isAtMost(r.x + r.w, w);
				assert.isAtMost(r.y + r.h, h);
				for (const q of regions) {
					if (q !== r) {
						assert.isFalse(
							r.x < q.x + q.w &&
								q.x < r.x + r.w &&
								r.y < q.y + q.h &&
								q.y < r.y + r.h,
							"regions overlap",
						);
					}
				}
			}
			// (A screen's corners each within one region, as painted.)
			const screen = BOARD_MATERIALS.indexOf("screen");
			let screens = 0;
			for (let k = 0; k < b.points; k++) {
				if (b.mat[k * 4] !== screen) {
					continue;
				}
				screens += 1;
				const x = (b.uv[k * 2]! / 65535) * w;
				const y = (b.uv[k * 2 + 1]! / 65535) * h;
				assert.isTrue(
					regions.some(
						(r) =>
							x >= r.x - 0.01 &&
							x <= r.x + r.w + 0.01 &&
							y >= r.y - 0.01 &&
							y <= r.y + r.h + 0.01,
					),
					`screen point ${k} at ${x}, ${y}`,
				);
			}
			assert.isAbove(screens, 0);
		});
	}

	test("each arena's board is one of its kind of board", () => {
		const seen = new Set<BoardStyle>();
		for (let tid = 0; tid < 60; tid++) {
			const spec = arenaSpecFor({
				abbrev: `T${tid}`,
				region: `Region ${tid}`,
				name: `Name ${tid}`,
				colors: ["#123456", "#abcdef", "#ffffff"],
			});
			const { style, board } = spec.jumbotron;
			seen.add(board);
			assert.include(
				style === "cube"
					? ["cube", "tower"]
					: style === "halo"
						? ["halo", "ring"]
						: ["wide"],
				board,
			);
		}
		assert.strictEqual(seen.size, BOARD_STYLES.length);
	});
});
