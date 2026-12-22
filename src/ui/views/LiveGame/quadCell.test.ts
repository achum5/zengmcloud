import { assert, describe, test } from "vitest";
import { focusCells, QUAD_GAP, quadCell, type FocusCells } from "./quadCell.ts";

describe("ui/views/LiveGame/quadCell", () => {
	test("on the page: half the width each", () => {
		assert.deepEqual(quadCell({ n: 4, width: 836 }), {
			width: 416,
			ratio: "4 / 3",
		});
		assert.deepEqual(quadCell({ n: 4, width: 1204 }), {
			width: 600,
			ratio: "16 / 9",
		});
	});

	test("full size: as big as the screen takes all of them", () => {
		// (As wide as it goes; as tall as it goes.)
		assert.deepEqual(quadCell({ n: 4, width: 1440, height: 900 }), {
			width: 718,
			ratio: "16 / 9",
		});
		assert.deepEqual(quadCell({ n: 3, width: 2560, height: 1000 }), {
			width: 885,
			ratio: "16 / 9",
		});
		assert.deepEqual(quadCell({ n: 4, width: 1024, height: 768 }), {
			width: 509,
			ratio: "4 / 3",
		});
		// (Two: side by side, the whole height theirs.)
		assert.deepEqual(quadCell({ n: 2, width: 1440, height: 500 }), {
			width: 718,
			ratio: "16 / 9",
		});
	});
});

describe("ui/views/LiveGame/focusCells", () => {
	const heightOf = ({ width, ratio }: FocusCells["big"]) =>
		ratio === "16 / 9" ? (width * 9) / 16 : (width * 3) / 4;
	const SCREENS = [
		[1280, 720],
		[1440, 900],
		[1592, 870],
		[1920, 1080],
		[2560, 1440],
		[1024, 1366],
		[844, 390],
		[390, 844],
		[375, 667],
	] as const;

	test("all of them on the screen, the big one the biggest", () => {
		for (const [width, height] of SCREENS) {
			for (const n of [0, 1, 2, 3]) {
				if (n > 1 && Math.min(width, height) < 560) {
					// (A phone has two at most.)
					continue;
				}
				const { big, side, way } = focusCells({ n, width, height });
				const across =
					way === "beside"
						? big.width + QUAD_GAP + side.width
						: way === "row"
							? Math.max(big.width, n * side.width + (n - 1) * QUAD_GAP)
							: big.width;
				const sides =
					way === "row" && n > 0
						? heightOf(side)
						: n * heightOf(side) + (n - 1) * QUAD_GAP;
				const down =
					n === 0
						? heightOf(big)
						: way === "beside"
							? Math.max(heightOf(big), sides)
							: heightOf(big) + QUAD_GAP + sides;
				const at = `${n} with it on ${width}x${height}`;
				assert.isAtMost(across, width, at);
				assert.isAtMost(down, height + 0.01, at);
				assert.isAtLeast(big.width, side.width, at);
				// (Not lost in the middle of it.)
				assert.isTrue(across > 0.6 * width || down > 0.9 * height, at);
			}
		}
	});

	test("a wide screen: down its side; a phone upright: under it, as big", () => {
		assert.deepEqual(focusCells({ n: 3, width: 1920, height: 1080 }), {
			big: { width: 1440, ratio: "16 / 9" },
			side: { width: 476, ratio: "4 / 3" },
			way: "beside",
		});
		const { big, side, way } = focusCells({ n: 1, width: 390, height: 844 });
		assert.strictEqual(way, "column");
		assert.deepEqual(big, side);
		assert.strictEqual(big.width, 390);
	});
});
