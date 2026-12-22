import { assert, describe, test } from "vitest";
import { quadCell } from "./quadCell.ts";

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
