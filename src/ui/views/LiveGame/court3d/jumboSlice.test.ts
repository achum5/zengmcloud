import { afterEach, assert, test, vi } from "vitest";
import type { PicCanvas } from "./canvases.ts";
import { jumboSlice } from "./jumbotron.ts";
import { paintedAgain, sentToCard } from "./letGo.ts";

afterEach(() => { vi.unstubAllGlobals(); });

test("The Barn ribbon can be sliced after the bowl uploads it", () => {
	const drawImage = vi.fn();
	vi.stubGlobal("OffscreenCanvas", class {
		getContext() {
			return {
				drawImage,
			};
		}
	});

	const ribbon = { width: 400, height: 20 } as PicCanvas;
	const repaint = vi.fn(() => {
		ribbon.width = 400;
		ribbon.height = 20;
	});
	paintedAgain(ribbon, repaint);
	sentToCard(ribbon);
	assert.equal(ribbon.width, 0);
	const strip = jumboSlice(ribbon, 0.75, 1.25);
	assert.equal(strip.width, 200);
	assert.equal(strip.height, 20);
	assert.equal(drawImage.mock.calls.length, 2);
	assert.equal(ribbon.width, 0);
	assert.strictEqual(jumboSlice(ribbon, 0.75, 1.25), strip);
	assert.equal(repaint.mock.calls.length, 1);
});
