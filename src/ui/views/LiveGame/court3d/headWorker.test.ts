import { generate } from "facesjs";
import { describe, expect, test } from "vitest";
import { TILE } from "./faceLayers.ts";
import { buildHeadDeep, planHead } from "./headWorker.ts";

// A head drawn as an oval of skin, as faces.js would have it: the picture
// of all of him, and of his head by itself.
const oval = () => {
	const { w, h } = TILE;
	const scale = w / 400;
	const all = new Uint8ClampedArray(w * h * 4);
	const head = new Uint8ClampedArray(w * h * 4);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const X = (x + 0.5) / scale;
			const Y = (y + 0.5) / scale;
			if (((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1) {
				all.set([200, 150, 110, 255], (y * w + x) * 4);
				head.set([200, 150, 110, 255], (y * w + x) * 4);
			}
		}
	}
	return [all, head];
};
const TONE = {
	skin: [200, 150, 110],
	hair: [30, 20, 15],
	bald: true,
	long: false,
} as const;

describe("a head made off the page", () => {
	test("with no worker to be had: made here", async () => {
		const deep = await buildHeadDeep(oval(), TONE);
		expect(deep?.meshes.length).toBeGreaterThan(0);
		expect(deep!.meshes[0]!.points.length).toBeGreaterThan(0);
		expect(deep?.pic.w).toBeGreaterThan(0);
	});
	test("his face's drawings written without the page, one a layer", async () => {
		const face = generate();
		const { tiles, tone } = await planHead({
			face,
			colors: ["#ce1141", "#000000", "#ffffff"],
			capOn: false,
			bare: false,
			grow: true,
			beards: true,
			drawn: true,
			sculpt: false,
		});
		expect(tiles.length).toBe(13);
		// (All of him, and his head.)
		expect(tiles[0]).toContain("<svg");
		expect(tiles[1]).toContain("<path");
		expect(tone.drawn).toBe(true);
		expect(tone.skin.length).toBe(3);
	});
});
