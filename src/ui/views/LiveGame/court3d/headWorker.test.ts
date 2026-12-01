import { describe, expect, test } from "vitest";
import type { HeadLayers } from "./headGeo.ts";
import { buildHeadDeep } from "./headWorker.ts";

// A head drawn as an oval of skin, as faces.js would have it in layers.
const oval = (): HeadLayers => {
	const scale = 0.4;
	const w = 160;
	const h = 240;
	const L: HeadLayers = {
		w,
		h,
		x0: 0,
		y0: 0,
		scale,
		pic: new Uint8ClampedArray(w * h * 4),
		head: new Uint8Array(w * h),
		ear: new Uint8Array(w * h),
		hair: new Uint8Array(w * h),
		hairBg: new Uint8Array(w * h),
		band: new Uint8Array(w * h),
	};
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const X = (x + 0.5) / scale;
			const Y = (y + 0.5) / scale;
			if (((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1) {
				L.head[y * w + x] = 255;
				L.pic.set([200, 150, 110, 255], (y * w + x) * 4);
			}
		}
	}
	return L;
};
const TONE = {
	skin: [200, 150, 110],
	hair: [30, 20, 15],
	bald: true,
	long: false,
} as const;

describe("a head built off the page", () => {
	test("with no worker to be had: built here, the way asked", async () => {
		let asked = 0;
		const deep = await buildHeadDeep(oval(), TONE, async (l, t) => {
			asked++;
			const { headField, headMeshes } = await import("./headGeo.ts");
			const field = headField(l, t);
			return field ? headMeshes(field) : undefined;
		});
		expect(asked).toBe(1);
		expect(deep?.meshes.length).toBeGreaterThan(0);
		expect(deep!.meshes[0]!.points.length).toBeGreaterThan(0);
	});
	test("and all at once if no way is given", async () => {
		const deep = await buildHeadDeep(oval(), TONE);
		expect(deep?.pic.w).toBeGreaterThan(0);
	});
});
