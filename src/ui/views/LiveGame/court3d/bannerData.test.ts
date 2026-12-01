import { assert, describe, test } from "vitest";
import {
	type Banners,
	CLOTH_STRIDE,
	HARD_STRIDE,
	hangBanners,
	parseBanners,
} from "./bannerData.ts";

// The banners as banners.py exports them.
const load = async (): Promise<Banners> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/banners.bin");
	return parseBanners(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("the banners built in Blender", () => {
	test("read as the card draws them", async () => {
		const b = await load();
		assert.isAtLeast(b.variants, 2);
		assert.strictEqual(b.cloth.length, b.variants * b.points * CLOTH_STRIDE);
		assert.strictEqual(b.clothIndex.length % 3, 0);
		for (const i of b.clothIndex) {
			assert.isBelow(i, b.points);
		}
		assert.strictEqual(b.hard.length, b.hardPoints * HARD_STRIDE);
		assert.strictEqual(b.hardIndex.length % 3, 0);
		for (const i of b.hardIndex) {
			assert.isBelow(i, b.hardPoints);
		}
	});

	test("each hangs from its pole, as wide and long as the banner, its face all on it", async () => {
		const b = await load();
		const v = new DataView(b.cloth.buffer, b.cloth.byteOffset);
		for (let k = 0; k < b.variants; k++) {
			let x0 = Infinity;
			let x1 = -Infinity;
			let z0 = Infinity;
			let z1 = -Infinity;
			let deep = 0;
			const us: number[] = [];
			for (let p = 0; p < b.points; p++) {
				const at = (k * b.points + p) * CLOTH_STRIDE;
				const x = v.getFloat32(at, true);
				const y = v.getFloat32(at + 4, true);
				const z = v.getFloat32(at + 8, true);
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x);
				z0 = Math.min(z0, z);
				z1 = Math.max(z1, z);
				deep = Math.max(deep, Math.abs(y));
				us.push(v.getUint16(at + 16, true), v.getUint16(at + 18, true));
			}
			// (A little narrower than flat: its folds.)
			assert.approximately(x1 - x0, b.w, 0.4);
			assert.isAtMost(z1, 0.2);
			assert.approximately(-z0, b.h, 0.4);
			// (Folded, a little, not flat - nor blown about.)
			assert.isAbove(deep, 0.12);
			assert.isBelow(deep, 1);
			assert.strictEqual(Math.min(...us), 0);
			assert.strictEqual(Math.max(...us), 65535);
		}
	});

	test("the cables, and only they, go up to the steel", async () => {
		const b = await load();
		const v = new DataView(b.hard.buffer, b.hard.byteOffset);
		let up = 0;
		for (let p = 0; p < b.hardPoints; p++) {
			const at = p * HARD_STRIDE;
			if (v.getUint8(at + 27) === 255) {
				up++;
				assert.isAbove(v.getFloat32(at + 8, true), 1);
			} else {
				assert.isBelow(v.getFloat32(at + 8, true), 0.5);
			}
		}
		assert.isAtLeast(up, 2 * 4);
	});
});

describe("where the banners hang", () => {
	const at = { y: -93, z: 108, middle: 47, across: 150 };
	test("none, for none", () => {
		assert.deepEqual(hangBanners(0, 3, 6, at), []);
	});

	test("in a row along the middle of the court, never into each other", () => {
		for (const n of [1, 2, 5, 12, 30, 60]) {
			const hung = hangBanners(n, 3, 6, at);
			assert.strictEqual(hung.length, n);
			const mid = (hung[0]!.x + hung.at(-1)!.x) / 2;
			assert.approximately(mid, 47, 1e-9);
			assert.isAtMost(hung.at(-1)!.x - hung[0]!.x, at.across);
			for (let i = 1; i < n; i++) {
				const gap = hung[i]!.x - hung[i - 1]!.x;
				assert.isAbove(gap, hung[i]!.scale * (6 + 0.6));
			}
			for (const h of hung) {
				assert.isAtMost(h.scale, 1);
				assert.isAbove(h.scale, 0.2);
				assert.isBelow(Math.abs(h.yaw), 0.05);
				assert.oneOf(h.variant, [0, 1, 2]);
				assert.strictEqual(h.y, at.y);
				assert.strictEqual(h.z, at.z);
			}
		}
	});

	test("a few of them, full size and not all hung the same way", () => {
		const hung = hangBanners(6, 3, 6, at);
		assert.strictEqual(hung[0]!.scale, 1);
		assert.isAbove(new Set(hung.map((h) => h.variant)).size, 1);
	});
});
