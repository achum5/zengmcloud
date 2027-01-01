import { assert, describe, test } from "vitest";
import {
	BANNER_SHAPE_KEYS,
	BANNER_SHAPES,
	type BannerShape,
} from "../../../../common/realBanners.ts";
import type { BannerFace } from "./bannerStyle.ts";
import { bannersHung } from "./arena.ts";
import {
	type BannerRun,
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
	test("every shape a team's can be cut in, read as the card draws them", async () => {
		const b = await load();
		assert.sameMembers(
			b.shapes.map((s) => s.shape),
			BANNER_SHAPE_KEYS,
		);
		for (const s of b.shapes) {
			assert.isAtLeast(s.variants, 2);
			assert.strictEqual(s.cloth.length, s.variants * s.points * CLOTH_STRIDE);
			assert.strictEqual(s.clothIndex.length % 3, 0);
			for (const i of s.clothIndex) {
				assert.isBelow(i, s.points);
			}
			assert.strictEqual(s.hard.length, s.hardPoints * HARD_STRIDE);
			assert.strictEqual(s.hardIndex.length % 3, 0);
			for (const i of s.hardIndex) {
				assert.isBelow(i, s.hardPoints);
			}
			const shape = BANNER_SHAPES[s.shape as BannerShape];
			assert.approximately(s.w, shape.ft, 1e-4);
			assert.approximately(s.h, shape.ft * shape.aspect, 1e-3);
		}
	});

	test("each hangs from its pole, as wide and long as its shape, its face all on it", async () => {
		const b = await load();
		for (const s of b.shapes) {
			const v = new DataView(s.cloth.buffer, s.cloth.byteOffset);
			for (let k = 0; k < s.variants; k++) {
				let x0 = Infinity;
				let x1 = -Infinity;
				let z0 = Infinity;
				let z1 = -Infinity;
				let deep = 0;
				const us: number[] = [];
				for (let p = 0; p < s.points; p++) {
					const at = (k * s.points + p) * CLOTH_STRIDE;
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
				assert.approximately(x1 - x0, s.w, 0.5, s.shape);
				assert.isAtMost(z1, 0.2);
				assert.approximately(-z0, s.h, 0.5, s.shape);
				// (Folded, a little, not flat - nor blown about.)
				assert.isAbove(deep, 0.12, s.shape);
				assert.isBelow(deep, 1, s.shape);
				assert.strictEqual(Math.min(...us), 0);
				assert.strictEqual(Math.max(...us), 65535);
			}
		}
	});

	test("the cables, and only they, go up to the steel", async () => {
		const b = await load();
		for (const s of b.shapes) {
			const v = new DataView(s.hard.buffer, s.hard.byteOffset);
			let up = 0;
			for (let p = 0; p < s.hardPoints; p++) {
				const at = p * HARD_STRIDE;
				if (v.getUint8(at + 27) === 255) {
					up++;
					assert.isAbove(v.getFloat32(at + 8, true), 1);
				} else {
					assert.isBelow(v.getFloat32(at + 8, true), 0.5);
				}
			}
			assert.isAtLeast(up, 2 * 4);
		}
	});
});

describe("where the banners hang", () => {
	const far: BannerRun = {
		x: 47,
		y: -93,
		z: 108,
		dx: 1,
		dy: 0,
		length: 150,
		yaw: 0,
	};
	const end: BannerRun = {
		x: -60,
		y: 25,
		z: 108,
		dx: 0,
		dy: -1,
		length: 60,
		yaw: -Math.PI / 2,
	};
	const six = (n: number) =>
		Array.from({ length: n }, () => ({ w: 6, variants: 3 }));
	test("none, for none", () => {
		assert.deepEqual(hangBanners([], [far]), []);
	});

	test("in a row along the middle of the court, never into each other", () => {
		for (const n of [1, 2, 5, 12, 30, 60]) {
			const hung = hangBanners(six(n), [far]);
			assert.strictEqual(hung.length, n);
			const mid = (hung[0]!.x + hung.at(-1)!.x) / 2;
			assert.approximately(mid, 47, 1e-9);
			assert.isAtMost(hung.at(-1)!.x - hung[0]!.x, far.length);
			for (let i = 1; i < n; i++) {
				const gap = hung[i]!.x - hung[i - 1]!.x;
				assert.isAbove(gap, hung[i]!.scale * 6);
			}
			for (const h of hung) {
				assert.isAtMost(h.scale, 1);
				assert.isAbove(h.scale, 0.1);
				assert.isBelow(Math.abs(h.yaw), 0.05);
				assert.oneOf(h.variant, [0, 1, 2]);
				assert.strictEqual(h.y, far.y);
				assert.strictEqual(h.z, far.z);
			}
		}
	});

	test("a few of them, full size and not all hung the same way", () => {
		const hung = hangBanners(six(6), [far]);
		assert.strictEqual(hung[0]!.scale, 1);
		assert.isAbove(new Set(hung.map((h) => h.variant)).size, 1);
	});

	test("too many for the far side at near full size: the rest over the end, facing the floor", () => {
		const hung = hangBanners(six(40), [far, end]);
		assert.strictEqual(hung.length, 40);
		const onFar = hung.filter((h) => h.y === far.y);
		const onEnd = hung.filter((h) => h.x === end.x);
		assert.strictEqual(onFar.length + onEnd.length, 40);
		assert.isAbove(onEnd.length, 0);
		assert.isAtLeast(onFar[0]!.scale, 0.8);
		for (const h of onEnd) {
			assert.approximately(h.yaw, -Math.PI / 2, 0.05);
		}
		// (Hung in order: the far side's first.)
		assert.isTrue(hung.slice(0, onFar.length).every((h) => h.y === far.y));
	});

	test("the titles on their own run, the numbers on the next", () => {
		const banners = [
			{ w: 6, variants: 2, number: true },
			{ w: 6, variants: 2 },
			{ w: 6, variants: 2, number: true },
			{ w: 6, variants: 2 },
		];
		const hung = hangBanners(banners, [{ ...far, titles: true }, end]);
		for (const [i, b] of banners.entries()) {
			assert.strictEqual(hung[i]!.y === far.y, !b.number);
			assert.strictEqual(hung[i]!.x === end.x, !!b.number);
		}
	});

	test("a reserved end wall takes numbers even when titles come first", () => {
		const banners = [
			{ w: 6, variants: 2 },
			{ w: 6, variants: 2, number: true },
			{ w: 6, variants: 2 },
		];
		const hung = hangBanners(banners, [{ ...end, numbersOnly: true }, far]);
		assert.strictEqual(hung[1]!.x, end.x);
		assert.strictEqual(hung[0]!.y, far.y);
		assert.strictEqual(hung[2]!.y, far.y);
	});

	test("round a curve, each facing its middle", () => {
		const round = 100;
		const hung = hangBanners(six(9), [{ ...end, length: 200, round }]);
		// (The curve's middle: that far in front of the run's.)
		const cx = end.x - Math.sin(end.yaw) * round;
		const cy = end.y + Math.cos(end.yaw) * round;
		for (const h of hung) {
			const [x, y] = [cx - h.x, cy - h.y];
			assert.approximately(Math.hypot(x, y), round, 1e-6);
			assert.isAbove(
				(-Math.sin(h.yaw) * x + Math.cos(h.yaw) * y) / round,
				0.99,
			);
		}
	});

	test("as wide as each is", () => {
		const hung = hangBanners(
			[
				{ w: 11, variants: 2 },
				{ w: 5.5, variants: 2 },
				{ w: 6, variants: 2 },
			],
			[far],
		);
		assert.approximately(
			hung[1]!.x - hung[0]!.x,
			11 / 2 + 0.42 * 11 + 5.5 / 2,
			1e-9,
		);
	});
});

describe("what hangs", () => {
	const info = {
		titles: [2030, 2034],
		retired: [{ number: "7", name: "One" }],
	};
	const face: BannerFace = {
		shape: "rect",
		scale: 1,
		back: "#ffffff",
		paint: () => {},
	};
	const shapes = (faces: BannerFace[]) => faces.map((f) => f.shape);

	test("the league's titles and numbers, nothing in a league with none", () => {
		assert.deepEqual(shapes(bannersHung(undefined, info)), [
			"notch",
			"notch",
			"notch",
		]);
		assert.deepEqual(
			bannersHung(undefined, { titles: [], retired: [] }, undefined, {
				faces: [],
				kinds: new Set(["div", "retired"]),
			}),
			[],
		);
	});

	test("a title won by a team whose style has no title banner", () => {
		assert.deepEqual(
			shapes(
				bannersHung(undefined, info, undefined, {
					faces: [face],
					kinds: new Set(["div", "retired"]),
				}),
			),
			["notch", "notch", "rect"],
		);
		assert.deepEqual(
			shapes(
				bannersHung(undefined, info, undefined, {
					faces: [face, face, face],
					kinds: new Set(["title", "retired"]),
				}),
			),
			["rect", "rect", "rect"],
		);
	});
});
