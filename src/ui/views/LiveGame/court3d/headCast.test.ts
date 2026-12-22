import { describe, expect, test } from "vitest";
import {
	CAST,
	CAST_POINTS,
	castHead,
	castOf,
	letGoWhole,
	parseLocks,
	wayIn,
} from "./headCast.ts";
import { layersFrom, SMALL_TILE } from "./faceLayers.ts";
import {
	HEAD_POINT,
	HEAD_SMALL,
	headField,
	headMeshes,
	type HeadDeep,
} from "./headGeo.ts";
import { CARD_FILES, cardsAtlas } from "./hairCards.ts";

const SKIN = [200, 150, 110] as const;
// A head drawn as an oval of skin (see headWorker.test.ts), made small.
const small = (): HeadDeep => {
	const { w, h } = SMALL_TILE;
	const scale = w / 400;
	const all = new Uint8ClampedArray(w * h * 4);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const X = (x + 0.5) / scale;
			const Y = (y + 0.5) / scale;
			if (((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1) {
				all.set([...SKIN, 255], (y * w + x) * 4);
			}
		}
	}
	const field = headField(layersFrom([all, all.slice()], SMALL_TILE), {
		skin: SKIN,
		hair: [30, 20, 15],
		bald: true,
		long: false,
		small: true,
	});
	return headMeshes(field!, HEAD_SMALL.cells, undefined, HEAD_SMALL.first);
};

describe("a head seen small, cast from his own", () => {
	const deep = small();
	const cast = castHead(deep, new Map())!;
	const at = (i: number) =>
		[0, 1, 2].map((k) => cast.points[i * 4 + k]! / CAST.unit);
	test("as big as he is, every way", () => {
		const mesh = deep.meshes[0]!.points;
		for (const k of [0, 1, 2]) {
			const his: number[] = [];
			for (let i = 0; i < mesh.length; i += HEAD_POINT) {
				his.push(mesh[i + k]!);
			}
			const its = Array.from({ length: CAST_POINTS }, (_, i) => at(i)[k]!);
			for (const end of [Math.min, Math.max]) {
				const whole = end(...his);
				// (Within a few hundredths of his head's height.)
				expect(Math.abs(end(...its) - whole)).toBeLessThan(14);
			}
		}
	});
	test("round him to where it began: its last points its first", () => {
		for (let j = 0; j <= CAST.down; j++) {
			const from = j * (CAST.across + 1);
			expect(at(from + CAST.across)).toEqual(at(from));
		}
	});
	test("his skin his skin's color, front and back", () => {
		const { w, h } = CAST.pic;
		for (const x of [0, w / 4, w / 2]) {
			const o = ((h / 2) * w + x) * 4;
			expect(cast.pic[o + 3]).toBeGreaterThan(128);
			for (let k = 0; k < 3; k++) {
				expect(Math.abs(cast.pic[o + k]! - SKIN[k]!)).toBeLessThan(40);
			}
		}
	});
	test("a few KB of him kept, and none of the head it was cast from", () => {
		expect(cast.points.byteLength + cast.pic.byteLength).toBeLessThan(21_000);
		const light = castOf({ ...deep, cast });
		expect(light.cast).toBe(cast);
		expect(light.meshes.length).toBe(0);
		expect(light.pic.data.length + light.bump.data.length).toBe(0);
		expect(light.reach).toBeGreaterThanOrEqual(deep.reach);
	});
	test("the heavy of it let go of, all of what is kept still there", () => {
		const whole = small();
		const made = castHead(whole, new Map())!;
		const light = castOf({ ...whole, cast: made });
		letGoWhole(whole);
		expect(whole.pic.data.length).toBe(0);
		expect(whole.meshes[0]!.points.length).toBe(0);
		expect(light.cast!.points.length).toBe(CAST_POINTS * 4);
		expect(light.cast!.pic.some((v) => v > 0)).toBe(true);
	});
	test("which way it faces, in one number and back", () => {
		for (const [x, y, z] of [
			[0, 0, 1],
			[0, 0, -1],
			[0.6, -0.64, 0.48],
			[-0.48, 0.6, -0.64],
			[-1, 0, 0],
		] as const) {
			// (As gpu/headCasts.ts reads it.)
			const way = wayIn(x, y, z) + 32768;
			let u = (way >> 8) / 127.5 - 1;
			let v = (way & 255) / 127.5 - 1;
			const n = 1 - Math.abs(u) - Math.abs(v);
			if (n < 0) {
				[u, v] = [
					(1 - Math.abs(v)) * (u < 0 ? -1 : 1),
					(1 - Math.abs(u)) * (v < 0 ? -1 : 1),
				];
			}
			const l = Math.hypot(u, v, n);
			expect((u * x + v * y + n * z) / l).toBeGreaterThan(0.999);
		}
	});
});

test("every picture of locks his hair's cards have, small too (see tools/hair/small.py)", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const b: Uint8Array = fs.readFileSync("public/img/hair/cards/small.bin");
	const locks = parseLocks(
		b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) as ArrayBuffer,
	);
	const names = Object.keys(CARD_FILES).map((id) => cardsAtlas(id).name);
	for (const name of new Set(names)) {
		const pic = locks.get(name);
		expect(pic, name).toBeDefined();
		expect(pic!.px.length).toBe(pic!.w * pic!.h * 2);
		// (Some of it hair.)
		expect(pic!.px.some((v, i) => i % 2 === 1 && v > 128)).toBe(true);
	}
});
