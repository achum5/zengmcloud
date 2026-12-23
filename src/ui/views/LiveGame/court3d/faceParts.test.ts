import { describe, expect, test } from "vitest";
import {
	type FaceParts,
	facePartsOf,
	parsePart,
	partPlacements,
	type PartFeature,
} from "./faceParts.ts";

// faces.js's own transforms of its parts (display(), read back off each
// part's <g> in a browser - SVGTransformList.consolidate()), a face each.
const FACES_JS: {
	f: PartFeature;
	fat: number;
	bbox: [number, number, number, number];
	want: number[][];
}[] = [
	{
		f: { part: "nose", id: "nose3", size: 1.16 },
		fat: 0.42,
		bbox: [175, 380, 50, 20],
		want: [[1.16, 0, 0, 1.16, -32, -82.4]],
	},
	{
		f: { part: "nose", id: "small", size: 0.8, flip: true },
		fat: 0.6,
		bbox: [180.07, 378.58, 47.951, 19.386],
		want: [[-0.8, 0, 0, 0.8, 363.2366, 59.3816]],
	},
	{
		f: { part: "nose", id: "pinocchio", size: 0.98 },
		fat: 0.06,
		bbox: [40, 32.5, 22.222, 37.5],
		want: [[0.98, 0, 0, 0.98, 161.0222, 319.775]],
	},
	{
		f: { part: "nose", id: "nose4", size: 0.82, flip: true },
		fat: 0.11,
		bbox: [1, 1, 20, 50],
		want: [[-0.82, 0, 0, 0.82, 199.02, 348.68]],
	},
	{
		f: { part: "eye", id: "female11", angle: -4 },
		fat: 0.11,
		bbox: [120.3, 307.5, 54, 46],
		want: [
			[0.9976, -0.0698, 0.0698, 0.9976, -29.9957, -9.4198],
			[-0.9976, -0.0698, -0.0698, 0.9976, 429.9957, -9.4198],
		],
	},
	{
		f: { part: "eyebrow", id: "eyebrow4", angle: 1 },
		fat: 0.11,
		bbox: [1, 1, 60, 15],
		want: [
			[0.9998, 0.0175, -0.0175, 0.9998, 109.1531, 260.9603],
			[-0.9998, 0.0175, 0.0175, 0.9998, 290.8469, 260.9603],
		],
	},
	{
		f: { part: "mouth", id: "mouth", flip: true },
		fat: 0.11,
		bbox: [3.25, 3, 57.5, 17.222],
		want: [[-1, 0, 0, 1, 232, 428.3889]],
	},
	{
		f: { part: "ear", id: "ear1", size: 0.73 },
		fat: 0.11,
		bbox: [3, 3, 40, 62.8],
		want: [
			[0.73, 0, 0, 0.73, 56.1607, 297.698],
			[-0.73, 0, 0, 0.73, 343.8393, 297.698],
		],
	},
	{
		f: { part: "smileLine", id: "line4", size: 1.63 },
		fat: 0.6,
		bbox: [0, 1, 6, 19],
		want: [
			[1.63, 0, 0, 1.63, 145.11, 417.885],
			[-1.63, 0, 0, 1.63, 254.89, 417.885],
		],
	},
	{
		f: { part: "head", id: "female1" },
		fat: 0.11,
		bbox: [49.346, 104.733, 301.107, 395.572],
		want: [[0.822, 0, 0, 1, 35.582, 0]],
	},
	{
		f: { part: "facialHair", id: "goatee6" },
		fat: 0.42,
		bbox: [149.442, 405, 101.115, 110],
		want: [[0.884, 0, 0, 1, 23.2, 0]],
	},
	{
		f: { part: "hair", id: "longHair", flip: true },
		fat: 0.11,
		bbox: [20, 91.8, 360, 289.3],
		want: [[-0.822, 0, 0, 1, 364.4, 0]],
	},
];

// A part's file as built (public/img/heads/parts) - node's fs, kept out
// of the page build.
const readPart = async (part: string) => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const f: Uint8Array = fs.readFileSync(`public/img/heads/parts/${part}.bin`);
	return parsePart(
		f.buffer.slice(f.byteOffset, f.byteOffset + f.byteLength) as ArrayBuffer,
	);
};

describe("faces.js parts as 3D objects", () => {
	test("each part placed with faces.js's own transform", () => {
		for (const { f, fat, bbox, want } of FACES_JS) {
			const got = partPlacements(f, bbox, { fatness: fat });
			expect(got.length, f.part).toBe(want.length);
			got.forEach((m, i) => {
				m.forEach((v, k) => {
					expect(v, `${f.part} ${f.id} ${i}`).toBeCloseTo(want[i]![k]!, 2);
				});
			});
		}
	});
	test("his face's parts with 3D objects, as faces.js has them", () => {
		const parts = facePartsOf({
			fatness: 0.3,
			nose: { id: "nose4", size: 1.2, flip: true },
			mouth: { id: "smile", flip: false },
		} as never) as FaceParts;
		expect(parts.fatness).toBe(0.3);
		expect(parts.features).toContainEqual({
			part: "nose",
			id: "nose4",
			size: 1.2,
			flip: true,
		});
	});
	test("a part's file read back", () => {
		const meta = JSON.stringify({
			part: "nose",
			q: 128,
			paint: "skin",
			rest: "face",
			replaces: ["nose"],
			ids: {
				a: {
					bbox: [0, 0, 10, 10],
					lods: [{ nv: 3, nt: 1, pos: 0, nor: 20, shade: 24, idx: 28 }],
				},
			},
		});
		const hj = new TextEncoder().encode(
			meta.padEnd(Math.ceil(meta.length / 4) * 4),
		);
		const buf = new ArrayBuffer(8 + hj.length + 36);
		const b = new Uint8Array(buf);
		b.set(new TextEncoder().encode("FPK1"));
		new DataView(buf).setUint32(4, hj.length, true);
		b.set(hj, 8);
		const at = 8 + hj.length;
		new Int16Array(buf, at, 9).set([0, 0, 0, 1280, 0, 0, 0, 1280, 256]);
		new Uint16Array(buf, at + 28, 3).set([0, 1, 2]);
		const kit = parsePart(buf);
		expect(kit.ids.a!.lods[0]!.pos[8]).toBe(256);
		expect([...kit.ids.a!.lods[0]!.idx]).toEqual([0, 1, 2]);
		expect(kit.replaces).toEqual(["nose"]);
	});
	test("a line's relief read back: his skin's own height round it, how shaded in it", () => {
		const meta = JSON.stringify({
			part: "smileLine",
			q: 32,
			paint: "skin",
			rest: "face",
			replaces: [],
			ids: {
				a: {
					bbox: [0, 0, 10, 10],
					lods: [],
					relief: { x0: 1, y0: 2, res: 1, w: 3, h: 2, top: 4, lo: -2, at: 0 },
				},
			},
		});
		const hj = new TextEncoder().encode(
			meta.padEnd(Math.ceil(meta.length / 4) * 4),
		);
		const buf = new ArrayBuffer(8 + hj.length + 12);
		const b = new Uint8Array(buf);
		b.set(new TextEncoder().encode("FPK1"));
		new DataView(buf).setUint32(4, hj.length, true);
		b.set(hj, 8);
		b.set([0, 85, 255, 1, 2, 3, 9, 9, 9, 9, 9, 200], 8 + hj.length);
		const r = parsePart(buf).ids.a!.relief!;
		expect(r).toMatchObject({ x0: 1, y0: 2, w: 3, h: 2, top: 4, lo: -2 });
		expect([...r.z]).toEqual([0, 85, 255, 1, 2, 3]);
		expect([...r.d]).toEqual([9, 9, 9, 9, 9, 200]);
	});
	test("each line on his face a crease in his skin, nothing drawn", async () => {
		for (const part of ["eyeLine", "smileLine", "miscLine"]) {
			const kit = await readPart(part);
			const ids = Object.keys(kit.ids);
			expect(ids.length, part).toBeGreaterThan(3);
			for (const id of ids) {
				const one = kit.ids[id]!;
				expect(one.lods, `${part} ${id}`).toEqual([]);
				const dark = Math.max(...one.relief!.d);
				if (part === "smileLine") {
					// (No line cut beside his mouth at rest: a soft fold of his
					// cheek - Alex, 12-23.)
					expect(one.relief!.lo, `${part} ${id}`).toBeGreaterThan(-0.3);
					expect(one.relief!.top, `${part} ${id}`).toBeGreaterThan(0.8);
					expect(dark, `${part} ${id}`).toBeLessThan(25);
					continue;
				}
				// (Down into his face along it, and shaded there.)
				expect(one.relief!.lo, `${part} ${id}`).toBeLessThan(-0.3);
				expect(dark, `${part} ${id}`).toBeGreaterThan(40);
			}
		}
		// (Blush and freckles the color of his skin, not lines.)
		const misc = await readPart("miscLine");
		expect(misc.ids.blush).toBeUndefined();
		expect(misc.ids.freckles1).toBeUndefined();
	});
	test("each nose a real one: no finer than before, dark up its nostrils, its bridge straight", async () => {
		const kit = await readPart("nose");
		expect(Object.keys(kit.ids).length).toBe(17);
		for (const [id, one] of Object.entries(kit.ids)) {
			// (As many triangles as ever, each level: nothing more to draw.)
			expect(one.lods.length, id).toBe(4);
			one.lods.forEach((l, i) => {
				expect(l.idx.length / 3, `${id} ${i}`).toBeLessThanOrEqual(
					[1400, 450, 140, 60][i]!,
				);
			});
			// (Dark up its nostrils.)
			expect(Math.max(...one.lods[0]!.shade), id).toBeGreaterThan(150);
			// (Its bridge straight, never humped - Alex, 12-06: down its middle
			// from under its root to where its tip rounds, nowhere far out past the line between.)
			const [mid, root, foot] = one.pins!;
			const l = one.lods[0]!;
			const down: [number, number][] = [];
			for (let i = 0; i < l.pos.length; i += 3) {
				if (Math.abs(l.pos[i]! / kit.q - mid) < 1.6) {
					down.push([l.pos[i + 1]! / kit.q, l.pos[i + 2]! / kit.q]);
				}
			}
			const tip = down.reduce((a, b) => (b[1] > a[1] ? b : a));
			const from = down
				.filter(([y]) => y > root && y < root + 0.36 * (foot - root))
				.reduce((a, b) => (b[1] > a[1] ? b : a));
			for (const [y, z] of down) {
				if (y > from[0] && y < from[0] + 0.7 * (tip[0] - from[0])) {
					const line =
						from[1] + ((y - from[0]) / (tip[0] - from[0])) * (tip[1] - from[1]);
					expect(z - line, `${id} at ${y}`).toBeLessThan(0.11 * tip[1]);
				}
			}
		}
	});
	test("each ear a real one: no more to draw than it was, dark in its bowl", async () => {
		const kit = await readPart("ear");
		expect(Object.keys(kit.ids).sort()).toEqual(["ear1", "ear2", "ear3"]);
		for (const [id, one] of Object.entries(kit.ids)) {
			expect(one.lods.length, id).toBe(4);
			one.lods.forEach((l, i) => {
				expect(l.idx.length / 3, `${id} ${i}`).toBeLessThanOrEqual(
					[1700, 420, 150, 60][i]!,
				);
				for (const v of l.pos) {
					expect(Number.isFinite(v), id).toBe(true);
				}
			});
			expect(Math.max(...one.lods[0]!.shade), id).toBeGreaterThan(110);
		}
	});
});
