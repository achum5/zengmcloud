import { describe, expect, test } from "vitest";
import {
	distances,
	HEAD_CELLS,
	HEAD_MID,
	HEAD_POINT,
	headDeep,
	type HeadLayers,
} from "./headGeo.ts";

// A face drawn by hand, as faces.js would have it in layers: a head (an
// oval, skin), an ear each side of it, hair over the top of it and behind
// it - and, asked for, a band round it, or hair hanging down past the
// foot of the drawing.
const SKIN = [200, 150, 110] as const;
const HAIR = [30, 20, 15] as const;
const BAND = [240, 30, 30] as const;
const drawn = (with_: { band?: boolean; long?: boolean } = {}): HeadLayers => {
	const scale = 0.6;
	const w = 240;
	const h = 360;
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
			const i = y * w + x;
			const head = ((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1;
			const ear =
				((Math.abs(X - 200) - 148) / 16) ** 2 + ((Y - 310) / 34) ** 2 < 1;
			const cap = ((X - 200) / 165) ** 2 + ((Y - 215) / 135) ** 2 < 1;
			const hair = cap && Y < 190;
			const long = !!with_.long && Math.abs(X - 200) < 150 && Y > 215;
			const band = !!with_.band && head && Y > 195 && Y < 230;
			let c: readonly number[] | undefined;
			if (cap || long) {
				L.hairBg[i] = 255;
				c = HAIR;
			}
			if (ear) {
				L.ear[i] = 255;
				c = SKIN;
			}
			if (head) {
				L.head[i] = 255;
				c = SKIN;
			}
			if (hair) {
				L.hair[i] = 255;
				c = HAIR;
			}
			if (band) {
				L.band[i] = 255;
				c = BAND;
			}
			if (c) {
				L.pic.set([c[0]!, c[1]!, c[2]!, 255], i * 4);
			}
		}
	}
	return L;
};
const TONE = { skin: SKIN, hair: HAIR, bald: false, long: false };

describe("how far in each pixel is", () => {
	test("from the nearest pixel that is not in", () => {
		const w = 7;
		const h = 5;
		const m = new Uint8Array(w * h);
		for (let y = 1; y < 4; y++) {
			for (let x = 1; x < 6; x++) {
				m[y * w + x] = 1;
			}
		}
		const d = distances(m, w, h);
		expect(d[0]).toBe(0);
		expect(d[1 * w + 1]).toBe(1);
		expect(d[2 * w + 3]).toBe(2);
		expect(d[2 * w + 1]).toBe(1);
		// (Across a corner.)
		m[0] = 1;
		m[1] = 1;
		m[w] = 1;
		expect(distances(m, w, h)[w + 1]).toBeCloseTo(Math.SQRT2, 5);
	});
	test("nothing but him in it: as deep in as it is big, not for ever", () => {
		const d = distances(new Uint8Array(12).fill(1), 4, 3);
		expect(Math.max(...d)).toBeLessThanOrEqual(4);
	});
});

describe("a head with depth, from a face's drawing in layers", () => {
	const deep = headDeep(drawn(), TONE)!;
	test("a mesh each size of cell, the finest first, each all of him", () => {
		expect(deep.meshes.map((m) => m.cell)).toEqual([...HEAD_CELLS]);
		const counts = deep.meshes.map((m) => m.points.length / HEAD_POINT);
		expect(counts[0]!).toBeGreaterThan(counts[1]!);
		expect(counts[1]!).toBeGreaterThan(counts[2]!);
		expect(counts[0]!).toBeLessThan(65536);
		for (const m of deep.meshes) {
			const n = m.points.length / HEAD_POINT;
			expect(m.idx.length % 3).toBe(0);
			expect(Math.max(...m.idx)).toBeLessThan(n);
			// (As wide and as tall as he is drawn, to within a cell.)
			let x0 = Infinity;
			let x1 = -Infinity;
			let y0 = Infinity;
			let y1 = -Infinity;
			for (let i = 0; i < m.points.length; i += HEAD_POINT) {
				x0 = Math.min(x0, m.points[i]!);
				x1 = Math.max(x1, m.points[i]!);
				y0 = Math.min(y0, m.points[i + 1]!);
				y1 = Math.max(y1, m.points[i + 1]!);
			}
			expect(x0 + HEAD_MID.x).toBeGreaterThan(200 - 165 - m.cell);
			expect(x0 + HEAD_MID.x).toBeLessThan(200 - 165 + m.cell);
			expect(x1 + HEAD_MID.x).toBeGreaterThan(200 + 165 - m.cell);
			expect(y0 + HEAD_MID.y).toBeLessThan(80 + m.cell);
			expect(y1 + HEAD_MID.y).toBeGreaterThan(495 - m.cell);
		}
	});
	test("the front of him and the back of him meet round his edge, and nowhere else", () => {
		for (const m of deep.meshes) {
			const n = m.points.length / HEAD_POINT / 2;
			let edge = 0;
			let deepest = 0;
			let furthest = 0;
			for (let i = 0; i < n; i++) {
				const f = i * HEAD_POINT;
				const b = (i + n) * HEAD_POINT;
				expect(m.points[b]).toBe(m.points[f]);
				expect(m.points[b + 1]).toBe(m.points[f + 1]);
				const zf = m.points[f + 2]!;
				const zb = m.points[b + 2]!;
				expect(zf).toBeGreaterThanOrEqual(0);
				expect(zb).toBeLessThanOrEqual(0);
				if (zf === 0 && zb === 0) {
					edge++;
				}
				deepest = Math.max(deepest, zf);
				furthest = Math.min(furthest, zb);
				// (Which way each faces: a length of one, the front of him not
				// backward, the back of him not forward - at his edge, the same.)
				for (const o of [f, b]) {
					expect(
						Math.hypot(m.points[o + 3]!, m.points[o + 4]!, m.points[o + 5]!),
					).toBeCloseTo(1, 4);
				}
				if (zf === 0 && zb === 0) {
					expect(Math.abs(m.points[b + 5]!)).toBe(Math.abs(m.points[f + 5]!));
				} else {
					expect(m.points[f + 5]).toBeGreaterThan(0);
					expect(m.points[b + 5]).toBeLessThan(0);
				}
			}
			expect(edge).toBeGreaterThan(8);
			expect(edge).toBeLessThan(n / 2);
			// (About as deep in front as a head is, deeper behind.)
			expect(deepest).toBeGreaterThan(85);
			expect(deepest).toBeLessThan(140);
			expect(furthest).toBeLessThan(-100);
			expect(furthest).toBeGreaterThan(-200);
		}
	});
	test("his edge on his outline, not where the grid's corners were", () => {
		// (The drawing's outline here: the hair's oval over the top of him.)
		const m = deep.meshes[1]!;
		const n = m.points.length / HEAD_POINT / 2;
		let seen = 0;
		for (let i = 0; i < n; i++) {
			const o = i * HEAD_POINT;
			const X = m.points[o]! + HEAD_MID.x;
			const Y = m.points[o + 1]! + HEAD_MID.y;
			if (m.points[o + 2] !== 0 || Y > 180) {
				continue;
			}
			seen++;
			const k = Math.hypot((X - 200) / 165, (Y - 215) / 135);
			expect(Math.abs(k - 1) * 135).toBeLessThan(4);
		}
		expect(seen).toBeGreaterThan(6);
	});
	test("its picture: the drawing, solid past his edge, and the back of his head beside it", () => {
		// (Colored from his edge inward at his edge, the back of him: none of
		// its own there.)
		const edgeOf = deep.meshes[0]!;
		const half = edgeOf.points.length / HEAD_POINT / 2;
		for (let i = half; i < half * 2; i++) {
			if (edgeOf.points[i * HEAD_POINT + 2] === 0) {
				expect(edgeOf.points[i * HEAD_POINT + 10]).toBe(0);
			}
		}
		const { pic } = deep;
		for (let i = 3; i < pic.data.length; i += 4) {
			expect(pic.data[i]).toBe(255);
		}
		const m = deep.meshes[0]!;
		const n = m.points.length / HEAD_POINT / 2;
		const at = (u: number, v: number) => {
			const x = Math.min(pic.w - 1, Math.max(0, Math.floor(u * pic.w)));
			const y = Math.min(pic.h - 1, Math.max(0, Math.floor(v * pic.h)));
			return [
				...pic.data.subarray((y * pic.w + x) * 4, (y * pic.w + x) * 4 + 3),
			];
		};
		const like = (c: number[], want: readonly number[]) =>
			Math.max(...c.map((v, k) => Math.abs(v - want[k]!))) < 12;
		let hairs = 0;
		let skins = 0;
		for (let i = 0; i < n; i++) {
			const f = i * HEAD_POINT;
			const b = (i + n) * HEAD_POINT;
			const X = m.points[f]! + HEAD_MID.x;
			const Y = m.points[f + 1]! + HEAD_MID.y;
			// (The front of him colored from the drawing where he is - at his
			// edge, from a little way in: never from the nothing round him.)
			const c = at(m.points[f + 6]!, m.points[f + 7]!);
			expect(like(c, SKIN) || like(c, HAIR)).toBe(true);
			expect(m.points[f + 10]).toBe(0);
			// (The back of him: his own, well in from his edge - his hair down
			// to his nape, his skin under it.)
			if (Math.abs(X - 200) < 60 && Y > 100 && Y < 490) {
				const back = at(m.points[b + 8]!, m.points[b + 9]!);
				if (Y < 440) {
					expect(like(back, HAIR)).toBe(true);
					hairs++;
				} else if (Y > 470) {
					expect(like(back, SKIN)).toBe(true);
					skins++;
				}
			}
			// (All its own, well in from his edge.)
			if (m.points[b + 2]! < -120) {
				expect(m.points[b + 10]).toBeGreaterThan(0.9);
			}
		}
		expect(hairs).toBeGreaterThan(20);
		expect(skins).toBeGreaterThan(0);
	});
	test("bald: the back of his head his skin", () => {
		const bald = headDeep(drawn(), { ...TONE, bald: true })!;
		const { pic } = bald;
		// (The middle of the back of him, on the picture.)
		const x = pic.w - Math.round((pic.w - Math.round((pic.w * 2) / 3)) / 2);
		const o = (Math.round(pic.h / 6) * pic.w + x) * 4;
		expect([...pic.data.subarray(o, o + 3)]).toEqual([...SKIN]);
	});
	test("a band round his head goes on round the back of it", () => {
		const banded = headDeep(drawn({ band: true }), TONE)!;
		const { pic } = banded;
		let reds = 0;
		for (let i = 0; i < pic.data.length; i += 4) {
			const x = (i / 4) % pic.w;
			if (
				x > (pic.w * 2) / 3 + 4 &&
				pic.data[i]! > 200 &&
				pic.data[i + 1]! < 80
			) {
				reds++;
			}
		}
		expect(reds).toBeGreaterThan(200);
		const plain = deep.pic;
		let none = 0;
		for (let i = 0; i < plain.data.length; i += 4) {
			if (plain.data[i]! > 200 && plain.data[i + 1]! < 80) {
				none++;
			}
		}
		expect(none).toBe(0);
	});
	test("hair cut off at the foot of the drawing: an edge there too", () => {
		const long = headDeep(drawn({ long: true }), { ...TONE, long: true })!;
		const m = long.meshes[1]!;
		const n = m.points.length / HEAD_POINT / 2;
		let lowest = -Infinity;
		let at = 0;
		for (let i = 0; i < n; i++) {
			const y = m.points[i * HEAD_POINT + 1]!;
			if (y > lowest) {
				lowest = y;
				at = i;
			}
		}
		expect(lowest + HEAD_MID.y).toBeGreaterThan(600 - m.cell);
		expect(lowest + HEAD_MID.y).toBeLessThan(600 + m.cell);
		expect(m.points[at * HEAD_POINT + 2]).toBe(0);
	});
	test("nothing drawn: no head", () => {
		const none = drawn();
		none.pic.fill(0);
		for (const k of ["head", "ear", "hair", "hairBg", "band"] as const) {
			none[k].fill(0);
		}
		expect(headDeep(none, TONE)).toBeUndefined();
	});
});
