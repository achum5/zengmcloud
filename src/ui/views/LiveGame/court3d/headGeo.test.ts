import { describe, expect, test } from "vitest";
import {
	distances,
	HEAD_CELLS,
	HEAD_MID,
	HEAD_POINT,
	headDeep,
	type HeadLayers,
	NOSE_AVERAGE,
	noseAt,
	noseDetailAt,
	PIC_CLOTH,
	PIC_HAIR,
	PIC_SKIN,
	HEAD_LOW,
	headShapeAt,
	reliefAt,
} from "./headGeo.ts";
import * as parts from "./headGeo.ts";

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
// (Where in a head's picture a point of the drawing is - from the point of
// its mesh nearest the middle of his face: the color there, how steep the
// fine of his face is there, and how much of it is the opening of an eye.)
const lookAt = (d: NonNullable<ReturnType<typeof headDeep>>) => {
	const m = d.meshes[0]!;
	let best = 0;
	for (let i = 0; i < m.points.length / HEAD_POINT / 2; i++) {
		const o = i * HEAD_POINT;
		if (
			Math.hypot(m.points[o]!, m.points[o + 1]!) <
			Math.hypot(m.points[best]!, m.points[best + 1]!)
		) {
			best = o;
		}
	}
	const ox = m.points[best + 6]! * d.pic.w - (m.points[best]! + 200) * 0.6;
	const oy = m.points[best + 7]! * d.pic.h - (m.points[best + 1]! + 300) * 0.6;
	const px = (X: number, Y: number) =>
		Math.floor(Y * 0.6 + oy) * d.pic.w + Math.floor(X * 0.6 + ox);
	return {
		color: (X: number, Y: number) => [
			...d.pic.data.subarray(px(X, Y) * 4, px(X, Y) * 4 + 3),
		],
		tilt: (X: number, Y: number) => {
			const k = Math.floor(Y * 0.6 + oy) * d.bump.w + Math.floor(X * 0.6 + ox);
			return [d.bump.data[k * 3]!, d.bump.data[k * 3 + 1]!];
		},
		opening: (X: number, Y: number) =>
			d.bump.data[
				(Math.floor(Y * 0.6 + oy) * d.bump.w + Math.floor(X * 0.6 + ox)) * 3 + 2
			]!,
	};
};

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
				const atEdge = zf === zb;
				expect(zf).toBeGreaterThanOrEqual(zb);
				// (His head about the middle of him - his ear canal - down to his
				// mouth; his ears and the hair behind his head, out of it, back of
				// it - see below; his jaw forward of it.)
				if (
					(m.points[f]! / 140) ** 2 + (m.points[f + 1]! / 195) ** 2 < 0.85 &&
					m.points[f + 1]! < 120
				) {
					expect(zf).toBeGreaterThanOrEqual(0);
					expect(zb).toBeLessThanOrEqual(0);
				}
				if (atEdge) {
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
				if (atEdge) {
					expect(Math.abs(m.points[b + 5]!)).toBe(Math.abs(m.points[f + 5]!));
				} else {
					// (Down the sides of his head, about sideways.)
					expect(m.points[f + 5]).toBeGreaterThan(-0.1);
					expect(m.points[b + 5]).toBeLessThan(0.1);
				}
			}
			expect(edge).toBeGreaterThan(8);
			expect(edge).toBeLessThan(n / 2);
			// (No piece of him between three points of his edge both the front
			// of him and the back: one on the other, its points facing any way
			// - bright spots down his jaw.)
			const flat = new Set<string>();
			for (let i = 0; i < m.idx.length; i += 3) {
				const of = [...m.idx.subarray(i, i + 3)];
				const at = of.map((q) => q % n);
				if (
					at.every(
						(q) =>
							m.points[q * HEAD_POINT + 2] ===
							m.points[(q + n) * HEAD_POINT + 2],
					)
				) {
					const key = at.toSorted((x, y) => x - y).join(" ");
					expect(flat.has(key)).toBe(false);
					flat.add(key);
				}
			}
			// (His ear canal halfway along his head, brow to back - a man's
			// is 200 mm of the 232 crown to chin his 400 units are: his nose
			// out past his brow.)
			expect(deepest).toBeGreaterThan(165);
			expect(deepest).toBeLessThan(240);
			expect(furthest).toBeLessThan(-150);
			expect(furthest).toBeGreaterThan(-215);
		}
	});
	test("his ears: a plate each side, out of the side of his head and back along it, an ear's shape", () => {
		for (const m of deep.meshes) {
			const { points, idx } = m.ears;
			expect(idx.length).toBeGreaterThan(0);
			expect(Math.max(...idx)).toBeLessThan(points.length / HEAD_POINT);
			const sides = new Set<number>();
			let out = 0;
			let back = 0;
			let top = Infinity;
			let foot = -Infinity;
			for (let o = 0; o < points.length; o += HEAD_POINT) {
				const X = points[o]!;
				const Y = points[o + 1]! + HEAD_MID.y;
				const z = points[o + 2]!;
				sides.add(Math.sign(X));
				out = Math.max(out, Math.abs(X));
				back = Math.min(back, z);
				top = Math.min(top, Y);
				foot = Math.max(foot, Y);
				// (Back of the middle of him - its root, under his head, a
				// little forward of it; colored his skin, beside his picture.)
				expect(z).toBeLessThan(8);
				expect(points[o + 6]!).toBeGreaterThan((deep.pic.w - 4) / deep.pic.w);
				// (An ear: so marked - see gpu/heads3d.ts.)
				expect(points[o + 10]).toBe(-1);
				expect(
					Math.hypot(points[o + 3]!, points[o + 4]!, points[o + 5]!),
				).toBeCloseTo(1, 4);
			}
			expect([...sides].sort()).toEqual([-1, 1]);
			// (Drawn 24 out of his head and 32 wide: about as far past it from
			// in front, more than that back along it.)
			expect(out).toBeGreaterThan(155);
			expect(out).toBeLessThan(180);
			expect(back).toBeLessThan(-30);
			expect(back).toBeGreaterThan(-60);
			// (Bigger than drawn, 68 tall: an ear's size on a head.)
			expect(foot - top).toBeGreaterThan(80);
			expect(foot - top).toBeLessThan(105);
		}
		// (Not his head: no ear in it.)
		const m = deep.meshes[0]!;
		for (let o = 0; o < m.points.length; o += HEAD_POINT) {
			if (Math.abs(m.points[o + 1]! + HEAD_MID.y - 310) < 20) {
				expect(Math.abs(m.points[o]!)).toBeLessThan(143);
			}
		}
		// His ears under his hair: none.
		const L = drawn();
		for (let i = 0; i < L.ear.length; i++) {
			if (L.ear[i]) {
				L.hair[i] = 255;
			}
		}
		expect(headDeep(L, TONE)!.meshes[0]!.ears.idx.length).toBe(0);
	});
	test("the hair behind his head, seen past it: swept back as his ears are, no further than his head", () => {
		// (The hair behind his head, wider than his head between his ears
		// and the hair over it.)
		const m = deep.meshes[0]!;
		const n = m.points.length / HEAD_POINT / 2;
		let seen = 0;
		let furthest = 0;
		for (let i = 0; i < n; i++) {
			const f = i * HEAD_POINT;
			const X = Math.abs(m.points[f]!);
			const Y = m.points[f + 1]! + HEAD_MID.y;
			if (Y < 200 || Y > 240 || X < 150) {
				continue;
			}
			seen++;
			expect(m.points[f + 2]).toBeLessThan(-10);
			furthest = Math.min(furthest, m.points[(i + n) * HEAD_POINT + 2]!);
		}
		expect(seen).toBeGreaterThan(2);
		expect(furthest).toBeGreaterThan(-120);
	});
	test("side on, a nose: out of his face at its tip, where the drawing has it", () => {
		const tipOf = (d: NonNullable<ReturnType<typeof headDeep>>) => {
			const m = d.meshes[0]!;
			const n = m.points.length / HEAD_POINT / 2;
			let at = 0;
			for (let i = 1; i < n; i++) {
				if (m.points[i * HEAD_POINT + 2]! > m.points[at * HEAD_POINT + 2]!) {
					at = i;
				}
			}
			// (And his face either side of it, level with it: the most of it
			// there, a nose's width and more out from it.)
			const X = m.points[at * HEAD_POINT]!;
			const Y = m.points[at * HEAD_POINT + 1]!;
			let cheek = 0;
			for (let i = 0; i < n; i++) {
				const o = i * HEAD_POINT;
				if (
					Math.abs(m.points[o + 1]! - Y) <= m.cell / 2 &&
					Math.abs(m.points[o]! - X) > 45
				) {
					cheek = Math.max(cheek, m.points[o + 2]!);
				}
			}
			return {
				x: X + HEAD_MID.x,
				y: Y + HEAD_MID.y,
				out: m.points[at * HEAD_POINT + 2]! - cheek,
			};
		};
		// (An average nose, not told: its tip low on his face, down the middle
		// of it, a fifth of his head's radius and more out of it.)
		const tip = tipOf(deep);
		expect(Math.abs(tip.x - 200)).toBeLessThanOrEqual(HEAD_CELLS[0]);
		expect(tip.y).toBeGreaterThan(360);
		expect(tip.y).toBeLessThan(400);
		expect(tip.out).toBeGreaterThan(25);
		// A big nose drawn long: its tip lower, further out.
		const big = tipOf(
			headDeep(drawn(), {
				...TONE,
				nose: { ...NOSE_AVERAGE, foot: 418, wide: 63, big: 1.25 },
			})!,
		);
		expect(big.y).toBeGreaterThan(tip.y);
		expect(big.out).toBeGreaterThan(tip.out + 4);
	});
	test("a nose: narrow down its bridge, its wings either side of its tip, nothing of it far off", () => {
		const nose = NOSE_AVERAGE;
		const tip = noseAt(0, 383, nose);
		// (Out past the foot of it as a man's is: Arnett's 17.4 mm, give or
		// take 3.)
		expect(tip / (400 / 232)).toBeGreaterThan(14.4);
		expect(tip / (400 / 232)).toBeLessThan(20.4);
		expect(noseAt(0, 330, nose)).toBeLessThan(tip / 2);
		// (Its bridge: hardly any of it a bridge's width off its middle.)
		expect(noseAt(16, 330, nose)).toBeLessThan(noseAt(0, 330, nose) / 4);
		// (Its wings: standing out of his face that far off at its foot, a
		// crease round them; his nostrils dark under it, not over it.)
		expect(noseDetailAt(16, 388, nose).z).toBeGreaterThan(tip / 4);
		expect(noseDetailAt(32, 388, nose).z).toBeLessThan(0);
		expect(noseDetailAt(9, 392, nose).dark).toBeGreaterThan(0.3);
		expect(noseDetailAt(9, 372, nose).dark).toBe(0);
		expect(noseAt(0, 250, nose)).toBe(0);
		expect(noseAt(0, 440, nose)).toBe(0);
		expect(noseAt(80, 385, nose)).toBeLessThan(0.5);
		expect(noseDetailAt(80, 385, nose).z).toBe(0);
	});
	test("each nose its own: a hump down its bridge, its tip turned up, flared wings, a round tip", () => {
		const nose = NOSE_AVERAGE;
		const humped = { ...nose, hump: 0.45 };
		expect(noseAt(0, 340, humped)).toBeGreaterThan(noseAt(0, 340, nose) + 3);
		const up = { ...nose, up: 0.35 };
		// (Turned up: its tip higher, and more of it under its tip.)
		let at = 0;
		let atUp = 0;
		for (let y = 340; y < 420; y++) {
			if (noseAt(0, y, nose) > noseAt(0, at, nose)) {
				at = y;
			}
			if (noseAt(0, y, up) > noseAt(0, atUp, up)) {
				atUp = y;
			}
		}
		expect(atUp).toBeLessThan(at);
		const flared = { ...nose, flare: 1.45 };
		expect(noseDetailAt(22, 388, flared).z).toBeGreaterThan(
			noseDetailAt(22, 388, nose).z + 1,
		);
		const round = { ...nose, tip: 13 };
		expect(noseAt(10, 383, round)).toBeGreaterThan(noseAt(10, 383, nose) + 4);
	});
	test("side on, his nose as a man's is: out of its root under his brow, round across its bridge, a long one not a beak", () => {
		const nose = NOSE_AVERAGE;
		const MM = 400 / 232;
		// (The root of it between his eyes a few mm in under his brow - not
		// his forehead running straight on into it.)
		expect(reliefAt(200, 284, nose) - reliefAt(200, 302, nose)).toBeGreaterThan(
			3 * MM,
		);
		// (Round across the top of its bridge, a couple of mm off its
		// middle hardly lower: a bridge, not an edge the light runs down.)
		expect(noseAt(0, 340, nose) - noseAt(3, 340, nose)).toBeLessThan(0.6);
		expect(noseAt(0, 340, nose) - noseAt(12, 340, nose)).toBeGreaterThan(4);
		// (The longest, biggest drawn - faces.js's nose12, big: out no more
		// than a man's at the most, 3 SD over Arnett's 17.4 mm.)
		const long = { ...nose, foot: 424, wide: 72, big: 1.17, out: 1.25 };
		let most = 0;
		for (let y = 300; y < 440; y++) {
			most = Math.max(most, noseAt(0, y, long));
		}
		expect(most / MM).toBeLessThan(17.4 + 3 * 1.7);
		expect(most).toBeGreaterThan(noseAt(0, 383, nose));
	});
	test("his face in relief: his eyes in under his brow, his chin out", () => {
		const nose = NOSE_AVERAGE;
		expect(reliefAt(140, 314, nose)).toBeLessThan(reliefAt(140, 284, nose) - 6);
		expect(reliefAt(200, 482, nose)).toBeGreaterThan(reliefAt(200, 462, nose));
	});
	test("side on, his lips and chin as a man's are: his lips out, the fold under them, his chin out again - where they are drawn", () => {
		const nose = NOSE_AVERAGE;
		// (Down his middle, his face's front: its shape and its relief.)
		const at = (Y: number, low = parts.HEAD_LOW) =>
			headShapeAt(Y, low).front + reliefAt(200, Y, nose, low);
		const { mouth, chin } = parts.HEAD_LOW;
		const lips = Math.max(at(mouth - 12), at(mouth + 8));
		const fold = at(mouth + 0.45 * (chin - mouth));
		// (His lips out past the fold under them, his chin out past it too.)
		expect(lips).toBeGreaterThan(fold + 6);
		expect(at(chin - 22)).toBeGreaterThan(fold + 2);
		// (His lower lip no further back of his upper one than a man's is.)
		expect(at(mouth + 8)).toBeGreaterThan(at(mouth - 12) - 8);
		// (A mouth drawn lower: his lips lower with it.)
		const lower = { mouth: mouth + 14, chin };
		expect(at(mouth + 22, lower)).toBeGreaterThan(at(mouth + 22) + 3);
	});
	test("his head side on, a man's: his forehead back over his crown, his skull out over his nape, his jaw forward to his chin", () => {
		const at = headShapeAt;
		// (His brow - glabella - as far forward of his ear canal as the back
		// of his skull is back of it, 200 mm between - 345 units.)
		const brow = at(271);
		expect(brow.front - brow.back).toBeGreaterThan(320);
		expect(brow.front - brow.back).toBeLessThan(370);
		expect(Math.abs(brow.front + brow.back)).toBeLessThan(30);
		// (His forehead going back up to his crown, round over it.)
		expect(at(186).front).toBeLessThan(brow.front - 15);
		expect(at(120).front).toBeLessThan(at(186).front - 50);
		expect(at(100).front - at(100).back).toBeLessThan(30);
		// (The back of his skull fullest at about his brow's height; in under
		// it to his nape, his skull out over his neck.)
		expect(at(384).back).toBeGreaterThan(brow.back + 40);
		expect(at(220).back).toBeGreaterThan(brow.back);
		// (Where he is widest: by his ears, about his ear canal; along his
		// jaw, forward and down to his chin.)
		expect(Math.abs(at(328).side)).toBeLessThan(25);
		expect(at(490).side).toBeGreaterThan(at(430).side + 80);
		// (Under his chin, from his throat - all but level - to its foot.)
		expect(at(497).back).toBeGreaterThan(at(470).back + 50);
		// (His face wrapping round more down his face than his forehead
		// does; his skull round behind.)
		expect(at(430).roundFront).toBeLessThan(at(250).roundFront);
		expect(at(250).roundBack).toBeGreaterThanOrEqual(2);
	});
	test("his chin: the front of it facing ahead, not rounded off under him", () => {
		const m = deep.meshes[0]!;
		const n = m.points.length / HEAD_POINT / 2;
		// (The front of him nearest a place on his drawing, how far out.)
		const zAt = (x: number, y: number) => {
			let best = 0;
			let far = Infinity;
			for (let i = 0; i < n; i++) {
				const o = i * HEAD_POINT;
				const d = Math.hypot(m.points[o]! - x, m.points[o + 1]! - y);
				if (d < far) {
					far = d;
					best = o;
				}
			}
			return m.points[best + 2]!;
		};
		let bottom = -Infinity;
		let left = Infinity;
		for (let i = 0; i < n; i++) {
			const o = i * HEAD_POINT;
			if (Math.abs(m.points[o]!) < m.cell) {
				bottom = Math.max(bottom, m.points[o + 1]!);
			}
			if (Math.abs(m.points[o + 1]! - 14) < m.cell / 2) {
				left = Math.min(left, m.points[o]!);
			}
		}
		// (So far up from the foot of his chin, further out than his face is
		// as far in from its side by his eyes.)
		expect(zAt(0, bottom - 25)).toBeGreaterThan(zAt(left + 25, 14) + 10);
	});
	test("his face as finely as it is shaped: the way it faces, a pixel at a time; lines drawn on it as creases", () => {
		// (Where in the picture a point of the drawing is: from the point of
		// his mesh nearest the middle of his face.)
		const pixel = (d: typeof deep) => {
			const m = d.meshes[0]!;
			let best = 0;
			for (let i = 0; i < m.points.length / HEAD_POINT / 2; i++) {
				const o = i * HEAD_POINT;
				if (
					Math.hypot(m.points[o]!, m.points[o + 1]!) <
					Math.hypot(m.points[best]!, m.points[best + 1]!)
				) {
					best = o;
				}
			}
			const ox = m.points[best + 6]! * d.pic.w - (m.points[best]! + 200) * 0.6;
			const oy =
				m.points[best + 7]! * d.pic.h - (m.points[best + 1]! + 300) * 0.6;
			return (X: number, Y: number) =>
				Math.floor(Y * 0.6 + oy) * d.bump.w + Math.floor(X * 0.6 + ox);
		};
		const { bump } = deep;
		expect(bump.w).toBeLessThan(deep.pic.w);
		expect(bump.data.length).toBe(bump.w * bump.h * 3);
		const k = pixel(deep);
		const at = (X: number, Y: number) => [
			bump.data[k(X, Y) * 3]!,
			bump.data[k(X, Y) * 3 + 1]!,
		];
		// (The way his face faces: straight out of him down his middle, his
		// way off it either side - his own shape, not only its fine.)
		expect(Math.abs(at(200, 220)[0]! - 128)).toBeLessThanOrEqual(2);
		expect(at(110, 300)[0]!).toBeLessThan(128 - 20);
		expect(at(290, 300)[0]!).toBeGreaterThan(128 + 20);
		// (The wings of his nose, out of his cheeks either side of it.)
		expect(at(176, 388)[0]!).toBeLessThan(128 - 8);
		expect(at(224, 388)[0]!).toBeGreaterThan(128 + 8);
		// A line drawn under his eye: a crease there, darker.
		const L = drawn();
		L.lines = new Uint8Array(L.w * L.h);
		for (let X = 115; X < 165; X++) {
			L.lines[Math.floor(340 * 0.6) * L.w + Math.floor(X * 0.6)] = 255;
		}
		const lined = headDeep(L, TONE)!;
		const kl = pixel(lined);
		const slope = (d: typeof deep, kk: number) => d.bump.data[kk * 3 + 1]!;
		// (Over it, sloping down into it - in, going down his face: turned
		// down; under it, back up out of it: turned up.)
		expect(slope(lined, kl(140, 336))).toBeGreaterThan(
			slope(deep, k(140, 336)) + 3,
		);
		expect(slope(lined, kl(140, 345))).toBeLessThan(
			slope(deep, k(140, 345)) - 3,
		);
		const red = (d: typeof deep, X: number, Y: number) => {
			const kk = pixel(d)(X, Y);
			const x = kk % d.bump.w;
			const y = Math.floor(kk / d.bump.w);
			return d.pic.data[(y * d.pic.w + x) * 4]!;
		};
		const darkest = (d: typeof deep) => {
			let least = 255;
			for (let Y = 330; Y <= 350; Y++) {
				least = Math.min(least, red(d, 140, Y));
			}
			return least;
		};
		expect(darkest(lined)).toBeLessThan(darkest(deep) - 4);
	});
	test("his eyes: real ones where they are drawn open, not the drawing of them", () => {
		// (An eye drawn each side: an almond open, its pupil dark in it - and
		// over the one on his left a lid drawn dark across the top of it.)
		const L = drawn();
		L.eyes = new Uint8Array(L.w * L.h);
		L.pupils = new Uint8Array(L.w * L.h);
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				const X = (x + 0.5) / 0.6;
				const Y = (y + 0.5) / 0.6;
				const i = y * L.w + x;
				for (const cx of [145, 255]) {
					const u = (X - cx) / 30;
					if (Math.abs(u) >= 1) {
						continue;
					}
					const half = 12 * Math.sqrt(1 - u * u);
					if (Math.abs(Y - 320) < half) {
						L.eyes[i] = 255;
						if (Math.hypot(X - cx, Y - 321) < 8) {
							L.pupils[i] = 255;
						}
						if (cx === 255 && Y < 320 - half + 5) {
							L.pupils[i] = 255;
						}
					}
				}
			}
		}
		const eyed = headDeep(L, TONE)!;
		const { color, tilt, opening } = lookAt(eyed);
		const plain = lookAt(deep).color;
		expect(eyed.eyes).toHaveLength(2);
		for (const cx of [145, 255]) {
			// (The white of it, low in it off his iris: light, not his skin.)
			const white = color(cx - 20, 324);
			expect(white[1]!).toBeGreaterThan(170);
			expect(Math.abs(white[0]! - white[2]!)).toBeLessThan(40);
			// (His iris not on the picture - on his eyeball, where his pupil is
			// drawn, as big; the ball of it in his head, his cornea's front
			// as far forward as his face round the outer half of it.)
			expect(color(cx, 323)[1]!).toBeGreaterThan(150);
			const eye = eyed.eyes!.find((e) => Math.abs(e.x + 200 - cx) < 15)!;
			expect(Math.abs(eye.x + 200 - cx)).toBeLessThan(3);
			expect(Math.abs(eye.y + 300 - 321)).toBeLessThan(3);
			expect(eye.iris).toBeGreaterThan(7);
			expect(eye.iris).toBeLessThan(12);
			expect(eye.r).toBeGreaterThan(eye.iris * 1.3);
			const front =
				eye.z + parts.corneaAhead(eye.r, eye.iris) * parts.IRIS.deep;
			const m = eyed.meshes[0]!;
			let face = -Infinity;
			for (let i = 0; i < m.points.length; i += HEAD_POINT) {
				if (
					m.points[i + 10] === 0 &&
					(m.points[i]! + 200 - cx) * Math.sign(cx - 200) >= 0 &&
					Math.abs(m.points[i]! + 200 - cx) < 28 &&
					Math.abs(m.points[i + 1]! + 300 - 320) < 8
				) {
					face = Math.max(face, m.points[i + 2]!);
				}
			}
			expect(Math.abs(front - face)).toBeLessThan(8);
			// (Seen through the opening of his eye, there - not his skin round
			// it.)
			expect(opening(cx - 20, 324)).toBeGreaterThan(128);
			expect(opening(cx, 345)).toBe(0);
			// (His eyeball, round out of it: not as his face is there without
			// it.)
			const [sx, sy] = tilt(cx - 14, 326);
			const [px, py] = lookAt(deep).tilt(cx - 14, 326);
			expect(Math.abs(sx! - px!) + Math.abs(sy! - py!)).toBeGreaterThan(2);
		}
		expect(opening(200, 320)).toBe(0);
		// (As wide open as drawn: the white of his right one just under its top
		// - and the lid drawn dark over his left one his skin, not black.)
		const top = color(145 - 10, 314);
		expect(top[1]!).toBeGreaterThan(150);
		expect(Math.abs(top[0]! - top[2]!)).toBeLessThan(40);
		const lid = color(255 - 6, 311);
		const skin = plain(255 - 6, 311);
		expect(Math.abs(lid[0]! - skin[0]!)).toBeLessThan(30);
		expect(Math.abs(lid[1]! - skin[1]!)).toBeLessThan(30);
		// (Between his eyes, and over his brow: as they were.)
		expect(color(200, 320)).toEqual(plain(200, 320));
		expect(color(145, 280)).toEqual(plain(145, 280));
	});
	test("his brows: hair where they are drawn, soft at their edges, standing out", () => {
		const L = drawn();
		L.brows = new Uint8Array(L.w * L.h);
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				const X = (x + 0.5) / 0.6;
				const Y = (y + 0.5) / 0.6;
				if (Math.abs(Math.abs(X - 200) - 55) < 32 && Math.abs(Y - 282) < 7) {
					L.brows[y * L.w + x] = 255;
				}
			}
		}
		L.browColor = [40, 25, 15];
		const browed = headDeep(L, TONE)!;
		const { color, tilt } = lookAt(browed);
		const plain = lookAt(deep).color;
		for (const s of [-1, 1]) {
			const X = 200 + s * 60;
			// (In the body of it: all but his brow's own color.)
			expect(color(X, 282)[0]!).toBeLessThan(plain(X, 282)[0]! - 100);
			// (Its edge: between that and his skin.)
			const edge = color(X, 290)[0]!;
			expect(edge).toBeLessThan(plain(X, 290)[0]! - 5);
			expect(edge).toBeGreaterThan(color(X, 282)[0]! + 15);
			// (Standing out of his face over it: his face over it turned up
			// more than without it, coming out down into it.)
			expect(tilt(X, 276)[1]!).toBeLessThan(lookAt(deep).tilt(X, 276)[1]!);
		}
		// (Off it: as it was.)
		expect(color(200, 282)).toEqual(plain(200, 282));
		expect(color(150, 310)).toEqual(plain(150, 310));
	});
	test("his mouth: lips round its line, a crease between them; open, his teeth", () => {
		const { MOUTH_PART: P } = parts;
		const mouthed = (open: boolean, beard = false, lined = false) => {
			const L = drawn();
			L.mouth = new Uint8Array(L.w * L.h);
			L.facialHair = new Uint8Array(L.w * L.h);
			for (let y = 0; y < L.h; y++) {
				for (let x = 0; x < L.w; x++) {
					const X = (x + 0.5) / 0.6;
					const Y = (y + 0.5) / 0.6;
					const i = y * L.w + x;
					if (Math.abs(X - 200) < 28 && Math.abs(Y - 440) < (open ? 6 : 2.5)) {
						L.mouth[i] = open ? P.teeth : P.line;
					}
					// (A line drawn round it, 6 wide.)
					if (
						lined &&
						L.mouth[i] === 0 &&
						Math.abs(X - 200) < 34 &&
						Math.abs(Y - 440) < 12
					) {
						L.mouth[i] = P.line;
					}
					if (beard && Math.abs(X - 200) < 40 && Y > 420 && Y < 439) {
						L.facialHair[i] = 255;
					}
				}
			}
			return lookAt(headDeep(L, TONE)!);
		};
		const plain = lookAt(deep).color;
		const shut = mouthed(false);
		// (His lips over and under it: redder than his skin.)
		const redder = (c: number[], d: number[]) => c[0]! / c[1]! - d[0]! / d[1]!;
		expect(redder(shut.color(200, 437), plain(200, 437))).toBeGreaterThan(0.08);
		expect(redder(shut.color(200, 444), plain(200, 444))).toBeGreaterThan(0.08);
		// (The crease between them, darker than his lips either side.)
		expect(shut.color(200, 440)[0]!).toBeLessThan(
			shut.color(200, 446)[0]! - 15,
		);
		// (His lower lip standing out: his face under it turned down more
		// than without it, going up into it.)
		expect(shut.tilt(200, 452)[1]!).toBeGreaterThan(
			lookAt(deep).tilt(200, 452)[1]!,
		);
		// (Past its corners, and under his chin: as they were.)
		expect(shut.color(270, 440)).toEqual(plain(270, 440));
		expect(shut.color(200, 480)).toEqual(plain(200, 480));
		// (Open: his teeth - light - in it.)
		const open = mouthed(true);
		expect(open.color(200, 438)[1]!).toBeGreaterThan(plain(200, 438)[1]! + 30);
		// (Open, with a line drawn round it: as big as drawn - the inner half
		// of that line the dark edge of it, the outer half his lips - and
		// his teeth all but white.)
		const lined = mouthed(true, false, true);
		expect(lined.color(200, 438)[1]!).toBeGreaterThan(200);
		expect(lined.color(200, 447.5)[0]!).toBeLessThan(
			plain(200, 447.5)[0]! - 80,
		);
		expect(redder(lined.color(200, 450.8), plain(200, 450.8))).toBeGreaterThan(
			0.08,
		);
		// (Under his mustache: his lips' color all but none.)
		const under = mouthed(false, true);
		expect(
			Math.abs(redder(under.color(200, 437), plain(200, 437))),
		).toBeLessThan(redder(shut.color(200, 437), plain(200, 437)) / 3);
	});
	test("his beard: hair on his face, round onto the side of his head below his cheek line - soft at his edge, not on round behind his ears", () => {
		const L = drawn();
		L.facialHair = new Uint8Array(L.w * L.h);
		L.beard = new Uint8ClampedArray(L.w * L.h * 4);
		// (A sideburn down his left side, a little in from his edge.)
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				const X = (x + 0.5) / 0.6;
				const Y = (y + 0.5) / 0.6;
				const i = y * L.w + x;
				if (X > 80 && X < 100 && Y > 300 && Y < 400 && L.head[i]) {
					L.facialHair[i] = 255;
					L.beard.set([HAIR[0], HAIR[1], HAIR[2], 255], i * 4);
				}
			}
		}
		const d = headDeep(L, TONE)!;
		const plain = lookAt(deep).color;
		// (On his face: hair, darker than his skin.)
		expect(lookAt(d).color(90, 370)[0]!).toBeLessThan(plain(90, 370)[0]! - 60);
		// (The side of his head - colored from his edge - on the rows of it:
		// his beard, marked as on his skin; under them, his skin.)
		const m = d.meshes[0]!;
		const n = m.points.length / HEAD_POINT / 2;
		const side = (o: number) => {
			const x = Math.floor(m.points[o + 8]! * d.pic.w);
			const y = Math.floor((m.points[o + 9]! + 0.5) * d.pic.h);
			return [
				...d.pic.data.subarray(
					(y * d.pic.w + x) * 4,
					(y * d.pic.w + x) * 4 + 4,
				),
			];
		};
		let beards = 0;
		let skins = 0;
		let edges = 0;
		// (Where on the side of his head his beard comes up to, in each
		// column of it.)
		const tops = new Map<number, number>();
		for (let i = 0; i < n; i++) {
			const f = i * HEAD_POINT;
			const X = m.points[f]! + HEAD_MID.x;
			const Y = m.points[f + 1]! + HEAD_MID.y;
			if (X > 120) {
				continue;
			}
			const edge = m.points[f + 2] === m.points[(i + n) * HEAD_POINT + 2];
			const c = side(f);
			const hairy = c[0]! < SKIN[0] - 60;
			if (!edge) {
				if (hairy && Y > 290) {
					const col = Math.round(X);
					tops.set(col, Math.min(tops.get(col) ?? Infinity, Y));
				}
				// (A little in from his edge, down his sideburn: his beard,
				// marked as on his skin - lit as hair, see gpu/heads3d.ts.)
				if (Math.abs(X - 76) < 3 && Y > 345 && Y < 365) {
					expect(hairy).toBe(true);
					expect(c[3]).toBeGreaterThanOrEqual(parts.PIC_BEARD);
					expect(c[3]).toBeLessThan((PIC_SKIN + PIC_HAIR) / 2);
					beards++;
				}
				continue;
			}
			// (Right at his edge, where his face turns away: soft, not cut off
			// there - and under his sideburn, his skin.)
			if (Y > 330 && Y < 380) {
				expect(hairy).toBe(false);
				edges++;
			} else if (Y > 430 && Y < 470) {
				expect(c.slice(0, 3)).toEqual([...SKIN]);
				expect(c[3]).toBe(PIC_SKIN);
				skins++;
			}
			// (The back of him, round from his edge: so marked - see
			// gpu/heads3d.ts, his beard left off it.)
			expect(m.points[(i + n) * HEAD_POINT + 10]).toBeGreaterThanOrEqual(1);
		}
		expect(beards).toBeGreaterThan(1);
		expect(skins).toBeGreaterThan(0);
		expect(edges).toBeGreaterThan(1);
		// (Up by his ear to near the top of his sideburn; further forward on
		// his cheek, lower.)
		expect(tops.get(68)!).toBeLessThan(335);
		expect(tops.get(84)!).toBeGreaterThan(tops.get(68)! + 15);
		// (Where it comes up to, by his temple: the top of his sideburn, his
		// left side only.)
		expect(d.beardTop![0]!).toBeGreaterThan(299);
		expect(d.beardTop![0]!).toBeLessThan(304);
		expect(d.beardTop![1]).toBeUndefined();
		expect(deep.beardTop).toBeUndefined();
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
			if (m.points[o + 2] !== m.points[(i + n) * HEAD_POINT + 2] || Y > 180) {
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
			if (
				edgeOf.points[i * HEAD_POINT + 2] ===
				edgeOf.points[(i - half) * HEAD_POINT + 2]
			) {
				expect(edgeOf.points[i * HEAD_POINT + 10]).toBe(1);
			}
		}
		// (What each pixel is - skin, hair, cloth - in place of how solid:
		// all of it is.)
		const { pic } = deep;
		for (let i = 0; i < pic.data.length; i += 4) {
			expect([PIC_SKIN, PIC_HAIR, PIC_CLOTH]).toContain(pic.data[i + 3]);
			const c = [...pic.data.subarray(i, i + 3)];
			if (c.every((v, k) => v === HAIR[k])) {
				expect(pic.data[i + 3]).toBe(PIC_HAIR);
			} else if (c.every((v, k) => v === SKIN[k])) {
				expect(pic.data[i + 3]).toBe(PIC_SKIN);
			}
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
			// (By his nose, his skin in shade: the root of it between his
			// eyes, the hollows either side of it, his nostrils.)
			const shaded =
				Math.abs(X - 200) < 30 &&
				Y > 290 &&
				Y < 410 &&
				c.every((v, k) => v <= SKIN[k]! && v / SKIN[k]! > 0.15);
			expect(like(c, SKIN) || like(c, HAIR) || shaded).toBe(true);
			expect(m.points[f + 10]).toBe(0);
			// (The back of him: his own, well in from his edge - his hair down
			// to his nape, soft into his skin under it.)
			if (Math.abs(X - 200) < 60 && Y > 100 && Y < 490) {
				const back = at(m.points[b + 8]!, m.points[b + 9]!);
				if (Y < 425) {
					expect(like(back, HAIR)).toBe(true);
					hairs++;
				} else if (Y > 470) {
					expect(like(back, SKIN)).toBe(true);
					skins++;
				}
			}
			// (All its own, well in from his edge.)
			if (m.points[b + 2]! < -120) {
				expect(m.points[b + 10]).toBeGreaterThan(1.9);
			}
		}
		expect(hairs).toBeGreaterThan(20);
		expect(skins).toBeGreaterThan(0);
	});
	test("built round his drawing: the drawing his face, a nose under it, his haircut round the sides of his head", () => {
		const d = headDeep(drawn(), { ...TONE, drawn: true })!;
		// (No eyes of its own: the drawing's.)
		expect(d.eyes ?? []).toHaveLength(0);
		const m = d.meshes[0]!;
		const n = m.points.length / HEAD_POINT / 2;
		const { pic } = d;
		const at = (u: number, v: number) => {
			const x = Math.min(pic.w - 1, Math.max(0, Math.floor(u * pic.w)));
			const y = Math.min(pic.h - 1, Math.max(0, Math.floor(v * pic.h)));
			return [
				...pic.data.subarray((y * pic.w + x) * 4, (y * pic.w + x) * 4 + 3),
			];
		};
		const like = (c: number[], want: readonly number[]) =>
			Math.max(...c.map((v, k) => Math.abs(v - want[k]!))) < 12;
		let tip = 0;
		let cheek = 0;
		let hairs = 0;
		let skins = 0;
		for (let i = 0; i < n; i++) {
			const f = i * HEAD_POINT;
			const X = m.points[f]! + HEAD_MID.x;
			const Y = m.points[f + 1]! + HEAD_MID.y;
			const z = m.points[f + 2]!;
			if (Y > 360 && Y < 400) {
				if (Math.abs(X - 200) < HEAD_CELLS[0]) {
					tip = Math.max(tip, z);
				} else if (Math.abs(X - 200) > 45) {
					cheek = Math.max(cheek, z);
				}
			}
			// (The sides of his head, under the back of it on the picture: his
			// hair over his ears, his skin under them.)
			if (Math.abs(X - 200) < 60) {
				const side = at(m.points[f + 8]!, m.points[f + 9]! + 0.5);
				if (Y > 120 && Y < 250) {
					expect(like(side, HAIR)).toBe(true);
					hairs++;
				} else if (Y > 330 && Y < 460) {
					expect(like(side, SKIN)).toBe(true);
					skins++;
				}
			}
		}
		expect(tip - cheek).toBeGreaterThan(25);
		expect(hairs).toBeGreaterThan(5);
		expect(skins).toBeGreaterThan(5);
	});
	test("built round his drawing, his skull and jaw a man's: as deep as one, its jaw's corner under his ear, its edge forward to his chin, under it back to his throat - not an egg", () => {
		const at = (Y: number) => headShapeAt(Y, HEAD_LOW, true);
		const { mouth, chin } = HEAD_LOW;
		// (As deep front to back as a man's head - brow to the back of his
		// skull 200 mm, 345 units - not flat; his ear canal halfway.)
		const brow = at(271);
		expect(brow.front - brow.back).toBeGreaterThan(320);
		expect(Math.abs(brow.front + brow.back)).toBeLessThan(30);
		// (Where front and back meet at his outline: by his ear down to the
		// corner of his jaw, then forward and down to his chin.)
		expect(Math.abs(at(320).side)).toBeLessThan(5);
		expect(Math.abs(at(mouth).side)).toBeLessThan(12);
		expect(at(chin - 4).side).toBeGreaterThan(at(mouth).side + 45);
		// (Straight: halfway along it, about halfway forward.)
		const half = at((mouth + chin) / 2).side;
		expect(half).toBeGreaterThan(20);
		expect(half).toBeLessThan(55);
		// (His face all but straight down from his lips to his chin.)
		expect(at(chin - 18).front).toBeGreaterThan(at(mouth).front - 10);
		// (His skull in over his nape, his neck behind his jaw; under his
		// jaw back from his chin to his throat.)
		expect(at(300).back).toBeLessThan(-140);
		expect(at(mouth).back).toBeGreaterThan(-40);
		expect(at(chin - 6).back).toBeGreaterThan(at(mouth + 10).back + 30);
		for (let Y = 100; Y < chin; Y += 5) {
			expect(at(Y).front).toBeGreaterThan(at(Y).side);
			expect(at(Y).back).toBeLessThan(at(Y).side);
		}
	});
	test("bald: the back of his head his skin", () => {
		const bald = headDeep(drawn(), { ...TONE, bald: true })!;
		const { pic } = bald;
		// (The middle of the back of him, on the picture.)
		const x = pic.w - Math.round((pic.w - Math.round((pic.w * 2) / 3)) / 2);
		const o = (Math.round(pic.h / 6) * pic.w + x) * 4;
		expect([...pic.data.subarray(o, o + 3)]).toEqual([...SKIN]);
	});
	test("his haircut from behind: bald on top over a fringe, faded toward his skin low down", () => {
		// (The back of his head's color down its middle, so far down it.)
		const backOf = (d: NonNullable<ReturnType<typeof headDeep>>, Y: number) => {
			const m = d.meshes[0]!;
			const n = m.points.length / HEAD_POINT / 2;
			let best = -1;
			for (let i = 0; i < n; i++) {
				const b = (i + n) * HEAD_POINT;
				const far = Math.hypot(m.points[b]!, m.points[b + 1]! + HEAD_MID.y - Y);
				if (
					best < 0 ||
					far <
						Math.hypot(
							m.points[(best + n) * HEAD_POINT]!,
							m.points[(best + n) * HEAD_POINT + 1]! + HEAD_MID.y - Y,
						)
				) {
					best = i;
				}
			}
			const b = (best + n) * HEAD_POINT;
			const { pic } = d;
			const x = Math.floor(m.points[b + 8]! * pic.w);
			const y = Math.floor(m.points[b + 9]! * pic.h);
			return [
				...pic.data.subarray((y * pic.w + x) * 4, (y * pic.w + x) * 4 + 3),
			];
		};
		const far = (c: number[], to: readonly number[]) =>
			Math.hypot(...c.map((v, k) => v - to[k]!));
		const crown = headDeep(drawn(), { ...TONE, cut: { crown: true } })!;
		expect(backOf(crown, 180)).toEqual([...SKIN]);
		expect(far(backOf(crown, 380), SKIN)).toBeGreaterThan(80);
		const fade = headDeep(drawn(), { ...TONE, cut: { fade: true } })!;
		expect(backOf(fade, 200)).toEqual([...HAIR]);
		const low = backOf(fade, 430);
		expect(far(low, SKIN)).toBeLessThan(far(low, HAIR));
		// (Not told: his hair down to his nape.)
		expect(backOf(deep, 430)).toEqual([...HAIR]);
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
		expect(m.points[at * HEAD_POINT + 2]).toBe(
			m.points[(at + n) * HEAD_POINT + 2],
		);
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
