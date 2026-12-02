import { describe, expect, test } from "vitest";
import {
	HEAD_POINT,
	type HeadDeep,
	type HeadLayers,
	MOUTH_PART,
	NOSE_AVERAGE,
	PIC_HAIR,
	PIC_SKIN,
} from "./headGeo.ts";
import {
	drawnMarks,
	HEAD_SIZE,
	parseSculpt,
	SCULPT,
	sculptDeep,
	sculptFit,
} from "./headSculpt.ts";

// The head as tools/heads/sculpt.py bakes it.
const fs = await import(/* @vite-ignore */ "node:fs" as string);
const file: Uint8Array = fs.readFileSync("public/img/heads/sculpt.bin");
const base = parseSculpt(
	file.buffer.slice(
		file.byteOffset,
		file.byteOffset + file.byteLength,
	) as ArrayBuffer,
);

// A face drawn by hand, as faces.js would have it in layers: a head (an
// oval), his eyes, his brows, the line of his mouth.
const SKIN = [190, 140, 105] as const;
const HAIR = [30, 20, 15] as const;
const EYE_Y = 290;
const drawn = (): HeadLayers => {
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
		eyes: new Uint8Array(w * h),
		brows: new Uint8Array(w * h),
		mouth: new Uint8Array(w * h),
		browColor: [20, 15, 12],
	};
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const X = (x + 0.5) / scale;
			const Y = (y + 0.5) / scale;
			const i = y * w + x;
			if (((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1) {
				L.head[i] = 255;
				L.pic.set([...SKIN, 255], i * 4);
			}
			for (const cx of [155, 245]) {
				if (((X - cx) / 22) ** 2 + ((Y - EYE_Y) / 9) ** 2 < 1) {
					L.eyes![i] = 255;
				}
				if (Math.abs(X - cx) < 22 && Math.abs(Y - 265) < 3.5) {
					L.brows![i] = 255;
				}
			}
			if (Math.abs(X - 200) < 25 && Math.abs(Y - 420) < 2) {
				L.mouth![i] = MOUTH_PART.line;
			}
		}
	}
	return L;
};
const TONE = { skin: SKIN, hair: HAIR, bald: true, long: false };
const P = (pts: Float32Array, i: number) => [
	pts[i * 3]!,
	pts[i * 3 + 1]!,
	pts[i * 3 + 2]!,
];

describe("the sculpted head as baked", () => {
	test("three meshes of the same points, fine to plain, his ears last in each", () => {
		const nV = base.v.length / 3;
		expect(base.lods).toHaveLength(3);
		for (let k = 0; k < 3; k++) {
			const { t, ears } = base.lods[k]!;
			expect(ears).toBeGreaterThan(0);
			expect(Math.max(...t)).toBeLessThan(nV);
			// (His ears' triangles all of his ears' points.)
			for (let j = t.length - ears * 3; j < t.length; j++) {
				expect(base.ear[t[j]!]).toBe(1);
			}
			if (k > 0) {
				expect(t.length).toBeLessThan(base.lods[k - 1]!.t.length / 2);
			}
		}
		expect(base.eyes).toHaveLength(2);
		expect(base.balls).toHaveLength(2);
		// (The drawing's left first: his right, -x.)
		expect(base.balls[0]!.c[0]).toBeLessThan(0);
		expect(base.eyes[0]!.cx).toBeLessThan(0);
		for (const k of Object.values(base.prof)) {
			expect(k).toBeLessThan(nV);
		}
		expect(Object.keys(base.targets)).toContain("nose-scale-depth-incr");
	});
	test("not one: not read", () => {
		expect(() => parseSculpt(new ArrayBuffer(16))).toThrow();
	});
});

describe("his head shaped to his drawing", () => {
	const L = drawn();
	const d = drawnMarks(L, NOSE_AVERAGE)!;
	test("his features read off it", () => {
		expect(d.eyes).toHaveLength(2);
		expect(d.eyes[0]!.cx).toBeCloseTo(155, -1);
		expect(d.chin).toBeCloseTo(495, -1);
		expect(d.top).toBeCloseTo(105, -1);
		expect(d.brows).toHaveLength(2);
		expect(d.mouth!.cy).toBeCloseTo(420, -1);
	});
	test("his chin and eyes where drawn", () => {
		const fit = sculptFit(base, d);
		const chin = P(fit.points, base.prof.menton);
		expect(chin[1]! + 300).toBeCloseTo(495, -1);
		expect(Math.abs(chin[0]!)).toBeLessThan(3);
		for (const [i, cx] of [
			[0, 155],
			[1, 245],
		] as const) {
			const b = fit.balls[i]!;
			expect(Math.abs(b.x + 200 - cx)).toBeLessThan(8);
			expect(Math.abs(b.y + 300 - EYE_Y)).toBeLessThan(8);
			// (In his head, a man's size: its front behind his brow.)
			expect(b.r).toBeGreaterThan(8);
			expect(b.r).toBeLessThan(36);
		}
		// (Forward of his ear canal: his face ahead of it, the back of his
		// head behind.)
		expect(P(fit.points, base.prof.tip)[2]).toBeGreaterThan(100);
		expect(P(fit.points, base.prof.crown)[1]! + 300).toBeLessThan(160);
	});
	test("his nose a man's length: a long one drawn only a little longer", () => {
		const sub = (foot: number) =>
			P(
				sculptFit(base, drawnMarks(L, { ...NOSE_AVERAGE, foot })!).points,
				base.prof.sub,
			)[1]! + 300;
		const avg = sub(NOSE_AVERAGE.foot);
		// (A man's: about half way from his eyes to his chin, a little less.)
		const k = (avg - EYE_Y) / (495 - EYE_Y);
		expect(k).toBeGreaterThan(0.38);
		expect(k).toBeLessThan(0.52);
		const longer = sub(NOSE_AVERAGE.foot + 40) - avg;
		expect(longer).toBeGreaterThan(40 * SCULPT.nose.k * 0.7);
		expect(longer).toBeLessThan(40 * SCULPT.nose.k * 1.3);
	});
	test("his mouth a man's height under his nose, wherever drawn", () => {
		const at = (dy: number) => {
			const m = d.mouth!;
			const pts = sculptFit(base, {
				...d,
				mouth: {
					left: [m.left[0], m.left[1] + dy],
					right: [m.right[0], m.right[1] + dy],
					cy: m.cy + dy,
				},
			}).points;
			const y = (k: number) => P(pts, k)[1]! + 300;
			return {
				st: y(base.prof.stomion),
				k:
					(y(base.prof.stomion) - y(base.prof.sub)) /
					(y(base.prof.menton) - y(base.prof.sub)),
			};
		};
		const here = at(0);
		expect(Math.abs(at(20).st - here.st)).toBeLessThan(3);
		// (A man's upper lip: about a third of the way down to his chin.)
		expect(here.k).toBeGreaterThan(0.22);
		expect(here.k).toBeLessThan(0.4);
	});
	test("his ears as big as drawn", () => {
		// (How tall his ears.)
		const tall = (size: number) => {
			const pts = sculptFit(base, d, size).points;
			let lo = Infinity;
			let hi = -Infinity;
			for (let i = 0; i < base.ear.length; i++) {
				if (base.ear[i] && pts[i * 3]! < 0) {
					lo = Math.min(lo, pts[i * 3 + 1]!);
					hi = Math.max(hi, pts[i * 3 + 1]!);
				}
			}
			return hi - lo;
		};
		expect(tall(1.4)).toBeGreaterThan(tall(1) * 1.1);
		expect(tall(0.7)).toBeLessThan(tall(1) * 0.95);
	});
});

describe("his sculpted head to draw", () => {
	const deep = sculptDeep(base, drawn(), TONE)!;
	test("its meshes, fine to plain, all of them in order", () => {
		expect(deep.sculpted).toBe(true);
		expect(deep.meshes).toHaveLength(3);
		let last = Infinity;
		for (const m of deep.meshes) {
			const n = m.points.length / HEAD_POINT;
			expect(n).toBeLessThan(last);
			last = n;
			expect(Math.max(...m.idx)).toBeLessThan(n);
			expect(Math.max(...m.ears.idx)).toBeLessThan(
				m.ears.points.length / HEAD_POINT,
			);
			for (const v of [...m.points, ...m.ears.points]) {
				expect(Number.isFinite(v)).toBe(true);
			}
		}
		expect(deep.reach).toBeGreaterThan(150);
		expect(deep.reach).toBeLessThan(400);
	});
	test("facing out of him: his nose ahead, his crown up", () => {
		const m = deep.meshes[0]!;
		const n = m.points.length / HEAD_POINT;
		let tip = 0;
		let top = 0;
		for (let i = 0; i < n; i++) {
			const o = i * HEAD_POINT;
			if (m.points[o + 2]! > m.points[tip * HEAD_POINT + 2]!) {
				tip = i;
			}
			if (m.points[o + 1]! < m.points[top * HEAD_POINT + 1]!) {
				top = i;
			}
		}
		expect(m.points[tip * HEAD_POINT + 5]).toBeGreaterThan(0.5);
		expect(m.points[top * HEAD_POINT + 4]).toBeLessThan(-0.5);
	});
	test("a man's head on his body, smaller than drawn: the foot of its neck as big round as his body's neck, once drawn that much smaller", () => {
		expect(HEAD_SIZE).toBeGreaterThan(0.6);
		expect(HEAD_SIZE).toBeLessThan(0.9);
		const size = deep.size!;
		expect(size.k).toBe(HEAD_SIZE);
		expect(size.z).toBe(SCULPT.neckIn.z);
		const p = deep.meshes[0]!.points;
		let foot = -Infinity;
		for (let o = 0; o < p.length; o += HEAD_POINT) {
			foot = Math.max(foot, p[o + 1]!);
		}
		expect(size.y).toBeCloseTo(foot, 0);
		let r = 0;
		let n = 0;
		for (let o = 0; o < p.length; o += HEAD_POINT) {
			if (p[o + 1]! > foot - 2) {
				r += Math.hypot(p[o]!, p[o + 2]! - size.z);
				n++;
			}
		}
		expect((r / n) * size.k).toBeCloseTo(SCULPT.neckIn.r, -1);
	});
	test("his picture: his skin and brows, nothing else drawn; his eyeball", () => {
		const { w, data } = deep.pic;
		const at = (X: number, Y: number) => {
			const o = (Math.floor(Y * 0.6) * w + Math.floor(X * 0.6)) * 4;
			return [...data.subarray(o, o + 4)];
		};
		expect(at(200, 200)).toEqual([...SKIN, PIC_SKIN]);
		// (No drawn eye on him: his skin, where his eyeball shows through.)
		expect(at(155, EYE_Y).slice(0, 3)).toEqual([...SKIN]);
		expect(at(155, 265)[0]).toBeLessThan(SKIN[0] * 0.6);
		// (His eyeballs off their swatch: dark in its middle, white round it.)
		const m = deep.meshes[0]!;
		const ears = m.ears.points;
		const eye: number[] = [];
		for (let o = 0; o < ears.length; o += HEAD_POINT) {
			if (ears[o + 10] === -2) {
				eye.push(o);
			}
		}
		expect(eye.length).toBeGreaterThan(100);
		const px = (o: number) => {
			const x = Math.floor(ears[o + 6]! * w);
			const y = Math.floor(ears[o + 7]! * deep.pic.h);
			return data[(y * w + x) * 4]!;
		};
		const front = eye.reduce((a, o) => (ears[o + 5]! > ears[a + 5]! ? o : a));
		const side = eye.find((o) => Math.abs(ears[o + 5]!) < 0.3)!;
		expect(px(front)).toBeLessThan(40);
		expect(px(side)).toBeGreaterThan(110);
		// (Its skin's own swatch, top right.)
		expect([...data.subarray((w - 1) * 4, w * 4)]).toEqual([...SKIN, PIC_SKIN]);
	});
	// (His sides seen from the side, on his picture: what of it the point of
	// his head nearest each spot shows - its alpha - and how forward it is.)
	const side = (d: HeadDeep, X: number, Y: number, z: number) => {
		const m = d.meshes[0]!;
		let best = 0;
		let far = Infinity;
		for (let o = 0; o < m.points.length; o += HEAD_POINT) {
			const e = Math.hypot(
				m.points[o]! - (X - 200),
				m.points[o + 1]! - (Y - 300),
				(m.points[o + 2]! - z) * 0.5,
			);
			if (e < far) {
				far = e;
				best = o;
			}
		}
		const { w, h, data } = d.pic;
		const u = m.points[best + 8]!;
		const v = m.points[best + 9]! + 0.5;
		return data[(Math.floor(v * h) * w + Math.floor(u * w)) * 4 + 3]!;
	};
	const span = (d: HeadDeep) => {
		const m = d.meshes[0]!;
		let lo = Infinity;
		let hi = -Infinity;
		for (let o = 0; o < m.points.length; o += HEAD_POINT) {
			lo = Math.min(lo, m.points[o + 2]!);
			hi = Math.max(hi, m.points[o + 2]!);
		}
		let ear = -Infinity;
		const e = m.ears.points;
		for (let o = 0; o < e.length; o += HEAD_POINT) {
			if (e[o + 10] === -1) {
				ear = Math.max(ear, e[o + 2]!);
			}
		}
		return { lo, hi, ear };
	};
	test("his hair, not bald: round the back of his head down to his nape", () => {
		const L = drawn();
		// (Drawn over the top of his head, down his sides to his temples.)
		for (let i = 0; i < L.w * L.h; i++) {
			const Y = (Math.floor(i / L.w) + 0.5) / 0.6;
			const X = ((i % L.w) + 0.5) / 0.6;
			if (L.head[i] && (Y < 170 || (Y < 250 && Math.abs(X - 200) > 110))) {
				L.hair[i] = 255;
				L.pic.set([...HAIR, 255], i * 4);
			}
		}
		const hairy = sculptDeep(base, L, { ...TONE, bald: false })!;
		const { w, data } = hairy.pic;
		const { lo } = span(hairy);
		// (Round the back of him, down to his nape.)
		expect(side(hairy, 200, 160, lo)).toBe(PIC_HAIR);
		expect(side(hairy, 200, 400, lo)).toBe(PIC_HAIR);
		expect(side(hairy, 200, 480, lo + 30)).toBe(PIC_SKIN);
		// (In front: his hair as drawn, his face his skin.)
		expect(data[(Math.floor(120 * 0.6) * w + 120) * 4 + 3]).toBe(PIC_HAIR);
		expect(data[(Math.floor(330 * 0.6) * w + 120) * 4 + 3]).toBe(PIC_SKIN);
		// (Bald: none.)
		expect(side(deep, 200, 160, lo)).toBe(PIC_SKIN);
		// (Every point of his head off the front of the picture, or its
		// sides.)
		for (const d of [hairy, deep]) {
			const m = d.meshes[0]!;
			for (let o = 0; o < m.points.length; o += HEAD_POINT) {
				expect(m.points[o + 10]).toBe(0);
			}
		}
	});
	test("his beard up the side of his face: below his cheek, ahead of his ear", () => {
		const L = drawn();
		L.facialHair = new Uint8Array(L.w * L.h);
		L.beard = new Uint8ClampedArray(L.w * L.h * 4);
		for (let i = 0; i < L.w * L.h; i++) {
			const Y = (Math.floor(i / L.w) + 0.5) / 0.6;
			if (L.head[i] && Y > 310) {
				L.facialHair[i] = 255;
				L.beard.set([...HAIR, 255], i * 4);
			}
		}
		const d = sculptDeep(base, L, TONE)!;
		const { ear, hi } = span(d);
		// (Along his jaw, just ahead of his ear: beard.)
		expect(side(d, 70, 420, ear + 10)).toBeLessThan(PIC_SKIN);
		// (High on his cheek, half way to his nose: none.)
		expect(side(d, 90, 330, (ear + hi) / 2)).toBe(PIC_SKIN);
		// (Behind his ear, nor down his neck: none.)
		expect(side(d, 70, 420, ear - 40)).toBe(PIC_SKIN);
	});
	test("no eyes drawn: none sculpted", () => {
		const L = drawn();
		L.eyes = new Uint8Array(L.w * L.h);
		expect(sculptDeep(base, L, TONE)).toBeUndefined();
	});
});
