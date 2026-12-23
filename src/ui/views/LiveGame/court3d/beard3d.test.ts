import { svgsIndex } from "facesjs";
import { describe, expect, test } from "vitest";
import {
	BEARD_POINT,
	BEARDS,
	chartAt,
	hangAcross,
	stacheWide,
} from "./beard3d.ts";
import { headDeep, type HeadLayers, type HeadTone } from "./headGeo.ts";

// A face drawn by hand, as faces.js would have it in layers: a head (an
// oval, skin), hair over the top of it - and his beard, by itself, where
// it is drawn (see faces.ts layersOf): along his jaw and chin, a hole for
// his mouth; or a mustache only.
const SKIN = [200, 150, 110] as const;
const HAIR = [30, 20, 15] as const;
const drawn = (beard: "full" | "mustache"): HeadLayers => {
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
		facialHair: new Uint8Array(w * h),
		beard: new Uint8ClampedArray(w * h * 4),
	};
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const X = (x + 0.5) / scale;
			const Y = (y + 0.5) / scale;
			const i = y * w + x;
			const head = ((X - 200) / 140) ** 2 + ((Y - 300) / 195) ** 2 < 1;
			const cap = ((X - 200) / 165) ** 2 + ((Y - 215) / 135) ** 2 < 1;
			if (head) {
				L.head[i] = 255;
				L.pic.set([...SKIN, 255], i * 4);
			}
			if (cap && Y < 190) {
				L.hair[i] = 255;
				L.pic.set([...HAIR, 255], i * 4);
			}
			const mouth = ((X - 200) / 35) ** 2 + ((Y - 430) / 14) ** 2 < 1;
			const on =
				beard === "full"
					? head && Y > 380 && !mouth
					: Math.abs(X - 200) < 32 && Y > 405 && Y < 416;
			if (on) {
				L.facialHair![i] = 255;
				L.beard!.set([...HAIR, 255], i * 4);
			}
		}
	}
	return L;
};
const tone = (id: string): HeadTone => ({
	skin: SKIN,
	hair: HAIR,
	bald: false,
	long: false,
	drawn: true,
	beard: { id, coil: false, color: HAIR },
});

describe("beards as real hair", () => {
	test("every one of faces.js's facial hair drawings is a real style of beard", () => {
		for (const id of svgsIndex.facialHair) {
			if (id !== "none") {
				expect(BEARDS[id], id).toBeDefined();
				expect(BEARDS[id]!.len).toBeGreaterThan(0);
			}
		}
	});

	test("a long one hangs most from the middle of his chin; a pointed one comes to a point", () => {
		const point = BEARDS["beard-point"]!;
		expect(hangAcross(point, 0)).toBeCloseTo(1);
		expect(hangAcross(point, 30)).toBeLessThan(0.6);
		expect(hangAcross(point, 200)).toBe(0);
		const full = BEARDS.beard1!;
		expect(hangAcross(full, 30)).toBeGreaterThan(hangAcross(point, 30));
		expect(hangAcross(BEARDS.goatee1!, 0)).toBe(0);
	});

	test("a long beard hangs as wide as it is drawn, out past his chin", () => {
		for (const id of ["beard-long", "beard-square", "beard-curly"]) {
			const style = BEARDS[id]!;
			expect(style.hang?.shape).toBe("drawn");
			// (Its hang is the drawing's, not a tuft of a set width.)
			expect(style.hang?.wide).toBeUndefined();
			expect(hangAcross(style, 0)).toBe(0);
		}
	});

	test("grown out of his skin, not drawn on him: none of it on his face's picture, his head no bigger for it", () => {
		const L = drawn("full");
		const real = headDeep(L, tone("beard2"))!;
		const painted = headDeep(drawn("full"), {
			...tone("beard2"),
			beard: undefined,
		})!;
		expect(real.beard).toBeDefined();
		expect(painted.beard).toBeUndefined();
		// (His picture, at his jaw: his skin, not his beard.)
		const dark = (d: typeof real) => {
			let n = 0;
			for (let i = 0; i < d.pic.data.length; i += 4) {
				if (d.pic.data[i + 3]! > 0 && d.pic.data[i]! < 90) {
					n++;
				}
			}
			return n;
		};
		expect(dark(real)).toBeLessThan(dark(painted));
	});

	test("a full beard goes round under his jaw; a mustache stays on his lip", () => {
		const under = (id: string, beard: "full" | "mustache") => {
			const b = headDeep(drawn(beard), tone(id))!.beard!;
			const P = b.lods[0]!.points;
			let down = 0;
			let n = 0;
			for (let i = 0; i < P.length; i += BEARD_POINT) {
				n++;
				// (Facing down, below his mouth: under his jaw. The underside of
				// his nose, over his lip, faces down too.)
				if (P[i + 4]! > 0.6 && P[i + 1]! > 150) {
					down++;
				}
			}
			return { down, n, b };
		};
		const full = under("beard2", "full");
		const stache = under("mustache1", "mustache");
		expect(full.n).toBeGreaterThan(stache.n * 3);
		expect(full.down).toBeGreaterThan(10);
		expect(stache.down).toBe(0);
		// (Its chart: where drawn, dense; round under his chin past his
		// outline, still there; back at his throat, and on his brow, none.)
		const c = full.b.chart;
		const at = (x: number, y: number, z: number) => {
			const [X, Y] = chartAt(x, y, z);
			const i = Math.floor((X - c.x0) / c.step);
			const j = Math.floor((Y - c.y0) / c.step);
			return i < 0 || j < 0 || i >= c.w || j >= c.h
				? 0
				: c.data[(j * c.w + i) * 2]!;
		};
		expect(at(-60, 130, 95)).toBeGreaterThan(200);
		expect(at(0, 195, 90)).toBeGreaterThan(100);
		expect(at(0, 60, -120)).toBe(0);
		expect(at(0, -60, 120)).toBe(0);
	});

	test("one whole beard: no face of it left out where his hair is thick", () => {
		// (Slits of skin down it from his ear, ragged blocks of it off its
		// edge - 2026-12-22.)
		for (const id of ["beard2", "beard1", "beard6"]) {
			const b = headDeep(drawn("full"), tone(id))!.beard!;
			const c = b.chart;
			const { points: P, idx } = b.lods[0]!;
			const thick = (v: number) => {
				const i = Math.floor((P[v * BEARD_POINT + 6]! - c.x0) / c.step);
				const j = Math.floor((P[v * BEARD_POINT + 7]! - c.y0) / c.step);
				const X = Math.max(0, Math.min(c.w - 1, i));
				const Y = Math.max(0, Math.min(c.h - 1, j));
				return c.data[(Y * c.w + X) * 2]! / 255;
			};
			// (Points in one place are one.)
			const one = new Map<string, number>();
			const same = Array.from({ length: P.length / BEARD_POINT }, (_, v) => {
				const k = [0, 1, 2]
					.map((e) => Math.round(P[v * BEARD_POINT + e]! * 20))
					.join();
				const was = one.get(k) ?? v;
				one.set(k, was);
				return was;
			});
			const sides = new Map<string, number>();
			for (let t = 0; t < idx.length; t += 3) {
				for (let k = 0; k < 3; k++) {
					const u = same[idx[t + k]!]!;
					const v = same[idx[t + ((k + 1) % 3)]!]!;
					if (u !== v) {
						const key = `${Math.min(u, v)},${Math.max(u, v)}`;
						sides.set(key, (sides.get(key) ?? 0) + 1);
					}
				}
			}
			let open = 0;
			for (const [key, n] of sides) {
				const [u, v] = key.split(",").map(Number);
				if (n === 1 && Math.min(thick(u!), thick(v!)) > 0.25) {
					open += 1;
				}
			}
			expect(open, id).toBe(0);
		}
	});

	test("braids hang off his chin with his team's beads", () => {
		const L = drawn("full");
		// (A bead drawn on it, in his team's color.)
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				const X = (x + 0.5) / 0.6;
				const Y = (y + 0.5) / 0.6;
				if (Math.abs(X - 200) < 10 && Y > 495 && Y < 505) {
					L.facialHair![y * L.w + x] = 255;
					L.beard!.set([20, 60, 200, 255], (y * L.w + x) * 4);
				}
			}
		}
		const b = headDeep(L, tone("beard6"))!.beard!;
		expect(b.braids?.at.length).toBe(3);
		expect(b.braids!.bead[2]).toBeGreaterThan(150);
		// (From the foot of his chin.)
		for (const [, y] of b.braids!.at) {
			expect(y).toBeGreaterThan(150);
		}
	});
});

describe("his mustache", () => {
	const M = { w: 120, h: 60, x0: 0, y0: 0, scale: 1, a: new Uint8Array(0) };
	const lip = { x: 60, y: 40, half: 30, tilt: 0, bow: 0 };
	const box = (half: number) => {
		const D = new Float32Array(M.w * M.h);
		for (let y = 26; y < 36; y++) {
			for (let x = 60 - half; x < 60 + half; x++) {
				D[y * M.w + x] = 1;
			}
		}
		return D;
	};
	const across = (D: Float32Array) => {
		let n = 0;
		for (let x = 0; x < M.w; x++) {
			let on = false;
			for (let y = 0; y < M.h; y++) {
				on ||= D[y * M.w + x]! > 0.5;
			}
			n += on ? 1 : 0;
		}
		return n;
	};

	test("drawn only under his nose, out to the corners of his mouth", () => {
		const n = across(stacheWide(box(12), M, lip));
		expect(n).toBeGreaterThan(2 * lip.half);
		expect(n).toBeLessThan(2.5 * lip.half);
	});

	test("drawn that wide or wider, as drawn", () => {
		const D = box(40);
		expect(stacheWide(D, M, lip)).toBe(D);
	});
});
