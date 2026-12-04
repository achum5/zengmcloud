import { svgsIndex } from "facesjs";
import { describe, expect, test } from "vitest";
import { BEARD_POINT, BEARDS, hangAcross } from "./beard3d.ts";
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
		// (Its chart: where drawn, dense; beyond his outline under his chin,
		// as far round as a full beard goes, still there.)
		const c = full.b.chart;
		const at = (X: number, Y: number) =>
			c.data[
				(Math.floor((Y - c.y0) / c.step) * c.w +
					Math.floor((X - c.x0) / c.step)) *
					2
			]!;
		expect(at(-60, 130)).toBeGreaterThan(200);
		expect(at(0, 195 + 30)).toBeGreaterThan(100);
		expect(at(0, 195 + 120)).toBe(0);
		expect(at(0, -10)).toBe(0);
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
