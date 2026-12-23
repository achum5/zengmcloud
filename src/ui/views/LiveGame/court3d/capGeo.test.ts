import { describe, expect, test } from "vitest";
import { hairUnderCap } from "./capHead.ts";
import {
	CAP,
	capBand,
	capOnCast,
	capPeak,
	PEAK_TOP,
	PEAK_UNDER,
} from "./capGeo.ts";
import { CAST, CAST_POINTS, wayIn, type HeadCast } from "./headCast.ts";
import { headDeep, HEAD_POINT, type HeadLayers } from "./headGeo.ts";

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

describe("a cap on his head with depth", () => {
	test("its band over his brow, over his ears, low at the back", () => {
		expect(capBand(0)).toBeCloseTo(CAP.band.front, 6);
		expect(capBand(Math.PI / 2)).toBeCloseTo(CAP.band.side, 6);
		expect(capBand(-Math.PI / 2)).toBeCloseTo(CAP.band.side, 6);
		expect(capBand(Math.PI)).toBeCloseTo(CAP.band.back, 6);
	});

	test("its peak out in front of his brow from his head, tipped down, its top up", () => {
		const deep = headDeep(oval(), {
			skin: [200, 150, 110],
			hair: [30, 20, 15],
			bald: true,
			long: false,
		})!;
		expect(deep).toBeDefined();
		const { points, idx } = capPeak(deep);
		const n = points.length / HEAD_POINT;
		expect(idx.length % 3).toBe(0);
		expect(Math.max(...idx)).toBeLessThan(n);
		let front = -Infinity;
		let root = Infinity;
		for (let i = 0; i < n; i++) {
			const o = i * HEAD_POINT;
			const [x, y, z] = [points[o]!, points[o + 1]!, points[o + 2]!];
			expect(Number.isFinite(x + y + z)).toBe(true);
			const kind = points[o + 10]!;
			expect([PEAK_TOP, PEAK_UNDER]).toContain(kind);
			// (Its top faces up his drawing - -y; its underside down it.)
			const ny = points[o + 4]!;
			if (Math.abs(x) < 40) {
				expect(kind === PEAK_TOP ? ny : -ny).toBeLessThan(0);
			}
			if (kind === PEAK_TOP && Math.abs(x) < 10) {
				front = Math.max(front, z);
				root = Math.min(root, z);
			}
		}
		// (Out from his face - the oval's front, about D_FRONT out - by about
		// its length.)
		expect(front - root).toBeGreaterThan(CAP.peak.long * 0.9);
		expect(front - root).toBeLessThan(CAP.peak.long * 1.1);
		// (Its tip lower down his drawing than its root.)
		const at = (z: number) => {
			let best = 0;
			let d = Infinity;
			for (let i = 0; i < n; i++) {
				const o = i * HEAD_POINT;
				if (points[o + 10] !== PEAK_TOP || Math.abs(points[o]!) > 10) {
					continue;
				}
				const e = Math.abs(points[o + 2]! - z);
				if (e < d) {
					d = e;
					best = points[o + 1]!;
				}
			}
			return best;
		};
		expect(at(front)).toBeGreaterThan(at(root) + CAP.peak.droop * 0.8);
	});

	test("his hair under it as faces.js cuts it there", () => {
		expect(hairUnderCap("afro")).toBe("short");
		expect(hairUnderCap("dreads")).toBe("short-fade");
		expect(hairUnderCap("crop")).toBe("crop");
		expect(hairUnderCap("bald")).toBe("bald");
	});
});

// A head seen small, its hair standing up in spikes off its crown.
const spiky = (): HeadCast => {
	const points = new Int16Array(CAST_POINTS * 4);
	for (let i = 0; i < CAST_POINTS; i++) {
		const a = ((i % (CAST.across + 1)) / CAST.across) * 2 * Math.PI - Math.PI;
		const f = (Math.floor(i / (CAST.across + 1)) / CAST.down) * Math.PI;
		const r = 170 + (Math.cos(f) > 0.3 && i % 3 === 0 ? 90 : 0);
		const way = [
			Math.sin(f) * Math.sin(a),
			-Math.cos(f),
			Math.sin(f) * Math.cos(a),
		] as const;
		points.set(
			way.map((w) => Math.round(w * r * CAST.unit)),
			i * 4,
		);
		points[i * 4 + 3] = wayIn(...way);
	}
	return {
		points,
		pic: new Uint8Array(CAST.pic.w * CAST.pic.h * 4),
		reach: 260,
	};
};
describe("a cap on a head seen small", () => {
	const cast = spiky();
	const cap = capOnCast(cast);
	const at = (P: ArrayLike<number>, i: number, per: number, unit: number) =>
		[
			P[i * per]! / unit,
			P[i * per + 1]! / unit,
			P[i * per + 2]! / unit,
		] as const;
	const crown = Array.from({ length: cap.points.length / HEAD_POINT }, (_, i) =>
		at(cap.points, i, HEAD_POINT, 1),
	);

	test("smooth whatever his hair is, faced outward all over", () => {
		const top = Math.min(...crown.map((p) => p[1]));
		expect(top).toBeGreaterThan(-215);
		expect(top).toBeLessThan(-195);
		for (const [i, [x, y, z]] of crown.entries()) {
			const [nx, ny, nz] = at(cap.points, i, HEAD_POINT, 1).map(
				(_, k) => cap.points[i * HEAD_POINT + 3 + k]!,
			) as [number, number, number];
			expect(Math.hypot(nx, ny, nz)).toBeCloseTo(1, 4);
			expect(nx * x + ny * (y + 40) + nz * (z - CAP.mid)).toBeGreaterThan(0);
		}
	});

	test("his hair pressed in under it, none of him moved below its band", () => {
		for (let i = 0; i < CAST_POINTS; i++) {
			const was = at(cast.points, i, 4, CAST.unit);
			const now = at(cap.under.points, i, 4, CAST.unit);
			const a = Math.atan2(was[0], was[2] - CAP.mid);
			if (was[1] >= capBand(a)) {
				expect(now).toEqual(was);
			} else {
				expect(now[1]).toBeGreaterThan(-212);
				expect(Math.hypot(now[0], now[2] - CAP.mid)).toBeLessThan(185);
			}
		}
	});
});
