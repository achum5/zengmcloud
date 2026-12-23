import { describe, expect, test } from "vitest";
import { layersFrom, SMALL_TILE } from "./faceLayers.ts";
import { HEAD_SMALL, headField, headMeshes } from "./headGeo.ts";
import { hairUnder, PRESSED, SKULL_MID, strapAt } from "./headStrap.ts";
import {
	headWear,
	type HeadWorn,
	strapsOf,
	WEAR_OF,
	WEAR_POINT,
	type WearMesh,
} from "./headWear.ts";

const SKIN = [200, 150, 110] as const;
// (A head drawn as an oval of skin: see headCast.test.ts.)
const head = () => {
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
const points = ({ points: P }: WearMesh) => {
	const at = new Float32Array(P.buffer);
	const way = new Int8Array(P.buffer);
	return Array.from({ length: P.length / WEAR_POINT }, (_, i) => ({
		p: [0, 1, 2].map((k) => at[(i * WEAR_POINT) / 4 + k]!),
		n: [0, 1, 2].map((k) => way[i * WEAR_POINT + 12 + k]! / 127),
		// (How far out of the shade of its own edge: 1, its face.)
		out: way[i * WEAR_POINT + 15]! / 127,
		of: P[i * WEAR_POINT + 19]!,
	}));
};

describe("what he wears on his head", () => {
	const deep = head();
	const ALL: HeadWorn[] = [
		{ band: { high: false, color: [255, 0, 0] } },
		{ band: { high: true, color: [255, 0, 0] } },
		{ eyes: { kind: "goggles", frame: [20, 20, 20] } },
		{ eyes: { kind: "half", frame: [20, 20, 20] } },
		{ mask: { clear: true } },
		{ mask: { clear: false } },
	];

	test("nothing for a bare head", () => {
		expect(headWear(deep, {})).toBeUndefined();
	});

	test("a whole mesh of each, fine and coarse, the clear of it last", () => {
		for (const worn of ALL) {
			const { lods } = headWear(deep, worn)!;
			expect(lods).toHaveLength(2);
			expect(lods[1]!.idx.length).toBeLessThan(lods[0]!.idx.length);
			for (const lod of lods) {
				const n = lod.points.length / WEAR_POINT;
				expect(Math.max(...lod.idx)).toBeLessThan(n);
				expect(lod.idx.length % 3).toBe(0);
				const seen = points(lod);
				lod.idx.forEach((i, k) => {
					expect(seen[i]!.of === WEAR_OF.clear).toBe(k >= lod.solid);
				});
			}
		}
	});

	test("a headband round him, facing out, clear of his eyes", () => {
		const seen = points(headWear(deep, ALL[0]!)!.lods[0]!);
		for (const { p, n, out } of seen) {
			if (p[2]! > 120) {
				expect(p[1]).toBeLessThan(-50);
			}
			if (out > 0.95) {
				const x = p[0]! - SKULL_MID[0];
				const z = p[2]! - SKULL_MID[2];
				expect((x * n[0]! + z * n[2]!) / Math.hypot(x, z)).toBeGreaterThan(0.6);
			}
		}
		for (const [k, way] of [
			[0, 1],
			[0, -1],
			[2, 1],
			[2, -1],
		] as const) {
			expect(seen.some(({ p }) => p[k]! * way > 90)).toBe(true);
		}
	});

	test("his hair down under a strap and up again either side of it", () => {
		const straps = strapsOf(ALL[0]!);
		const { mid, half } = strapAt(straps[0]!, 0);
		// (How far it may stand off his skull, so far down the front of him.)
		const most = (y: number) => hairUnder(straps, 0, y, 150);
		expect(most(mid)).toBe(PRESSED);
		expect(most(mid + half * 0.9)).toBe(PRESSED);
		for (const past of [10, 20, 40]) {
			expect(most(mid + half + past)).toBeCloseTo(most(mid - half - past), 5);
			expect(most(mid + half + past)).toBeGreaterThan(most(mid + half + 5));
		}
		expect(hairUnder([], 0, mid, 150)).toBe(Infinity);
	});
});
