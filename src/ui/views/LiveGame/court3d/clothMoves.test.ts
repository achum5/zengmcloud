// HIS JERSEY AND SHORTS AS CLOTH THAT MOVES (clothMoves.ts): learned for his
// body as it is baked, and worked out in the game as it was learned
// (tools/court3d-body/cloth/ref.py: the numbers here).
import { expect, test } from "vitest";
import {
	CLOTH_W,
	clothFitOf,
	clothOn,
	clothTexels,
	type ClothKept,
} from "./clothMoves.ts";
import { CLOTH_DATA } from "./clothMoves.data.ts";
import { GARB, loadMesh, MESH_BONES, meshData } from "./meshBody.ts";
import type { Posed } from "./meshBody.ts";

const H = 7.061774023231256;
// (A defender, coming on: where each starts, which way it goes, its front,
// its side.)
const DEFENDER: Record<string, readonly number[]> = {
	pelvis: [
		-0.029, 0.0314, 3.2488, 0.0792, -0.1065, 0.9912, 0.9957, 0.057, -0.0734,
		-0.0487, 0.9927, 0.1106,
	],
	chest: [
		-0.1975, 0.0563, 3.2893, 0.311, -0.0948, 0.9457, 0.9369, -0.1364, -0.3218,
		0.1595, 0.9861, 0.0464,
	],
	thighR: [
		-0.0107, -0.3418, 3.2072, 0.3905, -0.1108, -0.9139, 0.9188, 0.1092, 0.3794,
		0.0578, -0.9878, 0.1445,
	],
	thighL: [
		-0.0473, 0.4047, 3.2904, 0.3031, 0.1532, -0.9406, 0.9529, -0.0364, 0.3011,
		0.0119, -0.9875, -0.157,
	],
	shinR: [
		0.6223, -0.5214, 1.7261, -0.211, -0.0515, -0.9761, 0.9753, 0.0549, -0.2138,
		0.0646, -0.9972, 0.0386,
	],
	shinL: [
		0.4439, 0.653, 1.766, -0.2602, 0.0565, -0.9639, 0.9655, 0.0284, -0.2589,
		0.0128, -0.998, -0.062,
	],
	upperR: [
		0.2905, -0.8005, 4.7051, -0.1834, -0.1771, -0.967, 0.9828, -0.0117, -0.1843,
		0.0213, -0.9841, 0.1762,
	],
	upperL: [
		0.4212, 0.5987, 4.7894, -0.3247, 0.197, -0.9251, 0.9207, -0.1582, -0.3568,
		-0.2166, -0.9675, -0.1301,
	],
};
const STILL = [
	1.0, -0.0956, 0.0288, 0.0053, -0.002, 0.009, -0.0644, -0.0496, 0.0045, 0.0245,
	-0.0343, 0.0135, 1.0, 0.3459, 0.0243, -0.0749, -0.0635, 0.0651, 0.139,
	-0.0108, -0.0086, 0.0528, 0.0177, 0.0212, 0.0422, 0.0332, -0.009, -0.0013,
];
// (And a second into running that way at 18 feet a second.)
const RUNNING = [
	1.0, -0.0942, 0.0445, -0.046, 0.0207, -0.0045, -0.0292, -0.0617, -0.0061,
	0.0158, -0.0335, 0.0166, 1.0, 0.1655, 0.0308, -0.0723, 0.0171, -0.0563,
	0.1318, -0.0063, -0.0782, 0.0799, 0.0264, 0.0669, -0.1195, -0.0408, 0.0379,
	-0.0132,
];

const posedOf = (bones: Record<string, readonly number[]>): Posed[] =>
	MESH_BONES.map((name) => {
		const b = bones[name] ?? [0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 1, 0];
		const at = (i: number) => ({ f: b[i]!, s: b[i + 1]!, u: b[i + 2]! });
		return { fr: { h: at(0), a: at(3), f: at(6), s: at(9) }, ax: 1, rad: 1 };
	}) as unknown as Posed[];
const fitHere = () => clothFitOf(CLOTH_DATA, CLOTH_DATA.key, MESH_BONES)!;
// (How much of each way, of how far it reaches.)
const share = (k: ClothKept) =>
	Array.from(k.on, (v, i) => v / CLOTH_DATA.reach[i]!);
const near = (got: readonly number[], want: readonly number[]) => {
	expect(got).toHaveLength(want.length);
	for (const [i, v] of want.entries()) {
		expect(Math.abs(got[i]! - v)).toBeLessThan(0.004);
	}
};

test("learned for his body as it is baked: learn it again if not", async () => {
	await loadMesh();
	const m = meshData()!;
	expect(m.cloth).toBeDefined();
	// Each of his jersey's and his shorts' points has its own, no other one
	// (from nBare on).
	const [jersey, shorts] = m.cloth!.garments;
	const points = Array.from(m.clothPoint).filter((v) => v > 0);
	expect(points).toHaveLength(jersey!.points + shorts!.points);
	expect(new Set(points).size).toBe(points.length);
	expect(Math.max(...points)).toBe(points.length);
	const garb = (i: number) => m.face[(m.nBare + i) * 4]! / 8;
	for (let i = 0; i < m.clothPoint.length; i++) {
		const v = m.clothPoint[i]!;
		if (v > 0) {
			expect(garb(i)).toBe(v <= jersey!.points ? GARB.jersey : GARB.shorts);
		}
	}
});

test("none of it in a body baked again", () => {
	expect(clothFitOf(CLOTH_DATA, "00000000", MESH_BONES)).toBeUndefined();
});

test("worked out as it was learned", () => {
	const fit = fitHere();
	const posed = posedOf(DEFENDER);
	const at = { x: 30, y: 20, z: 0, yaw: 0.7 };
	near(share(clothOn(fit, posed, H, at, undefined, 1)), STILL);
	let kept: ClothKept | undefined;
	for (let i = 0; i <= 60; i++) {
		const d = (18 / 60) * i;
		kept = clothOn(
			fit,
			posed,
			H,
			{ x: 30 + d * Math.cos(0.7), y: 20 + d * Math.sin(0.7), z: 0, yaw: 0.7 },
			(i * 1000) / 60,
			1,
			kept,
		);
	}
	near(share(kept!), RUNNING);
	// Stopped, it hangs as if he had stood there all along; put somewhere
	// else, from there.
	const end = { x: 48, y: 20, z: 0, yaw: 0.7 };
	kept = clothOn(fit, posed, H, end, 60_000, 1, kept);
	near(share(kept), STILL);
});

test("none of it as he sits, less of short shorts", () => {
	const fit = fitHere();
	const at = { x: 30, y: 20, z: 0, yaw: 0 };
	const seated = posedOf({
		...DEFENDER,
		thighR: [0, -0.3, 1.6, 1, 0, 0, 0, 0, 1, 0, -1, 0],
		thighL: [0, 0.3, 1.6, 1, 0, 0, 0, 0, 1, 0, -1, 0],
	});
	const sat = clothOn(fit, seated, H, at, undefined, 1);
	expect(sat.much).toBe(0);
	expect(sat.on.every((v) => v === 0)).toBe(true);
	const long = clothOn(fit, posedOf(DEFENDER), H, at, undefined, 1).on;
	const short = clothOn(fit, posedOf(DEFENDER), H, at, undefined, 0.25).on;
	const jersey = fit.garments[0]!.ways;
	for (let i = 0; i < fit.n; i++) {
		expect(short[i]).toBeCloseTo(long[i]! * (i < jersey ? 1 : 0.25), 6);
	}
});

test("the card's ways are the ones learned", () => {
	const fit = fitHere();
	const { w, h, data } = clothTexels(fit);
	expect(w).toBe(CLOTH_W);
	expect(data).toHaveLength(w * h * 4);
	const bin = atob(CLOTH_DATA.ways);
	const tens = (v: number, k: number) => ((v << (22 - 10 * k)) >> 22) >> 2;
	let o = 0;
	for (const g of fit.garments) {
		for (let k = 0; k < g.ways; k++) {
			for (let i = 0; i < g.points; i++, o += 3) {
				if ((i + k) % 97 > 0) {
					continue;
				}
				const t = (g.at + (i * g.ways) / 2 + (k >> 1)) * 4 + (k & 1) * 2;
				for (let c = 0; c < 3; c++) {
					const v = bin.charCodeAt(o + c);
					expect(tens(data[t]!, c)).toBe(v > 127 ? v - 256 : v);
				}
			}
		}
	}
});
