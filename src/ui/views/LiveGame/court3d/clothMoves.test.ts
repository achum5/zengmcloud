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
		0.0088, -0.0801, 2.9216, 0.3488, -0.0068, 0.9372, 0.9225, 0.1789, -0.342,
		-0.1653, 0.9838, 0.0687,
	],
	chest: [
		0.0088, -0.0801, 2.9216, 0.3488, -0.0068, 0.9372, 0.9188, -0.1945, -0.3434,
		0.1846, 0.9809, -0.0616,
	],
	thighR: [
		0.0764, -0.4499, 2.9104, 0.2113, -0.2147, -0.9535, 0.9468, 0.2873, 0.1451,
		0.2428, -0.9335, 0.264,
	],
	thighL: [
		-0.0587, 0.2896, 2.9327, 0.5365, 0.3674, -0.7597, 0.8383, -0.1285, 0.5299,
		0.0971, -0.9211, -0.3769,
	],
	shinR: [
		0.4189, -0.7978, 1.365, -0.8146, -0.0911, -0.5729, 0.5665, 0.0873, -0.8194,
		0.1247, -0.992, -0.0195,
	],
	shinL: [
		0.8108, 0.8851, 1.7015, -0.5035, 0.1873, -0.8435, 0.8581, 0.2221, -0.4629,
		0.1006, -0.9569, -0.2725,
	],
	upperR: [
		0.4711, -0.791, 4.4048, 0.1395, -0.3326, -0.9327, 0.9888, 0.0969, 0.1133,
		0.0527, -0.9381, 0.3424,
	],
	upperL: [
		0.7307, 0.5886, 4.3182, 0.7928, -0.0162, -0.6093, 0.4329, -0.6888, 0.5815,
		-0.4291, -0.7248, -0.539,
	],
};
const STILL = [
	1.0, 0.084, 0.1176, 0.1551, -0.0403, -0.0327, -0.037, -0.0676, 0.0688, 0.0825,
	0.0932, -0.0457, 1.0, -0.0282, 0.3747, -0.1656, -0.1262, 0.0739, -0.052,
	0.0244, -0.0397, 0.0308, 0.0244, -0.021, 0.0498, -0.0589, 0.0029, -0.0286,
];
// (And a second into running that way at 18 feet a second.)
const RUNNING = [
	1.0, 0.0474, 0.0777, 0.1444, 0.0292, 0.0096, -0.023, -0.0996, 0.05, 0.1037,
	0.0832, -0.0459, 1.0, -0.1092, 0.3835, -0.0876, -0.1521, 0.0701, -0.0852,
	0.0317, -0.0297, 0.0114, 0.0274, -0.0011, 0.0452, -0.0508, 0.0233, -0.0319,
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
