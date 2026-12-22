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

const H = 6.6043330683633;
// (A defender, coming on: where each starts, which way it goes, its front,
// its side.)
const DEFENDER: Record<string, readonly number[]> = {
	pelvis: [
		-0.012, 0.0089, 3.0974, 0.4177, 0.0056, 0.9086, 0.8967, -0.1634, -0.4113,
		0.1462, 0.9865, -0.0733,
	],
	chest: [
		-0.012, 0.0089, 3.0974, 0.4177, 0.0056, 0.9086, 0.9006, -0.1344, -0.4133,
		0.1198, 0.9909, -0.0612,
	],
	thighR: [
		-0.0747, -0.3371, 3.0982, 0.5607, -0.1691, -0.8106, 0.8267, 0.0595, 0.5595,
		-0.0464, -0.9838, 0.1731,
	],
	thighL: [
		0.0507, 0.3549, 3.0966, -0.124, 0.3085, -0.9431, 0.9545, -0.2228, -0.1984,
		-0.2713, -0.9248, -0.2668,
	],
	shinR: [
		0.7752, -0.5934, 1.8696, -0.0169, -0.0083, -0.9998, 0.9999, -0.0004,
		-0.0169, -0.0003, -1.0, 0.0083,
	],
	shinL: [
		-0.1373, 0.8225, 1.6671, -0.7251, 0.1784, -0.6651, 0.6676, -0.0544, -0.7425,
		-0.1686, -0.9825, -0.0797,
	],
	upperR: [
		0.5742, -0.6429, 4.4387, -0.8586, -0.2805, -0.4292, 0.5125, -0.4432,
		-0.7355, 0.0161, -0.8514, 0.5242,
	],
	upperL: [
		0.7318, 0.6606, 4.3582, 0.5463, -0.0407, -0.8366, 0.7028, -0.5212, 0.4842,
		-0.4557, -0.8525, -0.2562,
	],
};
const STILL = [
	1.0, -0.0249, 0.041, -0.1245, 0.0047, 0.0578, 0.0019, 0.0224, -0.0241, 0.0127,
	0.0046, -0.0177, 1.0, -0.0802, -0.3784, 0.1601, 0.215, 0.2351, 0.0761, 0.0015,
	0.004, 0.033, 0.0869, -0.0744, -0.024, -0.031, 0.0005, 0.0161,
];
// (And a second into running that way at 18 feet a second.)
const RUNNING = [
	1.0, 0.0666, -0.0356, -0.1162, 0.0546, 0.0349, -0.0197, -0.0181, 0.0033,
	-0.0185, 0.0208, -0.0081, 1.0, -0.3122, -0.2039, 0.5642, 0.1169, 0.1756,
	-0.2196, -0.1469, 0.0506, -0.1024, 0.1896, -0.0081, -0.1545, 0.0085, -0.011,
	0.0623,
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
