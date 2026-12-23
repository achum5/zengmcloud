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
		-0.0033, 0.1159, 3.1671, 0.0868, 0.0282, 0.9958, 0.9929, -0.0846, -0.0842,
		0.0818, 0.996, -0.0353,
	],
	chest: [
		-0.123, 0.1301, 3.1898, 0.2539, 0.016, 0.9671, 0.9604, -0.1231, -0.2501,
		0.115, 0.9923, -0.0467,
	],
	thighR: [
		-0.0341, -0.2586, 3.1803, 0.1134, -0.4224, -0.8993, 0.9916, -0.0087, 0.1291,
		-0.0623, -0.9064, 0.4178,
	],
	thighL: [
		0.0275, 0.4904, 3.1538, 0.3457, 0.1354, -0.9285, 0.9332, -0.1535, 0.325,
		-0.0985, -0.9788, -0.1794,
	],
	shinR: [
		0.1496, -0.9431, 1.7229, -0.0619, -0.3012, -0.9516, 0.9963, -0.0761,
		-0.0407, -0.0601, -0.9505, 0.3048,
	],
	shinL: [
		0.5877, 0.7098, 1.649, -0.374, -0.0243, -0.9271, 0.923, -0.108, -0.3695,
		-0.0911, -0.9939, 0.0628,
	],
	upperR: [
		0.2714, -0.5522, 4.7087, -0.2827, -0.2169, -0.9343, 0.9586, -0.0989,
		-0.2671, -0.0345, -0.9712, 0.2359,
	],
	upperL: [
		0.3844, 0.8479, 4.6602, 0.0231, 0.0616, -0.9978, 0.9715, -0.2367, 0.0079,
		-0.2357, -0.9696, -0.0654,
	],
};
const STILL = [
	1.0, 0.0738, 0.0558, 0.0226, 0.0246, 0.0409, 0.0595, 0.0601, -0.029, 0.0316,
	-0.0186, -0.0146, 1.0, 0.2897, -0.1146, -0.1071, 0.045, -0.2005, -0.1142,
	-0.0418, -0.051, 0.0004, -0.0091, 0.0163, -0.0063, -0.0016, 0.0171, 0.0089,
];
// (And a second into running that way at 18 feet a second.)
const RUNNING = [
	1.0, 0.0856, 0.0395, 0.0962, 0.0359, 0.0179, 0.0224, 0.0506, -0.0407, 0.0241,
	-0.0032, -0.0258, 1.0, 0.1964, -0.126, -0.0872, -0.0122, -0.1639, -0.0647,
	-0.0504, -0.0774, 0.0451, 0.0057, 0.0116, -0.022, 0.0121, -0.0161, 0.0016,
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
