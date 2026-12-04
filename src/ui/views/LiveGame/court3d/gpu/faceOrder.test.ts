import { describe, expect, test } from "vitest";
import { facesInOrder, pointsPerFace } from "./faceOrder.ts";

// A grid of squares, two faces each, its faces in no order at all.
const grid = (n: number) => {
	const tris: number[] = [];
	for (let y = 0; y < n; y++) {
		for (let x = 0; x < n; x++) {
			const a = y * (n + 1) + x;
			const b = a + 1;
			const c = a + n + 1;
			const d = c + 1;
			tris.push(a, b, d, a, d, c);
		}
	}
	// (Shuffled, the same way each time.)
	let seed = 7;
	const T = tris.length / 3;
	for (let t = T - 1; t > 0; t--) {
		seed = (seed * 16807) % 2147483647;
		const u = seed % (t + 1);
		for (let c = 0; c < 3; c++) {
			const was = tris[t * 3 + c]!;
			tris[t * 3 + c] = tris[u * 3 + c]!;
			tris[u * 3 + c] = was;
		}
	}
	return tris;
};
// (Each face as its points in turn, from the least: the side it faces kept.)
const facesOf = (tris: readonly number[]) => {
	const out: string[] = [];
	for (let t = 0; t < tris.length / 3; t++) {
		const f = [tris[t * 3]!, tris[t * 3 + 1]!, tris[t * 3 + 2]!];
		const k = f.indexOf(Math.min(...f));
		out.push([f[k], f[(k + 1) % 3], f[(k + 2) % 3]].join(","));
	}
	return out.sort();
};

describe("faces in an order the card works each point out once", () => {
	test("the same faces, each facing the same way", () => {
		const tris = grid(40);
		const ordered = facesInOrder(tris);
		expect(ordered.length).toBe(tris.length);
		expect(facesOf(ordered)).toEqual(facesOf(tris));
	});

	test("each point worked out near once, not three times a face", () => {
		const tris = grid(60);
		expect(pointsPerFace(tris)).toBeGreaterThan(2);
		// (A grid has half a point a face: the card can't keep a whole row.)
		expect(pointsPerFace(facesInOrder(tris))).toBeLessThan(0.75);
	});

	test("points with any numbers, a face or two", () => {
		expect(facesInOrder([5, 9, 70000])).toEqual([5, 9, 70000]);
		const few = [300, 2, 1, 1, 2, 4, 4, 2, 7];
		expect(facesOf(facesInOrder(few))).toEqual(facesOf(few));
	});
});
