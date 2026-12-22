import { describe, expect, test } from "vitest";
import { FACE_LIFT } from "../sculpt.ts";
import { headLod, headPose, shareHeads } from "./heads3d.ts";

const v = (f: number, s: number, u: number) => ({ f, s, u });
// (His neck straight up, him facing forward: along it, forward, his left.)
const UP = { a: v(0, 0, 1), f: v(1, 0, 0), s: v(0, 1, 0) };
const R = 0.5;
const S = (2.45 * R) / 400;
const pose = (neck = UP, look = 0, bow = 0, mid = v(0.2, 0, 6)) => {
	const out = new Float32Array(12);
	headPose(neck, look, bow, mid, R, out);
	return {
		mid: [...out.subarray(0, 3)],
		x: [...out.subarray(3, 6)],
		y: [...out.subarray(6, 9)],
		z: [...out.subarray(9, 12)],
	};
};
const dot = (a: number[], b: number[]) =>
	a[0]! * b[0]! + a[1]! * b[1]! + a[2]! * b[2]!;
const near = (a: number[], b: number[]) => {
	for (let k = 0; k < 3; k++) {
		expect(a[k]).toBeCloseTo(b[k]!, 5);
	}
};

describe("where a head with depth is, and how it is turned", () => {
	test("standing straight, the camera level with him: his face's drawing across him, down him, out the way he faces - 400 of its units 2.45 of his head's radius", () => {
		const p = pose();
		near(p.x, [0, S, 0]);
		near(p.y, [0, 0, -S]);
		near(p.z, [S, 0, 0]);
		// (The middle of his face a little above the middle of his head.)
		near(p.mid, [0.2, 0, 6 + FACE_LIFT * R]);
	});
	test("smaller than his drawing's head (sculpted): so much smaller round the foot of its neck, that where it was", () => {
		const size = { k: 0.7, y: 190, z: -28 };
		const big = new Float32Array(12);
		const small = new Float32Array(12);
		const turned = { a: v(0, 0.3, 0.95), f: v(1, 0, 0), s: v(0, 0.95, -0.3) };
		headPose(turned, 20, 0.4, v(0.2, 0, 6), R, big);
		headPose(turned, 20, 0.4, v(0.2, 0, 6), R, small, size);
		const at = (o: Float32Array, p: number[]) =>
			[0, 1, 2].map(
				(i) =>
					o[i]! + p[0]! * o[3 + i]! + p[1]! * o[6 + i]! + p[2]! * o[9 + i]!,
			);
		near(at(small, [0, size.y, size.z]), at(big, [0, size.y, size.z]));
		for (let i = 3; i < 12; i++) {
			expect(small[i]).toBeCloseTo(big[i]! * size.k, 6);
		}
		// (His crown that much nearer the foot of his neck.)
		const foot = at(big, [0, size.y, size.z]);
		const d = (p: number[]) => Math.hypot(...p.map((c, i) => c - foot[i]!));
		expect(d(at(small, [0, -200, 0]))).toBeCloseTo(
			d(at(big, [0, -200, 0])) * size.k,
			5,
		);
	});
	test("turned on his neck: his face the way his head is turned, his head still upright", () => {
		const p = pose(UP, 90);
		// (As the court's own head turns - see figure.ts drawHead: toward his
		// right, his left being his body's +s.)
		near(p.z, [0, -S, 0]);
		near(p.y, [0, 0, -S]);
		near(p.x, [S, 0, 0]);
	});
	test("always three square steps of the same length, whatever his neck does", () => {
		const k = Math.SQRT1_2;
		for (const neck of [UP, { a: v(k, 0, k), f: v(k, 0, -k), s: v(0, 1, 0) }]) {
			for (const look of [0, -40, 75]) {
				for (const bow of [0, 1, -0.6]) {
					const p = pose(neck, look, bow);
					for (const a of [p.x, p.y, p.z]) {
						expect(Math.hypot(...a)).toBeCloseTo(S, 6);
					}
					expect(dot(p.x, p.y) / S / S).toBeCloseTo(0, 5);
					expect(dot(p.x, p.z) / S / S).toBeCloseTo(0, 5);
					expect(dot(p.y, p.z) / S / S).toBeCloseTo(0, 5);
				}
			}
		}
	});
	test("leant into his stance, his head is held most of the way level", () => {
		const k = Math.SQRT1_2;
		// (His neck 45 degrees forward.)
		const p = pose({ a: v(k, 0, k), f: v(k, 0, -k), s: v(0, 1, 0) });
		const up = -p.y[2]! / S;
		const lean = (Math.acos(up) * 180) / Math.PI;
		expect(lean).toBeGreaterThan(3);
		expect(lean).toBeLessThan(15);
		// (Forward of upright, not back.)
		expect(-p.y[0]!).toBeGreaterThan(0);
	});
	test("standing straight, his face level - not turned up to the camera, wherever it is", () => {
		expect(pose(UP).z[2]! / S).toBeCloseTo(0, 5);
	});
	test("bowed, his face down and the crown of his head forward; tipped back, up", () => {
		const down = pose(UP, 0, 1);
		expect(down.z[2]! / S).toBeLessThan(-0.5);
		expect(-down.y[0]! / S).toBeGreaterThan(0.5);
		const back = pose(UP, 0, -1);
		expect(back.z[2]! / S).toBeGreaterThan(0.5);
	});
});

describe("which of a head's meshes, by how big it is on the picture", () => {
	test("the finest only for a big head; the coarsest for a small one; no more than there are", () => {
		expect(headLod(80, 3)).toBe(0);
		expect(headLod(25, 3)).toBe(1);
		expect(headLod(8, 3)).toBe(2);
		expect(headLod(8, 2)).toBe(1);
		expect(headLod(8, 1)).toBe(0);
	});
	test("a head a few pixels across - as most are, the whole floor in sight - its coarsest of four; a little bigger, the next", () => {
		expect(headLod(5, 4)).toBe(3);
		expect(headLod(8.9, 4)).toBe(3);
		expect(headLod(9, 4)).toBe(2);
		expect(headLod(13, 4)).toBe(2);
		expect(headLod(20, 4)).toBe(1);
		expect(headLod(45, 4)).toBe(0);
	});
});

describe("a phone's faces shared out among heads", () => {
	// (Meshes with their hair's cards, the finest first.)
	const FACES = [30_000, 7000, 3000, 900];
	const faces = (_i: number, lod: number) => FACES[lod]!;
	const share = (r: number[], was?: number[], most = 70_000) => {
		const own = r.map((v) => headLod(v, 4));
		return shareHeads(
			own,
			was ?? own,
			r,
			r.map(() => 2),
			faces,
			most,
		);
	};
	const total = (lods: number[]) => lods.reduce((a, l) => a + FACES[l]!, 0);

	test("the whole floor from up high as it was", () => {
		const r = Array.from({ length: 45 }, (_, i) => 5 + (i % 4));
		expect(share(r)).toEqual(r.map((v) => headLod(v, 4)));
	});
	test("a huddle up close within what there is, the nearest the finest, none the coarsest", () => {
		const r = [52, 45, ...Array.from({ length: 16 }, (_, i) => 36 - i)];
		const lods = share(r);
		expect(total(r.map((v) => headLod(v, 4)))).toBeGreaterThan(140_000);
		expect(total(lods)).toBeLessThanOrEqual(70_000);
		expect(Math.max(...lods)).toBe(2);
		for (let i = 1; i < r.length; i++) {
			expect(lods[i]!).toBeGreaterThanOrEqual(lods[i - 1]!);
		}
		// The same again the frame after.
		expect(share(r, lods)).toEqual(lods);
	});
	test("one close on his own, his finest", () => {
		expect(share([120, 12, 12])).toEqual([0, 2, 2]);
	});
});
