import { describe, expect, test } from "vitest";
import { LID_SAMPLES } from "./faceRest.ts";
import {
	FACE_AT_REST,
	type FaceRig,
	RIG,
	RIG_GLSL,
	RIG_MOUTH_GLSL,
	RIG_VEC4,
	rigAtRest,
	rigNow,
	rigShape,
} from "./faceRig.ts";

const RIG_OF: FaceRig = {
	mouth: {
		x: 2,
		y: 140,
		z: 60,
		half: 40,
		tilt: 0.02,
		bow: -3,
		grin: 0.5,
		teeth: false,
	},
	jaw: { y: 92, z: -81 },
	uv: [0.002, 0.003],
	lids: [-1, 1].map((s) => ({
		inner: [s * 30, 20] as const,
		outer: [s * 90, 18] as const,
		up: [4, 7, 9, 10, 10, 9, 7, 4],
		low: [3, 5, 6, 6, 6, 6, 5, 3],
	})),
	brows: [-1, 1].map((s) => ({ x: s * 60, y: -10, half: 35 })),
};

describe("his face's shape for the card", () => {
	test("his mouth, his jaw's hinge, his eyes' lids and his brows where the program reads them; his eyes ahead", () => {
		const o = rigShape(RIG_OF);
		expect(o.length).toBe(RIG_VEC4 * 4);
		expect([...o.subarray(0, 4)]).toEqual([2, 140, 40, -3]);
		expect(o[4]).toBeCloseTo(0.02, 6);
		expect([...o.subarray(5, 8)]).toEqual([60, 92, -81]);
		expect([...o.subarray(14, 16)]).toEqual([
			Math.fround(0.002),
			Math.fround(0.003),
		]);
		// (Each eye's corners, then its lids' edges.)
		expect([...o.subarray(16, 20)]).toEqual([-30, 20, -90, 18]);
		expect([...o.subarray(24, 24 + LID_SAMPLES)]).toEqual([
			...RIG_OF.lids[0]!.up,
		]);
		expect([...o.subarray(32, 32 + LID_SAMPLES)]).toEqual([
			...RIG_OF.lids[0]!.low,
		]);
		expect([...o.subarray(40, 40 + LID_SAMPLES)]).toEqual([
			...RIG_OF.lids[1]!.up,
		]);
		expect([...o.subarray(56, 59)]).toEqual([-60, -10, 35]);
		expect([...o.subarray(64, 67)]).toEqual([0, 0, 1]);
		// (Made once a face.)
		expect(rigAtRest(RIG_OF)).toBe(rigAtRest(RIG_OF));
		// (No face of his own to move: none of it.)
		expect(
			rigAtRest(undefined)
				.subarray(0, 64)
				.every((v) => v === 0),
		).toBe(true);
	});
	test("his face now: his jaw no further open than it goes, a man drawn grinning smiling more, his lids as far as they go", () => {
		const out = new Float32Array(RIG_VEC4 * 4);
		rigNow(
			rigAtRest(RIG_OF),
			RIG_OF,
			{ ...FACE_AT_REST, jaw: 3, smile: 0.5, lid: 2, lower: -1 },
			out,
			[0.1, -0.2, 0.97],
		);
		expect(out[8]).toBeCloseTo((RIG.jawMost * Math.PI) / 180, 6);
		expect(out[9]).toBeCloseTo(0.5 * (1 + RIG.smile.own * 0.5), 6);
		expect(out[12]).toBe(1);
		expect(out[13]).toBe(0);
		expect([...out.subarray(64, 67)].map((v) => Number(v.toFixed(3)))).toEqual([
			0.1, -0.2, 0.97,
		]);
		// (His face's shape as it was.)
		expect([...out.subarray(0, 8)]).toEqual([
			...rigAtRest(RIG_OF).subarray(0, 8),
		]);
	});
	test("the programs' own words: every number filled in", () => {
		for (const s of [RIG_GLSL, RIG_MOUTH_GLSL]) {
			expect(s).not.toMatch(/undefined|NaN|\${/);
			// (Words kept back by the card's language.)
			expect(s).not.toMatch(/\b(half|patch|sample|input|output|filter)\b/);
		}
	});
});
