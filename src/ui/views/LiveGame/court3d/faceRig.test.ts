import { describe, expect, test } from "vitest";
import { LID_SAMPLES } from "./faceRest.ts";
import {
	type FaceRig,
	RIG,
	RIG_FOLD_GLSL,
	RIG_GLSL,
	RIG_MOUTH_GLSL,
	RIG_VEC4,
	rigAtRest,
	rigNow,
	rigSeen,
	rigShape,
} from "./faceRig.ts";
import {
	FACE_UNITS,
	JAW,
	knowUnits,
	LID,
	LIPS_AT,
	LOWER,
	newFace,
	UNIT_AT,
} from "./faceUnits.ts";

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
		// (The middle between his eyes, his brows over them.)
		expect(o[68]).toBeCloseTo(0, 6);
		expect(o[69]).toBeCloseTo(19, 6);
		expect(o[70]!).toBeLessThan(19);
		expect(o[71]).toBeCloseTo(60, 6);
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
		const f = newFace();
		f[JAW] = 3;
		f[LID] = 2;
		f[LOWER] = -1;
		rigNow(rigAtRest(RIG_OF), RIG_OF, f, out, [0.1, -0.2, 0.97]);
		expect(out[8]).toBeCloseTo((RIG.jawMost * Math.PI) / 180, 6);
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
	test("his muscles: the most of them first, each side its own, no more than there is room for; none till the maps are in", () => {
		const f = newFace();
		const put = (u: keyof typeof UNIT_AT, left: number, right: number) => {
			f[UNIT_AT[u]] = left;
			f[UNIT_AT[u] + 1] = right;
		};
		const now = () =>
			rigNow(rigAtRest(RIG_OF), RIG_OF, f, new Float32Array(RIG_VEC4 * 4));
		put("smile", 0.5, 0.25);
		put("browIn", 1, 1);
		knowUnits(undefined);
		expect(now()[75]).toBe(0);
		try {
			knowUnits({
				most: new Float32Array(FACE_UNITS.length).fill(10),
				kind: new Uint8Array(FACE_UNITS.length),
				shuts: new Float32Array(FACE_UNITS.length * LIPS_AT.length),
			});
			const out = now();
			expect(out[75]).toBe(2);
			expect(out[76]).toBe(FACE_UNITS.indexOf("browIn"));
			expect(out[80]).toBe(FACE_UNITS.indexOf("smile"));
			// (A man drawn grinning smiles more; his right first.)
			const k = 10 * (1 + RIG.own * 0.5);
			expect(out[81]).toBeCloseTo(0.25 * k, 5);
			expect(out[82]).toBeCloseTo(0.5 * k, 5);
			// (Small on the picture, only what shows of it.)
			f[UNIT_AT.press] = f[UNIT_AT.press + 1] = 0.05;
			const small = now();
			expect(small[75]).toBe(3);
			rigSeen(small, 40);
			expect(small[75]).toBe(2);
			const close = now();
			rigSeen(close, 300);
			expect(close[75]).toBe(3);
			f.fill(0.6, 0, FACE_UNITS.length * 2);
			expect(now()[75]).toBe(RIG.units);
		} finally {
			knowUnits(undefined);
		}
	});
	test("his lips meet, and go no further: how far his lower one would go up over his upper, for the card; none, his mouth open", () => {
		const f = newFace();
		const meets = () =>
			rigNow(
				rigAtRest(RIG_OF),
				RIG_OF,
				f,
				new Float32Array(RIG_VEC4 * 4),
			).subarray((RIG_VEC4 - 2) * 4);
		const shuts = new Float32Array(FACE_UNITS.length * LIPS_AT.length);
		const of = (u: keyof typeof UNIT_AT) => (UNIT_AT[u] / 2) * LIPS_AT.length;
		shuts.set([4, 3, 2, 1], of("rollLow"));
		shuts.set([-4, -3, -2, -1], of("upper"));
		knowUnits({
			most: new Float32Array(FACE_UNITS.length).fill(10),
			kind: new Uint8Array(FACE_UNITS.length),
			shuts,
		});
		try {
			f[UNIT_AT.rollLow] = 1;
			f[UNIT_AT.rollLow + 1] = 0.5;
			const give = RIG.meet.give;
			// (His right first.)
			[2, 1.5, 1, 0.5, 4, 3, 2, 1].forEach((v, i) => {
				expect(meets()[i]).toBeCloseTo(v - give, 5);
			});
			f[UNIT_AT.upper] = f[UNIT_AT.upper + 1] = 1;
			expect(Math.max(...meets())).toBe(0);
			f[UNIT_AT.upper] = f[UNIT_AT.upper + 1] = 0;
			f[JAW] = 0.3;
			expect(Math.max(...meets())).toBe(0);
		} finally {
			knowUnits(undefined);
		}
	});
	test("the programs' own words: every number filled in", () => {
		for (const s of [RIG_GLSL, RIG_MOUTH_GLSL, RIG_FOLD_GLSL]) {
			expect(s).not.toMatch(/undefined|NaN|\${/);
			// (Words kept back by the card's language.)
			expect(s).not.toMatch(/\b(half|patch|sample|input|output|filter)\b/);
		}
	});
});
