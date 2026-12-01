import { beforeAll, describe, expect, test } from "vitest";
import {
	boneIndex,
	drawMesh,
	GARB,
	garbOf,
	loadMesh,
	MESH_KINDS,
	meshData,
	meshLocals,
	meshReady,
	poseBones,
	skinned,
} from "./meshBody.ts";
import { BODY_META } from "./bodyMesh.meta.ts";
import { bodyOf, MESH_BUILD, poseAt, skeleton, type V3 } from "./poses.ts";

const BODY_BONES: readonly string[] = BODY_META.bones;

// A MAN DRAWN AS ONE (see meshBody.ts): his mesh on his skeleton, whatever
// he does - all of him where a man is, and drawn whole: no gaps through
// him where his faces meet.

const POSES = [
	["easy", 0],
	["run", 0.25],
	["shoot", 0.35],
	["stance", 0],
	["rebound", 0.5],
	["layup", 0.5],
] as const;

describe("mesh bodies", () => {
	beforeAll(async () => {
		await loadMesh();
	});

	test("loaded on asking", () => {
		expect(meshReady()).toBe(true);
	});

	test("every point of him finite, and him his height standing", () => {
		const body = bodyOf(78, 210, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		for (const [anim, phase] of POSES) {
			const sk = skeleton(body, poseAt(anim, phase));
			const out = new Float32Array(20000 * 3);
			skinned(poseBones(sk, body, typical), body.H, out);
			let top = -Infinity;
			let low = Infinity;
			for (let i = 0; i < out.length / 3; i++) {
				const u = out[i * 3 + 2]!;
				if (u === 0 && out[i * 3] === 0) {
					continue;
				}
				expect(Number.isFinite(u)).toBe(true);
				top = Math.max(top, u);
				low = Math.min(low, u);
			}
			if (anim === "easy") {
				// (Up to the top of his head - or, with no head of its own (the
				// court's drawn on him), to the top of his neck under it.)
				const tall = MESH_KINDS.includes("head")
					? body.H
					: sk.head.u - body.headR * 0.6;
				expect(top - low).toBeGreaterThan(tall * 0.9);
				expect(top - low).toBeLessThan(tall * 1.08);
			}
		}
	});

	test("drawn whole: no gaps through him", () => {
		const body = bodyOf(78, 210, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const W = 240;
		const Hh = 520;
		const k = Hh / (body.H * 1.2);
		for (const [anim, phase] of POSES) {
			const sk = skeleton(body, poseAt(anim, phase));
			const d = new Uint8ClampedArray(W * Hh * 4);
			const z = new Float32Array(W * Hh).fill(Infinity);
			const ink = { r: 0, g: 0, b: 0, cloth: false, tone: 0 };
			drawMesh(
				poseBones(sk, body, typical),
				body.H,
				{
					see: (v: V3) => ({
						x: W / 2 - v.s * k,
						y: Hh - 20 - v.u * k,
						depth: -v.f,
					}),
					rt: { f: 0, s: -1, u: 0 },
					dn: { f: 0, s: 0, u: -1 },
					toward: { f: 1, s: 0, u: 0 },
					w: W,
					h: Hh,
					paint: () => {
						ink.r = 200;
						ink.g = 200;
						ink.b = 200;
						return 0;
					},
					hidden: MESH_KINDS.map(() => false),
					cuts: MESH_KINDS.map(() => false),
					keep: () => true,
					lift: MESH_KINDS.map(() => 0),
					faced: MESH_KINDS.map(() => false),
					faceAt: new Float32Array(4),
					ink,
				},
				d,
				z,
			);
			// (A pixel left out between two of him either side of it.)
			let gaps = 0;
			const solid = (x: number, y: number) => d[(y * W + x) * 4 + 3]! >= 200;
			for (let y = 1; y < Hh - 1; y++) {
				for (let x = 1; x < W - 1; x++) {
					if (
						d[(y * W + x) * 4 + 3]! < 140 &&
						solid(x - 1, y) &&
						solid(x + 1, y) &&
						solid(x, y - 1) &&
						solid(x, y + 1)
					) {
						gaps++;
					}
				}
			}
			expect(gaps, anim).toBe(0);
		}
	});

	test("his shorts as long as his season's", () => {
		const body = bodyOf(78, 210, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const W = 240;
		const Hh = 520;
		const k = Hh / (body.H * 1.2);
		// The lowest row of him painted as his shorts, from in front.
		const hemRow = (hem?: number, flare?: number) => {
			const sk = skeleton(body, poseAt("easy", 0));
			const d = new Uint8ClampedArray(W * Hh * 4);
			const z = new Float32Array(W * Hh).fill(Infinity);
			const ink = { r: 0, g: 0, b: 0, cloth: false, tone: 0 };
			drawMesh(
				poseBones(sk, body, typical),
				body.H,
				{
					see: (v: V3) => ({
						x: W / 2 - v.s * k,
						y: Hh - 20 - v.u * k,
						depth: -v.f,
					}),
					rt: { f: 0, s: -1, u: 0 },
					dn: { f: 0, s: 0, u: -1 },
					toward: { f: 1, s: 0, u: 0 },
					w: W,
					h: Hh,
					paint: (kind) => {
						const shorts = MESH_KINDS[kind]!.startsWith("shorts");
						ink.r = shorts ? 0 : 255;
						ink.g = 0;
						ink.b = shorts ? 255 : 0;
						return 0;
					},
					hidden: MESH_KINDS.map(() => false),
					cuts: MESH_KINDS.map(() => false),
					keep: () => true,
					lift: MESH_KINDS.map(() => 0),
					faced: MESH_KINDS.map(() => false),
					faceAt: new Float32Array(4),
					ink,
					...(hem === undefined ? {} : { hem, flare }),
				},
				d,
				z,
			);
			let low = 0;
			for (let y = 0; y < Hh; y++) {
				for (let x = 0; x < W; x++) {
					const o = (y * W + x) * 4;
					if (d[o + 3]! > 200 && d[o + 2]! > 200 && d[o]! < 60) {
						low = y;
					}
				}
			}
			return low;
		};
		const today = hemRow();
		expect(hemRow(0.84, 1)).toBe(today);
		const thigh = (body.H * 0.21 * k) / 1;
		// The eighties' well up his thigh; the two-thousands' down to his knee.
		expect(hemRow(0.42, 0.82)).toBeLessThan(today - thigh * 0.3);
		expect(hemRow(0.96, 1.12)).toBeGreaterThan(today + thigh * 0.06);
	});

	test("his ribs where they are under his arms thrown up", () => {
		// (How far out from his spine the sides of his chest are, below his
		// armpits - what of him is painted as his trunk: his jersey - square
		// to the way his chest faces.)
		const m = meshData()!;
		const torso = MESH_KINDS.indexOf("torso");
		const onTorso = new Uint8Array(m.n);
		for (let t = 0; t < m.kind.length; t++) {
			if (m.kind[t] === torso) {
				for (let c = 0; c < 3; c++) {
					onTorso[m.tris[t * 3 + c]!] = 1;
				}
			}
		}
		const chest = boneIndex("chest");
		const pelvis = boneIndex("pelvis");
		for (const [hgt, wt] of [
			[78, 210],
			[72, 180],
			[84, 275],
		] as const) {
			const body = bodyOf(hgt, wt, MESH_BUILD);
			const typical = bodyOf(undefined, undefined, MESH_BUILD);
			const wide = (anim: "easy" | "dunk" | "rebound", phase: number) => {
				const bones = poseBones(
					skeleton(body, poseAt(anim, phase)),
					body,
					typical,
				);
				const out = new Float32Array(m.n * 3);
				const trunk = new Float32Array(m.n * 3);
				skinned(bones, body.H, out, trunk);
				const c = bones[chest]!.fr;
				const p = bones[pelvis]!.fr.h;
				let most = 0;
				for (let i = 0; i < m.n; i++) {
					// (From the top of his hips to under his arms.)
					const up =
						((trunk[i * 3]! - p.f) * c.a.f +
							(trunk[i * 3 + 1]! - p.s) * c.a.s +
							(trunk[i * 3 + 2]! - p.u) * c.a.u) /
						body.H;
					if (!onTorso[i] || m.arm[i]! >= 128 || up < 0.08 || up > 0.18) {
						continue;
					}
					const side =
						(out[i * 3]! - c.h.f) * c.s.f +
						(out[i * 3 + 1]! - c.h.s) * c.s.s +
						(out[i * 3 + 2]! - c.h.u) * c.s.u;
					most = Math.max(most, Math.abs(side));
				}
				return most;
			};
			const down = wide("easy", 0);
			expect(down).toBeGreaterThan(0);
			for (const [anim, phase] of [
				["dunk", 0.66],
				["rebound", 0.5],
			] as const) {
				expect(wide(anim, phase), `${hgt} ${anim}`).toBeLessThan(down * 1.08);
			}
		}
	});

	// His uniform (tools/court3d-body clothes.py): cloth of its own over him,
	// drawn in it only - the body out of it as it was made.
	test("his uniform: its own points, held as his skin under it is", () => {
		const m = meshData()!;
		expect(m.nBare).toBeLessThan(m.n);
		for (let k = 0; k < m.tris.length; k++) {
			expect(m.tris[k]!).toBeLessThan(m.nBare);
		}
		expect(m.uniform.kind.length).toBeGreaterThan(m.kind.length);
		const seen = new Set<number>();
		const arm = /^(upper|fore|hand)/;
		for (let i = m.nBare; i < m.n; i++) {
			const g = garbOf(m, i);
			expect(g).toBeGreaterThanOrEqual(GARB.jersey);
			seen.add(g);
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				w += m.weight[j]!;
				if (g === GARB.jersey) {
					expect(arm.test(BODY_BONES[m.bone[j]!]!)).toBe(false);
				}
			}
			expect(w).toBeCloseTo(1, 3);
		}
		expect([...seen].sort()).toEqual([GARB.jersey, GARB.shorts, GARB.thigh]);
	});

	test("his uniform's shorts as long as his season's", () => {
		const m = meshData()!;
		const lowest = (local: Float32Array) => {
			let low = Infinity;
			for (let i = m.nBare; i < m.n; i++) {
				if (garbOf(m, i) !== GARB.shorts) {
					continue;
				}
				// (Where its first piece has it: his thigh's, at the hem.)
				const j = m.start[i]!;
				low = Math.min(low, local[j * 3]! > 0 ? -local[j * 3]! : 0);
			}
			return low;
		};
		const short = meshLocals(0.42, 0.82);
		const long = meshLocals(0.96, 1.12);
		expect(lowest(long)).toBeLessThan(lowest(short));
	});
});
