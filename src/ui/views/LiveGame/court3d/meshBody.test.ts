import { beforeAll, describe, expect, test } from "vitest";
import {
	boneIndex,
	CARRIED_MADE,
	drawMesh,
	GARB,
	garbOf,
	loadMesh,
	MESH_BONES,
	MESH_KINDS,
	meshData,
	meshLocals,
	meshMadeOf,
	meshReady,
	meshTrunkOf,
	facesIn,
	OVER_KIT_WEAR,
	poseBones,
	restJoint,
	restOf,
	SHOE_LAID,
	skinned,
	STREET_WEAR,
	streetIn,
	UNDER_IN,
	WEAR,
	WEARS,
} from "./meshBody.ts";
import { BODY_META } from "./bodyMesh.meta.ts";
import { clothOff, clothOn } from "./clothMoves.ts";
import { HAND_META } from "./handMesh.meta.ts";
import { HEM_TODAY } from "./shortsEra.ts";
import { STAFF_GARB, STAFF_WEAR } from "./staffWear.ts";
import {
	STREET_BOTTOMS,
	STREET_GARB,
	STREET_KIT_TOPS,
	STREET_TOPS,
	type StreetBottom,
	type StreetTop,
} from "./streetWear.ts";
import { cameraAt } from "./camera.ts";
import { kitsFor, type Look } from "./figure.ts";
import {
	type AnimName,
	ANIMS,
	bodyOf,
	MESH_BUILD,
	poseAt,
	skeleton,
	type V3,
} from "./poses.ts";
import { build, type Cut, neckDist } from "./sculpt.ts";
import { restOf as pointsAtRest } from "./gpu/men.ts";

// (Which of his points faces of these kinds have.)
const pointsOf = (kinds: RegExp): Set<number> => {
	const m = meshData()!;
	const on = new Set<number>();
	for (let t = 0; t < m.kind.length; t++) {
		if (kinds.test(MESH_KINDS[m.kind[t]!]!)) {
			for (let c = 0; c < 3; c++) {
				on.add(m.tris[t * 3 + c]!);
			}
		}
	}
	return on;
};

// (Where one of his points is at rest, heights.)
const pointsAt = (i: number) => {
	const m = meshData()!;
	const p = { f: 0, s: 0, u: 0 };
	for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
		const R = restOf(m.bone[j]!);
		for (const c of ["f", "s", "u"] as const) {
			p[c] +=
				m.weight[j]! *
				(R.h[c] +
					R.a[c] * m.local[j * 3]! +
					R.f[c] * m.local[j * 3 + 1]! +
					R.s[c] * m.local[j * 3 + 2]!);
		}
	}
	return p;
};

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

	test("muscle changes upper arm taper without changing reach", () => {
		const typical = bodyOf();
		const arm = (strength: number) => {
			const body = bodyOf(78, 210, MESH_BUILD, { strength });
			const bones = poseBones(skeleton(body, poseAt("easy", 0)), body, typical);
			const upper = bones[boneIndex("upperR")]!;
			const fore = bones[boneIndex("foreR")]!;
			return { taper: upper.rad / fore.rad, reach: body.upper + body.fore };
		};
		const lean = arm(0);
		const strong = arm(1);
		expect(strong.reach).toBe(lean.reach);
		expect(strong.taper).toBeGreaterThan(lean.taper * 1.1);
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
					// (His hands told apart: see below.)
					paint: (kind) => {
						ink.r = MESH_KINDS[kind]!.startsWith("hand") ? 100 : 200;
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
			// (A pixel left out between two of him either side of it - but by
			// his hands, where it is the light between his fingers.)
			let gaps = 0;
			const solid = (x: number, y: number) =>
				d[(y * W + x) * 4 + 3]! >= 200 && d[(y * W + x) * 4]! > 190;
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

	test("his hands joined to his forearms: one skin at each wrist", () => {
		const m = meshData()!;
		const T = m.all.tris;
		// (Each edge of his forearms' and hands' faces, and how many faces
		// have it.)
		const kinds = new Set(
			["foreR", "foreL", "handR", "handL"].map((k) => MESH_KINDS.indexOf(k)),
		);
		const uses = new Map<string, number>();
		const handOf = new Map<number, number>();
		for (let t = 0; t < T.length / 3; t++) {
			const k = m.all.kind[t]!;
			if (!kinds.has(k)) {
				continue;
			}
			for (let c = 0; c < 3; c++) {
				const a = T[t * 3 + c]!;
				const b = T[t * 3 + ((c + 1) % 3)]!;
				const key = a < b ? `${a} ${b}` : `${b} ${a}`;
				uses.set(key, (uses.get(key) ?? 0) + 1);
				if (MESH_KINDS[k]!.startsWith("hand")) {
					handOf.set(a, k);
				}
			}
		}
		// Near his hands (an edge with a point of a hand in it), each edge two
		// faces': none open, none folded over another.
		let near = 0;
		for (const [key, n] of uses) {
			const [a, b] = key.split(" ").map(Number);
			if (handOf.has(a!) || handOf.has(b!)) {
				near += 1;
				expect(n, key).toBe(2);
			}
		}
		expect(near).toBeGreaterThan(2000);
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

	// (How much of a point his arm may hold - see armOf - for it to be his
	// ribs.)
	const RIBS_ARM = 0.1;
	test("his ribs where they are under his arms thrown up", () => {
		// (How far out from his spine the sides of his chest are, below his
		// armpits - what of him is painted as his trunk, his jersey, and his
		// trunk holds: not the folds of his armpit, partly his arm's as a
		// man's are (MakeHuman's own weights - see weights.py), drawn up
		// with it - square to the way his chest faces.)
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
					if (
						!onTorso[i] ||
						m.arm[i]! / 255 >= RIBS_ARM ||
						up < 0.08 ||
						up > 0.18
					) {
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
		let edges = 0;
		for (let i = m.nBare; i < m.staffFrom; i++) {
			const g = garbOf(m, i);
			expect(g).toBeGreaterThanOrEqual(GARB.jersey);
			seen.add(g);
			// (How far from its neck and armholes: heights x 100000 - a
			// jersey's from each apart, see yoke.py. Its edges go as the
			// skin they lie on - his arm's too; the rest of his jersey with
			// none of his arm: see garments.py EDGE_SKIN.)
			const inside =
				(g === GARB.jersey
					? Math.min(m.face[i * 4 + 2]!, m.face[i * 4 + 3]!)
					: m.face[i * 4 + 2]!) >= 7500;
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				w += m.weight[j]!;
				if (g === GARB.jersey && arm.test(MESH_BONES[m.bone[j]!]!)) {
					expect(inside).toBe(false);
					edges += 1;
				}
			}
			expect(w).toBeCloseTo(1, 3);
		}
		expect(edges).toBeGreaterThan(0);
		expect([...seen].sort()).toEqual([
			GARB.jersey,
			GARB.shorts,
			GARB.thigh,
			GARB.tee,
		]);
	});

	// His jersey's neck and armholes apart (see tools/court3d-body/yoke.py): across a strap,
	// from his neck to his armhole, the one goes up as the other comes down -
	// each point on one of them far from the other, and none far from both.
	test("his jersey: how far from its neck and from its armholes, apart", () => {
		const m = meshData()!;
		let onNeck = 0;
		let onArm = 0;
		let strap = Infinity;
		let widest = 0;
		for (let i = m.nBare; i < m.teeFrom; i++) {
			if (garbOf(m, i) !== GARB.jersey) {
				continue;
			}
			const neck = m.face[i * 4 + 2]! / 100000;
			const arm = m.face[i * 4 + 3]! / 100000;
			expect(neck).toBeGreaterThanOrEqual(0);
			expect(arm).toBeGreaterThanOrEqual(0);
			if (neck === 0) {
				onNeck += 1;
				strap = Math.min(strap, arm);
			}
			if (arm === 0) {
				onArm += 1;
				strap = Math.min(strap, neck);
			}
			widest = Math.max(widest, Math.min(neck, arm));
		}
		expect(onNeck).toBeGreaterThan(20);
		expect(onArm).toBeGreaterThan(40);
		// (A strap a few hundredths of his height across; his jersey at its
		// middle a good way from both.)
		expect(strap).toBeGreaterThan(0.02);
		expect(widest).toBeGreaterThan(0.1);
	});

	// A loose T-shirt baked under his jersey (clothes.py tee, garments.py): its
	// own points last of his uniform's, and nobody in it (see WEAR).
	test("the T-shirt baked under his jersey: in nothing he is drawn in, his skin under it in all", () => {
		const m = meshData()!;
		expect(m.teeFrom).toBeGreaterThan(m.nBare);
		expect(m.teeFrom).toBeLessThan(m.staffFrom);
		const faces = (f: { tris: Uint16Array }) => {
			const set = new Set<string>();
			for (let t = 0; t < f.tris.length / 3; t++) {
				set.add([...f.tris.subarray(t * 3, t * 3 + 3)].join(","));
			}
			return set;
		};
		const inUniform = faces(m.uniform);
		const bare = faces(m);
		for (let t = 0; t < m.wear.length; t++) {
			const key = [...m.all.tris.subarray(t * 3, t * 3 + 3)].join(",");
			const w = m.wear[t]!;
			if (w === WEAR.tee) {
				expect(inUniform.has(key) || bare.has(key)).toBe(false);
				for (let j = 0; j < 3; j++) {
					expect(m.all.tris[t * 3 + j]!).toBeGreaterThanOrEqual(m.teeFrom);
				}
			} else if (w === WEAR.untee) {
				expect(inUniform.has(key) && bare.has(key)).toBe(true);
			}
		}
	});

	// His leg on down into his shoes, all round (ankle.py): no tear in his
	// sock over the lowest of them.
	test("his shins open only inside his shoes", () => {
		const m = meshData()!;
		const rest = pointsAtRest(m);
		for (const side of ["R", "L"] as const) {
			const shin = MESH_KINDS.indexOf(`shin${side}`);
			const edges = new Map<string, number>();
			for (let t = 0; t < m.uniform.kind.length; t++) {
				if (m.uniform.kind[t] === shin) {
					const [a, b, c] = m.uniform.tris.subarray(t * 3, t * 3 + 3);
					for (const [p, q] of [
						[a!, b!],
						[b!, c!],
						[c!, a!],
					] as const) {
						const key = p < q ? `${p},${q}` : `${q},${p}`;
						edges.set(key, (edges.get(key) ?? 0) + 1);
					}
				}
			}
			let low = 0;
			for (const [key, n] of edges) {
				for (const i of n === 1 ? key.split(",").map(Number) : []) {
					const up = rest[i * 3 + 2]!;
					if (up < 0.12) {
						low += 1;
						expect(up).toBeLessThan(0.032);
					}
				}
			}
			expect(low).toBeGreaterThan(8);
		}
	});

	// (See meshBody.ts UNDER_IN, garments.py cover.)
	test("his trunk under his uniform: not drawn in it, his neck and arms are", () => {
		const m = meshData()!;
		const torso = MESH_KINDS.indexOf("torso");
		const under = (i: number) => m.face[i * 4 + 2]! / 1e5;
		// Every face of his trunk all under it: out of his uniform's faces.
		const worn = new Set<string>();
		for (let t = 0; t < m.uniform.kind.length; t++) {
			worn.add([...m.uniform.tris.subarray(t * 3, t * 3 + 3)].join(","));
		}
		let hid = 0;
		let part = 0;
		let out = 0;
		for (let t = 0; t < m.kind.length; t++) {
			if (m.kind[t] !== torso) {
				continue;
			}
			const tri = [...m.tris.subarray(t * 3, t * 3 + 3)];
			const us = tri.map(under);
			const all = Math.min(...us) >= UNDER_IN;
			expect(worn.has(tri.join(","))).toBe(!all);
			hid += all ? 1 : 0;
			part += !all && Math.max(...us) >= UNDER_IN ? 1 : 0;
			out += Math.max(...us) < 0 ? 1 : 0;
		}
		// Most of his trunk; a ring of faces at its edges; his shoulders and
		// the top of his chest out of it (his back's top under it: his collar
		// goes round the foot of his neck - tools/court3d-body/nape.py).
		const trunk = m.kind.reduce((n, k) => n + (k === torso ? 1 : 0), 0);
		expect(hid).toBeGreaterThan(trunk * 0.6);
		expect(part).toBeGreaterThan(40);
		expect(part).toBeLessThan(260);
		expect(out).toBeGreaterThan(12);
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

	// (Slid up his thigh and taken in for a season of short shorts, the
	// cloth went into his thigh under it - a fifth of the way in.)
	test("his uniform's short shorts never in his thigh under them", () => {
		const m = meshData()!;
		const at = (local: Float32Array, i: number) => {
			const p = { f: 0, s: 0, u: 0 };
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				const R = restOf(m.bone[j]!);
				const w = m.weight[j]!;
				for (const c of ["f", "s", "u"] as const) {
					p[c] +=
						w *
						(R.h[c] +
							R.a[c] * local[j * 3]! +
							R.f[c] * local[j * 3 + 1]! +
							R.s[c] * local[j * 3 + 2]!);
				}
			}
			return p;
		};
		for (const [hem, flare] of [
			[0.42, 0.82],
			[0.58, 0.86],
			[0.7, 0.92],
		] as const) {
			const local = meshLocals(hem, flare);
			for (const side of ["R", "L"] as const) {
				const hip = restJoint(`hip${side}`, 1);
				const knee = restJoint(`knee${side}`, 1);
				const ax = {
					f: knee.f - hip.f,
					s: knee.s - hip.s,
					u: knee.u - hip.u,
				};
				const L = Math.hypot(ax.f, ax.s, ax.u);
				// How far down his thigh a point is, and how far out from it.
				// (And which way round it.)
				const down = (p: V3): [number, number, number] => {
					const d = { f: p.f - hip.f, s: p.s - hip.s, u: p.u - hip.u };
					const a = (d.f * ax.f + d.s * ax.s + d.u * ax.u) / (L * L);
					const f = d.f - a * ax.f;
					const s = d.s - a * ax.s;
					return [a, Math.hypot(f, s, d.u - a * ax.u), Math.atan2(s, f)];
				};
				const mine = (p: V3) => (side === "R" ? p.s < 0 : p.s > 0);
				const thigh: [number, number, number][] = [];
				for (let i = m.nBare; i < m.n; i++) {
					const p = at(local, i);
					if (garbOf(m, i) === GARB.thigh && mine(p)) {
						thigh.push(down(p));
					}
				}
				expect(thigh.length).toBeGreaterThan(100);
				let n = 0;
				for (let i = m.nBare; i < m.n; i++) {
					const p = at(local, i);
					if (garbOf(m, i) !== GARB.shorts || !mine(p)) {
						continue;
					}
					const [a, r, way] = down(p);
					if (a < 0.25) {
						continue;
					}
					n++;
					// (His thigh there: the point of it nearest, down it and
					// round it - it is no round post.)
					const off = (t: readonly [number, number, number]) => {
						const turn = Math.abs(t[2] - way) % (2 * Math.PI);
						return Math.hypot(
							(t[0] - a) * L,
							Math.min(turn, 2 * Math.PI - turn) * r,
						);
					};
					let near = thigh[0]!;
					for (const t of thigh) {
						if (off(t) < off(near)) {
							near = t;
						}
					}
					expect(r, `${hem} ${side} ${a.toFixed(2)}`).toBeGreaterThan(
						near[1] * 1.02,
					);
				}
				expect(n).toBeGreaterThan(50);
				// (And what is printed on them painted where they were as
				// made, slid as they are: none of it past their hem, where
				// his thigh is painted.)
				const paint = meshMadeOf(local);
				expect(paint).not.toBe(m.paint);
				for (let i = m.nBare; i < m.n; i++) {
					const p = at(local, i);
					if (garbOf(m, i) !== GARB.shorts || !mine(p)) {
						continue;
					}
					const [a] = down({
						f: p.f + paint[i * 3]!,
						s: p.s + paint[i * 3 + 1]!,
						u: p.u + paint[i * 3 + 2]!,
					});
					expect(a, `${hem} ${side} as made`).toBeLessThan(hem + 0.005);
				}
			}
		}
		expect(meshMadeOf(meshLocals())).toBe(m.paint);
	});

	// What is sewn on his uniform's shorts is painted where each point of
	// them is as he stands (see meshTrunkOf): where it was as made, carried
	// by his hips alone - marked so, for the card - and as far down him as it
	// is down the leg of them: their hems level all the way round, however
	// long they are, so what a picture has along its foot goes all the way
	// round. The rest of his uniform and of him by his trunk as before.
	test("his uniform's shorts: each point carried as made by his hips alone", () => {
		const m = meshData()!;
		const pelvis = boneIndex("pelvis");
		const P = restOf(pelvis);
		// (How far down his thigh a point of them is as made: hip 0, knee 1.)
		const downLeg = (at: V3, made: Float32Array, i: number) => {
			const side = at.s + made[i * 3 + 1]! <= 0 ? "R" : "L";
			const hip = BODY_META.joints[`hip${side}`];
			const knee = BODY_META.joints[`knee${side}`];
			const ax = hip.map((v, k) => knee[k]! - v);
			const p = [at.f, at.s, at.u].map((v, k) => v + made[i * 3 + k]!);
			return (
				ax.reduce((sum, v, k) => sum + v * (p[k]! - hip[k]!), 0) /
				ax.reduce((sum, v) => sum + v * v, 0)
			);
		};
		for (const [hem, flare] of [
			[undefined, undefined],
			[0.42, 0.82],
		] as const) {
			const local = meshLocals(hem, flare);
			const made = meshMadeOf(local);
			const trunk = meshTrunkOf(local);
			const shoes = pointsOf(/^shoe/);
			let n = 0;
			// (How far up him each point round a hem is: the last hundredth of
			// the way down his thigh.)
			const hems: number[] = [];
			for (let i = 0; i < m.n; i++) {
				const shorts = i >= m.nBare && garbOf(m, i) === GARB.shorts;
				// (Where its locals have it at rest, and as made.)
				const at = { f: 0, s: 0, u: 0 };
				for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
					const R = restOf(m.bone[j]!);
					for (const c of ["f", "s", "u"] as const) {
						at[c] +=
							m.weight[j]! *
							(R.h[c] +
								R.a[c] * local[j * 3]! +
								R.f[c] * local[j * 3 + 1]! +
								R.s[c] * local[j * 3 + 2]!);
					}
				}
				for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
					// (His shoes painted where each point is on them stood flat.)
					if (trunk.bone[j] === SHOE_LAID) {
						expect(shoes.has(i)).toBe(true);
						for (const [k, c] of (["f", "s", "u"] as const).entries()) {
							expect(trunk.local[j * 3 + k]).toBeCloseTo(at[c], 5);
						}
						continue;
					}
					expect(shoes.has(i)).toBe(false);
					if (i >= m.nBare && garbOf(m, i) === GARB.jersey) {
						// (His jersey as he stands in it: see below.)
						expect(trunk.bone[j]).toBeGreaterThanOrEqual(CARRIED_MADE);
						continue;
					}
					if (!shorts) {
						expect(trunk.bone[j]).toBeLessThan(CARRIED_MADE);
						continue;
					}
					expect(trunk.bone[j]).toBe(pelvis + CARRIED_MADE);
					for (const [k, c] of (["f", "s", "u"] as const).entries()) {
						const carried =
							P.h[c] +
							P.a[c] * trunk.local[j * 3]! +
							P.f[c] * trunk.local[j * 3 + 1]! +
							P.s[c] * trunk.local[j * 3 + 2]!;
						if (c === "u") {
							// (No more off straight down than his legs apart make it - and,
							// shorter than today's, than keeps the print by its hem as big:
							// see shortsPrintUp.)
							expect(Math.abs(carried - at[c] - made[i * 3 + k]!)).toBeLessThan(
								hem === undefined ? 0.025 : 0.035,
							);
							if (
								j === m.start[i]! &&
								downLeg(at, made, i) > (hem ?? HEM_TODAY) - 0.002
							) {
								hems.push(carried);
							}
							continue;
						}
						expect(carried).toBeCloseTo(at[c] + made[i * 3 + k]!, 5);
					}
				}
				n += shorts ? 1 : 0;
			}
			expect(n).toBeGreaterThan(500);
			expect(hems.length).toBeGreaterThan(40);
			expect(Math.max(...hems) - Math.min(...hems)).toBeLessThan(0.0006);
		}
		expect(CARRIED_MADE).toBeGreaterThan(MESH_BONES.length);
	});

	// What is on his jersey is painted where each point of it is as he stands
	// in it (see meshBody.ts stoodOf): straight across his chest, straight
	// across the picture - it sagged an inch in the middle, and every round
	// collar with it was a V (till 2026-12-23).
	// HOW IT FITS HIM (tools/court3d-body/yoke.py): on the tops of his
	// shoulders his jersey lies on him, as cloth that thick does - its straps
	// stood a finger's width off them, in teeth by his neck,
	// till 2026-12-26 (Alex: "still not ideal for how a jersey fits").
	test("his straps lie on his shoulders, out to their edges", () => {
		const m = meshData()!;
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const skin = [...pointsOf(/^(torso|neck|upper)/)];
		const high = new Set(skin.filter((i) => pointsAt(i).u > 0.66));
		const used = new Set<number>();
		for (const i of m.uniform.tris) {
			used.add(i);
		}
		for (const [tall, weight] of [
			[72, 170],
			[79, 219],
			[84, 280],
		] as const) {
			const body = bodyOf(tall, weight, MESH_BUILD);
			const bones = poseBones(skeleton(body, poseAt("easy", 0)), body, typical);
			const out = new Float32Array(m.n * 3);
			skinned(bones, body.H, out, undefined, undefined, 1, true);
			const floor = { x: 0, y: 0, z: 0, yaw: 0 };
			const lies = clothOff(
				m.cloth!,
				0,
				clothOn(m.cloth!, bones, body.H, floor, undefined, 1).on,
			);
			// How far a point is from the nearest of his skin, straight out.
			const off = (p: number[]) => {
				let least = Infinity;
				for (let t = 0; t < m.tris.length; t += 3) {
					const tri = [0, 1, 2].map((c) => m.tris[t + c]!);
					if (!tri.every((i) => high.has(i))) {
						continue;
					}
					const [a, b, c] = tri.map((i) => [
						out[i * 3]! - p[0]!,
						out[i * 3 + 1]! - p[1]!,
						out[i * 3 + 2]! - p[2]!,
					]) as [number[], number[], number[]];
					const cross = (x: number[], y: number[]) => [
						x[1]! * y[2]! - x[2]! * y[1]!,
						x[2]! * y[0]! - x[0]! * y[2]!,
						x[0]! * y[1]! - x[1]! * y[0]!,
					];
					const sides = [cross(b, c), cross(c, a), cross(a, b)];
					const n = [0, 1, 2].map((k) =>
						sides.reduce((sum, s) => sum + s[k]!, 0),
					);
					const by = (x: number[]) =>
						n[0]! * x[0]! + n[1]! * x[1]! + n[2]! * x[2]!;
					const long = by(n);
					if (long > 0 && sides.every((s) => by(s) >= -0.02 * long)) {
						least = Math.min(least, Math.abs(by(a)) / Math.sqrt(long));
					}
				}
				return least / body.H;
			};
			const strap: number[] = [];
			for (let i = m.nBare; i < m.teeFrom; i++) {
				const c = (m.clothPoint[i - m.nBare]! - 1) * 3;
				const at = [0, 1, 2].map(
					(k) => out[i * 3 + k]! + (c >= 0 ? lies[c + k]! * body.H : 0),
				);
				if (
					garbOf(m, i) === GARB.jersey &&
					used.has(i) &&
					m.face[i * 4 + 3]! < 700 &&
					pointsAt(i).u > 0.72
				) {
					strap.push(off(at));
				}
			}
			strap.sort((x, y) => x - y);
			expect(strap.length).toBeGreaterThan(20);
			// (Heights: 0.0025 of a man of 6 ft 7 is a fifth of an inch. It was
			// 0.004 of them.)
			expect(strap[strap.length >> 1]!, `${tall}`).toBeLessThan(0.0025);
		}
	});

	test("his jersey painted straight across his chest as he stands", () => {
		const m = meshData()!;
		const trunk = meshTrunkOf(meshLocals());
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		for (const [tall, weight] of [
			[72, 170],
			[79, 219],
			[84, 280],
		] as const) {
			const body = bodyOf(tall, weight, MESH_BUILD);
			const bones = poseBones(skeleton(body, poseAt("easy", 0)), body, typical);
			const { fr, ax } = bones[boneIndex("chest")]!;
			const out = new Float32Array(m.n * 3);
			skinned(bones, body.H, out, undefined, undefined, 1, true);
			const lies = clothOff(
				m.cloth!,
				0,
				clothOn(
					m.cloth!,
					bones,
					body.H,
					{ x: 0, y: 0, z: 0, yaw: 0 },
					undefined,
					1,
				).on,
			);
			// (How far up his chest each point round his collar is, less how far
			// up the picture it is: heights, by how far out from his middle.)
			const off: number[][] = [[], [], []];
			for (let i = m.nBare; i < m.n; i++) {
				if (garbOf(m, i) !== GARB.jersey) {
					continue;
				}
				let up = 0;
				let on = 0;
				let side = 0;
				for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
					up += m.weight[j]! * trunk.local[j * 3]!;
					on += m.weight[j]! * trunk.local[j * 3 + 1]!;
					side += m.weight[j]! * trunk.local[j * 3 + 2]!;
				}
				const c = (m.clothPoint[i - m.nBare]! - 1) * 3;
				if (on < 0 || up < 0.23 || Math.abs(side) > 0.06) {
					continue;
				}
				const at =
					(out[i * 3]! - fr.h.f) * fr.a.f +
					(out[i * 3 + 1]! - fr.h.s) * fr.a.s +
					(out[i * 3 + 2]! - fr.h.u) * fr.a.u;
				off[Math.floor(Math.abs(side) / 0.02001)]!.push(
					at / (body.H * ax) + lies[c + 2]! / ax - up,
				);
			}
			const all = off.flat();
			expect(all.length).toBeGreaterThan(300);
			const mean = (a: number[]) => a.reduce((x, y) => x + y, 0) / a.length;
			const middle = mean(all);
			for (const o of off) {
				expect(Math.abs(mean(o) - middle), `${tall}`).toBeLessThan(0.002);
			}
			for (const v of all) {
				expect(Math.abs(v - middle), `${tall}`).toBeLessThan(0.006);
			}
		}
	});

	// How far in from his neck a point of his jersey is goes on smoothly from
	// each part of its edge to the next (see sculpt.ts neckDist): his trim's
	// outer line has no step in it - a notch either side of a round collar's
	// foot, a knob under a V's point (till 2026-12-23).
	test("his neck's trim one line all the way round", () => {
		for (const [name, neck] of [
			["round", { neckRound: 2.2, vAt: 0.42, neckPoint: 0, neckPointIn: 0.4 }],
			["a V", { neckRound: 1, vAt: 0.5, neckPoint: 0, neckPointIn: 0.4 }],
			["notch", { neckRound: 2, vAt: 0.3, neckPoint: 0.4, neckPointIn: 0.3 }],
		] as const) {
			const cut = { neckIn: 0.42, backAt: 0.08, ...neck } as Cut;
			const at = (aS: number, d: number) => neckDist(cut, aS, d, 1);
			const step = 0.0005;
			for (let aS = 0; aS < 0.6; aS += step * 7) {
				for (let d = 0.004; d < 0.65; d += step * 3) {
					const a = at(aS, d);
					if (a <= 0 || a > 0.09) {
						continue;
					}
					for (const b of [at(aS + step, d), at(aS, d + step)]) {
						expect(
							b <= 0 ? a : Math.abs(b - a),
							`${name} ${aS} ${d}`,
						).toBeLessThan(0.002);
					}
				}
			}
		}
	});

	// HE BENDS WHERE A MAN DOES. "We should make sure ... that our 3d bodies
	// have all the same components as a real human body" (Alex, 12-22): his
	// toes on the ball of his foot, his sole level under a shin that is not,
	// his palm turned by his forearm, his elbow folding the way his upper arm
	// is turned (see meshBody.ts JOINTED).
	test("his toes bend, his soles lie flat, his arms turn", () => {
		const body = bodyOf(79, 215, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const D = 180 / Math.PI;
		const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
		const cam = cameraAt(
			{ x: 47, y: 10, z: 4.6 },
			{ x: 47, y: 25, width: 9, z: 4.4 },
			400,
			480,
			false,
			{ narrow: 0.5, wide: 0.5 },
		);
		const look = {
			kit: kitsFor(undefined, undefined)[0],
			skin: "#a86f4a",
			hair: "#1a1410",
			cut: "short",
			style: "short",
			real: true,
		} as unknown as Look;
		// (As the game poses him: his hands with him.)
		const posed = (anim: AnimName, phase: number) => {
			const st = {
				pid: 1,
				team: 0 as const,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw: 0,
				anim,
				phase,
				moving: false,
				holding: false,
			};
			const him = build(cam, st, body, look, 1, 0, 0, true);
			const bones = poseBones(him.sk, body, typical, him);
			return (name: string) => bones[boneIndex(name)]!.fr;
		};
		// (Down on one knee: that foot up on end, its toes bent under it.)
		const kneel = posed("kneel", 0);
		expect(kneel("footR").a.u).toBeLessThan(-0.8);
		expect(kneel("toesR").a.u).toBeGreaterThan(kneel("footR").a.u + 0.35);
		// (Stood, crouched, sat: his soles level side to side, his legs straight
		// under him or wide.)
		for (const anim of ["easy", "stance", "sit"] as const) {
			const at = posed(anim, 0);
			for (const s of ["R", "L"]) {
				expect(Math.abs(at(`foot${s}`).s.u)).toBeLessThan(0.02);
				expect(at(`toes${s}`).f.u).toBeGreaterThan(0.98);
			}
		}
		const turns: number[] = [];
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			for (let k = 0; k <= 10; k++) {
				const at = posed(anim, k / 10);
				for (const s of ["R", "L"]) {
					const fore = at(`fore${s}`);
					const turned = at(`foreTurn${s}`);
					expect(dot(fore.a, turned.a)).toBeCloseTo(1, 5);
					turns.push(
						Math.abs(
							Math.atan2(dot(turned.f, fore.s), dot(turned.f, fore.f)) * D,
						),
					);
					// (An elbow well bent, it folds up his upper arm's front.)
					const upper = at(`upperTurn${s}`);
					const bent = Math.acos(Math.min(1, dot(upper.a, fore.a))) * D;
					if (bent > 62 && bent < 175) {
						const x = dot(fore.a, upper.f);
						const y = dot(fore.a, upper.s);
						expect(Math.abs(Math.atan2(y, x)) * D).toBeLessThan(1);
					}
				}
			}
		}
		// (77 one way, 85 the other, a man's forearm: CDC's joint study.)
		turns.sort((a, b) => a - b);
		expect(turns[Math.floor(turns.length * 0.95)]).toBeLessThan(77);
		expect(turns[Math.floor(turns.length * 0.985)]).toBeLessThan(95);
	});

	// His shoes cut low, high or old canvas (see meshBody.ts ShoeShape): each
	// point of them where that cut has it, the rest of him as he is in mids -
	// and a low-top's collar lower than a mid's, a high-top's and a canvas
	// shoe's higher.
	test("his shoes cut low, high and canvas", () => {
		const m = meshData()!;
		const rest = (local: Float32Array, i: number) => {
			const at = { f: 0, s: 0, u: 0 };
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				const R = restOf(m.bone[j]!);
				for (const c of ["f", "s", "u"] as const) {
					at[c] +=
						m.weight[j]! *
						(R.h[c] +
							R.a[c] * local[j * 3]! +
							R.f[c] * local[j * 3 + 1]! +
							R.s[c] * local[j * 3 + 2]!);
				}
			}
			return at;
		};
		expect(m.shoeCuts).toBeDefined();
		const mid = meshLocals();
		expect(meshLocals(undefined, undefined, false, "mid")).toBe(mid);
		const tops: Record<string, number> = {};
		for (const shoe of ["low", "high", "canvas"] as const) {
			const local = meshLocals(undefined, undefined, false, shoe);
			expect(local).not.toBe(mid);
			const cut = m.shoeCuts![shoe]!;
			const count = cut.length / 3;
			let top = -1;
			for (let i = 0; i < m.n; i++) {
				const k = i - m.shoeFrom;
				const a = rest(mid, i);
				const b = rest(local, i);
				for (const [c, x] of (["f", "s", "u"] as const).entries()) {
					const want = k >= 0 && k < count ? a[x] + cut[k * 3 + c]! : a[x];
					expect(b[x]).toBeCloseTo(want, 5);
				}
				if (k >= 0 && k < count) {
					top = Math.max(top, b.u);
				}
			}
			tops[shoe] = top;
		}
		let midTop = -1;
		for (let k = 0; k < m.shoeCuts!.low!.length / 3; k++) {
			midTop = Math.max(midTop, rest(mid, m.shoeFrom + k).u);
		}
		expect(tops.low).toBeLessThan(midTop);
		expect(tops.high).toBeGreaterThan(midTop);
		expect(tops.canvas).toBeGreaterThan(midTop);
	});

	// His uniform drawn on a sprite (see meshGl.ts) as the game's men are:
	// each point of it painted where it was as made, turned as he is there -
	// as far from where it hangs as it was - and its shorts' where his hips
	// alone carry that (see meshTrunkOf). His body's own where they are.
	test("his uniform painted on a sprite where it was as made", () => {
		const m = meshData()!;
		const body = bodyOf(78, 210, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const pelvis = boneIndex("pelvis");
		const local = meshLocals();
		const made = meshMadeOf(local);
		const trunkLocal = meshTrunkOf(local);
		for (const [anim, phase] of [
			["run", 0.25],
			["rebound", 0.5],
		] as const) {
			const bones = poseBones(
				skeleton(body, poseAt(anim, phase)),
				body,
				typical,
			);
			const out = new Float32Array(m.n * 3);
			const trunk = new Float32Array(m.n * 3);
			const at = new Float32Array(m.n * 3);
			skinned(bones, body.H, out, trunk, undefined, undefined, true, "mid", at);
			const P = bones[pelvis]!;
			let shorts = 0;
			for (let i = 0; i < m.n; i++) {
				const d = [0, 1, 2].map((k) => at[i * 3 + k]! - out[i * 3 + k]!);
				if (i < m.nBare) {
					expect(Math.hypot(...d)).toBe(0);
					continue;
				}
				const off = Math.hypot(
					made[i * 3]!,
					made[i * 3 + 1]!,
					made[i * 3 + 2]!,
				);
				expect(Math.hypot(...d)).toBeCloseTo(off * body.H, 4);
				if (garbOf(m, i) !== GARB.shorts) {
					continue;
				}
				// (Back in his hips' frame: where it was as made.)
				const j = m.start[i]!;
				const r = {
					f: trunk[i * 3]! - P.fr.h.f,
					s: trunk[i * 3 + 1]! - P.fr.h.s,
					u: trunk[i * 3 + 2]! - P.fr.h.u,
				};
				const dot = (v: V3) => r.f * v.f + r.s * v.s + r.u * v.u;
				expect(dot(P.fr.a) / (P.ax * body.H)).toBeCloseTo(
					trunkLocal.local[j * 3]!,
					4,
				);
				expect(dot(P.fr.f) / (P.rad * body.H)).toBeCloseTo(
					trunkLocal.local[j * 3 + 1]!,
					4,
				);
				expect(dot(P.fr.s) / (P.rad * body.H)).toBeCloseTo(
					trunkLocal.local[j * 3 + 2]!,
					4,
				);
				shorts += 1;
			}
			expect(shorts).toBeGreaterThan(500);
		}
	});

	// The officials' and the coaches' clothes (staffWear.ts): cloth of their
	// own after the body's points, each outfit the body's faces it leaves
	// showing and its own - his hands after the body's points, and in each.
	test("an official's and a coach's clothes made as cloth", () => {
		const m = meshData()!;
		expect(m.staff).toBeDefined();
		expect(m.staffFrom).toBe(BODY_META.points + 2 * HAND_META.points);
		const handR = MESH_KINDS.indexOf("handR");
		const handL = MESH_KINDS.indexOf("handL");
		let hands = 0;
		for (let t = 0; t < m.kind.length; t++) {
			hands += m.kind[t] === handR || m.kind[t] === handL ? 1 : 0;
		}
		const seen = new Set<number>();
		for (let i = m.staffFrom; i < m.streetFrom; i++) {
			seen.add(garbOf(m, i));
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				w += m.weight[j]!;
			}
			expect(w).toBeCloseTo(1, 3);
		}
		expect([...seen].sort()).toEqual(Object.values(STAFF_GARB).sort());
		const torso = MESH_KINDS.indexOf("torso");
		const shin = MESH_KINDS.indexOf("shinR");
		for (const [cloth, wear] of Object.entries(STAFF_WEAR)) {
			const f = facesIn(m, wear);
			let own = 0;
			let bareTorso = 0;
			let bareShin = 0;
			let bareHands = 0;
			const garbs = new Set<number>();
			for (let t = 0; t < f.kind.length; t++) {
				const v = f.tris[t * 3]!;
				expect(f.tris[t * 3 + 1]! < m.staffFrom).toBe(v < m.staffFrom);
				if (v >= m.staffFrom) {
					own += 1;
					garbs.add(garbOf(m, v));
				} else {
					// (None of his uniform's own.)
					expect(v).toBeLessThan(m.nBare);
					bareTorso += f.kind[t] === torso ? 1 : 0;
					bareShin += f.kind[t] === shin ? 1 : 0;
					bareHands += f.kind[t] === handR || f.kind[t] === handL ? 1 : 0;
				}
			}
			expect(own, cloth).toBeGreaterThan(4000);
			expect(garbs.has(STAFF_GARB.trousers), cloth).toBe(true);
			// (His legs under his trousers, his trunk under his top: hidden -
			// but for his skin in an official's V-neck, his shirt in a suit's
			// open front, and what is seen of him in under a collar or a cuff
			// standing off him: up to his chest and shoulder blades in under a
			// quarter-zip's.)
			expect(bareShin, cloth).toBeLessThan(80);
			expect(bareHands, cloth).toBe(hands);
			expect(bareTorso, cloth).toBeLessThan(cloth === "quarterZip" ? 350 : 500);
			if (cloth === "suit") {
				// (Not his trousers' either, up to his chin.)
				expect(bareTorso, cloth).toBeGreaterThan(120);
			}
		}
	});

	// A player's street clothes (streetWear.ts): cloth of their own after
	// the officials' and the coaches', each top with each bottom the body's
	// faces they leave showing and their own - put together the first time,
	// the same after.
	test("a player's street clothes made as cloth", () => {
		const m = meshData()!;
		const s = m.street!;
		expect(s).toBeDefined();
		expect(m.streetFrom + s.n).toBe(m.n);
		const handR = MESH_KINDS.indexOf("handR");
		const handL = MESH_KINDS.indexOf("handL");
		let hands = 0;
		for (let t = 0; t < m.kind.length; t++) {
			hands += m.kind[t] === handR || m.kind[t] === handL ? 1 : 0;
		}
		const seen = new Set<number>();
		for (let i = m.streetFrom; i < m.n; i++) {
			seen.add(garbOf(m, i));
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				w += m.weight[j]!;
			}
			expect(w).toBeCloseTo(1, 3);
		}
		expect([...seen].sort()).toEqual(Object.values(STREET_GARB).sort());
		expect(OVER_KIT_WEAR - STREET_WEAR).toBe(
			STREET_TOPS.length * STREET_BOTTOMS.length,
		);
		expect(WEARS - OVER_KIT_WEAR).toBe(STREET_KIT_TOPS.length);
		const torso = MESH_KINDS.indexOf("torso");
		const thigh = MESH_KINDS.indexOf("thighR");
		const upper = MESH_KINDS.indexOf("upperR");
		for (let wear = STREET_WEAR; wear < OVER_KIT_WEAR; wear++) {
			const k = wear - STREET_WEAR;
			const top: StreetTop =
				STREET_TOPS[Math.floor(k / STREET_BOTTOMS.length)]!;
			const bottom: StreetBottom = STREET_BOTTOMS[k % STREET_BOTTOMS.length]!;
			const what = `${top} ${bottom}`;
			const f = facesIn(m, wear);
			expect(facesIn(m, wear), what).toBe(f);
			expect(streetIn(m, wear)!.upTo, what).toBeLessThanOrEqual(m.n);
			let bareTorso = 0;
			let bareThigh = 0;
			let bareUpper = 0;
			let bareHands = 0;
			const garbs = new Set<number>();
			for (let t = 0; t < f.kind.length; t++) {
				const v = f.tris[t * 3]!;
				if (v >= m.streetFrom) {
					garbs.add(garbOf(m, v));
					expect(v, what).toBeLessThan(streetIn(m, wear)!.upTo);
				} else {
					// (None of his uniform's own, nor anybody else's clothes.)
					expect(v).toBeLessThan(m.nBare);
					bareTorso += f.kind[t] === torso ? 1 : 0;
					bareThigh += f.kind[t] === thigh ? 1 : 0;
					bareUpper += f.kind[t] === upper ? 1 : 0;
					bareHands += f.kind[t] === handR || f.kind[t] === handL ? 1 : 0;
				}
			}
			expect([...garbs].sort(), what).toEqual(
				[STREET_GARB[top], STREET_GARB[bottom]].sort(),
			);
			// (His trunk hidden under his top, his thighs under his bottom -
			// but for his thighs in shorts, below their hem - his upper arms
			// but for a T-shirt's; his hands always. And but for what is seen
			// of him in under a collar, a cuff or a hem standing off him: at
			// his collar, all round the foot of his neck.)
			expect(bareTorso, what).toBeLessThan(360);
			expect(bareThigh, what)[
				bottom === "shorts" ? "toBeGreaterThan" : "toBeLessThan"
			](70);
			expect(bareUpper, what)[
				top === "tee" ? "toBeGreaterThan" : "toBeLessThan"
			](70);
			expect(bareHands, what).toBe(hands);
		}
		// Each top made to be worn over his uniform (figure.ts Outfit.over):
		// the top, his shorts and what shows of him - of his jersey under it,
		// only what is up under its hem; up top, by its collar, his skin in
		// place of it (see tools/court3d-body streetwear.py up_top).
		let jerseyAll = 0;
		for (let t = 0; t < m.uniform.kind.length; t++) {
			jerseyAll += garbOf(m, m.uniform.tris[t * 3]!) === GARB.jersey ? 1 : 0;
		}
		for (let wear = OVER_KIT_WEAR; wear < WEARS; wear++) {
			const top: StreetTop = STREET_KIT_TOPS[wear - OVER_KIT_WEAR]!;
			const f = facesIn(m, wear);
			expect(facesIn(m, wear), top).toBe(f);
			let bareTorso = 0;
			let bareHands = 0;
			let shorts = 0;
			let jersey = 0;
			const garbs = new Set<number>();
			for (let t = 0; t < f.kind.length; t++) {
				const v = f.tris[t * 3]!;
				if (v >= m.streetFrom) {
					garbs.add(garbOf(m, v));
				} else {
					expect(v, top).toBeLessThan(m.staffFrom);
					jersey += garbOf(m, v) === GARB.jersey ? 1 : 0;
					shorts += garbOf(m, v) === GARB.shorts ? 1 : 0;
					bareTorso += v < m.nBare && f.kind[t] === torso ? 1 : 0;
					bareHands += f.kind[t] === handR || f.kind[t] === handL ? 1 : 0;
				}
			}
			expect([...garbs], top).toEqual([STREET_GARB[top]]);
			expect(shorts, top).toBeGreaterThan(200);
			expect(jersey, top).toBeLessThan(jerseyAll / 10);
			// (Only what of his trunk is out past the top's collar or seen in
			// under it.)
			expect(bareTorso, top).toBeLessThan(250);
			expect(bareHands, top).toBe(hands);
		}
	});
});
