import { keyWay } from "./keyLight.ts";
import { beforeAll, describe, expect, test } from "vitest";
import {
	loadMesh,
	type Mesh,
	MESH_BONES,
	MESH_KINDS,
	meshData,
	meshLocals,
	poseBones,
	skinned,
} from "./meshBody.ts";
import {
	CAPSULE_FLOATS,
	CAPSULES,
	capsulesOf,
	faceParts,
	occludedAt,
	PARTS,
	partsOf,
	placeCapsules,
} from "./meshOcclude.ts";
import {
	type AnimName,
	bodyOf,
	MESH_BUILD,
	poseAt,
	skeleton,
} from "./poses.ts";

// HIS OWN SHADE ON HIM (see meshOcclude.ts): his parts stood in for by rods
// where he has them, and what each point of him keeps of the light for
// them - less with an arm down his side than with it over his head, none
// taken by the part a point is itself of.

const PART = Object.fromEntries(PARTS.map((p, k) => [p.name, k])) as Record<
	string,
	number
>;

// The body's own points posed, their normals (out of him), and his parts as
// placed.
const posed = (m: Mesh, anim: AnimName, phase: number) => {
	const body = bodyOf(78, 215, MESH_BUILD);
	const typical = bodyOf(undefined, undefined, MESH_BUILD);
	const sk = skeleton(body, poseAt(anim, phase));
	const bones = poseBones(sk, body, typical);
	const P = new Float32Array(m.n * 3);
	skinned(bones, body.H, P);
	const N = new Float32Array(m.nBare * 3);
	for (let t = 0; t < m.kind.length; t++) {
		const [a, b, c] = [0, 1, 2].map((k) => m.tris[t * 3 + k]! * 3) as [
			number,
			number,
			number,
		];
		const e = [0, 1, 2].map((k) => P[b + k]! - P[a + k]!);
		const f = [0, 1, 2].map((k) => P[c + k]! - P[a + k]!);
		const n = [
			e[1]! * f[2]! - e[2]! * f[1]!,
			e[2]! * f[0]! - e[0]! * f[2]!,
			e[0]! * f[1]! - e[1]! * f[0]!,
		];
		for (const i of [a, b, c]) {
			for (let k = 0; k < 3; k++) {
				N[i + k]! += n[k]!;
			}
		}
	}
	// (Out of him: away from his middle, taken over all of him.)
	let out = 0;
	for (let i = 0; i < m.nBare; i++) {
		const l = Math.hypot(N[i * 3]!, N[i * 3 + 1]!, N[i * 3 + 2]!) || 1;
		for (let k = 0; k < 3; k++) {
			N[i * 3 + k]! /= l;
		}
		out += N[i * 3]! * P[i * 3]! + N[i * 3 + 1]! * P[i * 3 + 1]!;
	}
	if (out < 0) {
		for (let k = 0; k < N.length; k++) {
			N[k] = -N[k]!;
		}
	}
	const caps = placeCapsules(
		capsulesOf(m),
		bones,
		body.H,
		body.headR,
		new Float32Array(CAPSULES * CAPSULE_FLOATS),
	);
	return { P, N, caps, body };
};

// The parts each of the body's own points is of, over every face it is in.
const masks = (m: Mesh) => {
	const mask = new Uint32Array(m.nBare);
	for (let t = 0; t < m.kind.length; t++) {
		for (let c = 0; c < 3; c++) {
			const i = m.tris[t * 3 + c]!;
			mask[i]! |= partsOf(m, i, m.kind[t]!);
		}
	}
	return mask;
};

const KEY = keyWay([1, 0, 0], [0, -1, 0], [0, 0, 1]);

// What the points `want` picks keep of the light from all round, and of the
// lights over him: the mean of each. (`less`: parts taken to shade none of
// them.)
const kept = (
	m: Mesh,
	anim: AnimName,
	phase: number,
	want: (i: number, p: number[], n: number[]) => boolean,
	less = 0,
) => {
	const { P, N, caps } = posed(m, anim, phase);
	const mask = masks(m);
	let sky = 0;
	let lamp = 0;
	let count = 0;
	for (let i = 0; i < m.nBare; i++) {
		const p = [P[i * 3]!, P[i * 3 + 1]!, P[i * 3 + 2]!] as [
			number,
			number,
			number,
		];
		const n = [N[i * 3]!, N[i * 3 + 1]!, N[i * 3 + 2]!] as [
			number,
			number,
			number,
		];
		if (!want(i, p, n)) {
			continue;
		}
		const [a, b] = occludedAt(p, n, KEY, caps, mask[i]! | less);
		sky += a;
		lamp += b;
		count += 1;
	}
	return { sky: sky / count, lamp: lamp / count, count };
};

describe("his own shade on him", () => {
	let m: Mesh;
	beforeAll(async () => {
		await loadMesh();
		m = meshData()!;
	});

	test("his creases' shade baked for every point, out of his uniform and in it", () => {
		expect(m.shade.length).toBe(m.n * 2);
		let dark = 0;
		let sum = 0;
		for (let i = 0; i < m.nBare; i++) {
			sum += m.shade[i * 2]!;
			if (m.shade[i * 2]! < 0.7 * 255) {
				dark += 1;
			}
		}
		// (Most of him keeps most of the light; his creases a good deal less.)
		expect(sum / m.nBare / 255).toBeGreaterThan(0.8);
		expect(sum / m.nBare / 255).toBeLessThan(0.97);
		expect(dark).toBeGreaterThan(m.nBare * 0.02);
	});

	test("a rod for each part, as thick as a part of a man", () => {
		const c = capsulesOf(m);
		expect(capsulesOf(m)).toBe(c);
		for (let k = 0; k < CAPSULES; k++) {
			for (const e of [0, 1]) {
				const r = c.r[k * 2 + e]!;
				expect(Number.isFinite(r)).toBe(true);
				if (PARTS[k]!.name !== "head") {
					// (Heights: a finger's breadth to a trunk's half depth.)
					expect(r).toBeGreaterThan(0.008);
					expect(r).toBeLessThan(0.12);
				}
			}
		}
		// His thigh thicker than his shin, his upper arm than his forearm; his
		// shorts' leg round his thigh.
		const thick = (name: string) =>
			(c.r[PART[name]! * 2]! + c.r[PART[name]! * 2 + 1]!) / 2;
		expect(thick("thighR")).toBeGreaterThan(thick("shinR"));
		expect(thick("upperL")).toBeGreaterThan(thick("foreL"));
		expect(thick("shortsL")).toBeGreaterThan(thick("thighL"));
		// The two rods of his trunk either side of his spine.
		const { caps } = posed(m, "easy", 0);
		const side = (name: string) => caps[PART[name]! * CAPSULE_FLOATS + 1]!;
		expect(side("trunkL")).toBeGreaterThan(0.1);
		expect(side("trunkR")).toBeLessThan(-0.1);
		// His head's ball over his trunk's.
		expect(caps[PART.head! * CAPSULE_FLOATS + 2]!).toBeGreaterThan(
			caps[PART.trunkL! * CAPSULE_FLOATS + 6]!,
		);
	});

	test("each point of the parts that hold it, of his shorts only as a point of theirs", () => {
		const shortsKind = MESH_KINDS.indexOf("shortsR");
		const skinKind = MESH_KINDS.findIndex((k) => !k.startsWith("shorts"));
		expect(shortsKind).toBeGreaterThanOrEqual(0);
		let checked = 0;
		for (let i = 0; i < m.nBare; i++) {
			const w = heldBy(i, /^fore(Turn)?R$/);
			const bits = partsOf(m, i, skinKind);
			expect((bits >> PART.shortsR!) & 1).toBe(0);
			expect((bits >> PART.shortsL!) & 1).toBe(0);
			if (w > 0.9) {
				expect((bits >> PART.foreR!) & 1).toBe(1);
				expect((bits >> PART.trunkR!) & 1).toBe(0);
				checked += 1;
			}
			expect((partsOf(m, i, shortsKind) >> PART.shortsR!) & 1).toBe(1);
		}
		expect(checked).toBeGreaterThan(20);
		// A face of his shorts is his shorts' and nothing else's.
		const t = m.kind.indexOf(shortsKind);
		expect(faceParts(m, m, t)).toBe(1 << PART.shortsR!);
	});

	test("nothing taken by the parts a point is itself of", () => {
		const { P, N, caps } = posed(m, "easy", 0);
		const all = (1 << CAPSULES) - 1;
		for (let i = 0; i < m.nBare; i += 97) {
			const got = occludedAt(
				[P[i * 3]!, P[i * 3 + 1]!, P[i * 3 + 2]!],
				[N[i * 3]!, N[i * 3 + 1]!, N[i * 3 + 2]!],
				KEY,
				caps,
				all,
			);
			expect(got).toEqual([1, 1]);
		}
	});

	test("every point keeps a share of the light, never more than all of it", () => {
		for (const [anim, phase] of [
			["easy", 0],
			["run", 0.35],
			["rebound", 0.5],
			["sit", 0.5],
		] as const) {
			const { P, N, caps } = posed(m, anim, phase);
			const mask = masks(m);
			for (let i = 0; i < m.nBare; i++) {
				const [sky, lamp] = occludedAt(
					[P[i * 3]!, P[i * 3 + 1]!, P[i * 3 + 2]!],
					[N[i * 3]!, N[i * 3 + 1]!, N[i * 3 + 2]!],
					KEY,
					caps,
					mask[i]!,
				);
				expect(sky).toBeGreaterThanOrEqual(0);
				expect(sky).toBeLessThanOrEqual(1);
				expect(lamp).toBeGreaterThanOrEqual(0);
				expect(lamp).toBeLessThanOrEqual(1);
			}
		}
	});

	// How much of point `i` the pieces named so hold.
	const heldBy = (i: number, of: RegExp) => {
		let w = 0;
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			if (of.test(MESH_BONES[m.bone[j]!]!)) {
				w += m.weight[j]!;
			}
		}
		return w;
	};

	test("his ribs under his arm: darker with it down his side than over his head", () => {
		// The side of his chest, facing out to his left: his ribcage, not
		// his waist under it (which his forearm hangs clear of).
		const ribs = (i: number, _p: number[], n: number[]) =>
			heldBy(i, /^(spine\d|chest)$/) > 0.7 &&
			heldBy(i, /^(spine[34]|chest)$/) > 0.35 &&
			heldBy(i, /^(shoulder|upper)/) < 0.1 &&
			n[1]! > 0.7;
		const down = kept(m, "easy", 0, ribs);
		const up = kept(m, "rebound", 0.5, ribs);
		expect(down.count).toBeGreaterThan(4);
		expect(up.count).toBeGreaterThan(4);
		expect(down.sky).toBeLessThan(up.sky - 0.2);
		expect(down.lamp).toBeLessThan(up.lamp - 0.2);
		expect(up.sky).toBeGreaterThan(0.9);
	});

	test("the legs of his shorts take light off his thighs under them", () => {
		const shorts = new Uint8Array(m.nBare);
		for (let t = 0; t < m.kind.length; t++) {
			if (MESH_KINDS[m.kind[t]!]!.startsWith("shorts")) {
				for (let c = 0; c < 3; c++) {
					shorts[m.tris[t * 3 + c]!] = 1;
				}
			}
		}
		const bare = (i: number) => heldBy(i, /^thighL$/) > 0.8 && !shorts[i];
		const under = kept(m, "easy", 0, bare);
		const without = kept(
			m,
			"easy",
			0,
			bare,
			(1 << PART.shortsL!) | (1 << PART.shortsR!),
		);
		expect(under.count).toBeGreaterThan(10);
		expect(under.sky).toBeLessThan(without.sky - 0.03);
		expect(under.lamp).toBeLessThan(without.lamp - 0.05);
	});

	test("in trousers, no legs of his shorts to shade him", () => {
		const local = meshLocals(undefined, 1, true);
		const c = capsulesOf(m, local, true);
		expect(c).not.toBe(capsulesOf(m));
		for (const name of ["shortsR", "shortsL"]) {
			expect(c.r[PART[name]! * 2]).toBe(0);
			expect(c.r[PART[name]! * 2 + 1]).toBe(0);
		}
		// (A rod of no thickness takes no light.)
		const body = bodyOf(78, 215, MESH_BUILD);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		const bones = poseBones(skeleton(body, poseAt("easy", 0)), body, typical);
		const caps = placeCapsules(
			c,
			bones,
			body.H,
			body.headR,
			new Float32Array(CAPSULES * CAPSULE_FLOATS),
		);
		const all = (1 << CAPSULES) - 1;
		const but = all & ~(1 << PART.shortsL!);
		const k = PART.shortsL! * CAPSULE_FLOATS;
		const got = occludedAt(
			[caps[k]! + 0.2, caps[k + 1]!, caps[k + 2]! - 0.3],
			[1, 0, 0],
			KEY,
			caps,
			but,
		);
		expect(got).toEqual([1, 1]);
	});

	test("his neck in the shade of his head", () => {
		// (Up under his jaw too, where it goes with his skull: see neck.ts.)
		const kind = MESH_KINDS.indexOf("neck");
		const skin = new Set<number>();
		for (let t = 0; t < m.kind.length; t++) {
			if (m.kind[t] === kind) {
				for (let c = 0; c < 3; c++) {
					skin.add(m.tris[t * 3 + c]!);
				}
			}
		}
		const neck = kept(
			m,
			"easy",
			0,
			(i) => skin.has(i) && heldBy(i, /^(neck\d|head)$/) > 0.8,
		);
		const shins = kept(m, "easy", 0, (i) => heldBy(i, /^shin[LR]$/) > 0.8);
		expect(neck.count).toBeGreaterThan(20);
		expect(neck.lamp).toBeLessThan(shins.lamp - 0.1);
		expect(neck.sky).toBeLessThan(0.9);
	});

	test("the key light over him, toward the camera and to its left", () => {
		const k = keyWay([1, 0, 0], [0, -1, 0], [0, 0, 1]);
		expect(Math.hypot(k[0]!, k[1]!, k[2]!)).toBeCloseTo(1, 6);
		expect(k[2]!).toBeGreaterThan(0.8);
		expect(k[0]!).toBeGreaterThan(0.2);
		expect(k[1]!).toBeGreaterThan(0.2);
		// (A camera straight over him: no way along the floor to lean it.)
		const top = keyWay([0, 0, 1], [0, -1, 0], [0, 0, 1]);
		expect(top[0]!).toBeCloseTo(0, 6);
		expect(top[2]!).toBeGreaterThan(0.9);
	});
});
