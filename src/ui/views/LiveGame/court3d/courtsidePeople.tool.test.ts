// A TOOL, not a test: the players' body - built in Blender - dressed in the
// clothes made as cloth to go on it, posed in every way somebody in the
// seats on the floor is (sat, talking, clapping, getting up, up with his
// arms high ...), written out for tools/court3d-arena/courtsidePeople.py to
// make the people courtside of (see gpu/courtsidePeople.ts). Skipped unless
// asked for: COURT3D_PEOPLE_OUT=<folder>.
import { test } from "vitest";
import { BODY_META } from "./bodyMesh.meta.ts";
import {
	loadMesh,
	MESH_BONES,
	meshData,
	poseBones,
	skinned,
	STREET_WEAR,
	streetIn,
} from "./meshBody.ts";
import {
	type AnimName,
	bodyOf,
	MESH_BUILD,
	type Pose,
	poseAt,
	skeleton,
} from "./poses.ts";
import { STAFF_CLOTHS } from "./staffWear.ts";
import { STREET_BOTTOMS, STREET_TOPS } from "./streetWear.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const OUT = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.COURT3D_PEOPLE_OUT;

// Each frame of him (gpu/courtsidePeople.ts FRAMES, in its order): the
// game's anim and how far into it, his arms put otherwise in a few. Sat, his
// legs as somebody's are in a chair this high (see sitIn), not a player's on
// a bench; a foot a little before the other.
const V = { shN: 152, shF: 152, abN: 34, abF: 34, elN: 16, elF: 16 };
const VB = { shN: 142, shF: 148, abN: 44, abF: 40, elN: 26, elF: 20 };
const FRAMES: [string, AnimName, number, Partial<Pose>?][] = [
	["sat", "planeRest", 0.3, { claspOut: 1.02, claspUp: -1.1 }],
	["satUp", "tableSit", 0.5],
	["satLean", "chairSit", 0],
	["satFold", "planeSleep", 0, { nod: 6 }],
	["satTalk", "tableSit", 0.5, { shN: 38, elN: 105, abN: 24 }],
	["satPhone", "planePhone", 0.25],
	["satClap", "sitClap", 0.3],
	["satClapOut", "sitClap", 0.36],
	["satFist", "sitFist", 0.38],
	["satHead", "sitLeanBack", 0.5],
	["rise1", "chairUp", 0.35],
	["rise2", "chairUp", 0.65],
	["up", "easy", 0],
	["upClap", "upClap", 0.3],
	["upClapOut", "upClap", 0.36],
	["cheer", "cheer", 0, V],
	["cheerOut", "cheer", 0, VB],
	["fist", "upFistPump", 0.3],
	["fistHigh", "upFistPump", 0.5],
	["upHead", "upHandsHead", 0.5],
	["armsOut", "upArmsOut", 0.75],
	["towel", "benchUpTowel", 0.4],
	["towelOut", "benchUpTowel", 0.6],
];
// How high his hips are sat in one of those chairs (feet off the floor: its
// seat 1.45 up, and what of him is under them).
const HIPS = 1.76;
// The builds (inches, pounds).
const BUILDS: [string, number, number][] = [
	["man", 70, 180],
	["big", 72, 245],
	["slim", 72, 165],
	["woman", 66, 135],
];

test.skipIf(!OUT)("the people courtside, posed", async () => {
	await loadMesh();
	const m = meshData()!;
	const fs = await importNode("node:fs");
	fs.mkdirSync(OUT!, { recursive: true });
	const street = m.street!;
	const all = m.streetFrom + street.n;
	const typical = bodyOf(undefined, undefined, MESH_BUILD);
	const write = (name: string, a: ArrayBufferView) =>
		fs.writeFileSync(
			`${OUT}/${name}`,
			new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
		);
	const builds: unknown[] = [];
	for (const [build, hgt, wt] of BUILDS) {
		const body = bodyOf(hgt, wt, MESH_BUILD);
		const pts = new Float32Array(FRAMES.length * all * 3);
		const poses: unknown[] = [];
		for (const [k, [name, anim, phase, arms]] of FRAMES.entries()) {
			const q = { ...poseAt(anim, phase), ...arms };
			// (Sat: his thighs as far down in front of him as puts his hips
			// that high, his feet flat under his knees.)
			if (name.startsWith("sat")) {
				let lo = 40;
				let hi = 95;
				for (let i = 0; i < 24; i++) {
					const h = (lo + hi) / 2;
					Object.assign(q, { hipN: h, hipF: h, kneeN: h + 8, kneeF: h - 1 });
					const at = poseBones(skeleton(body, q), body, typical)[0]!.fr.h.u;
					if (at > HIPS) {
						lo = h;
					} else {
						hi = h;
					}
				}
			}
			const sk = skeleton(body, q);
			const bones = poseBones(sk, body, typical);
			// (His own body and uniform, then all the clothes made as cloth.)
			for (const cloth of [false, true]) {
				const out = new Float32Array(all * 3);
				skinned(
					bones,
					body.H,
					out,
					new Float32Array(all * 3),
					undefined,
					1,
					true,
					"mid",
					new Float32Array(all * 3),
					cloth,
					cloth ? all : m.staffFrom,
				);
				const [a, b] = cloth ? [m.staffFrom, all] : [0, m.staffFrom];
				pts.set(out.subarray(a * 3, b * 3), (k * all + a) * 3);
			}
			poses.push({
				name,
				nod: (q as { nod?: number }).nod ?? 0,
				hands: [sk.armR, sk.armL].map((l) =>
					[l.end, l.tip ?? l.end].flatMap((v) => [v.f, v.s, v.u]),
				),
				bones: bones.map(({ fr }) =>
					[fr.h, fr.a, fr.f, fr.s].flatMap((v) => [v.f, v.s, v.u]),
				),
			});
		}
		write(`${build}.f32`, pts);
		builds.push({ build, H: body.H, poses });
	}
	const total = m.all.kind.length;
	const shown: Record<string, number[]> = {};
	for (const [k, c] of STAFF_CLOTHS.entries()) {
		shown[c] = Array.from(m.staff?.[k]?.shown ?? []);
	}
	for (const [i, top] of STREET_TOPS.entries()) {
		for (const [j, bottom] of STREET_BOTTOMS.entries()) {
			const f = streetIn(m, STREET_WEAR + i * STREET_BOTTOMS.length + j);
			shown[`${top} ${bottom}`] = Array.from(f?.shown ?? []);
		}
	}
	write("tris.u16", m.all.tris);
	write("kind.u8", m.all.kind);
	write("wear.u8", m.wear);
	write("face.i16", Int16Array.from(m.face));
	fs.writeFileSync(
		`${OUT}/people.json`,
		JSON.stringify({
			points: all,
			faces: total,
			staffFrom: m.staffFrom,
			bones: MESH_BONES,
			kinds: [...BODY_META.kinds, "handR", "handL"],
			garments: street.garments,
			shown,
			builds,
		}),
	);
});
