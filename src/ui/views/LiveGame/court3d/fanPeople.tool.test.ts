// A TOOL, not a test: the players' body - built in Blender, and what is
// made as cloth to go on it (his jersey, a T-shirt, an official's and a
// coach's clothes) - posed as the fans in the stands are (sat, up with his
// arms high, waving, clapping, stood), a few builds of him, written out for
// tools/court3d-arena/fans.py to dress and render as the crowd's pictures
// (see bowlFans.ts). Skipped unless asked for: COURT3D_FANS_OUT=fans.json.
import { test } from "vitest";
import { BODY_META } from "./bodyMesh.meta.ts";
import {
	loadMesh,
	MESH_BONES,
	meshData,
	poseBones,
	skinned,
} from "./meshBody.ts";
import {
	ANIMS,
	type AnimName,
	bodyOf,
	MESH_BUILD,
	type Pose,
	poseAt,
	skeleton,
} from "./poses.ts";
import { STAFF_CLOTHS } from "./staffWear.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const OUT = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.COURT3D_FANS_OUT;

// Each pose: its name for fans.py, the game's anim and how far into it
// (and, for a few, his arms put otherwise - up in a wide V, as the painted
// fans wave them).
const V = { shN: 152, shF: 152, abN: 34, abF: 34, elN: 16, elF: 16 };
const VB = { shN: 142, shF: 148, abN: 44, abF: 40, elN: 26, elF: 20 };
const POSES: [string, AnimName, number, Partial<Pose>?][] = [
	["sat", "tableSit", 0],
	["satLean", "tableSit", 0.5],
	["satFist", "sitFist", 0.38],
	["satHead", "sitLeanBack", 0.5],
	["clap", "sitClap", 0.3],
	["clapOpen", "sitClap", 0.36],
	["up", "cheer", 0],
	["upOut", "upArmsOut", 0.75],
	["upFist", "upFistPump", 0.5],
	["wave", "upWave", 0.5],
	["waveB", "upWave", 0.62],
	["towel", "benchUpTowel", 0.5],
	["still", "easy", 0],
	["stillHead", "upHandsHead", 0.5],
	["stillClap", "upClap", 0.3],
	["phone", "standPhone", 0.5],
	["satPhone", "planePhone", 0.25],
	["upV", "cheer", 0, V],
	["upVB", "cheer", 0, VB],
];
// The builds (inches, pounds): a man, a big man, a slight one, a boy.
const BUILDS: [string, number, number][] = [
	["man", 70, 185],
	["big", 71, 250],
	["slight", 66, 140],
	["kid", 54, 80],
];

const r5 = (x: number) => Math.round(x * 1e4) / 1e4;

test.skipIf(!OUT)("the fans' bodies, posed", async () => {
	await loadMesh();
	const m = meshData()!;
	const typical = bodyOf(undefined, undefined, MESH_BUILD);
	const out: unknown[] = [];
	for (const [build, hgt, wt] of BUILDS) {
		const body = bodyOf(hgt, wt, MESH_BUILD);
		for (const [name, anim, phase, arms] of POSES) {
			if (!(anim in ANIMS)) {
				continue;
			}
			const q = { ...poseAt(anim, phase), ...arms };
			const sk = skeleton(body, q);
			const bones = poseBones(sk, body, typical);
			// His uniform's points as he wears it (and the T-shirt), and an
			// official's or a coach's clothes' as they are worn.
			const kit = new Float32Array(m.n * 3);
			skinned(
				bones,
				body.H,
				kit,
				new Float32Array(m.n * 3),
				undefined,
				1,
				true,
				"mid",
				new Float32Array(m.n * 3),
				false,
				m.staffFrom,
			);
			const cloth = new Float32Array(m.n * 3);
			skinned(
				bones,
				body.H,
				cloth,
				new Float32Array(m.n * 3),
				undefined,
				1,
				true,
				"mid",
				new Float32Array(m.n * 3),
				true,
				m.n,
			);
			out.push({
				build,
				name,
				anim,
				phase,
				H: body.H,
				headR: body.headR,
				nod: (q as { nod?: number }).nod ?? 0,
				head: [sk.head.f, sk.head.s, sk.head.u].map(r5),
				chest: [sk.chest.f, sk.chest.s, sk.chest.u].map(r5),
				hands: [sk.armR, sk.armL].map((l) =>
					[l.end, l.tip ?? l.end].flatMap((v) => [v.f, v.s, v.u].map(r5)),
				),
				bones: bones.map(({ fr }) =>
					[fr.h, fr.a, fr.f, fr.s].flatMap((v) => [v.f, v.s, v.u].map(r5)),
				),
				kit: Array.from(kit.subarray(0, m.staffFrom * 3), r5),
				cloth: Array.from(cloth.subarray(m.staffFrom * 3, m.n * 3), r5),
			});
		}
	}
	const fs = await importNode("node:fs");
	fs.writeFileSync(
		OUT!,
		JSON.stringify({
			bones: MESH_BONES,
			kinds: [...BODY_META.kinds, "handR", "handL"],
			n: m.n,
			nBare: m.nBare,
			teeFrom: m.teeFrom,
			staffFrom: m.staffFrom,
			shoeFrom: m.shoeFrom,
			tris: Array.from(m.all.tris),
			kind: Array.from(m.all.kind),
			wear: Array.from(m.wear),
			face: Array.from(m.face),
			staff: STAFF_CLOTHS.map((c, k) => ({
				cloth: c,
				shown: Array.from(m.staff?.[k]?.shown ?? []),
			})),
			poses: out,
		}),
	);
});
