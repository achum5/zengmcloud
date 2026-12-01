// A TOOL, not a test: the mesh body in a spread of the game's poses,
// written out for tools/court3d-body/occluded.py to cast rays through - how
// much of the light each point of him really gets, for the card's own quick
// reckoning of it (meshOcclude.ts) to be set against. Skipped unless asked
// for: COURT3D_OCCLUDED_OUT=poses.json.
import { test } from "vitest";
import { BODY_META } from "./bodyMesh.meta.ts";
import { loadMesh, meshData, poseBones, skinned } from "./meshBody.ts";
import {
	CAPSULE_FLOATS,
	CAPSULES,
	capsulesOf,
	faceParts,
	PARTS,
	partsOf,
	placeCapsules,
} from "./meshOcclude.ts";
import {
	ANIMS,
	type AnimName,
	bodyOf,
	MESH_BUILD,
	poseAt,
	skeleton,
} from "./poses.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const OUT = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.COURT3D_OCCLUDED_OUT;

const POSES: [string, number][] = [
	["easy", 0],
	["ready", 0],
	["stance", 0.3],
	["guard", 0.5],
	["run", 0.1],
	["run", 0.35],
	["run", 0.6],
	["sprint", 0.2],
	["sprint", 0.7],
	["jog", 0.4],
	["dribble", 0.2],
	["dribble", 0.7],
	["dribbleIdle", 0.3],
	["walk", 0.3],
	["backpedal", 0.4],
	["slide", 0.5],
	["triple", 0.5],
	["hold", 0.5],
	["boxOut", 0.5],
	["screen", 0.5],
	["postUp", 0.5],
	["layup", 0.5],
	["layup", 0.8],
	["dunk", 0.6],
	["rebound", 0.5],
	["block", 0.6],
	["contest", 0.6],
	["pass", 0.5],
	["passOverhead", 0.5],
	["catch", 0.5],
	["hips", 0.5],
	["clap", 0.5],
	["crossed", 0.5],
	["sit", 0.5],
	["celebrate", 0.5],
	["closeout", 0.6],
	["floater", 0.6],
	["hook", 0.6],
	["stepBack", 0.6],
	["euroStep", 0.5],
];
const BUILDS: [number, number][] = [
	[78, 215],
	[73, 180],
	[84, 265],
];

test.skipIf(!OUT)("the mesh body posed, for rays", async () => {
	await loadMesh();
	const m = meshData()!;
	const caps = capsulesOf(m);
	const typical = bodyOf(undefined, undefined, MESH_BUILD);
	const out: unknown[] = [];
	for (const [k, [name, phase]] of POSES.entries()) {
		if (!(name in ANIMS)) {
			continue;
		}
		const anim = name as AnimName;
		const [hgt, wt] = BUILDS[k % BUILDS.length]!;
		const body = bodyOf(hgt, wt, MESH_BUILD);
		const sk = skeleton(body, poseAt(anim, phase));
		const bones = poseBones(sk, body, typical);
		const P = new Float32Array(m.n * 3);
		skinned(bones, body.H, P);
		const placed = new Float32Array(CAPSULES * CAPSULE_FLOATS);
		placeCapsules(caps, bones, body.H, body.headR, placed);
		out.push({
			anim,
			phase,
			H: body.H,
			headR: body.headR,
			head: [sk.head.f, sk.head.s, sk.head.u],
			handR: body.handR,
			hands: [sk.armR, sk.armL].map((l) => [
				l.end.f,
				l.end.s,
				l.end.u,
				...(l.tip ? [l.tip.f, l.tip.s, l.tip.u] : [l.end.f, l.end.s, l.end.u]),
			]),
			P: Array.from(
				P.subarray(0, m.nBare * 3),
				(x) => Math.round(x * 1e5) / 1e5,
			),
			caps: Array.from(placed),
		});
	}
	// The parts each point is of (of his shorts, if any face it is in is
	// theirs), and each face's.
	const mask = new Uint32Array(m.nBare);
	const faceBits: number[] = [];
	for (let t = 0; t < m.kind.length; t++) {
		faceBits.push(faceParts(m, m, t));
		for (let c = 0; c < 3; c++) {
			const i = m.tris[t * 3 + c]!;
			mask[i]! |= partsOf(m, i, m.kind[t]!);
		}
	}
	const fs = await importNode("node:fs");
	fs.writeFileSync(
		OUT!,
		JSON.stringify({
			bones: BODY_META.bones,
			parts: PARTS.map((p) => p.name),
			nBare: m.nBare,
			tris: Array.from(m.tris),
			mask: Array.from(mask),
			faceBits,
			shade: Array.from(m.shade.subarray(0, m.nBare * 2)),
			poses: out,
		}),
	);
});
