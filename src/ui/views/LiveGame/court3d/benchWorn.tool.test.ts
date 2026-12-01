// A TOOL, not a test: the mesh body's shoulders and chest - the typical
// man's, stood easy, his uniform on - written out for
// tools/court3d-arena/held.py to hang a towel round his neck over (see
// benchHeld.ts wornBy): in the frame the towel goes on him in, from the
// middle of his shoulders, square to his chest. Skipped unless asked for:
// COURT3D_TORSO_OUT=torso.json.
import { test } from "vitest";
import { loadMesh, meshData, poseBones, skinned } from "./meshBody.ts";
import { bodyOf, MESH_BUILD, poseAt, skeleton } from "./poses.ts";
import { chestFrame } from "./benchHeld.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const OUT = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.COURT3D_TORSO_OUT;

// (Down to his waist, and none of his arms below his shoulders: feet, in
// the frame.)
const DOWN_TO = -1.7;
const ARMS_OUT = 0.72;

test.skipIf(!OUT)(
	"the body's shoulders, for the towel round his neck",
	async () => {
		await loadMesh();
		const m = meshData()!;
		const body = bodyOf(undefined, undefined, MESH_BUILD);
		const sk = skeleton(body, poseAt("easy", 0));
		const out = new Float32Array(m.n * 3);
		skinned(
			poseBones(sk, body, body),
			body.H,
			out,
			undefined,
			undefined,
			undefined,
			true,
		);
		const fr = chestFrame(sk);
		const at = (x: number, y: number, z: number) => {
			const d = { f: x - fr.o.f, s: y - fr.o.s, u: z - fr.o.u };
			return [
				d.f * fr.f.f + d.s * fr.f.s + d.u * fr.f.u,
				d.f * fr.s.f + d.s * fr.s.s + d.u * fr.s.u,
				d.f * fr.u.f + d.s * fr.u.s + d.u * fr.u.u,
			] as const;
		};
		const P: number[] = [];
		const keep = new Map<number, number>();
		const tris: number[] = [];
		const T = m.all.tris;
		const ok = (i: number) => {
			const [, s, u] = at(out[i * 3]!, out[i * 3 + 1]!, out[i * 3 + 2]!);
			return u > DOWN_TO && (Math.abs(s) < ARMS_OUT || u > 0);
		};
		for (let k = 0; k < T.length; k += 3) {
			const t = [T[k]!, T[k + 1]!, T[k + 2]!];
			if (!t.every(ok)) {
				continue;
			}
			for (const i of t) {
				if (!keep.has(i)) {
					keep.set(i, P.length / 3);
					P.push(
						...at(out[i * 3]!, out[i * 3 + 1]!, out[i * 3 + 2]!).map(
							(x) => +x.toFixed(4),
						),
					);
				}
				tris.push(keep.get(i)!);
			}
		}
		const h = at(sk.head.f, sk.head.s, sk.head.u);
		const fs = await importNode("node:fs");
		fs.writeFileSync(
			OUT,
			JSON.stringify({
				H: body.H,
				shoulderW: body.shoulderW,
				headR: body.headR,
				head: h,
				P,
				tris,
			}),
		);
		console.log("wrote", OUT, P.length / 3, "points", tris.length / 3, "faces");
	},
);
