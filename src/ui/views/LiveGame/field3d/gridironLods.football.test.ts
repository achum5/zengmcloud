// HIS COARSER BODIES IN THIS UNIFORM, KEPT AS THE MESH IS (see
// court3d/gpu/bodyLods.test.ts). Where it fails, the mesh or his uniform has
// changed, and every phone would make them again itself:
//
//   node tools/court3d-body/lods.ts football
import { expect, test } from "vitest";
import { lodsKept } from "../court3d/gpu/keptLods.ts";
import { loadMesh, meshData } from "../court3d/meshBody.ts";

test("every coarser body worn in a game of football is kept", async () => {
	await loadMesh();
	const m = meshData()!;
	expect(m.lods.length).toBeGreaterThanOrEqual(5);
	expect(lodsKept(m)).toBe(true);
}, 60_000);
