// HIS COARSER BODIES IN THIS UNIFORM, KEPT AS THE MESH IS (see
// court3d/gpu/bodyLods.test.ts). Where it fails, the mesh or his uniform has
// changed, and every phone would make them again itself:
//
//   node tools/court3d-body/lods.ts football
import { expect, test } from "vitest";
import { lodsKept, streetLodsKept } from "../court3d/gpu/keptLods.ts";
import { loadMesh, meshData, STREET_LOD_WEARS } from "../court3d/meshBody.ts";

test("every coarser body worn in a game of football is kept", async () => {
	await loadMesh();
	const m = meshData()!;
	expect(m.lods.length).toBeGreaterThanOrEqual(4);
	expect(lodsKept(m)).toBe(true);
}, 60_000);

// (The chain crew's, a man hurt's: kept for every sport, once - see
// court3d/streetLods.ts.)
test("those in clothes of their own are the court's", async () => {
	await loadMesh();
	expect(await streetLodsKept(meshData()!)).toEqual(
		STREET_LOD_WEARS.map(() => true),
	);
}, 60_000);
