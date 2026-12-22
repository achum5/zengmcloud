// HIS COARSER BODIES, KEPT AS THIS CODE MAKES THEM (see men.ts
// coarserWith): bodyLods.data.ts made again from the mesh as it is baked,
// and held to it. Where it fails, the mesh or the making of them has
// changed - make them again (every build does, see there):
//
//   node tools/court3d-body/lods.ts
import { expect, test } from "vitest";
import { BODY_LODS } from "../bodyLods.data.ts";
import { loadMesh, meshData } from "../meshBody.ts";
import { lodsKept, lodsToKeep } from "./keptLods.ts";
import { coarserMadeHere } from "./men.ts";

// (Every fold of every outfit: seconds, more on a busy machine.)
test(
	"his coarser bodies, kept as they are made",
	{ timeout: 60_000 },
	async () => {
		await loadMesh();
		const m = meshData()!;
		const made = coarserMadeHere(m);
		// (His uniform's at least, and out of it.)
		expect(made.length).toBeGreaterThanOrEqual(2);
		expect(BODY_LODS.map((l) => [l.wear, l.key])).toEqual(
			made.map((l) => [l.wear, l.key]),
		);
		for (const [i, l] of lodsToKeep(m).entries()) {
			expect(BODY_LODS[i]).toEqual(l);
		}
		// (And a game's are those, to the face.)
		const game = coarserMadeHere(m, true);
		expect(game.map((g) => g.key)).toEqual(made.map((g) => g.key));
		for (const [i, g] of game.entries()) {
			expect(g.made).toEqual(made[i]!.made);
		}
	},
);

test("told when they are another mesh's", async () => {
	await loadMesh();
	const m = meshData()!;
	expect(lodsKept(m)).toBe(true);
	expect(lodsKept({ ...m, lods: m.lods.filter((l) => l.wear !== 1) })).toBe(
		false,
	);
});
