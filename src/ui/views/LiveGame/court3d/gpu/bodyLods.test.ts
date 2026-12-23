// HIS COARSER BODIES, KEPT AS THIS CODE MAKES THEM (see men.ts
// coarserWith): bodyLods.data.ts made again from the mesh as it is baked,
// and held to it. Where it fails, the mesh or the making of them has
// changed - make them again (every build does, see there):
//
//   node tools/court3d-body/lods.ts
import { expect, test } from "vitest";
import { BODY_LODS } from "../bodyLods.data.ts";
import {
	loadMesh,
	meshData,
	STREET_LOD_WEARS,
	STREET_WEAR,
} from "../meshBody.ts";
import {
	STREET_BOTTOMS,
	STREET_GARB,
	STREET_INNER,
	STREET_TOPS,
} from "../streetWear.ts";
import {
	asKept,
	lodsKept,
	lodsMade,
	lodsToKeep,
	streetLodsKept,
	streetLodsOf,
} from "./keptLods.ts";
import { coarserMadeHere, restOf } from "./men.ts";

// (Every fold of every outfit: seconds, more on a busy machine.)
test(
	"his coarser bodies, kept as they are made",
	{ timeout: 60_000 },
	async () => {
		await loadMesh();
		const m = meshData()!;
		const made = lodsMade(m);
		// (His uniform's at least, and out of it.)
		expect(made.length).toBeGreaterThanOrEqual(2);
		expect(BODY_LODS.map((l) => [l.wear, l.key])).toEqual(
			made.map((l) => [l.wear, l.key]),
		);
		for (const [i, l] of made.entries()) {
			expect(BODY_LODS[i]).toEqual(asKept(l));
			// (And no face of them between two points: nothing to see, and the
			// card is sent it all the same.)
			for (const { tris } of l.made) {
				for (let t = 0; t < tris.length; t += 3) {
					expect(new Set(tris.slice(t, t + 3)).size).toBe(3);
				}
			}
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
	expect(await streetLodsKept(m)).toEqual(STREET_LOD_WEARS.map(() => true));
});

// (In the street clothes most are in: a file each - see streetLods.ts.)
test.each(STREET_LOD_WEARS)(
	"his coarser bodies in street clothes, kept as they are made: %i",
	{ timeout: 60_000 },
	async (wear) => {
		await loadMesh();
		const [made] = lodsToKeep(meshData()!, [wear]);
		expect((await streetLodsOf(wear)).LODS).toEqual(made);
	},
);

// (Down his middle, front on, in each: the jacket closed over his shirt in
// blocks as he got smaller, its points between let go - 2026-12-22.)
test("his jean jacket hangs open however small he is", async () => {
	await loadMesh();
	const m = meshData()!;
	const wear =
		STREET_WEAR + STREET_TOPS.indexOf("denim") * STREET_BOTTOMS.length;
	const P = restOf(m);
	const [{ made }] = lodsMade(m, [wear]) as [
		ReturnType<typeof lodsMade>[number],
	];
	expect(made.length).toBeGreaterThan(2);
	// (Not the last two: no man himself is drawn with them - men.ts COARSER.)
	for (const [k, { tris }] of made.slice(0, -2).entries()) {
		let closed = 0;
		for (let z = 0.54; z < 0.7; z += 0.01) {
			// (The frontmost of the jacket there, and the paint number on it.)
			let front = -Infinity;
			let paint = 0;
			for (let t = 0; t < tris.length; t += 3) {
				const f = [tris[t]!, tris[t + 1]!, tris[t + 2]!];
				if (m.face[f[0]! * 4]! >> 3 !== STREET_GARB.denim) {
					continue;
				}
				const [y0, y1, y2] = f.map((p) => P[p * 3 + 1]!) as [
					number,
					number,
					number,
				];
				const [z0, z1, z2] = f.map((p) => P[p * 3 + 2]! - z) as [
					number,
					number,
					number,
				];
				const all = [y1 * z2 - y2 * z1, y2 * z0 - y0 * z2, y0 * z1 - y1 * z0];
				const sum = all[0]! + all[1]! + all[2]!;
				const w = all.map((x) => x / sum);
				if (!w.every((x) => x >= 0)) {
					continue;
				}
				const at = (of: (p: number) => number) =>
					f.reduce((s, p, i) => s + w[i]! * of(p), 0);
				const x = at((p) => P[p * 3]!);
				if (x > front) {
					front = x;
					paint = at((p) => m.face[p * 4 + 3]! / 1e5);
				}
			}
			expect(front, `${k} at ${z.toFixed(2)}`).toBeGreaterThan(0);
			closed += paint < STREET_INNER.at ? 0 : 1;
		}
		// (Of 16: a point of it across his middle, no more.)
		expect(closed, `${k}`).toBeLessThan(2);
	}
});
