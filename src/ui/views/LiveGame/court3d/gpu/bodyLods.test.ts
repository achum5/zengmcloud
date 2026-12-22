// HIS COARSER BODIES, KEPT AS THIS CODE MAKES THEM (see men.ts
// coarserWith): bodyLods.data.ts made again from the mesh as it is baked,
// and held to it. Where it fails, the mesh or the making of them has
// changed - make them again:
//
//   BAKE_LODS=1 npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/gpu/bodyLods.test.ts
import { expect, test } from "vitest";
import { BODY_LODS } from "../bodyLods.data.ts";
import {
	loadMesh,
	meshData,
	STREET_LOD_WEARS,
	STREET_WEAR,
} from "../meshBody.ts";
import { STREET_LODS, streetPair } from "../streetLods.ts";
import { coarserMadeHere } from "./men.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const bake = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.BAKE_LODS;
const OUT = "src/ui/views/LiveGame/court3d/bodyLods.data.ts";

const b64 = (a: ArrayBufferView) => {
	const b = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
	let s = "";
	for (let i = 0; i < b.length; i += 0x8000) {
		s += String.fromCharCode(...b.subarray(i, i + 0x8000));
	}
	return btoa(s);
};

const packed = ({
	wear,
	key,
	made: lods,
}: ReturnType<typeof coarserMadeHere>[number]) => {
	const faces = lods.reduce((s, l) => s + l.kind.length, 0);
	const wide = lods.some((l) => l.tris.some((v) => v > 0xffff));
	const tris = wide ? new Uint32Array(faces * 3) : new Uint16Array(faces * 3);
	const kind = new Uint8Array(faces);
	let at = 0;
	for (const l of lods) {
		tris.set(l.tris, at * 3);
		kind.set(l.kind, at);
		at += l.kind.length;
	}
	return {
		wear,
		key,
		counts: lods.map((l) => l.kind.length),
		wide,
		tris: b64(tris),
		kind: b64(kind),
	};
};

test("his coarser bodies, kept as they are made", async () => {
	await loadMesh();
	const m = meshData()!;
	const made = coarserMadeHere(m);
	// (His uniform's at least, and out of it.)
	expect(made.length).toBeGreaterThanOrEqual(2);
	const kept = made.map(packed);
	if (bake) {
		const fs = await importNode("node:fs");
		const head = fs
			.readFileSync(OUT, "utf8")
			.split("export const BODY_LODS")[0];
		fs.writeFileSync(
			OUT,
			`${head}export const BODY_LODS: readonly {
	wear: number;
	key: string;
	counts: readonly number[];
	wide: boolean;
	tris: string;
	kind: string;
}[] = ${JSON.stringify(kept, null, "\t")};
`,
		);
		return;
	}
	expect(BODY_LODS.map((l) => [l.wear, l.key])).toEqual(
		kept.map((l) => [l.wear, l.key]),
	);
	for (const [i, l] of kept.entries()) {
		expect(BODY_LODS[i]).toEqual(l);
	}
	// (And a game's are those, to the face.)
	const game = coarserMadeHere(m, true);
	expect(game.map((g) => g.key)).toEqual(made.map((g) => g.key));
	for (const [i, g] of game.entries()) {
		expect(g.made).toEqual(made[i]!.made);
	}
});

// (In the street clothes most are in: a file each - see streetLods.ts.)
test.each(STREET_LOD_WEARS)(
	"his coarser bodies in street clothes, kept as they are made: %i",
	async (wear) => {
		await loadMesh();
		const m = meshData()!;
		const pair = streetPair(wear - STREET_WEAR);
		const kept = packed(coarserMadeHere(m, false, [wear])[0]!);
		if (bake) {
			const fs = await importNode("node:fs");
			const out = OUT.replace("bodyLods", `streetLods/${pair}`);
			const head = fs.readFileSync(out, "utf8").split("export const LODS")[0];
			fs.writeFileSync(
				out,
				`${head}export const LODS = ${JSON.stringify(kept, null, "\t")};\n`,
			);
			return;
		}
		expect((await STREET_LODS[pair]!()).LODS).toEqual(kept);
	},
);
