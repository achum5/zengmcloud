import fs from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

// THE PLAYERS' COARSER BODIES KEPT AS THE MESH IS NOW (bodyLods.data.ts, see
// gpu/men.ts coarserWith). They are made from the body, his uniform and
// everybody else's clothes as baked - by whichever of the tools here ran last
// - and kept by what they were made from: once any of that changes they are
// of no use, and every device makes them again itself, seconds of a phone's
// thread before its first 3D picture (12-22: a uniform baked on its own, and
// a highlight came up 2 s later). So every build has this look at them, and
// make them again where they are not the mesh's (see build.ts); the tools
// here run it last.
//
//   node tools/court3d-body/lods.ts
const ROOT = path.join(import.meta.dirname, "../..");
const COURT = path.join(ROOT, "src/ui/views/LiveGame/court3d");
const OUT = path.join(COURT, "bodyLods.data.ts");

// (The game's own code, not this project's to check: see tsconfig.node.json.)
const load = (name: string) =>
	import(pathToFileURL(path.join(COURT, name)).href);

// (A row of them, as the files have it.)
const rowOf = (row: Record<string, unknown>, tabs: string) =>
	`{\n${Object.entries(row)
		.map(
			([k, v]) =>
				`${tabs}\t${k}: ${Array.isArray(v) ? `[${v.join(", ")}]` : JSON.stringify(v)},\n`,
		)
		.join("")}${tabs}}`;
const rewrite = async (file: string, mark: string, rows: string) => {
	const was = await fs.readFile(file, "utf8");
	const at = was.indexOf(mark);
	if (at < 0) {
		throw new Error(`${file} is not as this tool writes it`);
	}
	await fs.writeFile(file, `${was.slice(0, at)}${mark}${rows};\n`);
};

// Whether they had to be made again.
export const keepBodyLods = async (): Promise<boolean> => {
	const { loadMesh, meshData, STREET_LOD_WEARS } = await load("meshBody.ts");
	const { lodsKept, lodsToKeep, streetLodsKept, streetPairOf } =
		await load("gpu/keptLods.ts");
	await loadMesh();
	const mesh = meshData();
	let again = false;
	if (!lodsKept(mesh)) {
		const rows = (lodsToKeep(mesh) as Record<string, unknown>[]).map(
			(row) => `\t${rowOf(row, "\t")},\n`,
		);
		await rewrite(OUT, "}[] = ", `[\n${rows.join("")}]`);
		again = true;
	}
	// (And in the street clothes most are in, a file each.)
	for (const [i, kept] of (await streetLodsKept(mesh)).entries()) {
		if (!kept) {
			const wear = STREET_LOD_WEARS[i];
			const [row] = lodsToKeep(mesh, [wear]);
			await rewrite(
				path.join(COURT, `streetLods/${streetPairOf(wear)}.data.ts`),
				"export const LODS = ",
				rowOf(row, ""),
			);
			again = true;
		}
	}
	return again;
};

if (import.meta.main ?? process.argv[1] === import.meta.filename) {
	console.log(
		(await keepBodyLods())
			? "coarser bodies: made again"
			: "coarser bodies: as the mesh is",
	);
}
