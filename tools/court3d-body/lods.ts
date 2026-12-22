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

// Whether they had to be made again.
export const keepBodyLods = async (): Promise<boolean> => {
	const { loadMesh, meshData } = await load("meshBody.ts");
	const { lodsKept, lodsToKeep } = await load("gpu/keptLods.ts");
	await loadMesh();
	const mesh = meshData();
	if (lodsKept(mesh)) {
		return false;
	}
	const MARK = "}[] = ";
	const was = await fs.readFile(OUT, "utf8");
	const at = was.indexOf(MARK);
	if (at < 0) {
		throw new Error(`${OUT} is not as this tool writes it`);
	}
	const rows = (lodsToKeep(mesh) as Record<string, unknown>[]).map(
		(row) =>
			`\t{\n${Object.entries(row)
				.map(
					([k, v]) =>
						`\t\t${k}: ${Array.isArray(v) ? `[${v.join(", ")}]` : JSON.stringify(v)},\n`,
				)
				.join("")}\t},\n`,
	);
	await fs.writeFile(OUT, `${was.slice(0, at)}${MARK}[\n${rows.join("")}];\n`);
	return true;
};

if (import.meta.main ?? process.argv[1] === import.meta.filename) {
	console.log(
		(await keepBodyLods())
			? "bodyLods.data.ts: made again"
			: "bodyLods.data.ts: as the mesh is",
	);
}
