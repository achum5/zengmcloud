// node server/build.ts [SPORT]: what a server is made of, in build/server - the
// part of a deploy of the game's site it is put on with and takes its updates
// from (site), and this build of it by itself, to run here (server.mjs).

import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { hashedJson } from "../tools/build/buildJs.ts";
import { buildServer } from "../tools/build/buildServer.ts";
import type { Sport } from "../tools/lib/getSport.ts";
import {
	JSON_FILENAMES,
	jsonKeys,
	type JsonHashes,
} from "../tools/lib/jsonUrls.ts";

const sport = (process.argv[2] ?? "basketball") as Sport;
const OUT = "build/server";
await rm(OUT, { recursive: true, force: true });
await mkdir(`${OUT}/site/gen`, { recursive: true });

const hashes: JsonHashes = {};
for (const key of jsonKeys) {
	const name = JSON_FILENAMES[key];
	const source = `data/${name.startsWith("real-") ? `${name}.${sport}` : name}.json`;
	// (Not every sport has them all.)
	if (!existsSync(source)) {
		continue;
	}
	const { compressed, hash } = hashedJson(await readFile(source, "utf8"));
	hashes[key] = hash;
	await writeFile(`${OUT}/site/gen/${name}-${hash}.json`, compressed);
}
const code = await buildServer(sport, hashes, `${OUT}/site`);
await writeFile(`${OUT}/server.mjs`, code);
