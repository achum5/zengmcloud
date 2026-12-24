// node server/build.ts: the server as Cloud Run takes it, in build/server - what
// starts it, this build of it, the game's data files and a Dockerfile.

import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { hashedJson } from "../tools/build/buildJs.ts";
import { bundleForServer, serverBuild } from "../tools/build/buildServer.ts";
import {
	JSON_FILENAMES,
	jsonKeys,
	type JsonHashes,
} from "../tools/lib/jsonUrls.ts";

const OUT = "build/server";
await rm(OUT, { recursive: true, force: true });
await mkdir(`${OUT}/data`, { recursive: true });

const hashes: JsonHashes = {};
for (const key of jsonKeys) {
	const name = JSON_FILENAMES[key];
	const source = name.startsWith("real-") ? `${name}.basketball` : name;
	const { compressed, hash } = hashedJson(
		await readFile(`data/${source}.json`, "utf8"),
	);
	hashes[key] = hash;
	await writeFile(`${OUT}/data/${name}-${hash}.json`, compressed);
}
const { code, about } = await serverBuild(hashes);
await writeFile(`${OUT}/server.mjs`, code);
await writeFile(`${OUT}/build.json`, JSON.stringify(about));
await writeFile(
	`${OUT}/start.mjs`,
	await bundleForServer("server/start.ts", {}),
);
await writeFile(
	`${OUT}/Dockerfile`,
	`FROM node:24-slim
WORKDIR /app
COPY . .
ENV NODE_ENV=production GAME_DATA_DIR=/app/data NODE_COMPILE_CACHE=/app/cache
CMD ["node", "--max-old-space-size=1536", "start.mjs"]
`,
);
