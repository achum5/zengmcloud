// node server/build.ts: the server as Cloud Run takes it, in build/server - one
// file, the game's data files and a Dockerfile.

import { cp, mkdir, rm, writeFile } from "node:fs/promises";
import { build } from "rolldown";
import { jsonUrlsDefine, JSON_FILENAMES } from "../tools/lib/jsonUrls.ts";
import { sportFunctions } from "../tools/lib/rolldownPlugins/sportFunctions.ts";

const OUT = "build/server";
await rm(OUT, { recursive: true, force: true });
await mkdir(`${OUT}/data`, { recursive: true });

await build({
	input: "server/index.ts",
	platform: "node",
	transform: {
		define: {
			__NODE_ENV: JSON.stringify("production"),
			__SPORT: JSON.stringify("basketball"),
			...jsonUrlsDefine(),
		},
	},
	plugins: [sportFunctions("production", "basketball")],
	output: {
		file: `${OUT}/server.mjs`,
		format: "esm",
		minify: true,
		codeSplitting: false,
	},
	logLevel: "warn",
});

for (const name of Object.values(JSON_FILENAMES)) {
	const source = name.startsWith("real-") ? `${name}.basketball` : name;
	await cp(`data/${source}.json`, `${OUT}/data/${name}.json`);
}
await writeFile(
	`${OUT}/Dockerfile`,
	`FROM node:24-slim
WORKDIR /app
COPY . .
ENV NODE_ENV=production GAME_DATA_DIR=/app/data NODE_COMPILE_CACHE=/app/cache
CMD ["node", "--max-old-space-size=1536", "server.mjs"]
`,
);
