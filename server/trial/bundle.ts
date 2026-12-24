// node server/trial/bundle.ts: the trial's own programs, in build/trial, each a
// file Node runs as it is (they use the game's worker, as the server does).

import { readdir } from "node:fs/promises";
import { build } from "rolldown";
import { jsonUrlsDefine } from "../../tools/lib/jsonUrls.ts";
import { sportFunctions } from "../../tools/lib/rolldownPlugins/sportFunctions.ts";

const PROGRAMS = ["league", "room", "robots", "check"];

const there = new Set(await readdir("server/trial"));
await Promise.all(
	PROGRAMS.filter((name) => there.has(`${name}.ts`)).map((name) =>
		build({
			input: `server/trial/${name}.ts`,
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
				file: `build/trial/${name}.mjs`,
				format: "esm",
				codeSplitting: false,
			},
			logLevel: "warn",
		}),
	),
);
