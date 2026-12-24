// node server/trial/bundle.ts: the trial's own programs, in build/trial, each a
// file Node runs as it is (they use the game's worker, as the server does).

import { readdir } from "node:fs/promises";
import { build } from "rolldown";
import {
	JSON_FILENAMES,
	jsonKeys,
	jsonUrlsDefine,
} from "../../tools/lib/jsonUrls.ts";
import { sportFunctions } from "../../tools/lib/rolldownPlugins/sportFunctions.ts";

const PROGRAMS = [
	"league",
	"room",
	"robots",
	"commissioner",
	"offseason",
	"draft",
	"check",
	"attack",
];

// (The game's data files are the server's, which server/build.ts has made.)
const data = await readdir("build/server/site/gen");
const hashes = Object.fromEntries(
	jsonKeys.map((key) => {
		const named = new RegExp(
			String.raw`^${JSON_FILENAMES[key]}-([\da-f]+)\.json$`,
		);
		return [key, data.map((name) => named.exec(name)?.[1]).find(Boolean)];
	}),
);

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
					...jsonUrlsDefine(hashes),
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
