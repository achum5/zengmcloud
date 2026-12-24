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

const PROGRAMS = ["league", "room", "robots", "commissioner", "check", "file"];

// (The game's export asks its worker for things. There is no page here, and
// what it asks for has been seen to.)
const noPage = {
	name: "no-page",
	load: (id: string) =>
		id.endsWith("/src/ui/util/toWorker.ts")
			? "export const toWorker = async () => undefined;"
			: undefined,
};

// (The game's data files are the server's, which server/build.ts has made.)
const data = await readdir("build/server/data");
const hashes = Object.fromEntries(
	jsonKeys.map((key) => {
		const named = new RegExp(`^${JSON_FILENAMES[key]}-([0-9a-f]+)\\.json$`);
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
			plugins: [noPage, sportFunctions("production", "basketball")],
			output: {
				file: `build/trial/${name}.mjs`,
				format: "esm",
				codeSplitting: false,
			},
			logLevel: "warn",
		}),
	),
);
