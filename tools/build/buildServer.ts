import fs from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { gzip } from "node:zlib";
import { build } from "rolldown";
import { buildIdOf, type Build } from "../../server/builds.ts";
import {
	JSON_FILENAMES,
	jsonKeys,
	jsonUrlsDefine,
	type JsonHashes,
} from "../lib/jsonUrls.ts";
import { roomRules } from "../../server/rules.ts";
import type { Sport } from "../lib/getSport.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

// A LEAGUE'S OWN SERVER (server/), beside each deploy of the site: in one file,
// what a server already running takes in by itself (server/builds.ts); and what
// a new one is put on with (public/multiplayer_setup.py).

export const bundleForServer = async (
	input: string,
	sport: Sport,
	jsonHashes: JsonHashes = {},
	define: Record<string, string> = {},
) => {
	const { output } = await build({
		input,
		platform: "node",
		transform: {
			define: {
				__NODE_ENV: JSON.stringify("production"),
				__SPORT: JSON.stringify(sport),
				...jsonUrlsDefine(jsonHashes),
				...define,
			},
		},
		plugins: [sportFunctions("production", sport)],
		output: { format: "esm", minify: true, codeSplitting: false },
		logLevel: "warn",
		write: false,
	});
	return output[0].code;
};

export const buildServer = async (
	sport: Sport,
	jsonHashes: JsonHashes,
	site = "build",
) => {
	const rules = await roomRules();
	const code = await bundleForServer("server/index.ts", sport, jsonHashes, {
		__ROOM_RULES: JSON.stringify(rules),
		__GUARD: JSON.stringify(await bundleForServer("server/guard.ts", sport)),
	});
	const latest: Build = {
		id: buildIdOf(code),
		sport,
		data: jsonKeys.flatMap((key) =>
			jsonHashes[key] === undefined
				? []
				: [`${JSON_FILENAMES[key]}-${jsonHashes[key]}.json`],
		),
	};
	const dir = path.join(site, "league-server");
	await fs.mkdir(dir, { recursive: true });
	for (const [name, contents] of Object.entries({
		[`${latest.id}.mjs.gz`]: await promisify(gzip)(code),
		"latest.json": JSON.stringify(latest),
		"start.mjs": await bundleForServer("server/start.ts", sport),
		"firestore.rules": rules,
	})) {
		await fs.writeFile(path.join(dir, name), contents);
	}
	return code;
};
