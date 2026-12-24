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
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

// A LEAGUE'S OWN SERVER (server/), in one file: what a server already running
// takes in from the site by itself after each deploy (server/builds.ts).

export const bundleForServer = async (
	input: string,
	jsonHashes: JsonHashes,
) => {
	const { output } = await build({
		input,
		platform: "node",
		transform: {
			define: {
				__NODE_ENV: JSON.stringify("production"),
				__SPORT: JSON.stringify("basketball"),
				...jsonUrlsDefine(jsonHashes),
			},
		},
		plugins: [sportFunctions("production", "basketball")],
		output: { format: "esm", minify: true, codeSplitting: false },
		logLevel: "warn",
		write: false,
	});
	return output[0].code;
};

export const serverBuild = async (jsonHashes: JsonHashes) => {
	const code = await bundleForServer("server/index.ts", jsonHashes);
	const about: Build = {
		id: buildIdOf(code),
		data: jsonKeys.flatMap((key) =>
			jsonHashes[key] === undefined
				? []
				: [`${JSON_FILENAMES[key]}-${jsonHashes[key]}.json`],
		),
	};
	return { code, about };
};

export const buildServer = async (jsonHashes: JsonHashes) => {
	const { code, about } = await serverBuild(jsonHashes);
	const dir = path.join("build", "league-server");
	await fs.mkdir(dir, { recursive: true });
	await fs.writeFile(
		path.join(dir, `${about.id}.mjs.gz`),
		await promisify(gzip)(code),
	);
	await fs.writeFile(path.join(dir, "latest.json"), JSON.stringify(about));
};
