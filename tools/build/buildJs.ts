import fs from "node:fs/promises";
import path from "node:path";
import { Worker } from "node:worker_threads";
import { fileHash } from "./fileHash.ts";
import { replace } from "./replace.ts";
import { bundleNames, FOLDER } from "../lib/rolldownConfig.ts";
import type { Sport } from "../lib/getSport.ts";
import { JSON_FILENAMES, jsonKeys, type JsonHashes } from "../lib/jsonUrls.ts";

export const hashedJson = (string: string) => {
	const compressed = JSON.stringify(JSON.parse(string));
	return { compressed, hash: fileHash(compressed) };
};

// Minify the JSON files and add a hash to their filenames. This needs to happen before bundling the JS, because the hashed URLs are inserted into the bundle by rolldown.
const hashJsonFiles = async () => {
	const jsonHashes: JsonHashes = {};
	for (const key of jsonKeys) {
		const filePath = path.join("build", FOLDER, `${JSON_FILENAMES[key]}.json`);
		let string;
		try {
			string = await fs.readFile(filePath, "utf8");
		} catch (error) {
			// File doesn't exist in this sport
			if (error.code === "ENOENT") {
				continue;
			}
			throw error;
		}

		const { compressed, hash } = hashedJson(string);
		const newFilename = filePath.replace(".json", `-${hash}.json`);
		await fs.rm(filePath);
		await fs.writeFile(newFilename, compressed);

		jsonHashes[key] = hash;
	}

	return jsonHashes;
};

export const buildJs = async (sport: Sport, versionNumber: string) => {
	const jsonHashes = await hashJsonFiles();

	// What the page wants as it opens: its own files and the league worker's.
	// (The 3D game's workers are only wanted once a 3D game is on.)
	const filenames = {
		ui: [] as string[],
		worker: [] as string[],
	};

	const promises: Promise<void>[] = [];
	for (const name of bundleNames(sport)) {
		promises.push(
			new Promise((resolve) => {
				const worker = new Worker(
					new URL("buildJsWorker.ts", import.meta.url),
					{
						workerData: {
							jsonHashes,
							name,
							sport,
							versionNumber,
						},
					},
				);

				worker.on("message", (modulepreloadFilenames) => {
					if (name === "ui" || name === "worker") {
						filenames[name] = modulepreloadFilenames;
					}
					resolve();
				});
			}),
		);
	}
	await Promise.all(promises);
	const toPath = (filename: string) => `/${FOLDER}/${filename}`;

	// Hack because otherwise I'm somehow left with no newline before the source map URL, which confuses Bugsnag
	const replacePaths = (await fs.readdir(path.join("build", FOLDER)))
		.filter((filename) => filename.endsWith(".js"))
		.map((filename) => path.join("build", FOLDER, filename));
	await replace({
		paths: replacePaths,
		replaces: [
			{
				searchValue: ";//# sourceMappingURL",
				replaceValue: ";\n//# sourceMappingURL",
			},
		],
	});

	return {
		jsonHashes,
		uiPaths: filenames.ui.map(toPath),
		workerPaths: filenames.worker.map(toPath),
	};
};
