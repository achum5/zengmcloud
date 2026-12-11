import fs from "node:fs/promises";
import path from "node:path";
import { Worker } from "node:worker_threads";
import { fileHash } from "./fileHash.ts";
import { replace } from "./replace.ts";
import { bundleNames, FOLDER } from "../lib/rolldownConfig.ts";
import type { Sport } from "../lib/getSport.ts";
import { JSON_FILENAMES, jsonKeys, type JsonHashes } from "../lib/jsonUrls.ts";
import { writeCourtEngine } from "./courtEngine.ts";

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

		const compressed = JSON.stringify(JSON.parse(string));

		const hash = fileHash(compressed);
		const newFilename = filePath.replace(".json", `-${hash}.json`);
		await fs.rm(filePath);
		await fs.writeFile(newFilename, compressed);

		jsonHashes[key] = hash;
	}

	return jsonHashes;
};

export const buildJs = async (sport: Sport, versionNumber: string) => {
	const jsonHashes = await hashJsonFiles();
	// (Basketball's 3D court: the engine it stages with, named - which of the
	// server's tapes are its own - and put where the server fetches it. See
	// court3d/tapes.ts.)
	const court = sport === "basketball" ? await writeCourtEngine() : undefined;
	if (court) {
		console.log(`3D court engine ${court}`);
	}

	const promises: Promise<string[]>[] = [];
	for (const name of bundleNames(sport)) {
		promises.push(
			new Promise((resolve) => {
				const worker = new Worker(
					new URL("buildJsWorker.ts", import.meta.url),
					{
						workerData: {
							courtEngine: court,
							jsonHashes,
							name,
							sport,
							versionNumber,
						},
					},
				);

				worker.on("message", (modulepreloadFilenames) => {
					// (The 3D game's worker is only wanted once a 3D game is on.)
					resolve(
						name === "court" ||
							name === "field" ||
							name === "heads" ||
							name === "collegeSim"
							? []
							: modulepreloadFilenames,
					);
				});
			}),
		);
	}
	const modulepreloadPaths = (await Promise.all(promises))
		.flat()
		.map((filename) => `/${FOLDER}/${filename}`);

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

	return modulepreloadPaths;
};
