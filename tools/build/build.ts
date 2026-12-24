import { buildCss } from "./buildCss.ts";
import { buildJs } from "./buildJs.ts";
import { checkSyntax } from "./checkSyntax.ts";
import { buildServer } from "./buildServer.ts";
import { buildSw } from "./buildSw.ts";
import { keepOldFiles } from "./keepOldFiles.ts";
import { copyFiles } from "./copyFiles.ts";
import { buildIndexHtml } from "./buildIndexHtml.ts";
import { reset } from "./reset.ts";
import { createJsonSchemaFile } from "./createJsonSchemaFile.ts";
import { keepBodyLods } from "../court3d-body/lods.ts";
import type { Sport } from "../lib/getSport.ts";

export const build = async (sport: Sport, versionNumber: string) => {
	console.log(`Building ${sport} ${versionNumber}`);

	await reset();
	await copyFiles(sport);
	await createJsonSchemaFile(sport);

	// (The 3D players' coarser bodies those of the players as they are now:
	// not to be had, the game makes them itself, only later.)
	if (sport === "basketball") {
		try {
			if (await keepBodyLods()) {
				console.log("3D players' coarser bodies made again");
			}
		} catch (error) {
			console.warn("3D players' coarser bodies not looked at:", error);
		}
	}

	const { jsonHashes, uiPaths, workerPaths } = await buildJs(
		sport,
		versionNumber,
	);
	await checkSyntax();

	const cssReplaces = (await buildCss()) ?? [];
	await buildIndexHtml({
		cssReplaces,
		uiPaths,
		workerPaths,
		sport,
		versionNumber,
		watch: false,
	});

	await buildSw();

	// (After the service worker's list: not precached.)
	await keepOldFiles();
	if (sport === "basketball") {
		await buildServer(jsonHashes);
	}
};
