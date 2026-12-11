import path from "node:path";
import type { BuildOptions } from "rolldown";
import { getRolldownTarget } from "./browserslist.ts";
import { type Sport } from "./getSport.ts";
import { jsonUrlsDefine, type JsonHashes } from "./jsonUrls.ts";
// @ts-expect-error
import blacklist from "rollup-plugin-blacklist";
import { visualizer } from "rollup-plugin-visualizer";
import { modulepreload } from "./rolldownPlugins/modulepreload.ts";
import { sportFunctions } from "./rolldownPlugins/sportFunctions.ts";
import { startEnd } from "./rolldownPlugins/startEnd.ts";

export const FOLDER = "gen";

// The page, the game's worker, and the 3D game's own worker: basketball's,
// the court staged in it (src/court); football's, the field's players
// sculpted in it (src/field). And basketball's 3D heads built in one of
// their own (src/heads). And the college games' second worker
// (src/collegeSim).
export type BundleName =
	| "ui"
	| "worker"
	| "court"
	| "field"
	| "heads"
	| "collegeSim";
export const bundleNames = (sport: Sport): BundleName[] =>
	sport === "basketball"
		? ["ui", "worker", "court", "heads", "collegeSim"]
		: sport === "football"
			? ["ui", "worker", "field"]
			: ["ui", "worker"];
// Every one, whatever the sport.
export const ALL_BUNDLES: BundleName[] = [
	"ui",
	"worker",
	"court",
	"field",
	"heads",
	"collegeSim",
];

export const rolldownConfig = (
	sport: Sport,
	name: BundleName,
	envOptions:
		| {
				nodeEnv: "development";
				postMessage: (message: unknown) => void;
		  }
		| {
				nodeEnv: "production";
				blacklistOptions: RegExp[];
				jsonHashes: JsonHashes;
				onModulepreloadFilenames: (filenames: string[]) => void;
				versionNumber: string;
				// The 3D court's staging engine (see tools/build/courtEngine.ts).
				courtEngine?: string;
		  }
		| {
				nodeEnv: "test";
		  },
): BuildOptions => {
	const infile = path.join(
		"src",
		name,
		`index.${name === "ui" ? "tsx" : "ts"}`,
	);

	const plugins: BuildOptions["plugins"] = [
		sportFunctions(envOptions.nodeEnv, sport),
	];

	if (envOptions.nodeEnv === "development") {
		plugins.push(
			startEnd({
				name,
				postMessage: envOptions.postMessage,
			}),
		);
	} else if (envOptions.nodeEnv === "production") {
		plugins.push(
			blacklist(envOptions.blacklistOptions),
			modulepreload(envOptions.onModulepreloadFilenames),
		);
		if (process.env.VISUALIZE) {
			plugins.push(
				visualizer({
					filename: `stats-${name}.html`,
					gzipSize: true,
					sourcemap: true,
					template: "sunburst",
				}),
			);
		}
	}

	return {
		input: infile,
		output: {
			entryFileNames:
				envOptions.nodeEnv === "production"
					? `${name}-${envOptions.versionNumber}.js`
					: `${name}.js`,
			// (The players' mesh on its own, so it is never fetched ahead of
			// its being wanted - see src/ui/views/LiveGame/court3d/meshBody.ts
			// and buildSw.ts.)
			chunkFileNames: (chunk) =>
				chunk.name === "bodyMesh.data"
					? `${name}-mesh-[hash].js`
					: `${name}-chunk-[hash].js`,
			dir: path.join("build", FOLDER),
			sourcemap: true,
			externalLiveBindings: false,
			format: "es",
			minify: true,
			comments: false,
		},
		transform: {
			define: {
				__NODE_ENV: JSON.stringify(envOptions.nodeEnv),
				__SPORT: JSON.stringify(sport),
				...jsonUrlsDefine(
					envOptions.nodeEnv === "production"
						? envOptions.jsonHashes
						: undefined,
				),
				...(envOptions.nodeEnv === "production" && envOptions.courtEngine
					? { __COURT_ENGINE: JSON.stringify(envOptions.courtEngine) }
					: {}),
			},
			jsx: "react-jsx",
			target: getRolldownTarget(),
		},
		platform: "browser",
		plugins,
		preserveEntrySignatures: false,
		checks: {
			moduleLevelDirective: false,
			pluginTimings: false,
		},
		onLog(level, log, defaultHandler) {
			// Turn warnings into errors https://rolldown.rs/reference/Interface.RolldownOptions#log
			if (level === "warn") {
				defaultHandler("error", log);
			} else {
				defaultHandler(level, log);
			}
		},
	};
};
