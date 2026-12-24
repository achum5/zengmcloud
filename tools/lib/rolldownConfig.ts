import path from "node:path";
import type { BuildOptions } from "rolldown";
import { getRolldownTarget } from "./browserslist.ts";
import { type Sport } from "./getSport.ts";
import { jsonUrlsDefine, type JsonHashes } from "./jsonUrls.ts";
// @ts-expect-error
import blacklist from "rollup-plugin-blacklist";
import { visualizer } from "rollup-plugin-visualizer";
import { entryAlone } from "./rolldownPlugins/entryAlone.ts";
import { headsMade } from "./rolldownPlugins/headsMade.ts";
import { keepOut } from "./rolldownPlugins/keepOut.ts";
import { loopsApart } from "./rolldownPlugins/loopsApart.ts";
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

// The college games' second worker is basketball's game sim and g, nothing
// more (src/collegeSim). The game's worker's barrels bring the rest of the
// worker in with them - 870 files where the sim is about 45, and an import
// cycle that left the second worker dead as it loaded (12-21: every college
// day then waited 10 s for it) - so the sim imports only the sim's own files
// (util/simHelpers.ts), and a build that has any of these fails.
const SIM_ONLY = [
	/\/src\/worker\/core\/index\.ts$/,
	/\/src\/worker\/util\/index\.ts$/,
	/\/src\/worker\/util\/helpers\.ts$/,
	/\/src\/worker\/db\//,
	// (Every sport's sim, picked by sport.)
	/\/src\/worker\/core\/GameSim\.ts$/,
	/\/src\/worker\/core\/GameSim\.(baseball|football|hockey)\//,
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
	if (name === "collegeSim") {
		plugins.push(keepOut(name, SIM_ONLY));
	}
	if (name === "heads") {
		plugins.push(headsMade());
	}
	if (name !== "ui") {
		plugins.push(entryAlone(name));
	}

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
			loopsApart(),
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
			// and buildSw.ts. And his coarser bodies in each pair of street
			// clothes: see streetLods.ts.)
			chunkFileNames: (chunk) =>
				chunk.name === "bodyMesh.data" ||
				chunk.facadeModuleId?.includes("/streetLods/")
					? `${name}-mesh-[hash].js`
					: `${name}-chunk-[hash].js`,
			dir: path.join("build", FOLDER),
			sourcemap: true,
			externalLiveBindings: false,
			format: "es",
			minify: true,
			comments: false,
			// A script with one character past Latin-1 in it (a dash, an emoji)
			// is held by the browser at two bytes a character, all of it: the
			// page's own 4.5 MB took 8.6 MB of a phone's memory. Written as
			// escapes, it's one byte each. checkSyntax.ts holds the build to it.
			charset: "ascii",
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
			},
			jsx: "react-jsx",
			target: getRolldownTarget(),
		},
		platform: "browser",
		experimental: {
			// (For loopsApart and headsMade.)
			nativeMagicString: true,
		},
		plugins,
		// A WORKER'S FIRST SCRIPT IS NEVER ONE ITS OTHERS IMPORT FROM. Safari
		// keeps a worker's first script by the address it was answered from,
		// not the one it was asked for: where the two differ, a script loaded
		// later that imports from it by its name has it run a second time -
		// nothing set in the first is set in the second, and the second's
		// self.onmessage takes the place of the first's. (Alex's iPhone: the
		// court on its own thread never knew it was on a phone, 2026-12-24,
		// and heard nothing the worker's own way after its first moments,
		// 2026-12-14.) "strict": what the others need goes in a script of its
		// own, the first one left only to load it (see entryAlone.ts, which holds
		// the build to it). The page's is kept by the address asked for.
		preserveEntrySignatures: name === "ui" ? false : "strict",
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
