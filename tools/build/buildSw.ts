import { createHash } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { build } from "rolldown";
import { injectManifest, type ManifestTransform } from "workbox-build";

// Each file's sha384, so the service worker saves only the very bytes this
// build made (see the top of public/sw.js).
const addIntegrity: ManifestTransform = async (entries) => ({
	manifest: await Promise.all(
		entries.map(async (entry) => {
			const bytes = await fs.readFile(path.join("build", entry.url));
			const hash = createHash("sha384").update(bytes).digest("base64");
			return { ...entry, integrity: `sha384-${hash}` };
		}),
	),
	warnings: [],
});

// NOTE: This should be run *AFTER* all assets are built
export const buildSw = async () => {
	const { count, size, warnings } = await injectManifest({
		swSrc: "public/sw.js",
		swDest: "build/sw.js",
		globDirectory: "build",
		globPatterns: [
			"**/*.{js,css,html}",
			"fonts/*",
			"fonts/saira-extra-condensed/*.woff2",
			"gen/*.json",
			"img/logos-primary/*.svg",
			"img/logos-secondary/*.svg",
			"ico/icon.svg",
			"ico/spinner.svg",
		],
		dontCacheBustURLsMatching: /gen\/.*\.(js|css)/,
		manifestTransforms: [addIntegrity],
		// (The 3D players' mesh: fetched only by whoever turns them on.)
		globIgnores: ["gen/real-player-*.json", "upgrade-50/*", "gen/*-mesh-*.js"],

		// Changing default is only needed for unminified versions from watch-js
		maximumFileSizeToCacheInBytes: 100 * 1024 * 1024,
	});

	warnings.forEach(console.warn);
	console.log(`${count} files will be precached, totaling ${size} bytes.`);

	await build({
		input: "build/sw.js",
		output: {
			externalLiveBindings: false,
			file: "build/sw.js",
			format: "iife",
			minify: true,
			sourcemap: true,
			comments: false,
		},
		preserveEntrySignatures: false,
	});
};
