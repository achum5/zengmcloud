import fs from "node:fs/promises";
import path from "node:path";
import { FOLDER } from "../lib/rolldownConfig.ts";

// THE LAST FEW HOURS' VERSIONS' FILES, STILL THERE. A page keeps the version
// it was opened with, and asks for parts of it later (a 3D game's worker, a
// preview, a page's lazy chunk). Each deploy replaces the whole site, so
// once a newer one is live those parts are gone, and the server answers with
// index.html instead: "Failed to fetch dynamically imported module". So each
// production build fetches what the live site still serves from the versions
// before it (listed in gen/kept.json) and serves it too, for KEEP_MS after
// the last deploy that had it as its own.
//
// Run after buildSw: these are not precached (an installed app has its own
// version's files in its cache already).

export const KEPT_FILENAME = "kept.json";
export const KEEP_MS = 12 * 60 * 60 * 1000;
// (Newest first, up to this much: room enough for a busy day of deploys.)
const MAX_BYTES = 150 * 1024 * 1024;
const CONCURRENCY = 8;

export type Kept = {
	// Each file, and the last time (ms) it was in a live deploy's own build.
	files: Record<string, number>;
};

// What an open page may still ask for. Not the page's own bundle or the
// game's worker (each loaded once, as the page opens), not source maps.
const VERSIONED_ENTRY = /^(ui|worker)-\d{4}(?:\.\d{2}){2}\.\d{4}\.js$/;
export const carried = (filename: string) =>
	/^[\w-]+(\.[\w-]+)*\.(js|css|json)$/.test(filename) &&
	filename !== KEPT_FILENAME &&
	!VERSIONED_ENTRY.test(filename);

const TYPES: Record<string, RegExp> = {
	js: /javascript/,
	css: /text\/css/,
	json: /json/,
};

// Which of the old ones to fetch: not this build's own, still in their time,
// newest first.
export const toFetch = (prev: Kept, own: Set<string>, now: number) =>
	Object.entries(prev.files)
		.filter(
			([filename, time]) =>
				!own.has(filename) &&
				carried(filename) &&
				typeof time === "number" &&
				now - time < KEEP_MS,
		)
		.sort((a, b) => b[1] - a[1]);

const fetchFile = async (origin: string, filename: string) => {
	const response = await fetch(`${origin}/${FOLDER}/${filename}`, {
		signal: AbortSignal.timeout(30_000),
	});
	const ext = filename.split(".").pop()!;
	const type = response.headers.get("content-type") ?? "";
	// (A file the site no longer has comes back as index.html.)
	if (!response.ok || !TYPES[ext]!.test(type)) {
		return undefined;
	}
	return new Uint8Array(await response.arrayBuffer());
};

// Where the live site is: KEEP_FROM_ORIGIN from .github/workflows/deploy.yml
// for a production build, or by hand; or Vercel's own, in a build on Vercel.
const liveOrigin = () => {
	if (process.env.KEEP_FROM_ORIGIN) {
		return process.env.KEEP_FROM_ORIGIN.replace(/\/$/, "");
	}
	if (
		process.env.VERCEL_ENV === "production" &&
		process.env.VERCEL_PROJECT_PRODUCTION_URL
	) {
		return `https://${process.env.VERCEL_PROJECT_PRODUCTION_URL}`;
	}
	return undefined;
};

export const keepOldFiles = async () => {
	const dir = path.join("build", FOLDER);
	const now = Date.now();
	const own = new Set((await fs.readdir(dir)).filter(carried));
	const kept: Kept = { files: {} };
	for (const filename of own) {
		kept.files[filename] = now;
	}

	const origin = liveOrigin();
	if (!origin && process.env.VERCEL_ENV === "production") {
		console.log("No VERCEL_PROJECT_PRODUCTION_URL, nothing old kept");
	}
	if (origin) {
		// Never a reason to fail the build: at worst nothing old is kept.
		try {
			const response = await fetch(`${origin}/${FOLDER}/${KEPT_FILENAME}`, {
				signal: AbortSignal.timeout(15_000),
			});
			const type = response.headers.get("content-type") ?? "";
			if (response.ok && /json/.test(type)) {
				const prev = (await response.json()) as Kept;
				const wanted = toFetch(prev, own, now);
				let bytes = 0;
				let count = 0;
				let full = false;
				for (let i = 0; i < wanted.length && !full; i += CONCURRENCY) {
					const batch = wanted.slice(i, i + CONCURRENCY);
					const got = await Promise.all(
						batch.map(([filename]) =>
							fetchFile(origin, filename).catch(() => undefined),
						),
					);
					for (const [j, contents] of got.entries()) {
						if (!contents) {
							continue;
						}
						if (bytes + contents.byteLength > MAX_BYTES) {
							full = true;
							break;
						}
						const [filename, time] = batch[j]!;
						await fs.writeFile(path.join(dir, filename), contents);
						kept.files[filename] = time;
						bytes += contents.byteLength;
						count += 1;
					}
				}
				console.log(
					`Kept ${count} files (${(bytes / 1024 / 1024).toFixed(1)} MB) from earlier versions of ${origin}`,
				);
			} else {
				console.log(`No ${KEPT_FILENAME} at ${origin}, nothing old kept`);
			}
		} catch (error) {
			console.log(`Keeping old files failed, nothing old kept: ${error}`);
		}
	}

	await fs.writeFile(path.join(dir, KEPT_FILENAME), JSON.stringify(kept));
};
