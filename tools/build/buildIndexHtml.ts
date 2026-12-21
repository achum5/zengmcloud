import fs from "node:fs/promises";
import path from "node:path";
import { minify } from "html-minifier-terser";
import { type ReplaceInfo } from "./replace.ts";
import { bySport } from "../lib/bySport.ts";
import type { Sport } from "../lib/getSport.ts";
import { LOGO_SPINNERS } from "../logo-spinners/render/constants.ts";

// Largest ones first, so they start loading earlier
const largestFirst = async (paths: string[]) => {
	const infos = await Promise.all(
		paths.map(async (filePath) => ({
			path: filePath,
			size: (await fs.stat(path.join("build", filePath))).size,
		})),
	);
	infos.sort((a, b) => b.size - a.size);
	return infos.map((info) => info.path);
};

// The page's own files are preloaded as modules, ready to run. The league
// worker's are not the page's to run: preloaded that way, the page read and
// kept all 4 MB of them for as long as it was open. They are only fetched, so
// the browser has them by the time the worker asks - and not at all where the
// service worker has them saved already.
const genPreloads = async (uiPaths: string[], workerPaths: string[]) => {
	const links = (await largestFirst(uiPaths)).map(
		(filePath) => `<link rel="modulepreload" href="${filePath}">`,
	);
	const fetches = `if(!navigator.serviceWorker||!navigator.serviceWorker.controller){${JSON.stringify(
		await largestFirst(workerPaths),
	)}.forEach(function(path){fetch(path).then(function(response){return response.blob()}).catch(function(){})})}`;
	return `${links.join("")}<script>${fetches}</script>`;
};

export const buildIndexHtml = async ({
	cssReplaces,
	signal,
	sport,
	uiPaths,
	versionNumber,
	watch,
	workerPaths,
}: { sport: Sport; versionNumber: string } & (
	| {
			cssReplaces?: undefined;
			signal: AbortSignal;
			uiPaths?: undefined;
			watch: true;
			workerPaths?: undefined;
	  }
	| {
			cssReplaces: ReplaceInfo[];
			signal?: undefined;
			uiPaths: string[];
			watch: false;
			workerPaths: string[];
	  }
)) => {
	let contents = await fs.readFile("public/index.html", "utf8");

	if (signal?.aborted) {
		return;
	}

	const allReplaces = [
		...(cssReplaces ?? []),
		{
			searchValue: "PRELOADS",
			replaceValue: watch ? "" : await genPreloads(uiPaths, workerPaths),
		},
		...(watch
			? [
					{
						searchValue: "-VERSION_NUMBER.js",
						replaceValue: ".js",
					},
					{
						searchValue: '-" + bbgmVersion + "',
						replaceValue: "",
					},
					{
						searchValue: /-CSS_HASH_(LIGHT|DARK)/g,
						replaceValue: "",
					},
				]
			: []),
		{
			searchValue: "VERSION_NUMBER",
			replaceValue: versionNumber,
		},
		{
			searchValue: "LOGO_SPINNER_FRAMES",
			replaceValue: String(LOGO_SPINNERS[sport].frames),
		},
		{
			searchValue: "LOGO_SPINNER_DURATION",
			replaceValue: `${LOGO_SPINNERS[sport].duration}s`,
		},
		{
			searchValue: "GOOGLE_ANALYTICS_ID",
			replaceValue: bySport(sport, {
				basketball: "G-8MW4G9YRJK",
				football: "G-B5MWX6ZDK2",
				default: "G-27QV0377Q1",
			}),
		},
		{
			searchValue: "GAME_NAME",
			replaceValue: bySport(sport, {
				baseball: "ZenGM Baseball",
				basketball: "Basketball GM",
				football: "Football GM",
				hockey: "ZenGM Hockey",
			}),
		},
		{
			searchValue: "SPORT",
			replaceValue: bySport(sport, {
				baseball: "baseball",
				basketball: "basketball",
				football: "football",
				hockey: "hockey",
			}),
		},
		{
			searchValue: "GOOGLE_ANALYTICS_COOKIE_DOMAIN",
			replaceValue: bySport(sport, {
				basketball: "basketball-gm.com",
				football: "football-gm.com",
				default: "zengm.com",
			}),
		},
		{
			searchValue: "WEBSITE_ROOT",
			replaceValue: bySport(sport, {
				baseball: "zengm.com/baseball",
				basketball: "basketball-gm.com",
				football: "football-gm.com",
				hockey: "zengm.com/hockey",
			}),
		},
		{
			searchValue: "PLAY_SUBDOMAIN",
			replaceValue: bySport(sport, {
				baseball: "baseball.zengm.com",
				basketball: "play.basketball-gm.com",
				football: "play.football-gm.com",
				hockey: "hockey.zengm.com",
			}),
		},
		{
			searchValue: "BETA_SUBDOMAIN",
			replaceValue: bySport(sport, {
				baseball: "beta.baseball.zengm.com",
				basketball: "beta.basketball-gm.com",
				football: "beta.football-gm.com",
				hockey: "beta.hockey.zengm.com",
			}),
		},
	];

	for (const { searchValue, replaceValue } of allReplaces) {
		contents = contents.replaceAll(searchValue, replaceValue);
	}

	const minified = await minify(contents, {
		collapseBooleanAttributes: true,
		collapseWhitespace: true,
		minifyCSS: true,
		minifyJS: true,
		removeComments: true,
		useShortDoctype: true,
	});

	if (signal?.aborted) {
		return;
	}

	await fs.writeFile("build/index.html", minified, { signal });
};
