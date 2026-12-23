// LISTEN TO A GAME'S SOUND without playing it: a staged game (stage.test.ts)
// from one moment on, through the game's own scorer and engine, into a wav.
//   node tools/court3d-sound/listen.mjs <tl.bin> <from s> <secs> <out.wav> [stem,stem...] [speed]
// (stems: all, crowd, music, floor, or any slot's name - one wav each.)
import { Buffer } from "node:buffer";
import { execFileSync } from "node:child_process";
import console from "node:console";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import process from "node:process";
import { URL } from "node:url";
import { rolldown } from "rolldown";
import { jsonUrlsDefine } from "../lib/jsonUrls.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

const { chromium } = createRequire(import.meta.url)("playwright");
const [tl, from, secs, out, stems = "all", speed = "1"] = process.argv.slice(2);
const dir = `/tmp/court3d-sound-${process.pid}`;
mkdirSync(dir, { recursive: true });
const bundled = async (name, platform) => {
	const b = await rolldown({
		input: new URL(`${name}.ts`, import.meta.url).pathname,
		platform,
		plugins: [sportFunctions("production", "basketball")],
		transform: {
			define: {
				__NODE_ENV: JSON.stringify("production"),
				__SPORT: JSON.stringify("basketball"),
				...jsonUrlsDefine(undefined),
			},
		},
		checks: { moduleLevelDirective: false, pluginTimings: false },
	});
	const file = `${dir}/${name}.${platform === "node" ? "mjs" : "js"}`;
	await b.write({
		file,
		format: platform === "node" ? "es" : "iife",
		inlineDynamicImports: true,
	});
	await b.close();
	return file;
};
const [score, play] = await Promise.all([
	bundled("score", "node"),
	bundled("play", "browser"),
]);
const worked = `${out.replace(/\.wav$/, "")}.json`;
console.log(
	execFileSync("node", [score, tl, from, secs, worked, speed])
		.toString()
		.trim(),
);
// (A cloud box has its own Chromium.)
const own = "/opt/pw-browsers/chromium";
const browser = await chromium.launch(
	existsSync(own) ? { executablePath: own } : {},
);
const page = await browser.newPage();
await page.route("**/*", (route) => {
	const { pathname } = new URL(route.request().url());
	if (pathname.startsWith("/audio/")) {
		return route.fulfill({
			body: readFileSync(`public${pathname}`),
			contentType: "audio/mpeg",
		});
	}
	return route.fulfill({ body: "<html></html>", contentType: "text/html" });
});
page.on("pageerror", (e) => console.log("PAGE", e.message));
await page.goto("http://localhost:3999/");
await page.addScriptTag({ path: play });
const film = JSON.parse(readFileSync(worked, "utf8"));
for (const stem of stems.split(",")) {
	const r = await page.evaluate(
		([w, s]) => globalThis.playSound(w, s === "all" ? undefined : s),
		[film, stem],
	);
	const pcm = Buffer.from(r.pcm, "base64");
	const h = Buffer.alloc(44);
	h.write("RIFF", 0);
	h.writeUInt32LE(36 + pcm.length, 4);
	h.write("WAVEfmt ", 8);
	h.writeUInt32LE(16, 16);
	h.writeUInt16LE(1, 20);
	h.writeUInt16LE(2, 22);
	h.writeUInt32LE(48000, 24);
	h.writeUInt32LE(192000, 28);
	h.writeUInt16LE(4, 32);
	h.writeUInt16LE(16, 34);
	h.write("data", 36);
	h.writeUInt32LE(pcm.length, 40);
	const name = stem === "all" ? out : out.replace(/\.wav$/, `-${stem}.wav`);
	writeFileSync(name, Buffer.concat([h, pcm]));
	console.log(
		`${name}: rendered in ${Math.round(r.ms)} ms, ${(r.held / 1e6).toFixed(1)} MB held`,
	);
}
await browser.close();
