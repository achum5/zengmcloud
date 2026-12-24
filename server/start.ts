// What the server's box runs: whichever build of the server is the one to run
// (builds.ts). This stays as it was when the server was put on, so it does no
// more than that.

import { readFile, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { Builds } from "./builds.ts";
import { Storage } from "./googleCalls.ts";
import { google, service } from "./settings.ts";

const image = JSON.parse(await readFile("build.json", "utf8"));
const builds = new Builds(new Storage(google), image, service);
const { id, code } = await builds.pick();
process.env.SERVER_BUILD = id;
process.env.IMAGE_BUILD = image.id;
let file = path.resolve("server.mjs");
if (code) {
	file = path.join(os.tmpdir(), `${id}.mjs`);
	await writeFile(file, code);
}
try {
	await import(pathToFileURL(file).href);
} catch (error) {
	console.error(`Build ${id} doesn't start`, error);
	await builds.giveUp(id);
	process.exit(1);
}
