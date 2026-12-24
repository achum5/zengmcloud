// What the server's box runs: whichever build of the server is the one to run
// (builds.ts). It is all that public/multiplayer_setup.py puts there, and stays
// as it was then, so it does no more than that.

import { writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { Builds } from "./builds.ts";
import { Storage } from "./googleCalls.ts";
import { google, service, site } from "./settings.ts";

const builds = new Builds(new Storage(google), site, service);
const { id, code } = await builds.pick();
process.env.SERVER_BUILD = id;
const file = path.join(os.tmpdir(), `${id}.mjs`);
await writeFile(file, code);
try {
	await import(pathToFileURL(file).href);
} catch (error) {
	console.error(`Build ${id} doesn't start`, error);
	await builds.giveUp(id);
	process.exit(1);
}
