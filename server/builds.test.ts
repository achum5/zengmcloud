import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { gzipSync } from "node:zlib";
import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { fileHash } from "../tools/build/fileHash.ts";
import { buildIdOf, Builds, type Build } from "./builds.ts";

// THE SERVER TAKING IN THE GAME'S UPDATES, a start at a time: the league's
// bucket and the game's site in memory.

const SITE = "https://site";
const NAMES = '{"names":1}';
const image: Build = { id: buildIdOf("image"), data: [] };

class Files {
	kept = new Map<string, Uint8Array<ArrayBuffer>>();
	async get(path: string) {
		return this.kept.get(path);
	}
	async has(path: string) {
		return this.kept.has(path);
	}
	async put(path: string, body: Uint8Array | string) {
		this.kept.set(path, Buffer.from(body as any));
	}
	async drop(path: string) {
		this.kept.delete(path);
	}
}

let files: Files;
let site: Map<string, Uint8Array | string>;
let dataDir: string;

const deploy = (code: string, data = `names-${fileHash(NAMES)}.json`) => {
	const id = buildIdOf(code);
	site = new Map<string, Uint8Array | string>([
		["league-server/latest.json", JSON.stringify({ id, data: [data] })],
		[`league-server/${id}.mjs.gz`, gzipSync(code)],
		[`gen/${data}`, NAMES],
	]);
	return id;
};
const fetchFrom = (async (url: string) => {
	const file = site.get(url.slice(SITE.length + 1));
	return new Response((file as any) ?? "", { status: file ? 200 : 404 });
}) as any;

// One server's life: what it runs, and whether it then takes in an update.
const start = async ({ works = true, on = image } = {}) => {
	const builds = new Builds(files, on, "server");
	const { id, code } = await builds.pick();
	const ran = code ? Buffer.from(code).toString() : "image";
	if (!works) {
		return { ran, updated: false };
	}
	await builds.works(id);
	return { ran, updated: await builds.look(SITE, id, dataDir, fetchFrom) };
};

beforeEach(async () => {
	files = new Files();
	dataDir = await mkdtemp(path.join(os.tmpdir(), "data"));
	deploy("image");
});
afterEach(() => {
	vi.useRealTimers();
});

test("each deploy is what the next server runs, with its data", async () => {
	assert.deepEqual(await start(), { ran: "image", updated: false });
	deploy("one");
	assert.deepEqual(await start(), { ran: "image", updated: true });
	assert.deepEqual(await start(), { ran: "one", updated: false });
	deploy("two");
	assert.deepEqual(await start(), { ran: "one", updated: true });
	deploy("three");
	assert.deepEqual(await start(), { ran: "two", updated: true });
	assert.deepEqual(await start(), { ran: "three", updated: false });
	// (The oldest is let go.)
	assert.deepEqual(
		[...files.kept.keys()].filter((name) => name.endsWith(".gz")).sort(),
		[
			`builds/${buildIdOf("two")}.mjs.gz`,
			`builds/${buildIdOf("three")}.mjs.gz`,
		].sort(),
	);
	assert(files.kept.has(`builds/data/names-${fileHash(NAMES)}.json`));
});

test("one that never works is given up, till there's another", async () => {
	deploy("good");
	await start();
	await start();
	deploy("bad");
	assert.deepEqual(await start(), { ran: "good", updated: true });
	for (let i = 0; i < 3; i++) {
		assert.equal((await start({ works: false })).ran, "bad");
	}
	assert.deepEqual(await start(), { ran: "good", updated: false });
	deploy("better");
	assert.deepEqual(await start(), { ran: "good", updated: true });
	assert.deepEqual(await start(), { ran: "better", updated: false });
	// One that has worked isn't given up for failing later.
	for (let i = 0; i < 5; i++) {
		assert.equal((await start({ works: false })).ran, "better");
	}
});

test("one that doesn't start is given up at once, for the image's own if it's the first", async () => {
	deploy("broken");
	await start();
	const builds = new Builds(files, image, "server");
	const { id } = await builds.pick();
	assert.equal(id, buildIdOf("broken"));
	await builds.giveUp(id);
	assert.deepEqual(await start(), { ran: "image", updated: false });
});

test("what isn't what it says is left alone", async () => {
	const failed = async () => {
		const builds = new Builds(files, image, "server");
		try {
			return await builds.look(SITE, image.id, dataDir, fetchFrom);
		} catch {
			return "failed";
		}
	};
	const id = deploy("one");
	site.set(`league-server/${id}.mjs.gz`, gzipSync("something else"));
	assert.equal(await failed(), "failed");
	deploy("one", "names-0000000000.json");
	assert.equal(await failed(), "failed");
	site.set("league-server/latest.json", "<!doctype html>");
	assert.equal(await failed(), "failed");
	deploy("one", "../../x.json");
	assert.equal(await failed(), false);
	site.clear();
	assert.equal(await failed(), "failed");
	assert.equal(files.kept.size, 0);
	assert.equal((await start().catch(() => ({ ran: "image" }))).ran, "image");
});

test("a new image starts over, and data that comes with it isn't fetched", async () => {
	deploy("one");
	await start();
	assert.equal((await start()).ran, "one");
	const newer = { id: buildIdOf("newer"), data: [] };
	const name = `names-${fileHash(NAMES)}.json`;
	files.kept.delete(`builds/data/${name}`);
	await writeFile(path.join(dataDir, name), NAMES);
	assert.deepEqual(await start({ on: newer }), { ran: "image", updated: true });
	assert.deepEqual(await start({ on: newer }), { ran: "one", updated: false });
	assert(!files.kept.has(`builds/data/${name}`));
	assert.equal(await readFile(path.join(dataDir, name), "utf8"), NAMES);
});

test("the site is asked now and then only", async () => {
	vi.useFakeTimers({ toFake: ["Date"] });
	const builds = new Builds(files, image, "server");
	const look = () => builds.look(SITE, image.id, dataDir, fetchFrom);
	assert.equal(await look(), false);
	deploy("one");
	assert.equal(await look(), false);
	vi.setSystemTime(Date.now() + 5 * 60_000);
	assert.equal(await look(), true);
});
