import { gzipSync } from "node:zlib";
import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { fileHash } from "../tools/build/fileHash.ts";
import { buildIdOf, Builds } from "./builds.ts";

// THE SERVER TAKING IN THE GAME'S UPDATES, a start at a time: the league's
// bucket and the game's site in memory.

const SITE = "https://site";
const NAMES = '{"names":1}';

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

const deploy = (code: string, data = `names-${fileHash(NAMES)}.json`) => {
	const id = buildIdOf(code);
	site = new Map<string, Uint8Array | string>([
		["league-server/latest.json", JSON.stringify({ id, data: [data] })],
		[`league-server/${id}.mjs.gz`, gzipSync(code)],
		[`gen/${data}`, NAMES],
	]);
	return id;
};
const server = () =>
	new Builds(files, SITE, "server", (async (url: string) => {
		const file = site.get(url.slice(SITE.length + 1));
		return new Response((file as any) ?? "", { status: file ? 200 : 404 });
	}) as any);

// One server's life: what it runs, and whether it then takes in an update.
const start = async ({ works = true } = {}) => {
	const builds = server();
	const { id, code } = await builds.pick();
	const ran = Buffer.from(code).toString();
	if (!works) {
		return { ran, updated: false };
	}
	await builds.works(id);
	return { ran, updated: await builds.look(id) };
};

beforeEach(() => {
	files = new Files();
	deploy("first");
});
afterEach(() => {
	vi.useRealTimers();
});

test("each deploy is what the next server runs, with its data", async () => {
	assert.deepEqual(await start(), { ran: "first", updated: false });
	deploy("one");
	assert.deepEqual(await start(), { ran: "first", updated: true });
	assert.deepEqual(await start(), { ran: "one", updated: false });
	deploy("two");
	assert.deepEqual(await start(), { ran: "one", updated: true });
	deploy("three");
	assert.deepEqual(await start(), { ran: "two", updated: true });
	assert.deepEqual(await start(), { ran: "three", updated: false });
	// (The oldest are let go.)
	assert.deepEqual(
		[...files.kept.keys()].filter((name) => name.endsWith(".gz")).sort(),
		[
			`builds/${buildIdOf("two")}.mjs.gz`,
			`builds/${buildIdOf("three")}.mjs.gz`,
		].sort(),
	);
	assert(files.kept.has(`builds/data/names-${fileHash(NAMES)}.json`));
	// (And the site isn't needed to start.)
	site.clear();
	assert.equal((await start({ works: false })).ran, "three");
});

test("one that never works is given up, till there's another", async () => {
	deploy("good");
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

test("one that doesn't start is given up at once", async () => {
	await start();
	deploy("broken");
	await start();
	const builds = server();
	const { id } = await builds.pick();
	assert.equal(id, buildIdOf("broken"));
	await builds.giveUp(id);
	assert.deepEqual(await start(), { ran: "first", updated: false });
});

test("the very first one failing, it's the site's next or that one again", async () => {
	for (let i = 0; i < 7; i++) {
		assert.equal((await start({ works: false })).ran, "first");
	}
	deploy("fixed");
	const ran = [];
	for (let i = 0; i < 4; i++) {
		ran.push((await start({ works: false })).ran);
	}
	assert.include(ran, "fixed");
	assert.equal((await start()).ran, "fixed");
	assert.equal((await start({ works: false })).ran, "fixed");
});

test("what isn't what it says is left alone", async () => {
	await start();
	const before = new Map(files.kept);
	const running = buildIdOf("first");
	const look = async () => {
		try {
			return await server().look(running);
		} catch {
			return "failed";
		}
	};
	const id = deploy("one");
	site.set(`league-server/${id}.mjs.gz`, gzipSync("something else"));
	assert.equal(await look(), "failed");
	deploy("one", "names-0000000000.json");
	assert.equal(await look(), "failed");
	site.set("league-server/latest.json", "<!doctype html>");
	assert.equal(await look(), "failed");
	deploy("one", "../../x.json");
	assert.equal(await look(), false);
	site.clear();
	assert.equal(await look(), "failed");
	assert.deepEqual(files.kept, before);
	assert.equal((await start({ works: false })).ran, "first");
});

test("the site is asked now and then only", async () => {
	await start();
	vi.useFakeTimers({ toFake: ["Date"] });
	const builds = server();
	const look = () => builds.look(buildIdOf("first"));
	assert.equal(await look(), false);
	deploy("one");
	assert.equal(await look(), false);
	vi.setSystemTime(Date.now() + 5 * 60_000);
	assert.equal(await look(), true);
});
