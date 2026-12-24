import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { Keeper, type Surroundings } from "./keeper.ts";
import type { Use } from "./spending.ts";

// THE KEEPER, shutting the server and opening it again, with what it does it to
// in memory.

const START = Date.parse("2026-12-26T00:10:00Z");
const MINUTE = 60_000;

class Project implements Surroundings {
	kept = new Map<string, string>([
		["rooms/one/40-a.gz", ""],
		["rooms/one/80-b.gz", ""],
		["rooms/two/40-c.gz", ""],
		["saves/gone/1.gz", ""],
		["builds/server.json", ""],
	]);
	door = true;
	database = true;
	told: Record<string, number | undefined> = {};
	woken: string[] = [];
	checks = new Set<number>();
	broken = new Set<string>();
	did: string[] = [];
	used: Partial<Use> = {};
	restingTill: number | undefined;

	files = {
		get: async (path: string) => {
			const file = this.kept.get(path);
			return file === undefined ? undefined : Buffer.from(file);
		},
		put: async (path: string, body: string) => {
			this.kept.set(path, body);
		},
		drop: async (path: string) => {
			this.kept.delete(path);
		},
		list: async (prefix: string) =>
			[...this.kept.keys()].filter((name) => name.startsWith(prefix)),
	};
	private does(what: string) {
		if (this.broken.has(what)) {
			throw new Error(`No ${what}`);
		}
		this.did.push(what);
	}
	async usage(_from: number, now: number) {
		this.does("usage");
		const none = {
			seconds: 0,
			calls: 0,
			reads: 0,
			writes: 0,
			deletes: 0,
			sentBytes: 0,
			putBytes: 0,
			goneBytes: 0,
			heldBytes: 0,
			fileBytes: 0,
		};
		return [{ ...none, at: now, ms: 60 * MINUTE, ...this.used }];
	}
	async openDoor(open: boolean) {
		this.does("door");
		this.door = open;
	}
	async openDatabase(open: boolean) {
		this.does("database");
		this.database = open;
	}
	async tell(code: string, till: number | undefined) {
		this.does(`tell ${code}`);
		assert(this.database || till === undefined);
		this.told[code] = till;
	}
	async wake(code: string, at: number) {
		assert.isAbove(at, Date.now());
		this.woken.push(code);
	}
	async checkAt(at: number) {
		this.does("check");
		this.checks.add(at);
	}
	async idle() {
		this.does("idle");
	}
	async pause() {}
	log() {}

	// A server just started.
	server(from = 0) {
		return new Keeper(
			this,
			{ limit: 5, place: "us-central1", from },
			(till) => {
				this.restingTill = till;
			},
		);
	}
}

let project: Project;
beforeEach(() => {
	vi.useFakeTimers({ now: START, toFake: ["Date"] });
	project = new Project();
});
afterEach(() => {
	vi.useRealTimers();
});

// (With $1 at once and $4 over the month: $1 is 29,412 s.)
const TOO_MUCH = 30_000;

test("nothing happens while it's within its limit", async () => {
	project.used = { seconds: 10_000 };
	await project.server().look();
	assert(project.door);
	assert.isUndefined(project.restingTill);
	assert.deepEqual([...project.checks], [START + 5 * MINUTE]);
});

test("over it, it shuts, says till when, and opens again by itself", async () => {
	project.used = { seconds: TOO_MUCH };
	await project.server().look();
	assert.isFalse(project.door);
	assert(project.database);
	const till = project.restingTill!;
	assert.deepEqual(project.told, { one: till, two: till });
	assert.isAbove(till, START + 5 * 60 * MINUTE);
	assert.isBelow(till, START + 24 * 60 * MINUTE);
	assert.equal(till % (15 * MINUTE), 0);

	// A new server knows it's shut before it does anything.
	project.restingTill = undefined;
	const next = project.server();
	await next.resting();
	assert.equal(project.restingTill, till);
	// Not quite enough yet: it stays shut.
	project.used = { seconds: 29_000 };
	vi.setSystemTime(START + 60 * MINUTE);
	await next.look();
	assert.isFalse(project.door);

	project.used = { seconds: 20_000 };
	vi.setSystemTime(till);
	await next.look();
	assert(project.door);
	assert.isUndefined(project.restingTill);
	assert.deepEqual(project.told, { one: undefined, two: undefined });
	assert.deepEqual(project.woken, ["one", "two"]);
	assert.isUndefined(project.kept.get("resting.json"));
});

test("where the database is what costs, that closes too", async () => {
	project.used = { reads: 5_000_000 };
	await project.server().look();
	assert.isFalse(project.database);
	assert.isDefined(project.told.one);
	// (It was told before.)
	assert.isBelow(
		project.did.indexOf("tell two"),
		project.did.indexOf("database"),
	);
	project.used = {};
	vi.setSystemTime(project.restingTill!);
	await project.server().look();
	assert(project.database);
	assert(project.door);
});

test("one step that fails leaves out none of the others, and is done later", async () => {
	project.used = { seconds: TOO_MUCH };
	project.broken = new Set(["tell one", "door"]);
	await project.server().look();
	assert.isDefined(project.restingTill);
	assert.isDefined(project.told.two);
	project.broken.clear();
	await project.server().look();
	assert.isFalse(project.door);
	assert.isDefined(project.told.one);

	// It isn't open till the door is.
	project.used = {};
	project.broken = new Set(["door"]);
	await project.server().look();
	assert.isDefined(project.restingTill);
	project.broken.clear();
	await project.server().look();
	assert.isUndefined(project.restingTill);
	assert.deepEqual(project.woken, ["one", "two"]);
});

test("it knows when nothing would have it looked at again", async () => {
	project.used = { seconds: TOO_MUCH };
	project.broken = new Set(["check", "tell one"]);
	const server = project.server();
	await server.look();
	assert.isFalse(project.door);
	assert.isFalse(server.comesBack);
	project.broken.delete("check");
	await server.look();
	assert(server.comesBack);
});

test("with Google's counts gone for an hour, it's shut till they are back", async () => {
	const server = project.server();
	project.broken.add("usage");
	await server.look();
	assert(project.door);
	assert.isFalse(server.counted);
	vi.setSystemTime(START + 61 * MINUTE);
	await server.look();
	assert.isFalse(project.door);
	project.broken.clear();
	await server.look();
	assert(project.door);
	assert(server.counted);
});
