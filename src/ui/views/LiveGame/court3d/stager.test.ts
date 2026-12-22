import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { makeStagerPool, serveStaging } from "./stager.ts";

// A worker that stages `{ name, ms }` in `ms`, and says what it began and
// whether it was put down part way.
type Job = { name: string; ms: number };
const log: string[] = [];
class FakeWorker {
	onmessage: ((event: { data: any }) => void) | null = null;
	onerror: ((event: any) => void) | null = null;
	private timers: ReturnType<typeof setTimeout>[] = [];
	constructor() {
		setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
	}
	postMessage(msg: { id: number; input: Job }) {
		log.push(`begin ${msg.input.name}`);
		this.timers.push(
			setTimeout(() => {
				log.push(`done ${msg.input.name}`);
				this.onmessage?.({
					data: { id: msg.id, timeline: msg.input.name },
				});
			}, msg.input.ms),
		);
	}
	terminate() {
		for (const t of this.timers) {
			clearTimeout(t);
		}
	}
}
const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("3D staging pool: a picture playing", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", FakeWorker);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	// (A phone's: see stageCourt.ts pagePlaying.)
	test("nothing for later begun beside it, and one under way put off till it stops", async () => {
		log.length = 0;
		let playing = false;
		let putOff = 0;
		const pool = makeStagerPool<Job, string>(
			{
				compile: (job) => job.name,
				spawn: () => new FakeWorker() as unknown as Worker,
				what: "test",
			},
			() => 1,
			undefined,
			{
				short: () => false,
				eased: () => {},
				playing: () => playing,
				putOff: () => {
					putOff += 1;
				},
			},
		);
		// Staged for later, begun while nothing plays...
		let toldAfter = 0;
		const ahead = pool(
			{ name: "ahead", ms: 200 },
			() => {
				toldAfter += 1;
			},
			() => 1,
		);
		assert.strictEqual(await ahead, "ahead");
		assert.deepEqual(log, ["begin ahead", "done ahead"]);

		log.length = 0;
		const next = pool({ name: "next", ms: 400 }, undefined, () => 1);
		await wait(250);
		assert.deepEqual(log, ["begin next"]);
		// ... the picture comes on: put off, its worker put down.
		playing = true;
		pool.again();
		await wait(400);
		assert.strictEqual(putOff, 1);
		assert.deepEqual(log, ["begin next"]);
		// Wanted now is staged all the same.
		const now = pool({ name: "now", ms: 50 });
		assert.strictEqual(await now, "now");
		// Another for later, not begun while it plays.
		const later = pool({ name: "later", ms: 50 }, undefined, () => 2);
		await wait(300);
		assert.deepEqual(log, ["begin next", "begin now", "done now"]);
		// The picture stops: staged from the start, nearest first.
		playing = false;
		pool.again();
		assert.strictEqual(await next, "next");
		assert.strictEqual(await later, "later");
		assert.deepEqual(log.slice(3), [
			"begin next",
			"done next",
			"begin later",
			"done later",
		]);
		assert.strictEqual(toldAfter, 1);
	}, 20_000);

	// (A phone's: see stageCourt.ts START ORDER.)
	test("a page's own start: whatever is under way put off, wanted now or not, and staged from the start after it", async () => {
		log.length = 0;
		let starting = false;
		const told: boolean[] = [];
		const pool = makeStagerPool<Job, string>(
			{
				compile: (job) => job.name,
				spawn: () => new FakeWorker() as unknown as Worker,
				what: "test",
			},
			() => 1,
			undefined,
			{
				short: () => false,
				eased: () => {},
				starting: () => starting,
				putOff: (start) => {
					told.push(start);
				},
			},
		);
		// A game's part wanted now (staged ahead, its page come up for it)...
		const part = pool({ name: "part", ms: 400 });
		await wait(150);
		assert.deepEqual(log, ["begin part"]);
		// ... a page's start begins: put off, its worker put down.
		starting = true;
		pool.again();
		await wait(500);
		assert.deepEqual(told, [true]);
		assert.deepEqual(log, ["begin part"]);
		// Nothing begun while it is under way.
		const other = pool({ name: "other", ms: 50 });
		await wait(200);
		assert.deepEqual(log, ["begin part"]);
		// The start over: staged from the start, as asked.
		starting = false;
		pool.again();
		assert.strictEqual(await part, "part");
		assert.strictEqual(await other, "other");
		assert.deepEqual(log, [
			"begin part",
			"begin part",
			"done part",
			"begin other",
			"done other",
		]);
	}, 20_000);
});

describe("3D staging: a game on its way", () => {
	class Rehearsing {
		static up: Rehearsing[] = [];
		got: string[] = [];
		down = false;
		onmessage: ((event: { data: any }) => void) | null = null;
		onerror: ((event: any) => void) | null = null;
		constructor() {
			Rehearsing.up.push(this);
			setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
		}
		postMessage(msg: any) {
			if ("rehearse" in msg) {
				this.got.push(msg.rehearse === undefined ? "rest" : "rehearse");
				if (msg.rehearse !== undefined) {
					setTimeout(() => this.onmessage?.({ data: { rehearsed: 12 } }), 5);
				}
				return;
			}
			this.got.push(msg.input.name);
			setTimeout(
				() =>
					this.onmessage?.({
						data: { id: msg.id, timeline: msg.input.name },
					}),
				msg.input.ms,
			);
		}
		terminate() {
			this.down = true;
		}
	}
	const poolOf = (
		coming: () => boolean,
		told: string[],
		playing: () => boolean = () => false,
	) =>
		makeStagerPool<Job, string>(
			{
				compile: (job) => job.name,
				spawn: () => new Rehearsing() as unknown as Worker,
				what: "test",
				idleMs: () => 50,
				coming,
				rehearsed: (pieces, ms) => {
					told.push(`${pieces} in ${ms}`);
				},
			},
			() => 2,
			undefined,
			{ short: () => false, eased: () => {}, playing },
		);
	beforeEach(() => {
		Rehearsing.up = [];
		vi.stubGlobal("Worker", Rehearsing);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	test("its workers started and rehearsing, and the game given to them", async () => {
		let coming = true;
		const told: string[] = [];
		const pool = poolOf(() => coming, told);
		pool.getReady({}, 2);
		// (Asked again, no more of them.)
		pool.getReady({}, 2);
		await wait(200);
		assert.deepEqual(
			Rehearsing.up.map((w) => [w.got, w.down]),
			[
				[["rehearse"], false],
				[["rehearse"], false],
			],
		);
		const both = [
			pool({ name: "a", ms: 20 }),
			pool({ name: "b", ms: 20 }),
		] as const;
		assert.deepEqual(await Promise.all(both), ["a", "b"]);
		coming = false;
		assert.strictEqual(Rehearsing.up.length, 2);
		assert.deepEqual(told, ["1 in 12", "1 in 12"]);
	});

	test("put down if it never comes, or asked for", async () => {
		let coming = true;
		const pool = poolOf(() => coming, []);
		pool.getReady({}, 2);
		await wait(150);
		assert.isFalse(Rehearsing.up.some((w) => w.down));
		coming = false;
		await wait(150);
		assert.isTrue(Rehearsing.up.every((w) => w.down));
		coming = true;
		pool.getReady({}, 1);
		assert.strictEqual(Rehearsing.up.length, 3);
		assert.isTrue(pool.putDown());
		assert.isTrue(Rehearsing.up[2]!.down);
	});

	test("nothing rehearsed beside a playing picture", async () => {
		let playing = false;
		const pool = poolOf(
			() => true,
			[],
			() => playing,
		);
		pool.getReady({}, 1);
		playing = true;
		pool.again();
		await wait(50);
		assert.deepEqual(Rehearsing.up[0]!.got, ["rehearse", "rest"]);
		pool.getReady({}, 2);
		assert.strictEqual(Rehearsing.up.length, 1);
	});
});

describe("3D staging: the worker's side of a rehearsal", () => {
	test("piece by piece, dropped as the first game is asked for", async () => {
		const said: any[] = [];
		const did: string[] = [];
		const self = {
			postMessage: (m: any) => {
				said.push(m);
			},
			onmessage: undefined as ((e: { data: any }) => void) | undefined,
		};
		vi.stubGlobal("self", self);
		try {
			serveStaging<string, never, number>(
				(name) => {
					did.push(name);
					return name;
				},
				() => {},
				undefined,
				undefined,
				async (n) => Array.from({ length: n }, (_, i) => `piece ${i}`),
			);
			self.onmessage!({ data: { rehearse: 1000 } });
			await wait(40);
			self.onmessage!({ data: { id: 0, input: "game" } });
			const at = did.length;
			await wait(40);
			assert.strictEqual(did[0], "piece 0");
			assert.isAbove(at, 2);
			assert.isBelow(at, 1000);
			assert.strictEqual(did.at(-1), "game");
			assert.strictEqual(did.length, at);
			assert.strictEqual(
				said.filter((m) => m.rehearsed !== undefined).length,
				at - 1,
			);
			assert.strictEqual(said.filter((m) => m.timeline === "game").length, 1);
		} finally {
			vi.unstubAllGlobals();
		}
	});
});
