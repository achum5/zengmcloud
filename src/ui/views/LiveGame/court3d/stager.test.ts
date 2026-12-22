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
		const told: string[] = [];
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
				putOff: (why) => {
					told.push(why);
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
		assert.deepEqual(told, ["start"]);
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

// TWO SHARING A GAME OUT BETWEEN THEM (see stager.ts's HALVES).
describe("3D staging: a piece shared out between two workers", () => {
	class Two {
		static up: Two[] = [];
		got: any[] = [];
		port?: MessagePort;
		down = false;
		onmessage: ((event: { data: any }) => void) | null = null;
		onerror: ((event: any) => void) | null = null;
		constructor() {
			Two.up.push(this);
			setTimeout(() => this.say({ ready: true }), 0);
		}
		say(data: any) {
			if (!this.down) {
				this.onmessage?.({ data });
			}
		}
		postMessage(msg: any) {
			if ("mate" in msg) {
				this.port = msg.mate;
				return;
			}
			this.got.push(msg.input.name);
			this.left.push([msg.id, msg.input.name]);
		}
		// (The next it has not answered yet, staged, and what comes after it.)
		left: [number, string][] = [];
		answer() {
			const [id, timeline] = this.left.shift()!;
			this.say({ id, timeline, later: true });
			this.say({ id, after: `after ${timeline}` });
		}
		terminate() {
			this.down = true;
			this.port?.close();
		}
	}
	const poolOf = (
		paired: () => boolean,
		memory: Partial<Parameters<typeof makeStagerPool>[3]> = {},
		lost?: (n: number) => void,
	) =>
		makeStagerPool<{ name: string }, string>(
			{
				compile: (job) => job.name,
				later: (tl) => `after ${tl}`,
				spawn: () => new Two() as unknown as Worker,
				what: "test",
				idleMs: () => 50,
				paired,
			},
			() => (paired() ? 2 : 1),
			lost,
			{ short: () => false, eased: () => {}, ...memory },
		);
	const states = () => Two.up.map((w) => [w.got, w.down]);
	beforeEach(() => {
		Two.up = [];
		vi.stubGlobal("Worker", Two);
	});
	afterEach(() => {
		for (const w of Two.up) {
			w.terminate();
		}
		vi.unstubAllGlobals();
	});

	test("asked of the one of them, a few at a time, and both put down with nothing left", async () => {
		const pool = poolOf(() => true);
		const names = ["a", "b", "c", "d", "e", "f", "g"];
		const all = names.map((name) => pool({ name }));
		await wait(10);
		assert.strictEqual(pool.most(), 5);
		assert.strictEqual(pool.busy(), 7);
		assert.deepEqual(states(), [
			[["a", "b", "c", "d", "e"], false],
			[[], false],
		]);
		assert.isOk(Two.up[0]!.port);
		assert.isOk(Two.up[1]!.port);
		// (Whichever is done first.)
		Two.up[0]!.left.reverse();
		Two.up[0]!.answer();
		assert.strictEqual(await all[4], "e");
		await wait(10);
		assert.deepEqual(Two.up[0]!.got, names.slice(0, 6));
		for (let i = 0; i < 6; i++) {
			Two.up[0]!.answer();
			await wait(5);
		}
		assert.deepEqual(await Promise.all(all), names);
		await wait(100);
		assert.isTrue(Two.up.every((w) => w.down));
		assert.strictEqual(Two.up.length, 2);
	});

	test("one of them died: the games handed back, one worker at a time from then", async () => {
		const lost: number[] = [];
		const pool = poolOf(
			() => true,
			{},
			(n) => lost.push(n),
		);
		const a = pool({ name: "a" });
		await wait(10);
		Two.up[1]!.onerror!({ preventDefault: () => {} });
		const died = await a.then(
			() => "",
			(error: Error) => error.message,
		);
		assert.include(died, "worker died");
		assert.isTrue(Two.up.every((w) => w.down));
		assert.deepEqual(lost, [1]);
		const again = [pool({ name: "a" }), pool({ name: "b" })];
		await wait(10);
		assert.strictEqual(pool.most(), 1);
		assert.deepEqual(states().slice(2), [[["a"], false]]);
		Two.up[2]!.answer();
		assert.strictEqual(await again[0], "a");
	});

	test("no longer two: once what they share is done, the one goes on alone", async () => {
		let two = true;
		const pool = poolOf(() => two);
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await wait(10);
		two = false;
		const d = pool({ name: "d" });
		Two.up[0]!.answer();
		Two.up[0]!.answer();
		await wait(10);
		assert.deepEqual(states(), [
			[["a", "b", "c"], false],
			[[], false],
		]);
		Two.up[0]!.answer();
		await Promise.all(all);
		await wait(10);
		assert.deepEqual(states(), [
			[["a", "b", "c", "d"], false],
			[[], true],
		]);
		assert.isUndefined(Two.up[0]!.port);
		Two.up[0]!.answer();
		assert.strictEqual(await d, "d");
	});

	test("put off for a page's own start: both put down, each staged after it", async () => {
		let starting = false;
		const pool = poolOf(() => true, { starting: () => starting });
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await wait(10);
		// (The first in, its strides under way: that one gone on with.)
		Two.up[0]!.say({ id: 0, timeline: "a", later: true });
		await all[0];
		starting = true;
		pool.again();
		await wait(10);
		assert.isFalse(Two.up[0]!.down);
		Two.up[0]!.say({ id: 0, after: "after a" });
		await wait(10);
		assert.isTrue(Two.up.every((w) => w.down));
		assert.strictEqual(Two.up.length, 2);
		starting = false;
		pool.again();
		await wait(250);
		assert.deepEqual(states().slice(2), [
			[["b", "c"], false],
			[[], false],
		]);
	});

	test("let go of: gone on with while any of them is wanted, both put down with none", async () => {
		const pool = poolOf(() => true);
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		for (const p of all) {
			p.catch(() => {});
		}
		await wait(10);
		pool.abandon(all[0]!);
		pool.abandon(all[1]!);
		await wait(10);
		assert.isFalse(Two.up.some((w) => w.down));
		pool.abandon(all[2]!);
		assert.isTrue(Two.up.every((w) => w.down));
		// (Or once the last wanted is in.)
		const more = ["d", "e"].map((name) => pool({ name }));
		more[1]!.catch(() => {});
		await wait(10);
		pool.abandon(more[1]!);
		assert.isFalse(Two.up[2]!.down);
		Two.up[2]!.answer();
		assert.strictEqual(await more[0], "d");
		assert.isTrue(Two.up.every((w) => w.down));
		assert.strictEqual(Two.up.length, 4);
	});

	test("short of memory: both put down there and then, what is left done one at a time by one", async () => {
		let short = false;
		const why: string[] = [];
		const pool = poolOf(() => true, {
			short: () => short,
			putOff: (w) => why.push(w),
		});
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await wait(10);
		Two.up[0]!.answer();
		await all[0];
		short = true;
		pool.again();
		await wait(10);
		assert.deepEqual(why, ["short", "short"]);
		assert.isTrue(Two.up.slice(0, 2).every((w) => w.down));
		await wait(250);
		// (Two again only once those are in, short no longer.)
		short = false;
		pool.again();
		await wait(10);
		assert.deepEqual(states().slice(2), [[["b"], false]]);
		Two.up[2]!.answer();
		await wait(10);
		assert.deepEqual(states().slice(2), [[["b", "c"], false]]);
		Two.up[2]!.answer();
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
		await wait(10);
		const next = pool({ name: "d" });
		await wait(10);
		assert.strictEqual(Two.up.length, 4);
		Two.up[2]!.answer();
		assert.strictEqual(await next, "d");
	});

	// The workers' side: the lines and the bodies here, the plays there.
	const twoServing = (did: string[], said: any[]) => {
		const self = {
			postMessage: (m: any) => {
				said.push(m);
			},
			onmessage: undefined as ((e: { data: any }) => void) | undefined,
		};
		vi.stubGlobal("self", self);
		const { port1, port2 } = new MessageChannel();
		return [port1, port2].map((port, i) => {
			serveStaging<string, never, number, string, string>(
				(name) => {
					did.push(`${i} all of ${name}`);
					return name;
				},
				() => {},
				(tl) => {
					did.push(`${i} after ${tl}`);
					return `after ${tl}`;
				},
				undefined,
				async (n) => Array.from({ length: n }, (_, k) => `piece ${k}`),
				{
					lines: (name, first) => {
						did.push(`${i} lines of ${name}`);
						assert.strictEqual(first, did.length === 1);
						return name === "whole" ? undefined : `lines of ${name}`;
					},
					got: (lines) => lines,
					size: (lines) => lines.length,
					handed: { lines: () => [], plays: () => [] },
					plays: (lines, send) => {
						did.push(`${i} plays from ${lines}`);
						if (lines === "lines of bad") {
							throw new Error("no such play");
						}
						send(`plays from ${lines}`);
					},
					bodies: (plays) => {
						did.push(`${i} bodies of ${plays}`);
						return `bodies of ${plays}`;
					},
				},
			);
			const on = self.onmessage!;
			on({ data: { mate: port } });
			return on;
		});
	};

	test("each its own share of it, the page sent the whole by the one it asked", async () => {
		const did: string[] = [];
		const said: any[] = [];
		const [lead] = twoServing(did, said);
		lead!({ data: { id: 0, input: "a" } });
		lead!({ data: { id: 1, input: "bad" } });
		lead!({ data: { id: 2, input: "whole" } });
		await vi.waitFor(() => {
			assert.isOk(said.find((m) => m.id === 0 && "after" in m));
			assert.isOk(said.find((m) => m.error));
		});
		const from = (name: string) => did.filter((d) => d.endsWith(name));
		assert.deepEqual(from(" a"), [
			"0 lines of a",
			"1 plays from lines of a",
			"0 bodies of plays from lines of a",
			"0 after bodies of plays from lines of a",
		]);
		assert.deepEqual(from(" whole"), [
			"0 lines of whole",
			"0 all of whole",
			"0 after whole",
		]);
		assert.strictEqual(
			said.find((m) => m.id === 0 && m.timeline)?.timeline,
			"bodies of plays from lines of a",
		);
		assert.include(said.find((m) => m.id === 1)?.error, "no such play");
		assert.strictEqual(said.find((m) => m.id === 2)?.timeline, "whole");
	});

	test("of those there, the biggest played first", async () => {
		const did: string[] = [];
		const [lead] = twoServing(did, []);
		for (const [id, input] of ["one", "a", "four", "seven", "ab"].entries()) {
			lead!({ data: { id, input } });
		}
		await vi.waitFor(() => {
			assert.strictEqual(did.filter((d) => d.includes(" after ")).length, 5);
		});
		const played = did.filter((d) => d.startsWith("1 plays"));
		assert.deepEqual(played.slice(-4), [
			...(played[0] === "1 plays from lines of seven"
				? ["1 plays from lines of four", "1 plays from lines of one"]
				: ["1 plays from lines of seven", "1 plays from lines of four"]),
			"1 plays from lines of ab",
			"1 plays from lines of a",
		]);
	});

	test("a rehearsal shared out too, two pieces on the way at most", async () => {
		const did: string[] = [];
		const said: any[] = [];
		const [lead] = twoServing(did, said);
		lead!({ data: { rehearse: 1000 } });
		await vi.waitFor(() => {
			assert.isAbove(said.filter((m) => m.rehearsed !== undefined).length, 2);
		});
		lead!({ data: { id: 0, input: "game" } });
		const lines = did.filter((d) => d.startsWith("0 lines")).length - 1;
		await vi.waitFor(() => {
			assert.isOk(said.find((m) => m.id === 0 && m.timeline));
		});
		const done = said.filter((m) => m.rehearsed !== undefined).length;
		assert.isAtMost(lines - done, 2);
		assert.isBelow(lines, 1000);
		assert.isFalse(did.some((d) => d.includes("all of")));
		assert.isUndefined(said.find((m) => m.id === undefined && m.timeline));
	});
});
