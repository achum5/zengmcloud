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

	test("one for later under way as another is wanted now: put off for it", async () => {
		log.length = 0;
		const why: string[] = [];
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
				nowAlone: () => true,
				putOff: (w) => why.push(w),
			},
		);
		const later = pool({ name: "later", ms: 400 }, undefined, () => 1);
		await wait(250);
		const now = pool({ name: "now", ms: 50 }, undefined, () => 0);
		assert.strictEqual(await now, "now");
		assert.strictEqual(await later, "later");
		assert.deepEqual(log, [
			"begin later",
			"begin now",
			"done now",
			"begin later",
			"done later",
		]);
		assert.deepEqual(why, ["now"]);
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

// TWO SHARING A GAME OUT BETWEEN THEM (see stager.ts's HALVES): both sides
// of it as they are, only each worker here - what is said to it and by it
// copied and a moment on its way, as between a page and a worker.
describe("3D staging: a piece shared out between two workers", () => {
	type Piece = { name: string; game?: string; size?: number };
	// (What each did, `0` the first started.)
	let did: string[] = [];
	let up: Two[] = [];
	// (Started from now on: never heard from, as a phone's was; or what it
	// has done kept till let go.)
	let deaf = (_n: number) => false;
	let holding = false;
	let coming = false;
	let readyFor: ((n: number) => Promise<unknown> | undefined) | undefined;
	class Two {
		n = up.length;
		down = false;
		deaf = deaf(this.n);
		kept: any[] = [];
		onmessage: ((event: { data: any }) => void) | null = null;
		onerror: ((event: any) => void) | null = null;
		private side: { onmessage?: (event: { data: any }) => void };
		constructor() {
			up.push(this);
			const { n } = this;
			const self = {
				onmessage: undefined,
				postMessage: (m: any) => {
					if (holding && (m.timeline !== undefined || m.after !== undefined)) {
						this.kept.push(m);
					} else {
						this.say(m);
					}
				},
			};
			this.side = self;
			vi.stubGlobal("self", self);
			const doing = (what: string) => {
				did.push(`${n} ${what}`);
			};
			serveStaging<Piece, never, number, { laid: string }>(
				({ name }) => {
					doing(`all of ${name}`);
					return name;
				},
				() => {},
				(tl) => {
					doing(`after ${tl}`);
					return `after ${tl}`;
				},
				undefined,
				async (many) =>
					Array.from({ length: many }, (_, k) => ({ name: `piece ${k}` })),
				{
					ready: () => readyFor?.(n),
					laid: ({ name }) => {
						doing(`laid out ${name}`);
						return name === "whole" ? undefined : { laid: name };
					},
					heard: (told: Piece) => told,
					played: ({ name, game }, { laid }) => {
						doing(`played out ${laid}${game ? ` (${game})` : ""}`);
						assert.strictEqual(name, laid);
						if (name === "bad") {
							throw new Error("no such play");
						}
						return laid;
					},
					handed: () => [],
				},
			);
		}
		say(m: any) {
			const data = structuredClone(m);
			setTimeout(() => {
				if (!this.down && !this.deaf) {
					this.onmessage?.({ data });
				}
			}, 1);
		}
		// (All it has kept let go, or the first of it.)
		letGo(many = Infinity) {
			for (const m of this.kept.splice(0, many)) {
				this.say(m);
			}
		}
		postMessage(m: any) {
			const data = structuredClone(m);
			setTimeout(() => {
				if (!this.down && !this.deaf) {
					this.side.onmessage?.({ data });
				}
			}, 1);
		}
		terminate() {
			this.down = true;
		}
	}
	const said: string[] = [];
	const lost: number[] = [];
	const poolOf = (
		paired: () => boolean = () => true,
		memory: Partial<Parameters<typeof makeStagerPool>[3]> = {},
		givesWay?: (which: "laid" | "played") => boolean,
	) =>
		makeStagerPool<Piece, string>(
			{
				...(givesWay ? { givesWay } : {}),
				compile: ({ name }) => name,
				later: (tl) => `after ${tl}`,
				spawn: () => new Two() as unknown as Worker,
				what: "test",
				idleMs: () => 50,
				coming: () => coming,
				moreInTurn: () => coming,
				paired,
				shared: {
					needs: () => true,
					told: ({ game, ...rest }, had) =>
						game !== undefined && had?.game === game ? rest : { ...rest, game },
					size: ({ size }) => size ?? 0,
					said: (what) => said.push(what),
				},
			},
			() => (paired() ? 2 : 1),
			(n) => lost.push(n),
			{ short: () => false, eased: () => {}, ...memory },
		);
	const go = (ms: number) => vi.advanceTimersByTimeAsync(ms);
	const downs = () => up.map((w) => w.down);
	const by = (n: number, what: string) =>
		did.filter((d) => d.startsWith(`${n} ${what}`)).length;
	beforeEach(() => {
		did = [];
		up = [];
		said.length = 0;
		lost.length = 0;
		deaf = () => false;
		holding = false;
		coming = false;
		readyFor = undefined;
		vi.useFakeTimers();
		vi.stubGlobal("Worker", Two);
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});

	test("each its own share, a few asked for at a time, and both put down with nothing left", async () => {
		const pool = poolOf();
		const names = ["a", "b", "c", "d", "e", "f", "g"];
		const after: unknown[] = [];
		holding = true;
		const all = names.map((name) =>
			pool({ name, game: "G" }, (more) => after.push(more)),
		);
		await go(20);
		assert.strictEqual(pool.most(), 5);
		assert.strictEqual(pool.busy(), 7);
		assert.strictEqual(up.length, 2);
		assert.strictEqual(by(0, "laid"), 5);
		holding = false;
		up[1]!.letGo();
		await go(40);
		assert.deepEqual(await Promise.all(all), names);
		assert.sameMembers(
			after,
			names.map((name) => `after ${name}`),
		);
		for (const name of names) {
			assert.deepEqual(
				did.filter(
					(d) => d.split(" ")[3] === name || d.endsWith(`after ${name}`),
				),
				[
					`0 laid out ${name}`,
					// (The game told once.)
					`1 played out ${name}${name === "a" ? " (G)" : ""}`,
					`1 after ${name}`,
				],
			);
		}
		assert.deepEqual(said, ["ready"]);
		await go(100);
		assert.deepEqual(downs(), [true, true]);
	});

	test("of those there, the biggest played first; one not to share all done by the first", async () => {
		const pool = poolOf();
		holding = true;
		const all = [3, 1, 4, 9].map((size) => pool({ name: `n${size}`, size }));
		all.push(pool({ name: "whole" }));
		await go(20);
		const first = did.find((d) => d.startsWith("1 played"))!;
		holding = false;
		up[0]!.letGo();
		up[1]!.letGo();
		await go(40);
		assert.deepEqual(await Promise.all(all), ["n3", "n1", "n4", "n9", "whole"]);
		assert.deepEqual(
			did.filter((d) => d.startsWith("1 played")),
			[
				first,
				...[
					"1 played out n9",
					"1 played out n4",
					"1 played out n3",
					"1 played out n1",
				].filter((d) => d !== first),
			],
		);
		assert.strictEqual(by(0, "all of whole"), 1);
	});

	// (Alex's iPhone, 2026-12-22: the game stood still for 40 s, and all of it
	// gone through was gone through again.)
	test("the second never heard from: seen in seconds, its share done by the first, nothing gone through twice", async () => {
		deaf = (n) => n === 1;
		const pool = poolOf();
		const names = ["a", "b", "c", "d", "e", "f"];
		const all = names.map((name) => pool({ name, game: "G" }));
		await go(4900);
		assert.strictEqual(by(0, "laid"), 5);
		assert.strictEqual(by(0, "played"), 0);
		await go(200);
		assert.deepEqual(await Promise.all(all), names);
		assert.deepEqual(said, ["late"]);
		assert.isTrue(up[1]!.down);
		assert.strictEqual(up.length, 2);
		for (const name of names.slice(0, 5)) {
			assert.deepEqual(
				did.filter((d) => d.includes(` out ${name}`)),
				[`0 laid out ${name}`, `0 played out ${name} (G)`],
			);
		}
		assert.strictEqual(by(0, "all of f"), 1);
		assert.deepEqual(lost, []);
		// (Late for that game's; two again for the next.)
		deaf = () => false;
		const next = pool({ name: "g" });
		await go(100);
		assert.strictEqual(await next, "g");
		assert.strictEqual(did.at(-2), `${up.length - 1} played out g`);
	});

	test("the second gone quiet at its work, or put down: the same, and one at a time from then", async () => {
		for (const how of ["quiet", "down"]) {
			did = [];
			up = [];
			said.length = 0;
			const pool = poolOf();
			const names = ["a", "b", "c"];
			const all = names.map((name) => pool({ name }));
			holding = true;
			await go(20);
			assert.strictEqual(by(1, "played"), 1);
			holding = false;
			if (how === "quiet") {
				up[1]!.deaf = true;
				await go(11_000);
				assert.strictEqual(by(0, "played"), 0);
				await go(2000);
			} else {
				up[1]!.onerror!({ preventDefault: () => {} });
				await go(20);
			}
			assert.deepEqual(await Promise.all(all), names);
			assert.deepEqual(said, ["ready", how]);
			assert.strictEqual(by(0, "laid"), 3);
			assert.strictEqual(by(0, "played"), 3);
			const next = [pool({ name: "d" }), pool({ name: "e" })];
			await go(200);
			assert.deepEqual(await Promise.all(next), ["d", "e"]);
			assert.strictEqual(pool.most(), 1);
			assert.strictEqual(did.filter((d) => d.includes(" all of ")).length, 2);
		}
	});

	test("a word every second is not quiet, however long it takes - nor the first, with nothing of its own to do", async () => {
		const pool = poolOf();
		holding = true;
		const a = pool({ name: "a" });
		await go(20);
		for (let k = 0; k < 60; k++) {
			up[1]!.say({ id: 0, alive: true });
			await go(1000);
		}
		assert.deepEqual(said, ["ready"]);
		assert.deepEqual(downs(), [false, false]);
		holding = false;
		up[1]!.letGo();
		await go(20);
		assert.strictEqual(await a, "a");
	});

	test("the first gone quiet: the game handed back in seconds, one at a time from then", async () => {
		const pool = poolOf();
		holding = true;
		const a = pool({ name: "a" });
		await go(20);
		// (Nothing of its own to do, the other on the last of it: no matter.)
		up[0]!.deaf = true;
		await go(5000);
		up[1]!.letGo();
		await go(20);
		assert.strictEqual(await a, "a");
		const died = pool({ name: "b" }).then(
			() => "",
			(error: Error) => error.message,
		);
		await go(13_000);
		assert.include(await died, "worker died");
		assert.deepEqual(downs(), [true, true]);
		assert.deepEqual(lost, [1]);
		assert.strictEqual(pool.most(), 1);
	});

	test("what the second needs first: waited for; not to be had, the first tries for itself", async () => {
		const slowly = new Promise((resolve) => setTimeout(resolve, 9000));
		readyFor = (n) => (n === 1 ? slowly : undefined);
		const slow = poolOf();
		const a = slow({ name: "a" });
		await go(8900);
		assert.deepEqual(said, []);
		await go(200);
		assert.strictEqual(await a, "a");
		assert.strictEqual(by(1, "played"), 1);
		readyFor = () => Promise.reject(new Error("not to be had"));
		const none = poolOf();
		const failed = none({ name: "b" }).then(
			() => "",
			(error: Error) => error.message,
		);
		await go(50);
		assert.include(await failed, "not to be had");
		assert.deepEqual(said, ["ready", "late"]);
	});

	test("one that will not play handed back on its own", async () => {
		const pool = poolOf();
		const all = ["a", "bad", "c"].map((name) =>
			pool({ name }).catch((error: Error) => error.message.split("\n")[0]),
		);
		await go(50);
		assert.deepEqual(await Promise.all(all), ["a", "Error: no such play", "c"]);
		assert.deepEqual(said, ["ready"]);
	});

	test("no longer two: once what they share is done, the one goes on alone", async () => {
		let two = true;
		const pool = poolOf(() => two);
		holding = true;
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await go(20);
		two = false;
		const d = pool({ name: "d" });
		await go(20);
		assert.deepEqual(downs(), [false, false]);
		assert.isFalse(did.some((x) => x.endsWith(" d")));
		holding = false;
		up[1]!.letGo();
		await go(40);
		await Promise.all(all);
		assert.strictEqual(await d, "d");
		assert.deepEqual(downs(), [false, true]);
		assert.strictEqual(by(0, "all of d"), 1);
	});

	test("put off for a page's own start: both put down, each staged after it", async () => {
		let starting = false;
		const pool = poolOf(() => true, { starting: () => starting });
		holding = true;
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await go(20);
		starting = true;
		pool.again();
		await go(20);
		assert.deepEqual(downs(), [true, true]);
		holding = false;
		await go(200);
		assert.strictEqual(up.length, 2);
		starting = false;
		pool.again();
		await go(300);
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
		assert.strictEqual(by(3, "played"), 3);
		// (Not laid out over again: kept.)
		assert.strictEqual(did.filter((d) => d.includes("laid")).length, 3);
	});

	test("two of them, then a picture up: what they had laid out played out first, by one, the rest in turn", async () => {
		let two = true;
		let starting = false;
		const pool = poolOf(() => two, { starting: () => starting });
		holding = true;
		const all = inTurn(pool, letters.slice(0, 8), undefined, undefined, () =>
			two ? undefined : 3 / 4,
		);
		await go(20);
		assert.strictEqual(by(0, "laid"), 5);
		starting = true;
		pool.again();
		await go(20);
		assert.deepEqual(downs(), [true, true]);
		holding = false;
		two = false;
		starting = false;
		pool.again();
		await go(400);
		assert.deepEqual(await Promise.all(all), letters.slice(0, 8));
		assert.strictEqual(by(2, "played"), 5);
		assert.strictEqual(by(3, "laid"), 3);
		assert.strictEqual(by(4, "played"), 3);
		assert.strictEqual(up.length, 5);
	});

	test("in turn, then the picture beside them gone: two from there on, the one at it gone on with, nothing done twice", async () => {
		for (const at of ["laid", "played"] as const) {
			did = [];
			up = [];
			let two = false;
			const pool = poolOf(() => two);
			holding = true;
			const some = letters.slice(0, 6);
			const all = inTurn(pool, some, undefined, undefined, () =>
				two ? undefined : 3 / 4,
			);
			// (Three laid out at a time, then played out by a fresh one.)
			while (by(at === "laid" ? 0 : 1, at) === 0) {
				await go(1);
			}
			const before = up.length;
			two = true;
			holding = false;
			for (const w of up) {
				w.letGo();
			}
			pool.again();
			await go(200);
			assert.deepEqual(await Promise.all(all), some);
			for (const name of some) {
				assert.deepEqual(
					did
						.filter((d) => d.split(" ")[3] === name)
						.map((d) => d.split(" ")[1]),
					["laid", "played"],
				);
			}
			// (One more started, the one at it not put down for it.)
			assert.strictEqual(up.length, before + 1);
			// (Each its own share.)
			assert.isTrue(
				up.every((_, n) => by(n, "laid") === 0 || by(n, "played") === 0),
			);
			assert.isTrue(up.every((w) => w.down));
		}
	});

	test("let go of: gone on with while any of them is wanted, both put down with none", async () => {
		const pool = poolOf();
		holding = true;
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		for (const p of all) {
			p.catch(() => {});
		}
		await go(20);
		pool.abandon(all[0]!);
		pool.abandon(all[1]!);
		await go(20);
		assert.deepEqual(downs(), [false, false]);
		pool.abandon(all[2]!);
		assert.deepEqual(downs(), [true, true]);
		// (Or once the last wanted is in.)
		const more = ["d", "e"].map((name) => pool({ name }));
		more[0]!.catch(() => {});
		await go(20);
		pool.abandon(more[0]!);
		assert.isFalse(up[2]!.down);
		holding = false;
		up[3]!.letGo();
		await go(100);
		assert.strictEqual(await more[1], "e");
		assert.isTrue(downs().every(Boolean));
		assert.strictEqual(up.length, 4);
	});

	test("short of memory: both put down there and then, what is left done one at a time by one", async () => {
		let short = false;
		const why: string[] = [];
		const pool = poolOf(() => true, {
			short: () => short,
			putOff: (w) => why.push(w),
		});
		holding = true;
		const all = ["a", "b", "c"].map((name) => pool({ name }));
		await go(20);
		short = true;
		holding = false;
		pool.again();
		await go(20);
		assert.deepEqual(why, ["short"]);
		assert.deepEqual(downs().slice(0, 2), [true, true]);
		await go(400);
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
		// (What was laid out already only played out.)
		assert.strictEqual(did.filter((d) => d.includes("laid")).length, 3);
		assert.strictEqual(did.filter((d) => d.includes(" all of ")).length, 0);
		// (Two again only once those are in, short no longer.)
		short = false;
		const next = pool({ name: "d" });
		await go(100);
		assert.strictEqual(await next, "d");
		assert.strictEqual(by(up.length - 1, "played"), 1);
	});

	// (Beside a playing picture, on a phone: see stager.ts's TURN_PER - three at a
	// time, unless said.)
	const inTurn = (
		pool: ReturnType<typeof poolOf>,
		names: string[],
		rank: () => number = () => 0,
		after?: (more: unknown) => void,
		soon: (i: number) => number | undefined = () => 3 / 4,
	) =>
		names.map((name, i) =>
			pool({ name, game: "G" }, after, rank, true, undefined, undefined, () =>
				soon(i),
			),
		);
	const letters = [..."abcdefghijklmnopqr"];

	test("one on its own: the one waited for whole, then more laid out at a time, played out by a fresh one, as there are more in hand", async () => {
		const pool = poolOf(() => false);
		const after: unknown[] = [];
		const all = inTurn(
			pool,
			letters,
			() => 0,
			(more) => after.push(more),
			// (The page still on the one before them.)
			(i) => i,
		);
		await go(400);
		assert.deepEqual(await Promise.all(all), letters);
		assert.deepEqual(
			after,
			letters.map((name) => `after ${name}`),
		);
		// (Each builder one kind of the work, each piece once, in turn.)
		assert.deepEqual(
			up.map((_, n) => [by(n, "laid"), by(n, "played"), by(n, "all")]),
			[
				[0, 0, 1],
				[4, 0, 0],
				[0, 4, 0],
				// (No more than TURN_MOST, however many are in hand.)
				[12, 0, 0],
				[0, 12, 0],
				[1, 0, 0],
				[0, 1, 0],
			],
		);
		assert.deepEqual(
			did.filter((d) => d.includes("played")).map((d) => d.split(" ")[3]),
			letters.slice(1),
		);
		// (The game told once to each.)
		assert.strictEqual(did.filter((d) => d.endsWith("(G)")).length, 3);
		assert.isTrue(up.every((w) => w.down));
	});

	test("in turn: gives way to the picture between pieces, as long as each took - never with the next one waited for", async () => {
		const took = async (
			givesWay: (which: "laid" | "played") => boolean,
			soon: (i: number) => number,
		) => {
			const from = Date.now();
			let at = 0;
			const n = up.length;
			const all = inTurn(
				poolOf(() => false, {}, givesWay),
				letters.slice(0, 8),
				undefined,
				undefined,
				soon,
			);
			void Promise.all(all).then(() => {
				at = Date.now() - from;
			});
			await go(2000);
			assert.deepEqual(await Promise.all(all), letters.slice(0, 8));
			return { ms: at, builders: up.length - n };
		};
		const asEver = await took(
			() => false,
			() => 5,
		);
		const gives = await took(
			() => true,
			() => 5,
		);
		// (The same builders, none put down for it.)
		assert.strictEqual(gives.builders, asEver.builders);
		assert.isAbove(gives.ms, asEver.ms * 1.4);
		assert.isBelow(gives.ms, asEver.ms * 2.1);
		const waited = await took(
			() => true,
			() => 0,
		);
		const waitedAsEver = await took(
			() => false,
			() => 0,
		);
		assert.strictEqual(waited.ms, waitedAsEver.ms);
	});

	test("in turn: one after another waited for, each whole, two to a builder", async () => {
		const pool = poolOf(() => false);
		const all = inTurn(
			pool,
			letters.slice(0, 5),
			undefined,
			undefined,
			() => 0,
		);
		await go(200);
		assert.deepEqual(await Promise.all(all), letters.slice(0, 5));
		assert.deepEqual(
			up.map((_, n) => [by(n, "laid"), by(n, "played"), by(n, "all")]),
			[
				[0, 0, 2],
				[0, 0, 2],
				[0, 0, 1],
			],
		);
	});

	test("in turn: the next on its way waited for a moment, not for good", async () => {
		const pool = poolOf(() => false);
		coming = true;
		const all = inTurn(pool, ["a", "b"]);
		await go(500);
		all.push(...inTurn(pool, ["c"]));
		await go(100);
		assert.strictEqual(by(0, "laid"), 3);
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
		assert.strictEqual(up.length, 2);
		const last = inTurn(pool, ["d"]);
		await go(500);
		assert.strictEqual(by(2, "laid"), 1);
		await go(600);
		assert.deepEqual(await Promise.all(last), ["d"]);
	});

	test("in turn: one a builder dies at handed back, the rest gone on with, two at once still to be had", async () => {
		const pool = poolOf(() => false);
		holding = true;
		const all = inTurn(pool, ["a", "b", "c"]);
		const failed = all[0]!.catch(String);
		await go(60);
		assert.strictEqual(by(1, "played"), 1);
		holding = false;
		up[1]!.onerror?.({ preventDefault() {} });
		await go(60);
		assert.include(await failed, "worker died");
		assert.deepEqual(await Promise.all(all.slice(1)), ["b", "c"]);
		assert.strictEqual(by(0, "laid"), 3);
		assert.strictEqual(by(2, "played"), 2);
		assert.deepEqual(lost, []);
	});

	test("in turn: a builder never up, another in its place, what is laid out kept", async () => {
		deaf = (n) => n === 1;
		const pool = poolOf(() => false);
		const all = inTurn(pool, ["a", "b", "c"]);
		await go(11_000);
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
		assert.strictEqual(by(0, "laid"), 3);
		assert.strictEqual(by(2, "played"), 3);
	});

	test("in turn: one let go of, the rest gone on with", async () => {
		const pool = poolOf(() => false);
		holding = true;
		const all = inTurn(pool, ["a", "b", "c"]);
		const failed = all[0]!.catch(String);
		await go(60);
		assert.strictEqual(by(1, "played"), 1);
		holding = false;
		pool.abandon(all[0]!);
		await go(60);
		assert.include(await failed, "abandoned");
		assert.deepEqual(await Promise.all(all.slice(1)), ["b", "c"]);
		assert.strictEqual(by(2, "played"), 2);
	});

	// (To the end of the quarter, say, the game not staged that far.)
	test("in turn: the page gone on past them, the one it stands still for next, whichever the turn", async () => {
		const pool = poolOf(() => false);
		let on = -5;
		const all = inTurn(
			pool,
			letters,
			() => 0,
			undefined,
			(i) => Math.max(0, i - on),
		);
		const gone = (n: number) => {
			on = n;
			for (const p of all.slice(0, n)) {
				p.catch(() => undefined);
				pool.abandon(p);
			}
		};
		await go(1);
		assert.isAtLeast(by(0, "laid"), 1);
		const laid = by(0, "laid");
		assert.isBelow(laid, 9);
		gone(9);
		await go(12);
		assert.strictEqual(await all[9]!, "j");
		// (The one being laid out gone through, then that one, by the same.)
		assert.isAtMost(by(0, "laid"), laid + 2);
		assert.strictEqual(
			did.filter((d) => d.includes("played"))[0],
			"1 played out j (G)",
		);
		await go(400);
		assert.deepEqual(await Promise.all(all.slice(9)), letters.slice(9));
		// (Each once.)
		for (const name of letters.slice(9)) {
			assert.strictEqual(
				did.filter((d) => d.includes(` out ${name}`)).length,
				2,
			);
		}
	});

	test("in turn: all let go of as one is laid out, its builder put down", async () => {
		const pool = poolOf(() => false);
		const all = inTurn(pool, ["a"]);
		all[0]!.catch(() => undefined);
		await go(0);
		pool.abandon(all[0]!);
		await go(120_000);
		assert.isTrue(up.every((w) => w.down));
		const next = inTurn(pool, ["b"]);
		await go(1200);
		assert.deepEqual(await Promise.all(next), ["b"]);
	});

	test("in turn, for later: not in the way of what is wanted now", async () => {
		const why: string[] = [];
		const pool = poolOf(() => false, { putOff: (w) => why.push(w) });
		holding = true;
		const all = inTurn(pool, ["a", "b", "c"], () => 1);
		await go(200);
		assert.strictEqual(by(1, "played"), 1);
		holding = false;
		const now = pool({ name: "now" }, undefined, () => 0);
		await go(20);
		assert.strictEqual(await now, "now");
		assert.strictEqual(by(2, "all of now"), 1);
		assert.deepEqual(why, ["now"]);
		await go(400);
		assert.deepEqual(await Promise.all(all), ["a", "b", "c"]);
	});

	test("in turn: short of memory, gone on with as it is, nothing put off", async () => {
		let short = false;
		const why: string[] = [];
		const pool = poolOf(() => false, {
			short: () => short,
			putOff: (w) => why.push(w),
		});
		const all = inTurn(pool, letters);
		await go(20);
		short = true;
		pool.again();
		await go(400);
		assert.deepEqual(await Promise.all(all), letters);
		assert.deepEqual(why, []);
		assert.strictEqual(did.filter((d) => d.includes("laid")).length, 18);
	});

	test("in turn, short of memory: four to a builder, whichever the turn - one in the middle of a longer one put down for a fresh one, nothing done twice", async () => {
		let short = true;
		let downs = 0;
		const pool = poolOf(() => false, {
			short: () => short,
			down: () => {
				downs += 1;
			},
		});
		const work = () =>
			up
				.map((_, n) => [by(n, "laid"), by(n, "played"), by(n, "all")])
				.filter((w) => w.some((n) => n > 0));
		const some = letters.slice(0, 10);
		const all = inTurn(pool, some, undefined, undefined, () => 5);
		await go(400);
		assert.deepEqual(await Promise.all(all), some);
		assert.deepEqual(work(), [
			[4, 0, 0],
			[0, 4, 0],
			[4, 0, 0],
			[0, 4, 0],
			[2, 0, 0],
			[0, 2, 0],
		]);
		assert.strictEqual(downs, 0);
		// (Ten laid out already as it runs short.)
		const from = up.length;
		short = false;
		const more = inTurn(pool, some, undefined, undefined, () => 5);
		for (let i = 0; i < 100 && by(from + 1, "played") === 0; i++) {
			await go(1);
		}
		assert.strictEqual(by(from, "laid"), 10);
		short = true;
		await go(400);
		assert.deepEqual(await Promise.all(more), some);
		assert.deepEqual(
			up.slice(from).map((_, n) => by(from + n, "played")),
			[0, 4, 4, 2],
		);
		assert.strictEqual(downs, 2);
		assert.strictEqual(did.filter((d) => d.includes("played")).length, 20);
	});

	test("a rehearsal shared out too, two pieces on the way at most, dropped as the game is asked for", async () => {
		const pool = poolOf();
		coming = true;
		pool.getReady(1000, 1);
		await go(1700);
		const pieces = by(1, "played out piece");
		assert.isAbove(pieces, 3);
		assert.isAtMost(by(0, "laid out piece") - pieces, 2);
		assert.isBelow(by(0, "laid"), 1000);
		assert.strictEqual(by(0, "played"), 0);
		const game = pool({ name: "game" });
		await go(100);
		assert.strictEqual(await game, "game");
		assert.strictEqual(by(1, "played out game"), 1);
		assert.isFalse(did.some((d) => d.includes("all of")));
		assert.isBelow(by(0, "laid"), 1000);
		assert.strictEqual(up.length, 2);
	});
});
