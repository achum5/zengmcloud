import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { stagePart } from "../../../../court/server.ts";
import { compileStaged, type StageInput } from "./director.ts";
import { partsOf, type Staged } from "./parts.ts";
import { stageCourt, stagingWantsMore } from "./stageCourt.ts";
import { startsOf } from "./starts.ts";
import { readAsk, type TapeAsk, tapeName } from "./tape.ts";
import { setTapeServer, type TapeServer } from "./tapes.ts";
import { fakeGame } from "./testGame.ts";

// (What the page logs, as Copy log would show it.)
const logged: string[] = [];
vi.mock("./runLog.ts", async (importOriginal) => {
	const real = await importOriginal<typeof import("./runLog.ts")>();
	return {
		...real,
		logLine: (text: string) => {
			logged.push(text);
		},
	};
});

// A stand-in for the court's worker: stages what it is asked for, a moment
// later (as stageCourt.test.ts's).
class StagingWorker {
	onmessage?: (event: { data: unknown }) => void;
	onerror?: unknown;
	static asked: StageInput[] = [];
	constructor() {
		setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
	}
	postMessage(msg: { id: number; input?: StageInput }) {
		const input = msg.input;
		if (!input) {
			return;
		}
		StagingWorker.asked.push(input);
		setTimeout(() => {
			const tl = compileStaged(input);
			this.onmessage?.({
				data: { id: msg.id, timeline: structuredClone(tl), later: true },
			});
			setTimeout(() => {
				this.onmessage?.({ data: { id: msg.id, after: startsOf(tl) } });
			}, 0);
		}, 0);
	}
	terminate() {}
}

const ENGINE = "0123456789abcdef";

// A stand-in for functions/court.js: each part asked for staged by the
// server's own code (src/court/server.ts), its tapes kept by name.
// (`engine`: the one it has, not the page's; `answer`: said instead of
// staging a part - a server down, one still at it; `unread`: its tapes can't
// be read.)
const fakeServer = (
	opts: {
		engine?: string;
		answer?: (ask: TapeAsk) => number | undefined;
		unread?: boolean;
	} = {},
) => {
	const kept = new Map<string, Uint8Array>();
	const asks: TapeAsk[] = [];
	const engine = opts.engine ?? ENGINE;
	const server: TapeServer = {
		engine: ENGINE,
		ask: async (body) => {
			const ask = readAsk(body);
			asks.push(ask);
			if (ask.engine !== engine) {
				return { status: 409, said: { error: `no engine ${ask.engine}` } };
			}
			const status = opts.answer?.(ask);
			if (status !== undefined) {
				return { status };
			}
			const hash = Array.from(
				new Uint8Array(
					await crypto.subtle.digest("SHA-256", ask.input as BufferSource),
				),
				(x) => x.toString(16).padStart(2, "0"),
			).join("");
			const name = (what: "tl" | "st") => tapeName(engine, hash, ask, what);
			if (kept.has(name("st"))) {
				return { status: 200, said: { done: true, kept: true } };
			}
			const st = await stagePart(ask.input, ask, async (tl) => {
				kept.set(name("tl"), tl);
			});
			kept.set(name("st"), st);
			return { status: 200, said: { done: true } };
		},
		get: async (name) => {
			if (opts.unread) {
				throw new Error("blocked");
			}
			return kept.get(name);
		},
	};
	return { server, asks, kept };
};

describe("3D: a game staged by the server", () => {
	beforeEach(() => {
		StagingWorker.asked = [];
		logged.length = 0;
		vi.stubGlobal("Worker", StagingWorker);
	});
	afterEach(() => {
		setTapeServer(undefined);
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("tapes", 50);
	// (No learned plays' weights to fetch here: the director's own plays.)
	const input = {
		events,
		players,
		step: false,
		learned: false,
		possession: false,
		oneEnd: true,
	};
	const parts = partsOf(events);
	const askedHere = (gid: number) =>
		StagingWorker.asked.filter((a) => a.gid === gid).map((a) => a.part?.from);
	// (Till it is so, or fails after 20 s.)
	const until = async (ok: () => boolean) => {
		for (let i = 0; i < 400 && !ok(); i++) {
			await new Promise((resolve) => setTimeout(resolve, 50));
		}
		assert.isTrue(ok());
	};
	// The whole game, each part as it comes.
	const whole = async (gid: number) => {
		let last: Staged | undefined;
		const first = await stageCourt(
			{ ...input, gid },
			{
				more: (tl) => {
					last = tl;
				},
			},
		);
		await until(() => last?.upTo === undefined && last !== undefined);
		// (Each part's strides in after it.)
		await new Promise((resolve) => setTimeout(resolve, 100));
		return { first, last: last! };
	};

	test("every part from the server, asked for at once: none staged here, the very same game", async () => {
		const gid = 61;
		const { server, asks } = fakeServer();
		setTapeServer(server);
		const { first, last } = await whole(gid);
		assert.isAbove(parts.length, 2);
		assert.deepEqual(askedHere(gid), []);
		assert.deepEqual(
			asks.map((a) => [a.from, a.to, a.last]),
			parts.map((p, k) => [p.from, p.to, k === parts.length - 1]),
		);
		assert.isDefined(first.upTo);
		assert.deepEqual(last.beats, compileStaged({ ...input, gid }).beats);
		// (Each man's strides through each part, read off the server's tape.)
		const runs = [...last.tracks.values()].flatMap((tr) => tr.moves);
		const kept = runs.filter((mv) => mv.strides !== undefined).length;
		assert.isAbove(kept, runs.length / 4);
		assert.isTrue(last.ball.every((seg) => seg.faces !== undefined));
		assert.strictEqual(
			logged.filter((l) => l.startsWith("server's tape of part")).length,
			parts.length,
		);
	}, 60_000);

	test("the server down: every part staged here", async () => {
		const gid = 62;
		const { server } = fakeServer({ answer: () => 500 });
		setTapeServer(server);
		const { last } = await whole(gid);
		assert.deepEqual(
			askedHere(gid),
			parts.map((p) => p.from),
		);
		assert.deepEqual(last.beats, compileStaged({ ...input, gid }).beats);
	}, 60_000);

	test("its tapes not to be read: staged here, and the server let be for the page", async () => {
		const { server, asks } = fakeServer({ unread: true });
		setTapeServer(server);
		await whole(63);
		assert.deepEqual(
			askedHere(63),
			parts.map((p) => p.from),
		);
		assert.isTrue(logged.some((l) => l.startsWith("tapes: off for this page")));
		const n = asks.length;
		await whole(64);
		assert.strictEqual(asks.length, n);
		assert.deepEqual(
			askedHere(64),
			parts.map((p) => p.from),
		);
	}, 60_000);

	test("the page's engine not on the server: staged here, and not asked again", async () => {
		const { server, asks } = fakeServer({ engine: "fedcba9876543210" });
		setTapeServer(server);
		const { last } = await whole(65);
		assert.deepEqual(
			askedHere(65),
			parts.map((p) => p.from),
		);
		assert.deepEqual(last.beats, compileStaged({ ...input, gid: 65 }).beats);
		assert.isTrue(
			logged.some((l) => l.startsWith("tapes: not asked for any more")),
		);
		const n = asks.length;
		assert.isAtLeast(n, 1);
		await whole(66);
		assert.strictEqual(asks.length, n);
	}, 60_000);

	// "To the last two minutes" while the server is still at the start: the
	// part jumped to read instead, nothing staged here.
	test("jumped past a part the server is still at: the part jumped to read instead", async () => {
		const gid = 67;
		const n = parts.length;
		const { server, asks } = fakeServer({
			answer: (ask) => (ask.from === 0 ? 202 : undefined),
		});
		setTapeServer(server);
		const want = { at: 0, jump: true, ahead: false };
		const first = stageCourt(
			{ ...input, gid },
			{ more: () => {}, wants: () => want },
		);
		await until(() => asks.length === n);
		want.at = n - 1;
		stagingWantsMore();
		const tl = await first;
		assert.isDefined(tl.from);
		assert.isUndefined(tl.upTo);
		assert.deepEqual(askedHere(gid), []);
		const own = (s: Staged) =>
			s.beats.filter((b) => b.i >= parts[n - 1]!.from).map((b) => b.i);
		assert.deepEqual(own(tl), own(compileStaged({ ...input, gid })));
	}, 60_000);
});
