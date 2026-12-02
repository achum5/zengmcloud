import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { fakeGame } from "./testGame.ts";
import { compileStaged, type StageInput } from "./director.ts";
import {
	type CourtPart,
	goesOn,
	mergeCourt,
	partsOf,
	type Staged,
} from "./parts.ts";
import { dropStagedCourt, stageCourt } from "./stageCourt.ts";
import { makeStager } from "./stager.ts";
import { startsOf } from "./starts.ts";

describe("3D: a staged game kept", () => {
	const { events, players } = fakeGame("kept-a", 40);
	// (No learned plays' weights to fetch here: the director's own plays.)
	// (The plays, as these were written for: every device now has the
	// possession sim, see possession/setting.ts.)
	const input = {
		events,
		players,
		gid: 7,
		step: false,
		learned: false,
		possession: false,
	};

	test("the same game asked for again is the same staging, not another", async () => {
		const a = stageCourt(input);
		// (A new array of the same events, as the page gets on coming back.)
		const b = stageCourt({ ...input, events: [...events] });
		assert.strictEqual(a, b);
		await a;
	}, 60_000);

	test("another game, or the same one let go, is staged afresh", async () => {
		const a = stageCourt(input);
		const other = fakeGame("kept-b", 40);
		const b = stageCourt({ ...input, ...other, gid: 8 });
		assert.notStrictEqual(a, b);
		await b;
		const c = stageCourt(input);
		assert.notStrictEqual(a, c);
		dropStagedCourt(7);
		assert.notStrictEqual(c, stageCourt(input));
	}, 60_000);
});

// A stand-in for the court's worker: stages what it is asked for, a moment
// later.
class StagingWorker {
	onmessage?: (event: { data: unknown }) => void;
	onerror?: unknown;
	static asked: StageInput[] = [];
	// (Put down by the phone on the next part after the first it is sent.)
	static dieOnce = false;
	constructor() {
		setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
	}
	postMessage(msg: { id: number; input?: StageInput }) {
		const input = msg.input;
		if (!input) {
			return;
		}
		StagingWorker.asked.push(input);
		if (StagingWorker.dieOnce && (input.part?.from ?? 0) > 0) {
			StagingWorker.dieOnce = false;
			setTimeout(
				() =>
					(this.onerror as ((e: unknown) => void) | undefined)?.({
						preventDefault() {},
					}),
				0,
			);
			return;
		}
		// (Sent - a copy, as a worker's is - then each man's strides through
		// it: see starts.ts.)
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

describe("3D: a game staged a period at a time", () => {
	beforeEach(() => {
		StagingWorker.asked = [];
		vi.stubGlobal("Worker", StagingWorker);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("kept-parts", 50);
	// (The baskets kept at the one end, as the whole game staged in one
	// piece has them: see halftime.test.ts.)
	const input = {
		events,
		players,
		gid: 21,
		step: false,
		possession: false,
		oneEnd: true,
	};

	test("the first part to play, then the game so far as each part comes", async () => {
		const seen: Staged[] = [];
		let done!: () => void;
		const all = new Promise<void>((resolve) => {
			done = resolve;
		});
		const first = await stageCourt(input, {
			more: (tl) => {
				seen.push(tl);
				if (tl.upTo === undefined) {
					done();
				}
			},
		});
		assert.isDefined(first.upTo);
		await all;
		assert.strictEqual(seen.length, 2);
		assert.isTrue(goesOn(first, seen[0]!));
		assert.isAbove(seen[0]!.upTo!, first.upTo!);
		// (One part asked for at a time, each once the one before is in.)
		assert.deepEqual(
			StagingWorker.asked.map((a) => a.part?.from),
			[0, first.upTo, seen[0]!.upTo],
		);
		const whole = compileStaged(input);
		assert.deepEqual(seen.at(-1)!.beats, whole.beats);
		// (Asked for again, the game as far as it is staged.)
		assert.strictEqual(await stageCourt(input), seen.at(-1));
		// Each man's strides through each part, in after it (see starts.ts).
		await new Promise((resolve) => setTimeout(resolve, 50));
		// (Kept where a run goes on from the one before.)
		const runs = [...seen.at(-1)!.tracks.values()].flatMap((tr) => tr.moves);
		const kept = runs.filter((mv) => mv.strides !== undefined).length;
		assert.isAbove(kept, runs.length / 4);
		assert.isTrue(seen.at(-1)!.ball.every((seg) => seg.faces !== undefined));
	}, 60_000);

	// The same game on every device (see sameMath.ts): a part a phone put the
	// worker down on is staged again the same way - not "not stepped", which
	// is another game.
	test("a worker put down mid-part: that part staged again the same way", async () => {
		StagingWorker.dieOnce = true;
		const stepped = { ...input, gid: 31, step: true };
		let done!: () => void;
		const all = new Promise<void>((resolve) => {
			done = resolve;
		});
		await stageCourt(stepped, {
			more: (tl) => {
				if (tl.upTo === undefined) {
					done();
				}
			},
		});
		await all;
		assert.isFalse(StagingWorker.dieOnce);
		const asked = StagingWorker.asked.filter((a) => a.gid === 31);
		const second = asked.filter((a) => a.part?.from === asked[1]!.part?.from);
		assert.strictEqual(second.length, 2);
		assert.isTrue(asked.every((a) => a.step === true));
	}, 60_000);

	// A clip of the game (a highlight, a recap's plays - see HighlightClip):
	// only the periods its lines are in, each staged just as the game's is.
	// (From halfway through a period: well on from its first moments - see
	// CLIP_LEAD_IN.)
	const halfway = (part: CourtPart) =>
		part.from + Math.floor((part.to - part.from) / 2);
	test("a clip: only the parts its lines are in, the first as soon as it is in", async () => {
		const parts = partsOf(events);
		const clip = { ...input, gid: 51 };
		const asked = () =>
			StagingWorker.asked.filter((a) => a.gid === 51).map((a) => a.part);
		let done!: (tl: Staged) => void;
		const rest = new Promise<Staged>((resolve) => {
			done = resolve;
		});
		const first = await stageCourt(
			clip,
			{ more: (tl) => done(tl) },
			{ from: halfway(parts[1]!), to: parts[2]!.from + 1 },
		);
		const both = await rest;
		assert.deepEqual(asked(), [parts[1], parts[2]]);
		// (Each man's strides through it in before it is shown: a clip cut
		// into its game - see starts.ts.)
		for (const tl of [first, both]) {
			assert.isTrue(tl.ball.every((seg) => seg.faces !== undefined));
			assert.isTrue(
				[...tl.tracks.values()].some((tr) =>
					tr.moves.some((mv) => mv.strides !== undefined),
				),
			);
		}
		assert.strictEqual(
			first.from,
			compileStaged({ ...clip, part: parts[1]!, last: false }).from,
		);
		assert.isTrue(goesOn(first, both));
		assert.isUndefined(both.upTo);
		// (Another play in the same periods: the same staging, staged once.)
		assert.strictEqual(
			await stageCourt(clip, undefined, {
				from: halfway(parts[1]!) + 1,
				to: parts[2]!.from + 2,
			}),
			both,
		);
		assert.strictEqual(asked().length, 2);
		// One from the period's first moments: the period before it staged
		// too, the clip's on the end of it - the game played on into it.
		const start = await stageCourt(clip, undefined, {
			from: parts[1]!.from,
			to: parts[1]!.from + 1,
		});
		assert.deepEqual(asked().slice(2), [parts[1], parts[0]]);
		const into = mergeCourt(
			compileStaged({ ...clip, part: parts[0]!, last: false }),
			compileStaged({ ...clip, part: parts[1]!, last: false }),
		);
		assert.deepEqual(start.took, into.took);
		assert.strictEqual(start.beats.length, into.beats.length);
		assert.strictEqual(start.beats[0]!.end, into.beats[0]!.end);
		// (And so is the next from then: the same staging.)
		assert.strictEqual(
			await stageCourt(clip, undefined, {
				from: parts[1]!.from + 1,
				to: parts[1]!.from + 2,
			}),
			start,
		);
		assert.strictEqual(asked().length, 4);
	}, 60_000);

	// A recap's next game staged ahead of its turn: not before the one on the
	// screen is all in - the worker one game at a time, it would slow that
	// one's periods to come.
	test("staged ahead: begun once what is under way is in", async () => {
		const parts = partsOf(events);
		const order = () =>
			StagingWorker.asked
				.filter((a) => a.gid === 52 || a.gid === 53)
				.map((a) => a.gid);
		let done!: () => void;
		const all = new Promise<void>((resolve) => {
			done = resolve;
		});
		await stageCourt(
			{ ...input, gid: 52 },
			{
				more: (tl) => {
					if (tl.upTo === undefined) {
						done();
					}
				},
			},
			{ from: 0, to: events.length - 1 },
		);
		const ahead = stageCourt({ ...input, gid: 53 }, undefined, {
			from: halfway(parts[2]!),
			to: halfway(parts[2]!) + 1,
		});
		await all;
		assert.deepEqual(order(), [52, 52, 52]);
		await ahead;
		assert.deepEqual(order(), [52, 52, 52, 53]);
	}, 60_000);

	test("a clip let go part way: given up, not staged on", async () => {
		const off = new AbortController();
		await stageCourt(
			{ ...input, gid: 54 },
			{ more: () => {}, signal: off.signal },
			{ from: 0, to: events.length - 1 },
		);
		off.abort();
		await new Promise((resolve) => setTimeout(resolve, 200));
		assert.isAtMost(StagingWorker.asked.filter((a) => a.gid === 54).length, 2);
	}, 60_000);

	test("let go: no more of it staged", async () => {
		const off = new AbortController();
		let more = 0;
		await stageCourt(
			{ ...input, gid: 22 },
			{ more: () => (more += 1), signal: off.signal },
		);
		// (Another game asked for, and this one's page gone.)
		void stageCourt({ ...input, gid: 23 }).catch(() => {});
		off.abort();
		await new Promise((resolve) => setTimeout(resolve, 200));
		// (The part it was on put down, and none asked for after it.)
		assert.strictEqual(more, 0);
		assert.isAtMost(StagingWorker.asked.filter((a) => a.gid === 22).length, 2);
	}, 60_000);
});

// A stand-in worker: answers the jobs it is sent, in order, when told to.
const fakeWorkers = () => {
	const made: {
		sent: number[];
		terminated: boolean;
		answer: () => void;
		// (The game, then - still on it - what comes after it: see `later`.)
		answerFirst: () => void;
		answerAfter: (more: unknown) => void;
		// (Says it is still at the game it is on - see stagingTick.ts.)
		alive: () => void;
		onmessage?: (event: { data: any }) => void;
	}[] = [];
	const spawn = () => {
		const w: (typeof made)[number] & {
			postMessage: (msg: { id: number; input: number }) => void;
			terminate: () => void;
			onerror?: unknown;
		} = {
			sent: [],
			terminated: false,
			postMessage(msg) {
				w.sent.push(msg.id);
				queue.push(msg);
			},
			terminate() {
				w.terminated = true;
			},
			answer() {
				const msg = queue.shift();
				if (msg) {
					w.onmessage?.({ data: { id: msg.id, timeline: msg.input * 10 } });
				}
			},
			answerFirst() {
				const msg = queue[0];
				if (msg) {
					w.onmessage?.({
						data: { id: msg.id, timeline: msg.input * 10, later: true },
					});
				}
			},
			answerAfter(more) {
				const msg = queue.shift();
				if (msg) {
					w.onmessage?.({ data: { id: msg.id, after: more } });
				}
			},
			alive() {
				const msg = queue[0];
				if (msg) {
					w.onmessage?.({ data: { id: msg.id, alive: true } });
				}
			},
		};
		const queue: { id: number; input: number }[] = [];
		made.push(w);
		setTimeout(() => {
			w.onmessage?.({ data: { ready: true } });
		}, 0);
		return w as unknown as Worker;
	};
	return { made, spawn };
};

// WHAT COMES AFTER IT (see starts.ts): the game handed over as soon as it is
// staged, and what the worker works out from it after - the next game asked
// for waiting behind that.
describe("3D: a staging and what comes after it", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", class {});
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const stagerOf = () => {
		const { made, spawn } = fakeWorkers();
		const stage = makeStager<number, number>({
			compile: (n) => n * 10,
			later: (tl) => tl + 1,
			spawn,
			what: "test",
		});
		return { made, stage };
	};

	test("the game first, what comes after it once it is in, the next behind it", async () => {
		const { made, stage } = stagerOf();
		const told: unknown[] = [];
		const a = stage(1, (more) => told.push(more));
		const b = stage(2, (more) => told.push(more));
		await new Promise((resolve) => setTimeout(resolve, 0));
		made[0]!.answerFirst();
		assert.strictEqual(await a, 10);
		assert.deepEqual(told, []);
		// (Still on the first: the second not answered yet.)
		made[0]!.answerAfter(11);
		assert.deepEqual(told, [11]);
		made[0]!.answerFirst();
		made[0]!.answerAfter(21);
		assert.strictEqual(await b, 20);
		assert.deepEqual(told, [11, 21]);
	}, 60_000);

	test("the worker put down before it is in: told it is not to be had", async () => {
		const { made, stage } = stagerOf();
		const told: unknown[] = [];
		const a = stage(1, (more) => told.push(more));
		const b = stage(2, (more) => told.push(more));
		await new Promise((resolve) => setTimeout(resolve, 0));
		made[0]!.answerFirst();
		assert.strictEqual(await a, 10);
		// (Not wanted after all, the worker still on it: put down.)
		stage.abandon(a);
		assert.isTrue(made[0]!.terminated);
		assert.deepEqual(told, [undefined]);
		// (The next to a fresh one.)
		made[1]!.answer();
		assert.strictEqual(await b, 20);
		assert.deepEqual(told, [undefined, undefined]);
	}, 60_000);

	test("no worker: staged here, and what comes after it worked out here", async () => {
		vi.unstubAllGlobals();
		vi.stubGlobal("Worker", undefined);
		const { stage } = stagerOf();
		let told: unknown;
		const a = stage(1, (more) => {
			told = more;
		});
		assert.strictEqual(await a, 10);
		await new Promise((resolve) => setTimeout(resolve, 0));
		assert.strictEqual(told, 11);
	}, 60_000);
});

describe("3D: a staging abandoned", () => {
	// (Workers to be had, as on a device - the stand-ins below.)
	beforeEach(() => {
		vi.stubGlobal("Worker", class {});
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	test("the one the worker is on: the worker put down, the rest sent to a fresh one", async () => {
		const { made, spawn } = fakeWorkers();
		const stage = makeStager<number, number>({
			compile: (n) => n * 10,
			spawn,
			what: "test",
		});
		const a = stage(1);
		const b = stage(2);
		let aFailed = false;
		a.catch(() => {
			aFailed = true;
		});
		stage.abandon(a);
		await Promise.resolve();
		assert.isTrue(aFailed);
		assert.isTrue(made[0]!.terminated);
		assert.strictEqual(made.length, 2);
		made[1]!.answer();
		assert.strictEqual(await b, 20);
	});

	test("one still queued: just not answered, the worker kept on", async () => {
		const { made, spawn } = fakeWorkers();
		const stage = makeStager<number, number>({
			compile: (n) => n * 10,
			spawn,
			what: "test",
		});
		const a = stage(1);
		const b = stage(2);
		b.catch(() => {});
		stage.abandon(b);
		assert.isFalse(made[0]!.terminated);
		made[0]!.answer();
		assert.strictEqual(await a, 10);
		// (Its answer, when it comes, goes nowhere.)
		made[0]!.answer();
	});
});

// A phone puts a worker down for the memory a whole game takes, and says
// nothing: the page was left on the warm-ups for good. A worker that goes
// quiet is taken for put down - the game handed back, the next to a fresh
// worker - while one still saying it is at it is left to it, however long.
describe("3D: a staging worker gone quiet", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", class {});
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});
	const stagerOf = () => {
		const { made, spawn } = fakeWorkers();
		const stage = makeStager<number, number>({
			compile: (n) => n * 10,
			spawn,
			what: "test",
		});
		return { made, stage };
	};

	test("still saying it is at it: left to it, however long it takes", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		await vi.advanceTimersByTimeAsync(1);
		for (let k = 0; k < 30; k++) {
			made[0]!.alive();
			await vi.advanceTimersByTimeAsync(10_000);
		}
		assert.isFalse(made[0]!.terminated);
		made[0]!.answer();
		assert.strictEqual(await a, 10);
	});

	test("quiet after saying it was at it: put down, the game handed back, the next to a fresh worker", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		let failed = "";
		a.catch((error: unknown) => {
			failed = String(error);
		});
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.alive();
		await vi.advanceTimersByTimeAsync(41_000);
		assert.include(failed, "worker died");
		assert.isTrue(made[0]!.terminated);
		const b = stage(2);
		assert.strictEqual(made.length, 2);
		await vi.advanceTimersByTimeAsync(1);
		made[1]!.answer();
		assert.strictEqual(await b, 20);
	});

	test("never a word: given a whole game's time, then handed back", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		let failed = "";
		a.catch((error: unknown) => {
			failed = String(error);
		});
		await vi.advanceTimersByTimeAsync(200_000);
		assert.strictEqual(failed, "");
		assert.isFalse(made[0]!.terminated);
		await vi.advanceTimersByTimeAsync(50_000);
		assert.include(failed, "worker died");
	});

	test("quiet while the page was away: given its time again, not put down", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		let failed = "";
		a.catch((error: unknown) => {
			failed = String(error);
		});
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.alive();
		// (The phone held the page two minutes: the clock moved on, the
		// timer due meanwhile fires as it comes back.)
		vi.setSystemTime(Date.now() + 112_000);
		await vi.advanceTimersByTimeAsync(41_000);
		assert.strictEqual(failed, "");
		assert.isFalse(made[0]!.terminated);
		made[0]!.alive();
		made[0]!.answer();
		assert.strictEqual(await a, 10);
	});

	test("still quiet after the page came back: put down", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		let failed = "";
		a.catch((error: unknown) => {
			failed = String(error);
		});
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.alive();
		vi.setSystemTime(Date.now() + 112_000);
		await vi.advanceTimersByTimeAsync(41_000);
		assert.strictEqual(failed, "");
		await vi.advanceTimersByTimeAsync(41_000);
		assert.include(failed, "worker died");
		assert.isTrue(made[0]!.terminated);
	});
});
