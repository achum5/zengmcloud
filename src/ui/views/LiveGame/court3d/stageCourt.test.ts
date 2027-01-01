import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { fakeGame, inParts } from "./testGame.ts";
import { compileStaged, type StageInput, stopGoing } from "./director.ts";
import {
	type CourtPart,
	goesOn,
	mergeCourt,
	partsOf,
	type Staged,
	startsPeriod,
} from "./parts.ts";
import {
	dropStagedCourt,
	partsWanted,
	stageCourt,
	besideNoMore,
	stageFirst,
	stagingWantsMore,
	stretchThrough,
	whenOutOfIt,
} from "./stageCourt.ts";
import { sameStaging, stagedFully } from "./follow.ts";
import { makeStager, makeStagerPool } from "./stager.ts";
import { startsOf } from "./starts.ts";
import { setStagedEarly } from "./stagingTick.ts";

// (A stand-in's word that it is up, on its way as a test ends: heard on that
// test's clock, not the next one's.)
afterEach(async () => {
	await new Promise((resolve) => setTimeout(resolve, 0));
});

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
	// (This game's part from this line never answered: still at it.)
	static stall: { gid: number; from: number } | undefined;
	// (Each part on a fresh one, with no director of its own - as a phone
	// short of memory has it: see stager.ts - and how each part's came to
	// it.)
	static fresh = false;
	static goneOn: (string | undefined)[] = [];
	// (Asked for, and not yet sent back: how many at most at once.)
	static at = 0;
	static mostAt = 0;
	static finishMs = 0;
	// (Lines gone through this slowly, by where the part begins: its
	// director told, and the part sent back, only then.)
	static slow: { from: number; ms: number } | undefined;
	// (Which worker each part went to.)
	static by: StagingWorker[] = [];
	constructor() {
		setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
	}
	postMessage(msg: { id: number; input?: StageInput }) {
		const input = msg.input;
		if (!input) {
			return;
		}
		StagingWorker.asked.push(input);
		StagingWorker.by.push(this);
		StagingWorker.at += 1;
		StagingWorker.mostAt = Math.max(StagingWorker.mostAt, StagingWorker.at);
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
		const stall = StagingWorker.stall;
		if (
			stall &&
			stall.gid === input.gid &&
			(input.part?.from ?? 0) === stall.from
		) {
			return;
		}
		// (Sent - a copy, as a worker's is - then each man's strides through
		// it: see starts.ts.)
		setTimeout(() => {
			if (StagingWorker.fresh) {
				stopGoing();
			}
			// (What it can tell before the part is in, as the worker does:
			// see stager.ts's serveStaging.)
			const slow =
				StagingWorker.slow?.from === input.part?.from
					? StagingWorker.slow!.ms
					: 0;
			setStagedEarly((early) => {
				const tell = () => {
					this.onmessage?.({ data: { id: msg.id, early } });
				};
				if (slow > 0) {
					setTimeout(tell, slow);
				} else {
					tell();
				}
			});
			let tl: ReturnType<typeof compileStaged>;
			try {
				tl = compileStaged(input);
			} finally {
				setStagedEarly(undefined);
			}
			StagingWorker.goneOn.push(tl.goneOn);
			const sent = structuredClone(tl);
			// (Its finish taking a while, as a real part's does.)
			setTimeout(() => {
				StagingWorker.at -= 1;
				this.onmessage?.({
					data: { id: msg.id, timeline: sent, later: true },
				});
				setTimeout(() => {
					this.onmessage?.({ data: { id: msg.id, after: startsOf(tl) } });
				}, 0);
			}, slow + StagingWorker.finishMs);
		}, 0);
	}
	terminate() {}
}

describe("3D: a game staged a period at a time", () => {
	beforeEach(() => {
		StagingWorker.asked = [];
		StagingWorker.stall = undefined;
		StagingWorker.fresh = false;
		StagingWorker.goneOn = [];
		StagingWorker.at = 0;
		StagingWorker.mostAt = 0;
		StagingWorker.finishMs = 0;
		StagingWorker.slow = undefined;
		StagingWorker.by = [];
		vi.stubGlobal("Worker", StagingWorker);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("kept-parts", 50);
	// (The baskets kept at the one end, as the whole game staged in one
	// piece has them: see halftime.test.ts.)
	// (Each test's game is one of its own, by its gid: one still watched is the
	// one asked for again - see stageCourt.ts watchedNow.)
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
		const parts = partsOf(events);
		assert.isAbove(parts.length, 4);
		assert.strictEqual(seen.length, parts.length - 1);
		assert.isTrue(goesOn(first, seen[0]!));
		assert.isAbove(seen[0]!.upTo!, first.upTo!);
		// (One part asked for at a time, each once the one before is in.)
		assert.deepEqual(
			StagingWorker.asked.map((a) => a.part?.from),
			[0, first.upTo, ...seen.slice(0, -1).map((tl) => tl.upTo)],
		);
		assert.deepEqual(
			StagingWorker.asked.map((a) => a.part?.from),
			parts.map((p) => p.from),
		);
		assert.deepEqual(seen.at(-1)!.beats, inParts(input).beats);
		// (Asked for again, the game as far as it is staged.)
		assert.strictEqual(await stageCourt(input), seen.at(-1));
		// Each man's strides through each part, in after it (see starts.ts).
		await new Promise((resolve) => setTimeout(resolve, 50));
		// (Kept where a run goes on from the one before.)
		const runs = [...seen.at(-1)!.tracks.values()].flatMap((tr) => tr.moves);
		const kept = runs.filter(
			(mv) => (mv.strides ?? mv.legs) !== undefined,
		).length;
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
		// (The last two periods, and the second part of the first - the
		// opening period in two: see parts.ts's openingCut.)
		const parts = partsOf(events).slice(-3);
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
					tr.moves.some((mv) => (mv.strides ?? mv.legs) !== undefined),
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

	// A recap's next game staged ahead of its turn: behind the one on the
	// screen - every period of that one sent to a worker before any of it.
	test("staged ahead: queued behind what is under way", async () => {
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
		await ahead;
		assert.deepEqual(order(), [...parts.map(() => 52), 53]);
	}, 60_000);

	// Let go part way (a recap started over, its page made again): staged
	// on, and asked for again, the same staging picked up where it was - no
	// part of it staged twice.
	test("a clip let go part way: staged on, the same picked up again", async () => {
		const off = new AbortController();
		const lines = { from: 0, to: events.length - 1 };
		await stageCourt(
			{ ...input, gid: 54 },
			{ more: () => {}, signal: off.signal },
			lines,
		);
		off.abort();
		await new Promise((resolve) => setTimeout(resolve, 50));
		let whole!: () => void;
		const all = new Promise<void>((resolve) => {
			whole = resolve;
		});
		const done = new AbortController();
		const again = await stageCourt(
			{ ...input, gid: 54 },
			{
				signal: done.signal,
				more: (tl) => {
					if (tl.upTo === undefined) {
						whole();
					}
				},
			},
			lines,
		);
		if (again.upTo === undefined) {
			whole();
		}
		await all;
		done.abort();
		assert.strictEqual(
			StagingWorker.asked.filter((a) => a.gid === 54).length,
			partsOf(events).length,
		);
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

	// (Till it is so, or fails after 20 s.)
	const until = async (ok: () => boolean) => {
		for (let i = 0; i < 400 && !ok(); i++) {
			await new Promise((resolve) => setTimeout(resolve, 50));
		}
		assert.isTrue(ok());
	};
	// A game staged a piece at a time, straight on (see stageCourt.ts):
	// the part the page is on first, then every part after it, one after
	// another, without the page asking - the very same game as staged in one
	// piece.
	const askedFor = (gid: number) =>
		StagingWorker.asked.filter((a) => a.gid === gid).map((a) => a.part?.from);
	const settle = () => new Promise((resolve) => setTimeout(resolve, 100));
	test("straight on: every part after the first staged unasked", async () => {
		const gid = 24;
		const seen: Staged[] = [];
		const inTheGame: boolean[] = [];
		const strided = (tl: Staged) => {
			inTheGame.push(tl.ball.every((seg) => seg.faces !== undefined));
		};
		strided(
			await stageCourt(
				{ ...input, gid },
				{
					more: (tl) => {
						seen.push(tl);
						strided(tl);
					},
					wants: () => ({ at: 0 }),
				},
			),
		);
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.deepEqual(
			askedFor(gid),
			partsOf(events).map((part) => part.from),
		);
		assert.deepEqual(seen.at(-1)!.beats, inParts({ ...input, gid }).beats);
		// (Each put on the game with every man's strides, never before them: see
		// STRIDES AHEAD.)
		assert.isTrue(inTheGame.every(Boolean));
	}, 60_000);

	// BUILT FIRST (see buildFirst.ts): the whole game from the part the page
	// is on, how far it is told as each part comes in, then the builder put
	// down - and the page asking for it then gets it whole, nothing staged
	// again.
	test("built whole first: every part, how far, then asked for it is there", async () => {
		const gid = 31;
		const told: number[] = [];
		const how = await stageFirst(
			{ ...input, gid },
			0,
			(done) => told.push(done),
			new AbortController().signal,
		);
		assert.strictEqual(how, "staged");
		assert.deepEqual(
			askedFor(gid),
			partsOf(events).map((part) => part.from),
		);
		assert.strictEqual(told.at(-1), 1);
		assert.isTrue(told.every((d, i) => i === 0 || d >= told[i - 1]!));
		const asked = StagingWorker.asked.length;
		const tl = await stageCourt({ ...input, gid });
		assert.isUndefined(tl.upTo);
		assert.deepEqual(tl.beats, inParts({ ...input, gid }).beats);
		assert.strictEqual(StagingWorker.asked.length, asked);
	}, 60_000);
	// ENOUGH OF IT FIRST: answered once the part its picture can start on is
	// in, nothing past it begun - and the page asking for the game then given
	// what there is and the rest as it comes, no part staged twice.
	test("the first part built first: the rest goes on after it, none of it twice", async () => {
		const gid = 33;
		const parts = partsOf(events);
		const told: number[] = [];
		const how = await stageFirst(
			{ ...input, gid },
			0,
			(done) => told.push(done),
			new AbortController().signal,
			() => 0,
		);
		assert.strictEqual(how, "staged");
		assert.strictEqual(told.at(-1), 1);
		await settle();
		assert.deepEqual(askedFor(gid), [0]);
		const seen: Staged[] = [];
		const tl = await stageCourt(
			{ ...input, gid },
			{ more: (more) => seen.push(more), wants: () => ({ at: 0 }) },
		);
		assert.strictEqual(tl.from ?? 0, 0);
		assert.isAtLeast(tl.upTo ?? events.length, parts[0]!.to + 1);
		await until(() => (seen.at(-1) ?? tl).upTo === undefined);
		assert.deepEqual(
			askedFor(gid),
			parts.map((part) => part.from),
		);
		assert.deepEqual(
			(seen.at(-1) ?? tl).beats,
			inParts({ ...input, gid }).beats,
		);
	}, 60_000);
	// NO ROOM FOR A BUILDER BESIDE THE PICTURE (see buildFirst.ts).
	test("no builder beside it any more: nothing more begun, told as it stands still, the rest built first from there", async () => {
		const gid = 34;
		const parts = partsOf(events);
		let waits = false;
		const page = new AbortController();
		const tl = await stageCourt(
			{ ...input, gid },
			{
				more: () => {},
				wants: () => ({ at: 0, waits, seen: (k) => k !== 1 }),
				signal: page.signal,
			},
		);
		assert.isDefined(tl.upTo);
		let ranOut: readonly boolean[] | undefined;
		let next: number | undefined;
		const letGo = besideNoMore();
		const stop = whenOutOfIt(gid, (seen, k) => {
			ranOut = seen;
			next = k;
		});
		await settle();
		const asked = askedFor(gid).length;
		assert.isBelow(asked, parts.length);
		await new Promise((resolve) => setTimeout(resolve, 1500));
		assert.strictEqual(askedFor(gid).length, asked);
		assert.isUndefined(ranOut);
		waits = true;
		await until(() => ranOut !== undefined);
		assert.deepEqual(
			ranOut,
			parts.map((_, k) => k !== 1),
		);
		assert.isAtLeast(next!, 1);
		// (Its picture gone, the rest built: none of it for nobody meanwhile.)
		stop();
		page.abort();
		await settle();
		assert.strictEqual(askedFor(gid).length, asked);
		const how = await stageFirst(
			{ ...input, gid },
			0,
			() => {},
			new AbortController().signal,
			undefined,
			true,
			ranOut,
		);
		assert.strictEqual(how, "staged");
		letGo();
		const whole = await stageCourt(
			{ ...input, gid },
			{ more: () => {}, wants: () => ({ at: 0, seen: (k) => k !== 1 }) },
		);
		assert.isUndefined(whole.upTo);
		assert.sameMembers(
			[...new Set(askedFor(gid))],
			parts.map((part) => part.from),
		);
	}, 60_000);
	test("no builder beside it any more, the league's clock on past what there is: told, with nothing stood still", async () => {
		const gid = 35;
		let at = 0;
		const page = new AbortController();
		const tl = await stageCourt(
			{ ...input, gid },
			{
				more: () => {},
				wants: () => ({ at, through: 0 }),
				signal: page.signal,
			},
		);
		assert.isDefined(tl.upTo);
		let ranOut = false;
		const letGo = besideNoMore();
		const stop = whenOutOfIt(gid, () => {
			ranOut = true;
		});
		await new Promise((resolve) => setTimeout(resolve, 1500));
		assert.isFalse(ranOut);
		at = 2;
		await until(() => ranOut);
		stop();
		page.abort();
		letGo();
		dropStagedCourt(gid);
	}, 60_000);
	// A STRETCH AT A TIME: a period built, its picture up with no builder beside
	// it, and at the end of that the next - the very same game.
	test("a stretch at a time: each period built with no picture up, nothing beside one, the same game", async () => {
		const gid = 36;
		const game = { ...input, gid };
		const parts = partsOf(events);
		const endOf = (k: number) => {
			let to = k;
			while (parts[to + 1] && !startsPeriod(events, parts[to + 1]!.from)) {
				to += 1;
			}
			return to;
		};
		assert.isBelow(endOf(0), parts.length - 1);
		const letGo = besideNoMore();
		let at = 0;
		let stretches = 0;
		let tl: Staged | undefined;
		for (;;) {
			const through = await stretchThrough(game, at);
			assert.strictEqual(through, endOf(at));
			stretches += 1;
			const first = new AbortController();
			const told: number[] = [];
			assert.strictEqual(
				await stageFirst(
					game,
					at,
					(done) => told.push(done),
					first.signal,
					() => through,
					true,
				),
				"staged",
			);
			assert.strictEqual(told.at(-1), 1);
			const page = new AbortController();
			let waits = false;
			const own = tl;
			tl = undefined;
			const now = await stageCourt(game, {
				more: (more) => {
					tl = more;
				},
				wants: () => ({ at, waits }),
				signal: page.signal,
			});
			tl ??= now;
			assert.isTrue(!own || own.staging === tl.staging);
			first.abort();
			await settle();
			assert.strictEqual(askedFor(gid).length, through + 1);
			if (through === parts.length - 1) {
				page.abort();
				break;
			}
			let next: number | undefined;
			const stop = whenOutOfIt(gid, (_, k) => {
				next = k;
			});
			await new Promise((resolve) => setTimeout(resolve, 1200));
			assert.isUndefined(next);
			waits = true;
			stagingWantsMore();
			await until(() => next !== undefined);
			assert.strictEqual(next, through + 1);
			assert.strictEqual(askedFor(gid).length, through + 1);
			stop();
			page.abort();
			at = next!;
		}
		letGo();
		assert.isAbove(stretches, 1);
		assert.isUndefined(tl.upTo);
		assert.deepEqual(
			askedFor(gid),
			parts.map((part) => part.from),
		);
		assert.deepEqual(tl.beats, inParts(game).beats);
		// (All of it there: up at once, to the end of it.)
		assert.strictEqual(await stretchThrough(game, 0), parts.length - 1);
		dropStagedCourt(gid);
	}, 60_000);
	test("a stretch: as many periods as there is enough of it to watch, and what is left after it", async () => {
		const game = { ...input, gid: 37 };
		const parts = partsOf(events);
		const share = (k: number) => (parts[k]!.to + 1) / events.length;
		const first = await stretchThrough(game, 0);
		const two = await stretchThrough(game, 0, share(first) + 0.01);
		assert.isAbove(two, first);
		assert.strictEqual(
			await stretchThrough(game, 0, 1 - share(first) + 0.01),
			parts.length - 1,
		);
		assert.strictEqual(
			await stretchThrough(game, first + 1),
			await stretchThrough(game, first + 1, 0.001),
		);
	}, 60_000);
	test("built first, let go of part way: no answer, nothing more staged for it", async () => {
		const gid = 32;
		const ac = new AbortController();
		const how = stageFirst({ ...input, gid }, 0, () => ac.abort(), ac.signal);
		assert.isUndefined(await how);
	}, 60_000);

	// (How each part's director came to it: handed on, or a period's first
	// line's own.)
	const cameTo = (parts: CourtPart[]) =>
		parts.map(({ from }) =>
			from === 0 || startsPeriod(events, from) ? "tip" : "handed",
		);

	// HANDED ON (see director.ts): each part's builder hands on its director
	// at the end of it, and the next part is asked for with it - so a fresh
	// builder, none of its own, goes on from there and never through the
	// game from the tip. Taken off each part as it comes in.
	test("each part asked for with the director the last handed on", async () => {
		StagingWorker.fresh = true;
		const gid = 26;
		const seen: Staged[] = [];
		await stageCourt(
			{ ...input, gid },
			{ more: (tl) => seen.push(tl), wants: () => ({ at: 0 }) },
		);
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		const asked = StagingWorker.asked.filter((a) => a.gid === gid);
		const parts = partsOf(events);
		assert.strictEqual(asked.length, parts.length);
		assert.isTrue(asked.every((a) => a.handOn === true));
		assert.isUndefined(asked[0]!.goOn);
		// (But for a period's first: that begins afresh - see parts.ts.)
		for (const a of asked.slice(1)) {
			assert.strictEqual(
				a.goOn?.next,
				startsPeriod(events, a.part!.from) ? undefined : a.part!.from,
			);
		}
		assert.deepEqual(StagingWorker.goneOn, cameTo(parts));
		assert.isTrue(
			seen.every((tl) => tl.handOn === undefined && tl.goneOn === undefined),
		);
		assert.deepEqual(seen.at(-1)!.beats, inParts({ ...input, gid }).beats);
	}, 60_000);

	// SIDE BY SIDE (see stageCourt.ts): the next part begun on another
	// builder the moment the director is told at the end of the one before's
	// lines, while that one finishes - from him, handed on - and the game
	// the very same game.
	test("side by side: the next part begun from the director told before the last is in", async () => {
		StagingWorker.fresh = true;
		StagingWorker.finishMs = 200;
		const gid = 29;
		const seen: Staged[] = [];
		await stageCourt({ ...input, gid, handOn: true } as typeof input, {
			more: (tl) => seen.push(tl),
			wants: () => ({ at: 0 }),
		});
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		const parts = partsOf(events);
		assert.deepEqual(
			askedFor(gid),
			parts.map((part) => part.from),
		);
		// (Two at work at once: the next asked for before the one before was
		// sent back.)
		assert.strictEqual(StagingWorker.mostAt, 2);
		assert.deepEqual(StagingWorker.goneOn, cameTo(parts));
		assert.deepEqual(seen.at(-1)!.beats, inParts({ ...input, gid }).beats);
	}, 60_000);

	// (Longer than a phone keeps a worker with nothing left to do: see
	// partsToCome.)
	test("side by side: a builder free before the next part's director is told is kept for it", async () => {
		StagingWorker.fresh = true;
		const parts = partsOf(events);
		StagingWorker.slow = { from: parts[1]!.from, ms: 2600 };
		const gid = 133;
		const seen: Staged[] = [];
		await stageCourt({ ...input, gid, handOn: true } as typeof input, {
			more: (tl) => seen.push(tl),
			wants: () => ({ at: 0 }),
		});
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.deepEqual(
			askedFor(gid),
			parts.map((part) => part.from),
		);
		assert.strictEqual(new Set(StagingWorker.by).size, 2);
	}, 60_000);

	test("side by side: jumped on to a part begun already, that part gone on with, not staged again", async () => {
		StagingWorker.fresh = true;
		// (Each on its way far longer than one takes to stage here: the stand-in
		// for a worker stages on this very thread, and holds up its timers.)
		StagingWorker.finishMs = 4000;
		const parts = partsOf(events);
		const gid = 134;
		const want = { at: 0 };
		const seen: Staged[] = [];
		await stageCourt({ ...input, gid, handOn: true } as typeof input, {
			more: (tl) => seen.push(tl),
			wants: () => want,
		});
		await until(() => askedFor(gid).includes(parts[3]!.from));
		// (The one before it still on its way.)
		assert.strictEqual(seen.length, 1);
		want.at = 3;
		StagingWorker.finishMs = 0;
		stagingWantsMore();
		await until(
			() =>
				seen.length > 0 && seen.at(-1)!.beats.at(-1)!.i >= parts.at(-1)!.from,
		);
		assert.deepEqual(
			askedFor(gid),
			parts.map((part) => part.from),
		);
		// (A picture of the game of its own, from that part.)
		assert.isDefined(seen[1]!.from);
	}, 60_000);

	// (A phone: nothing staged till its page's own start is over - see
	// stageCourt.ts START ORDER.)
	test("held till the page's own start is over", async () => {
		const gid = 25;
		const want = { at: 0, held: true };
		const first = stageCourt(
			{ ...input, gid },
			{ more: () => {}, wants: () => want },
		);
		await settle();
		assert.deepEqual(askedFor(gid), []);
		want.held = false;
		stagingWantsMore();
		await first;
		assert.deepEqual(askedFor(gid)[0], 0);
	}, 60_000);

	// "To the last two minutes": the part jumped to staged first, the ones
	// before it left out - and gone back to (a replay's rewind), the game
	// staged afresh from there.
	test("jumped on: the part jumped to staged first, the ones before left out", async () => {
		const gid = 126;
		const parts = partsOf(events);
		const n = parts.length;
		assert.isAbove(n, 2);
		const want = { at: n - 1 };
		const seen: Staged[] = [];
		const first = await stageCourt(
			{ ...input, gid },
			{ more: (tl) => seen.push(tl), wants: () => want },
		);
		await settle();
		assert.deepEqual(askedFor(gid), [parts[n - 1]!.from]);
		assert.isDefined(first.from);
		assert.isUndefined(first.upTo);
		// (Its plays, the game's own.)
		const whole = inParts({ ...input, gid });
		const own = (tl: Staged) =>
			tl.beats.filter((b) => b.i >= parts[n - 1]!.from).map((b) => b.i);
		assert.deepEqual(own(first), own(whole));
		assert.strictEqual(seen.length, 0);
		// Back to the start: another picture, the whole game staged from it.
		want.at = 0;
		stagingWantsMore();
		await until(
			() =>
				seen.length > 0 &&
				seen.at(-1)!.upTo === undefined &&
				seen.at(-1)!.from === undefined,
		);
		assert.isFalse(goesOn(first, seen[0]!));
		assert.deepEqual(seen.at(-1)!.beats, whole.beats);
	}, 60_000);

	// (See Wants' `seen`: the parts a reel only runs through.)
	test("parts nobody is to be seen in only laid out - and whole once somebody is", async () => {
		const gid = 128;
		const parts = partsOf(events);
		const n = parts.length;
		let rough = new Set([2, 3]);
		const want = { at: 0, seen: (k: number) => !rough.has(k) };
		const seen: Staged[] = [];
		const first = await stageCourt(
			{ ...input, gid },
			{ more: (tl) => seen.push(tl), wants: () => want },
		);
		await until(() => seen.at(-1)?.upTo === undefined && seen.length > 0);
		const asked = () => StagingWorker.asked.filter((a) => a.gid === gid);
		assert.deepEqual(
			asked().map((a) => a.rough === true),
			parts.map((_, k) => rough.has(k)),
		);
		const whole = inParts({ ...input, gid });
		const reel = seen.at(-1)!;
		assert.deepEqual(reel.rough, [parts[2]!, parts[3]!]);
		// (Every line at the same moment, whichever way it is staged.)
		assert.deepEqual(reel.beats, whole.beats);
		assert.strictEqual(reel.end, whole.end);
		// (Another court of the same game, all of it staged: nothing to say of
		// the parts only laid out, the same in the rest.)
		const said = (tl: Staged) => stagedFully(tl, parts, "v");
		assert.isTrue(sameStaging(said(reel), said(whole)).same);
		assert.strictEqual(said(reel).split(",")[2], "");
		// Watched on whole from the second part: the third and fourth again.
		const before = seen.length;
		want.at = 1;
		rough = new Set();
		stagingWantsMore();
		await until(() => seen.length > before && seen.at(-1)!.upTo === undefined);
		assert.isUndefined(seen.at(-1)!.rough);
		assert.isFalse(goesOn(first, seen.at(-1)!));
		assert.deepEqual(
			asked()
				.slice(n)
				.map((a) => [a.part!.from, a.rough === true]),
			parts.slice(1).map((p) => [p.from, false]),
		);
	}, 60_000);

	test("jumped past the part staging: put down, the part jumped to staged instead", async () => {
		const gid = 27;
		const parts = partsOf(events);
		const n = parts.length;
		StagingWorker.stall = { gid, from: 0 };
		const want = { at: 0 };
		const first = stageCourt(
			{ ...input, gid },
			{ more: () => {}, wants: () => want },
		);
		await until(() => askedFor(gid).length > 0);
		await settle();
		assert.deepEqual(askedFor(gid), [0]);
		want.at = n - 1;
		stagingWantsMore();
		const tl = await first;
		assert.deepEqual(askedFor(gid), [0, parts[n - 1]!.from]);
		assert.isDefined(tl.from);
	}, 60_000);

	// Following a league-mate's game (Alex's iPhone, 12-11): the part it is
	// on there staged first, as any page's - not the game from the tip, the
	// other device a period on by the time it was in - and the parts after
	// it as it goes on. What it staged says each part the other court's
	// staging from the tip says for it (see follow.ts stagedFully): the very
	// same game, checked part by part.
	test("following another device's game: the part it is on first, checked part by part", async () => {
		const gid = 28;
		const parts = partsOf(events);
		const n = parts.length;
		assert.isAbove(n, 2);
		const want = { at: 1 };
		const seen: Staged[] = [];
		const first = await stageCourt(
			{ ...input, gid },
			{ more: (tl) => seen.push(tl), wants: () => want },
		);
		assert.deepEqual(askedFor(gid)[0], parts[1]!.from);
		// The other device on into the next part: on with it.
		want.at = 2;
		stagingWantsMore();
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.deepEqual(
			askedFor(gid),
			parts.slice(1).map((p) => p.from),
		);
		// The game from the tip, staged straight through, as the other device
		// has it.
		dropStagedCourt(gid);
		const tip: Staged[] = [];
		await stageCourt(
			{ ...input, gid },
			{ more: (tl) => tip.push(tl), wants: () => ({ at: 0 }) },
		);
		await until(() => tip.length > 0 && tip.at(-1)!.upTo === undefined);
		assert.isUndefined(tip.at(-1)!.from);
		assert.isUndefined(tip.at(-1)!.fresh);
		const v = "2026.12.11.1300";
		const said = (tl: Staged) => stagedFully(tl, parts, v);
		const theirs = said(tip.at(-1)!);
		const ours = said(seen.at(-1)!);
		// (The part before the one it went to, not had: said as nothing.)
		const head = ours.slice(0, ours.indexOf("@"));
		assert.match(head, /^\|,[^,]+(,[^,]+)+$/);
		assert.isTrue(sameStaging(theirs, ours).same, `${theirs} / ${ours}`);
		assert.deepEqual(
			ours.split("|")[1]!.split(",").slice(1),
			theirs.split("|")[1]!.split(",").slice(1),
		);
		// (And a part said once is said the same as more come in: a court a
		// part behind the other is told nothing of another game.)
		const head0 = said(tip[0]!).split("|")[1]!.split("@")[0]!.split(",");
		assert.deepEqual(
			theirs.split("|")[1]!.split("@")[0]!.split(",").slice(0, head0.length),
			head0,
		);
		// (Its first part, as it came: the one part said, the rest to come.)
		const one = said(first);
		assert.isTrue(sameStaging(theirs, one).same, `${theirs} / ${one}`);
		// Another game there: told apart in the part both have.
		const other = theirs.replace(/,[^,@]+@/, ",zz@");
		assert.deepEqual(sameStaging(other, ours).part, n - 1);
	}, 120_000);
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

	test("never up: another in its place soon, once one has been, asked for all of it", async () => {
		const { made, stage } = stagerOf();
		const a = stage(1);
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.answer();
		assert.strictEqual(await a, 10);
		// (Put down, nothing left to do: the next to a fresh one, which never
		// says a word.)
		await vi.advanceTimersByTimeAsync(60_000);
		assert.isTrue(made[0]!.terminated);
		const b = stage(2);
		const c = stage(3);
		assert.strictEqual(made.length, 2);
		made[1]!.onmessage = undefined;
		await vi.advanceTimersByTimeAsync(9000);
		assert.isFalse(made[1]!.terminated);
		await vi.advanceTimersByTimeAsync(2000);
		assert.isTrue(made[1]!.terminated);
		assert.strictEqual(made.length, 3);
		assert.strictEqual(made[2]!.sent.length, 2);
		made[2]!.answer();
		made[2]!.answer();
		assert.deepEqual(await Promise.all([b, c]), [20, 30]);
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

// NOTHING LEFT TO STAGE (see stager.ts IDLE_MS): a worker kept on holds a
// phone's memory for the rest of the game - put down a while after its last
// staging, a fresh one for the next.
describe("3D: a staging worker with nothing left to do", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", class {});
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});
	const stagerOf = (coming?: () => boolean) => {
		const { made, spawn } = fakeWorkers();
		let idled = 0;
		const stage = makeStager<number, number>({
			compile: (n) => n * 10,
			later: (tl) => tl + 1,
			spawn,
			what: "test",
			idled: () => {
				idled += 1;
			},
			coming,
		});
		return { made, stage, idled: () => idled };
	};

	test("more on its way: kept on for it, put down once there is none", async () => {
		let coming = true;
		const { made, stage, idled } = stagerOf(() => coming);
		const a = stage(1);
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.answer();
		assert.strictEqual(await a, 10);
		await vi.advanceTimersByTimeAsync(65_000);
		assert.isFalse(made[0]!.terminated);
		coming = false;
		await vi.advanceTimersByTimeAsync(21_000);
		assert.isTrue(made[0]!.terminated);
		assert.strictEqual(idled(), 1);
	});

	test("put down a while after its last, and the next staged on a fresh one", async () => {
		const { made, stage, idled } = stagerOf();
		const a = stage(1, () => {});
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.answerFirst();
		assert.strictEqual(await a, 10);
		// (Still on what comes after it: kept on.)
		await vi.advanceTimersByTimeAsync(30_000);
		assert.isFalse(made[0]!.terminated);
		made[0]!.answerAfter(11);
		await vi.advanceTimersByTimeAsync(19_000);
		assert.isFalse(made[0]!.terminated);
		await vi.advanceTimersByTimeAsync(2000);
		assert.isTrue(made[0]!.terminated);
		assert.strictEqual(idled(), 1);
		const b = stage(2);
		assert.strictEqual(made.length, 2);
		await vi.advanceTimersByTimeAsync(1);
		made[1]!.answer();
		assert.strictEqual(await b, 20);
	});

	test("another asked for meanwhile: the same worker kept on", async () => {
		const { made, stage, idled } = stagerOf();
		const a = stage(1);
		await vi.advanceTimersByTimeAsync(1);
		made[0]!.answer();
		assert.strictEqual(await a, 10);
		await vi.advanceTimersByTimeAsync(15_000);
		const b = stage(2);
		await vi.advanceTimersByTimeAsync(15_000);
		assert.isFalse(made[0]!.terminated);
		made[0]!.answer();
		assert.strictEqual(await b, 20);
		assert.strictEqual(made.length, 1);
		await vi.advanceTimersByTimeAsync(21_000);
		assert.isTrue(made[0]!.terminated);
		assert.strictEqual(idled(), 1);
	});
});

// A RECAP'S GAME, ITS PERIODS SIDE BY SIDE (see makeStagerPool): each part
// to the first worker free, in the order asked; a worker free once what
// comes after a staging is in too.
describe("3D: stagings side by side", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", class {});
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const poolOf = (size: number) => {
		const { made, spawn } = fakeWorkers();
		const lost: number[] = [];
		const stage = makeStagerPool<number, number>(
			{ compile: (n) => n * 10, later: (tl) => tl + 1, spawn, what: "test" },
			() => size,
			(n) => lost.push(n),
		);
		return { made, stage, lost };
	};
	const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

	test("as many at once as there are workers, the rest as each is free", async () => {
		const { made, stage } = poolOf(2);
		const told: unknown[] = [];
		const a = stage(1, (m) => told.push(m));
		const b = stage(2, (m) => told.push(m));
		const c = stage(3, (m) => told.push(m));
		await tick();
		assert.strictEqual(made.length, 2);
		assert.strictEqual(stage.busy(), 3);
		// (The second worker done first: the third goes to it.)
		made[1]!.answerFirst();
		assert.strictEqual(await b, 20);
		assert.deepEqual(made[1]!.sent.length, 1);
		made[1]!.answerAfter(21);
		assert.deepEqual(told, [21]);
		await tick();
		assert.strictEqual(made[1]!.sent.length, 2);
		made[0]!.answerFirst();
		made[0]!.answerAfter(11);
		made[1]!.answerFirst();
		made[1]!.answerAfter(31);
		assert.strictEqual(await a, 10);
		assert.strictEqual(await c, 30);
		assert.deepEqual(told, [21, 11, 31]);
		assert.strictEqual(made.length, 2);
	});

	test("the one wanted soonest first, whichever was asked for first", async () => {
		const { made, stage } = poolOf(1);
		const later = stage(1, undefined, () => 2);
		const sooner = stage(2, undefined, () => 1);
		await new Promise((resolve) => setTimeout(resolve, 300));
		made[0]!.answerFirst();
		made[0]!.answerAfter(21);
		assert.strictEqual(await sooner, 20);
		await tick();
		made[0]!.answerFirst();
		made[0]!.answerAfter(11);
		assert.strictEqual(await later, 10);
	});

	// A game watched from the tip (see stageCourt.ts): its parts on the first
	// worker only, one after another - a clip's beside it on the next.
	test("one alone: on the first worker only, the others' on the rest", async () => {
		const { made, stage } = poolOf(2);
		const a = stage(1, undefined, undefined, true);
		const b = stage(2, undefined, undefined, true);
		await tick();
		// (The second waits for the first worker, not sent to the next.)
		assert.strictEqual(made.length, 1);
		assert.strictEqual(made[0]!.sent.length, 1);
		const c = stage(3);
		await tick();
		assert.strictEqual(made.length, 2);
		assert.strictEqual(made[1]!.sent.length, 1);
		made[0]!.answerFirst();
		made[0]!.answerAfter(11);
		assert.strictEqual(await a, 10);
		await tick();
		assert.strictEqual(made[0]!.sent.length, 2);
		made[0]!.answer();
		made[1]!.answer();
		assert.strictEqual(await b, 20);
		assert.strictEqual(await c, 30);
	});

	// THE DEVICE SHORT OF MEMORY (see memory.ts): a game for later not
	// begun till it eases; a worker that has staged one put down before the
	// next, the next to a fresh one.
	const shortPool = () => {
		const { made, spawn } = fakeWorkers();
		let short = true;
		let eased: (() => void)[] = [];
		const downs: number[] = [];
		const stage = makeStagerPool<number, number>(
			{ compile: (n) => n * 10, later: (tl) => tl + 1, spawn, what: "test" },
			() => 2,
			undefined,
			{
				short: () => short,
				eased: (fn) => {
					eased.push(fn);
				},
				down: () => downs.push(1),
			},
		);
		const ease = () => {
			short = false;
			const go = eased;
			eased = [];
			for (const fn of go) {
				fn();
			}
		};
		return { made, stage, downs, ease };
	};

	test("short of memory: one for later waits, one wanted now goes", async () => {
		const { made, stage, ease } = shortPool();
		const later = stage(1, undefined, () => 1);
		const now = stage(2, undefined, () => 0);
		await tick();
		assert.strictEqual(made.length, 1);
		assert.strictEqual(made[0]!.sent.length, 1);
		made[0]!.answer();
		assert.strictEqual(await now, 20);
		await tick();
		// (Still short: the one for later not sent.)
		assert.strictEqual(made.flatMap((w) => w.sent).length, 1);
		ease();
		await tick();
		assert.strictEqual(made.flatMap((w) => w.sent).length, 2);
		assert.strictEqual(made[0]!.sent.length, 2);
		made[0]!.answer();
		assert.strictEqual(await later, 10);
	});

	test("short of memory: a worker that has staged a part put down before the next", async () => {
		const { made, stage, downs } = shortPool();
		const a = stage(1, undefined, undefined, true);
		const b = stage(2, undefined, undefined, true);
		await tick();
		made[0]!.answerFirst();
		made[0]!.answerAfter(11);
		assert.strictEqual(await a, 10);
		await tick();
		// (The second part to a fresh worker, the first put down.)
		assert.isTrue(made[0]!.terminated);
		assert.strictEqual(downs.length, 1);
		assert.strictEqual(made.length, 2);
		assert.strictEqual(made[1]!.sent.length, 1);
		made[1]!.answer();
		assert.strictEqual(await b, 20);
	});

	test("what is wanted now staged alone: one for later begun once it is in", async () => {
		const { made, spawn } = fakeWorkers();
		const stage = makeStagerPool<number, number>(
			{ compile: (n) => n * 10, later: (tl) => tl + 1, spawn, what: "test" },
			() => 2,
			undefined,
			{ short: () => false, eased: () => {}, nowAlone: () => true },
		);
		const now = stage(2, undefined, () => 0);
		const later = stage(1, undefined, () => 1);
		await tick();
		// (No second worker beside the one wanted now.)
		assert.strictEqual(made.length, 1);
		assert.strictEqual(made[0]!.sent.length, 1);
		made[0]!.answer();
		assert.strictEqual(await now, 20);
		await tick();
		assert.strictEqual(made.flatMap((w) => w.sent).length, 2);
		made.at(-1)!.answer();
		assert.strictEqual(await later, 10);
	});

	test("one still waiting for a worker, let go: never sent", async () => {
		const { made, stage } = poolOf(1);
		const told: unknown[] = [];
		const a = stage(1);
		const b = stage(2, (m) => told.push(m));
		let failed = false;
		b.catch(() => {
			failed = true;
		});
		stage.abandon(b);
		await tick();
		assert.isTrue(failed);
		assert.deepEqual(told, [undefined]);
		made[0]!.answerFirst();
		made[0]!.answerAfter(11);
		assert.strictEqual(await a, 10);
		assert.strictEqual(made[0]!.sent.length, 1);
	});

	test("a worker put down while another was at it: one at a time from then on", async () => {
		const { made, stage, lost } = poolOf(2);
		const a = stage(1);
		const b = stage(2);
		a.catch(() => {});
		await tick();
		await tick();
		(made[0] as any).onerror({ preventDefault() {} });
		let failed = "";
		await a.catch((error: unknown) => {
			failed = String(error);
		});
		assert.include(failed, "worker died");
		assert.deepEqual(lost, [2]);
		assert.strictEqual(stage.most(), 1);
		const c = stage(3);
		const d = stage(4);
		made[1]!.answerFirst();
		made[1]!.answerAfter(21);
		assert.strictEqual(await b, 20);
		await tick();
		// (One at a time: the next not sent till that one is in.)
		const sent = made.slice(2).reduce((n, w) => n + w.sent.length, 0);
		assert.strictEqual(sent + made[1]!.sent.length - 1, 1);
		void c;
		void d;
	});
});

// WHICH OF A GAME'S PERIODS A RECAP'S PLAYS WANT: the ones they are in, and
// the one before a play from a period's first seconds (see CLIP_LEAD_IN).
describe("3D: the periods a recap's plays are in", () => {
	const line = (clock: number) => ({ type: "fga", clock });
	const period = () => ({ type: "period" });
	// Four periods of 10 lines, each its clock from 720 down - a part each.
	const events: any[] = [];
	for (let q = 0; q < 4; q++) {
		for (let i = 0; i < 10; i++) {
			events.push(line(720 - i * 10));
		}
		if (q < 3) {
			events.push(period());
		}
	}
	const parts = partsWanted(events, { from: 0, to: events.length - 1 });

	test("only the periods with plays in them", () => {
		const want = partsWanted(events, {
			from: 3,
			to: 40,
			picks: [
				{ from: 3, to: 4 },
				{ from: 38, to: 40 },
			],
		});
		assert.deepEqual(want, [parts[0], parts[3]]);
	});

	test("a play from a period's first seconds: the period before it too", () => {
		// (Line 33: the fourth period's first line, nothing off its clock.)
		const want = partsWanted(events, {
			from: 3,
			to: 34,
			picks: [
				{ from: 3, to: 4 },
				{ from: 33, to: 34 },
			],
		});
		assert.deepEqual(want, [parts[0], parts[2], parts[3]]);
	});

	test("no recap's plays: every period from the first line to the last", () => {
		assert.deepEqual(partsWanted(events, { from: 3, to: 25 }), [
			parts[0],
			parts[1],
			parts[2],
		]);
	});
});

// A CLIP NOT ASKED FOR AGAIN IN A WHILE, NOR WATCHED: let go - a phone holds
// it as the page's memory (see stageCourt.ts CLIP_KEEP_MS) - and staged
// afresh if it is asked for after all.
describe("3D: a clip kept a while", () => {
	beforeEach(() => {
		StagingWorker.asked = [];
		StagingWorker.stall = undefined;
		vi.stubGlobal("Worker", StagingWorker);
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("kept-clip", 30);
	const clip = {
		events,
		players,
		gid: 56,
		step: false,
		possession: false,
		oneEnd: true,
	};
	const lines = { from: 0, to: 2 };
	// (Watched by a page that is then gone.)
	const watchedOnce = async () => {
		const off = new AbortController();
		const tl = stageCourt(clip, { more: () => {}, signal: off.signal }, lines);
		await vi.advanceTimersByTimeAsync(1000);
		off.abort();
		return tl;
	};

	test("asked for again meanwhile: the same, and kept from then; then let go", async () => {
		const asked = () => StagingWorker.asked.length;
		const tl = await watchedOnce();
		const n = asked();
		await vi.advanceTimersByTimeAsync(8 * 60_000);
		assert.strictEqual(await watchedOnce(), tl);
		await vi.advanceTimersByTimeAsync(8 * 60_000);
		assert.strictEqual(await watchedOnce(), tl);
		assert.strictEqual(asked(), n);
		await vi.advanceTimersByTimeAsync(11 * 60_000);
		assert.notStrictEqual(await watchedOnce(), tl);
		assert.isAbove(asked(), n);
	}, 60_000);
});
