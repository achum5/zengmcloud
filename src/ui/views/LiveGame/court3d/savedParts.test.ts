import "fake-indexeddb/auto";
import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { fakeGame } from "./testGame.ts";
import { compileStaged, type StageInput } from "./director.ts";
import { haveOf } from "./clockJoin.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";
import {
	allSaved,
	gamesKept,
	openSaved,
	savedGameOf,
	savePart,
} from "./savedParts.ts";
import {
	dropStagedCourt,
	isLight,
	keepParts,
	leftToBuild,
	pagePlaying,
	quietPicture,
	stageAhead,
	stageCourt,
	stageFirst,
	stageSoon,
	stagingWantsMore,
} from "./stageCourt.ts";
import { shotSpots } from "./shotSpots.ts";
import { startsOf } from "./starts.ts";
import { partsHearer } from "./partsHeard.ts";
import { partsTeller } from "./threadParts.ts";

// A stand-in for the court's worker: stages what it is asked for, a moment
// later - sent a copy, as a worker's is, then each man's strides through it.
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
			const tl: Staged = compileStaged(input);
			tl.spots = shotSpots(tl);
			this.onmessage?.({
				data: { id: msg.id, timeline: structuredClone(tl), later: true },
			});
			setTimeout(() => {
				this.onmessage?.({
					data: { id: msg.id, after: structuredClone(startsOf(tl)) },
				});
			}, 0);
		}, 0);
	}
	terminate() {}
}

const until = async (ok: () => boolean) => {
	for (let i = 0; i < 400 && !ok(); i++) {
		await new Promise((resolve) => setTimeout(resolve, 50));
	}
	assert.isTrue(ok());
};

// The whole game, as its page is told it part by part.
const watched = async (input: Parameters<typeof stageCourt>[0]) => {
	const seen: Staged[] = [];
	await stageCourt(input, {
		more: (tl) => seen.push(tl),
		wants: () => ({ at: 0 }),
	});
	await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
	return seen.at(-1)!;
};
// The game as every device has it, a part at a time, none of it from the
// device (whole in one go it is not: each period of it begins at a time of its
// own - see parts.ts's EACH PERIOD BEGINS AFRESH).
const partByPart = (input: StageInput) => {
	const parts = partsOf(input.events);
	return parts
		.map((part, k) =>
			compileStaged({ ...input, part, last: k === parts.length - 1 }),
		)
		.reduce((had, tl) => mergeCourt(had, tl));
};
// (What it is, without which staging it was.)
const bare = (tl: Staged) => {
	const { staging: _, ...rest } = tl as Staged & { staging?: number };
	return rest;
};

describe("3D: a game's parts saved on the device", () => {
	beforeEach(() => {
		StagingWorker.asked = [];
		vi.stubGlobal("Worker", StagingWorker);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("saved-parts", 50);
	const input = {
		events,
		players,
		gid: 61,
		step: false,
		possession: false,
		oneEnd: true,
	};
	const asked = (gid: number) =>
		StagingWorker.asked.filter((a) => a.gid === gid).length;

	test("watched again on a fresh page: read back, no worker, the same game to the bit", async () => {
		const first = await watched(input);
		assert.strictEqual(asked(61), partsOf(events).length);
		// (Each part's strides saved as they come.)
		await new Promise((resolve) => setTimeout(resolve, 200));
		// (The page let go of, the game with it: a page loaded afresh.)
		dropStagedCourt(61);
		StagingWorker.asked = [];
		const again = await watched(input);
		assert.strictEqual(asked(61), 0);
		assert.notStrictEqual(again, first);
		assert.deepEqual(bare(again), bare(first));
		assert.deepEqual(again.beats, partByPart(input).beats);
	}, 120_000);

	test("its page gone, all of it saved: let go of here at once, read back when watched again", async () => {
		const left = { ...input, gid: 63 };
		const page = new AbortController();
		const seen: Staged[] = [];
		await stageCourt(left, {
			more: (tl) => seen.push(tl),
			wants: () => ({ at: 0 }),
			signal: page.signal,
		});
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		const first = seen.at(-1)!;
		// (Each part's strides saved as they come.)
		await new Promise((resolve) => setTimeout(resolve, 200));
		page.abort();
		await new Promise((resolve) => setTimeout(resolve, 500));
		StagingWorker.asked = [];
		const again = await watched(left);
		// (Not the copy the page had - that one let go of - but the same game.)
		assert.strictEqual(asked(63), 0);
		const staging = (tl: Staged) =>
			(tl as Staged & { staging?: number }).staging;
		assert.notStrictEqual(staging(again), staging(first));
		assert.deepEqual(bare(again), bare(first));
	}, 120_000);

	test("said to a court on a thread of its own: let go of here, whole again for the next court", async () => {
		keepParts(() => true);
		try {
			const game = { ...input, gid: 74 };
			const page = new AbortController();
			const seen: Staged[] = [];
			const hearing = () => {
				const there: Staged[] = [];
				const hear = partsHearer((tl) => there.push(tl));
				return { there, tell: partsTeller((m) => hear(structuredClone(m))) };
			};
			const a = hearing();
			const more = (tl: Staged) => {
				seen.push(tl);
				a.tell(tl);
			};
			void stageCourt(game, {
				more,
				wants: () => ({ at: 0 }),
				signal: page.signal,
			}).then(more);
			await until(
				() =>
					a.there.at(-1)?.end !== undefined && seen.at(-1)!.upTo === undefined,
			);
			const here = seen.at(-1)!;
			await until(() => isLight(here));
			assert.strictEqual(here.tracks.size, 0);
			const whole = partByPart(game);
			const { spots: _, ...there } = bare(a.there.at(-1)!);
			assert.deepEqual(there.beats, whole.beats);
			assert.deepEqual(here.beats, whole.beats);

			// (Its page's next court, one on the page: all of it, and the same.)
			StagingWorker.asked = [];
			const again = await stageCourt(game, {
				more: () => {},
				wants: () => ({ at: 0 }),
			});
			page.abort();
			assert.strictEqual(asked(74), 0);
			assert.isFalse(isLight(again));
			assert.strictEqual(again.staging, here.staging);
			const { spots: _s, ...rest } = bare(again);
			assert.deepEqual(rest, there);

			// (And one on another thread, said it from its first part.)
			const b = hearing();
			b.tell(again);
			assert.deepEqual(bare(b.there.at(-1)!).tracks, there.tracks);
			await until(() => isLight(again));
			// (Said what was let go of: read back first.)
			const c = hearing();
			c.tell(again);
			await until(() => c.there.length > 0);
			assert.deepEqual(bare(c.there.at(-1)!).tracks, there.tracks);
		} finally {
			keepParts(() => false);
			dropStagedCourt(74);
		}
	}, 120_000);

	test("staged ahead: all of it saved and let go of, then read back with no worker", async () => {
		const ahead = { ...input, gid: 62 };
		assert.isTrue(await stageAhead(ahead));
		assert.strictEqual(asked(62), partsOf(events).length);
		// (Already saved: nothing staged.)
		StagingWorker.asked = [];
		assert.isFalse(await stageAhead(ahead));
		const got = await watched(ahead);
		assert.strictEqual(asked(62), 0);
		assert.deepEqual(got.beats, partByPart(ahead).beats);
	}, 120_000);

	test("saved here: the part its page is on read back during the page's own start, the rest after it", async () => {
		const saved = { ...input, gid: 65 };
		assert.isTrue(await stageAhead(saved));
		StagingWorker.asked = [];
		const parts = partsOf(events);
		assert.isAbove(parts.length, 1);
		const want = { at: 0, held: true };
		const seen: Staged[] = [];
		const first = await stageCourt(saved, {
			more: (tl) => seen.push(tl),
			wants: () => want,
		});
		assert.strictEqual(first.upTo, parts[0]!.to + 1);
		await new Promise((resolve) => setTimeout(resolve, 200));
		assert.strictEqual(seen.length, 0);
		want.held = false;
		stagingWantsMore();
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.strictEqual(asked(65), 0);
	}, 120_000);

	test("staged ahead, a picture playing on a phone: nothing of it till the picture stops", async () => {
		// (A phone's page: one builder or two - see stagersHere.)
		vi.stubGlobal("navigator", {
			userAgent: "iPhone",
			maxTouchPoints: 5,
			hardwareConcurrency: 4,
		});
		const over = pagePlaying();
		const ahead = { ...input, gid: 66 };
		const done = stageAhead(ahead);
		await new Promise((resolve) => setTimeout(resolve, 300));
		assert.strictEqual(asked(66), 0);
		over();
		assert.isTrue(await done);
		assert.strictEqual(asked(66), partsOf(events).length);
	}, 120_000);

	test("likely to be next, a picture playing on a phone: those parts of it saved, no more", async () => {
		vi.stubGlobal("navigator", {
			userAgent: "iPhone",
			maxTouchPoints: 5,
			hardwareConcurrency: 4,
		});
		assert.isFalse(quietPicture());
		const over = pagePlaying();
		assert.isTrue(quietPicture());
		const next = { ...input, gid: 68 };
		const parts = partsOf(events);
		assert.isAbove(parts.length, 3);
		const go = new AbortController();
		assert.isTrue(
			await stageSoon(
				next,
				() => ({ at: 1, through: 2 }),
				() => 2,
				go.signal,
			),
		);
		assert.strictEqual(await leftToBuild(next, 1, 2), 0);
		assert.isAbove(await leftToBuild(next, 1), 0);
		const staged = new Set(
			StagingWorker.asked.filter((a) => a.gid === 68).map((a) => a.part!.from),
		);
		assert.sameMembers([...staged], [parts[1]!.from, parts[2]!.from]);
		// (Further on later: only what isn't here.)
		StagingWorker.asked = [];
		assert.isTrue(
			await stageSoon(
				next,
				() => ({ at: 2, through: 3 }),
				() => 2,
				go.signal,
			),
		);
		assert.sameMembers(
			[...new Set(StagingWorker.asked.map((a) => a.part!.from))],
			[parts[3]!.from],
		);
		// (Nor any of it once it is there.)
		StagingWorker.asked = [];
		assert.isTrue(
			await stageSoon(
				next,
				() => ({ at: 1, through: 3 }),
				() => 2,
				go.signal,
			),
		);
		assert.strictEqual(asked(68), 0);
		// (Its page up: the very game, those parts read back.)
		over();
		const seen: Staged[] = [];
		await stageCourt(next, {
			more: (tl) => seen.push(tl),
			wants: () => ({ at: 1 }),
		});
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.strictEqual(asked(68), parts.length - 4);
	}, 120_000);

	test("likely to be next, not wanted any more: not gone on with", async () => {
		const next = { ...input, gid: 69 };
		const over = pagePlaying();
		const go = new AbortController();
		const all = stageSoon(
			next,
			() => ({ at: 0, through: 3 }),
			() => 2,
			go.signal,
		);
		await until(() => asked(69) > 0);
		go.abort();
		assert.isFalse(await all);
		await new Promise((resolve) => setTimeout(resolve, 200));
		assert.isBelow(asked(69), 4);
		// (Nor beside another game's page, building what that comes up on.)
		const again = stageSoon(
			{ ...input, gid: 70 },
			() => ({ at: 0, through: 3 }),
			() => 2,
			new AbortController().signal,
		);
		await until(() => asked(70) > 0);
		const page = new AbortController();
		const first = stageFirst(
			{ ...input, gid: 71 },
			0,
			() => {},
			page.signal,
			() => 1,
		);
		assert.isFalse(await again);
		assert.strictEqual(await first, "staged");
		page.abort();
		// (Begun from further on than its own page then is: that part too, before
		// its picture comes up.)
		const parts = partsOf(events);
		const next2 = { ...input, gid: 72 };
		const soon = stageSoon(
			next2,
			() => ({ at: 2, through: 3 }),
			() => 2,
			new AbortController().signal,
		);
		await until(() => asked(72) > 0);
		const its = new AbortController();
		assert.strictEqual(
			await stageFirst(
				next2,
				1,
				() => {},
				its.signal,
				() => 2,
			),
			"staged",
		);
		await soon;
		const tl = await stageCourt(next2, {
			more: () => {},
			signal: its.signal,
			wants: () => ({ at: 1, through: 2 }),
		});
		assert.isAtMost(haveOf(tl)!.line, parts[1]!.to);
		its.abort();
		over();
	}, 120_000);

	test("staged ahead, no longer wanted as it is about to begin: not begun", async () => {
		const ahead = { ...input, gid: 67 };
		let said = false;
		await stageAhead(ahead, 0, () => false).catch(() => {
			said = true;
		});
		assert.isTrue(said);
		assert.strictEqual(asked(67), 0);
	}, 120_000);

	test("staged ahead from where it is on the league's clock: the rest of it, from there", async () => {
		const live = { ...input, gid: 64 };
		const parts = partsOf(events);
		const at = parts.length - 2;
		assert.strictEqual(await leftToBuild(live, at), 1);
		assert.isTrue(await stageAhead(live, at));
		assert.strictEqual(asked(64), 2);
		assert.strictEqual(await leftToBuild(live, at), 0);
		assert.strictEqual(await leftToBuild(live, at + 1), 0);
		const left = await leftToBuild(live, 0);
		assert.isAbove(left, 0);
		assert.isBelow(left, 1);
		// (Its page, coming in on it there: all read back.)
		StagingWorker.asked = [];
		const seen: Staged[] = [];
		await stageCourt(live, {
			more: (tl) => seen.push(tl),
			wants: () => ({ at }),
		});
		await until(() => seen.length > 0 && seen.at(-1)!.upTo === undefined);
		assert.strictEqual(asked(64), 0);
		// (From the part it is on: its first line whole in it - one it joins
		// live has begun by then - or the line that starts its period, which
		// comes with it, where it is first in one.)
		const { line } = haveOf(seen.at(-1)!)!;
		const { from, to } = parts[at]!;
		assert.isAtLeast(
			line,
			events[from - 1]!.type === "period" ? from - 1 : from,
		);
		assert.isAtMost(line, to);
	}, 120_000);

	test("its page's own start under way: the next part, soon on the clock, read back all the same - not those after it", async () => {
		const live = { ...input, gid: 69 };
		const parts = partsOf(events);
		assert.isTrue(await stageAhead(live, 0));
		StagingWorker.asked = [];
		const its = new AbortController();
		const want = {
			at: 0,
			held: true,
			hand: (k: number) => (k <= 1 ? 0.5 : 2),
		};
		const seen: Staged[] = [];
		await stageCourt(live, {
			more: (tl) => seen.push(tl),
			signal: its.signal,
			wants: () => want,
		});
		await until(() => seen.length > 0);
		await new Promise((resolve) => setTimeout(resolve, 300));
		assert.strictEqual(seen.at(-1)!.upTo, parts[1]!.to + 1);
		want.held = false;
		stagingWantsMore();
		await until(() => seen.at(-1)!.upTo === undefined);
		assert.strictEqual(asked(69), 0);
		its.abort();
	}, 120_000);

	test.each([
		["a phone", true, 6],
		["a computer", false, 8],
	])(
		"%s: the last few games kept, the oldest let go of",
		async (what, finger, kept) => {
			vi.stubGlobal("matchMedia", (query: string) => ({
				matches: finger && query.includes("coarse"),
				addEventListener: () => {},
				removeEventListener: () => {},
			}));
			assert.strictEqual(gamesKept(), kept);
			await openSaved();
			const part = { from: 0, to: 1 };
			const games = Array.from({ length: kept + 1 }, (_, i) =>
				savedGameOf(`${what}-${i}`, 900 + i),
			);
			for (const game of games) {
				savePart(game, part, "tl", { i: game.gid }, 1);
				savePart(game, part, "starts", { i: game.gid }, 1);
				await new Promise((resolve) => setTimeout(resolve, 30));
			}
			await new Promise((resolve) => setTimeout(resolve, 100));
			assert.isFalse(await allSaved(games[0]!, [part]));
			for (const game of games.slice(1)) {
				assert.isTrue(await allSaved(game, [part]));
			}
		},
	);
});
