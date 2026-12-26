import { assert, describe, test } from "vitest";
import type { Through } from "./between.ts";
import { isLineItem } from "./director.ts";
import { makeFollow } from "./follow.ts";
import {
	KEY_PLAY_DEFAULTS,
	type KeySegment,
	planKeyPlays,
} from "./keyPlays.ts";
import { courtShow, onCursor, stepPlay } from "./playback.ts";
import { makePlayClock } from "./show.ts";
import { compile } from "./testGame.ts";

// THE PICTURE NEVER WAITS FOR THE PAGE (see show.ts goesBy): a page that hears
// each thing it is asked `behind` ms after - its court on a thread of its own,
// its frames worked out ahead of the screen - and that the court hears back
// from as long after that.

const FRAME = 1000 / 60;
type Page = {
	cursor: number;
	paused: boolean;
	skips: number;
};
type Frame = { now: number; t: number; replay: boolean; page: number };

const { tl, events } = compile("behind", 60);
const n = events.length;
const reel = planKeyPlays(
	tl,
	events,
	{ ...KEY_PLAY_DEFAULTS, on: true, minutes: 3 },
	{ rate: 1.5, numPeriods: 4 },
);

// Watched for `seconds`, whoever is watching doing `does` to the page as it
// goes.
const watch = ({
	behind,
	seconds,
	plan,
	through,
	does,
}: {
	behind: number;
	seconds: number;
	plan?: KeySegment[];
	through?: Through;
	does?: (now: number, page: Page, frames: Frame[]) => void;
}) => {
	const s = makePlayClock<any>(false, 0);
	const f = makeFollow();
	const page: Page = { cursor: 0, paused: false, skips: 0 };
	const heard: Page = { ...page };
	const said: string[] = [];
	// (What is under way, each way.)
	const toPage: { at: number; run: () => void }[] = [];
	const toCourt: { at: number; page: Page }[] = [];
	let lastSent = "";
	const frames: Frame[] = [];
	const on = (to: number, from: number) => {
		if (page.cursor < from) {
			return;
		}
		while (page.cursor < Math.min(n, to)) {
			let j = page.cursor;
			while (j < n && !isLineItem(events[j])) {
				j += 1;
			}
			page.cursor = Math.min(n, j + 1);
		}
	};
	let followNext = false;
	const follow = () => {
		onCursor(s, tl, {
			...heard,
			follower: false,
			keyPlan: plan,
			through,
		});
	};
	follow();
	for (let now = 0; now < seconds * 1000; now += FRAME) {
		while (toPage[0] && toPage[0].at <= now) {
			toPage.shift()!.run();
		}
		does?.(now, page, frames);
		const send = JSON.stringify(page);
		if (send !== lastSent) {
			lastSent = send;
			toCourt.push({ at: now + behind / 4, page: { ...page } });
		}
		// (Its controls heard, and a frame after them its cursor.)
		if (followNext) {
			followNext = false;
			follow();
		}
		while (toCourt[0] && toCourt[0].at <= now) {
			Object.assign(heard, toCourt.shift()!.page);
			followNext = true;
		}
		stepPlay(
			s,
			{
				cursor: heard.cursor,
				paused: heard.paused,
				rate: 1.5,
				follower: false,
				along: false,
				keyPlan: plan,
				through,
				eventsLength: n,
				onReady: (to = heard.cursor + 1, from = 0) => {
					said.push(`ready ${from}-${to}`);
					toPage.push({ at: now + behind, run: () => on(to, from) });
				},
				onJump: (to, from = 0) => {
					said.push(`jump ${from}-${to}`);
					toPage.push({ at: now + behind, run: () => on(to, from) });
				},
			},
			f,
			tl,
			false,
			now,
			now,
		);
		frames.push({
			now,
			t: s.t,
			replay: !!s.replay,
			page: page.cursor,
		});
	}
	return { frames, said, page, s };
};

// (Each frame's step of the game beside the time it was up: 1, as fast as it
// goes there. Not where it is cut past something.)
const steps = (frames: Frame[], reel?: Parameters<typeof courtShow>[1]) =>
	frames.slice(1).flatMap((b, i) => {
		const a = frames[i]!;
		if (a.replay || b.replay) {
			return [];
		}
		const by = (b.t - a.t) / (FRAME * 1.5 * courtShow(tl, reel).fastAt(a.t));
		return by > 3 ? [] : [{ by, t: a.t }];
	});

describe("the picture never waits for the page", () => {
	for (const [what, plan, through] of [
		["the whole game", undefined, undefined],
		["its key plays", reel, undefined],
		["its key plays, the rest run through", reel, "reel"],
	] as const) {
		test(`${what}: the same frames however long the page takes, never standing still`, () => {
			const quick = watch({ behind: 0, seconds: 90, plan, through });
			const slow = watch({ behind: 600, seconds: 90, plan, through });
			assert.deepEqual(
				slow.frames.map((x) => x.t),
				quick.frames.map((x) => x.t),
			);
			assert.deepEqual(slow.said, quick.said);
			assert.isAbove(slow.said.length, 20);
			const all = steps(slow.frames, { keyPlan: plan, through });
			assert.isAbove(all.length, 3000);
			for (const { by, t } of all) {
				// (Slowing or quickening a little within a frame.)
				assert.isAbove(by, 0.5, `at ${t}`);
			}
		});
	}

	test("each line up on the page as the picture seen gets to it", () => {
		const behind = 450;
		const { frames } = watch({ behind, seconds: 60 });
		const at = new Map<number, number>();
		for (const x of frames) {
			for (const b of tl.beats) {
				if (!at.has(b.i) && x.t >= b.actionStart) {
					at.set(b.i, x.now);
				}
			}
		}
		let lines = 0;
		for (const [i, now] of at) {
			const up = frames.find((x) => x.page > i)?.now;
			if (up !== undefined && now > 0) {
				lines += 1;
				assert.closeTo(up - now, behind, 2 * FRAME, `line ${i}`);
			}
		}
		assert.isAbove(lines, 10);
	});

	test("paused, it stops there - and goes on from there", () => {
		let from = 0;
		let to = 0;
		const { frames, page } = watch({
			behind: 400,
			seconds: 40,
			does: (now, p) => {
				if (now > 15_000 && !from) {
					from = now;
					p.paused = true;
				} else if (now > 20_000 && !to) {
					to = now;
					p.paused = false;
				}
			},
		});
		const still = frames.filter((x) => x.now > from + 150 && x.now < to);
		assert.strictEqual(new Set(still.map((x) => x.t)).size, 1);
		const t = still[0]!.t;
		// (The page up to there with it.)
		assert.strictEqual(
			still.at(-1)!.page,
			tl.beats.findLast((b) => b.actionStart <= t)!.i + 1,
		);
		const after = frames.filter((x) => x.now > to + 150);
		assert.isAtLeast(after[0]!.t, t);
		assert.isBelow(after[0]!.t, t + 1000);
		assert.isAbove(after.at(-1)!.t, t + 10_000);
		assert.isAbove(page.cursor, still.at(-1)!.page);
	});

	test("paused as a line is asked for: up on the page, and no further", () => {
		for (const late of [0, 5, 15, 26]) {
			let at = 0;
			let line = 0;
			const { frames } = watch({
				behind: 450,
				seconds: 30,
				does: (now, p, seen) => {
					const t = seen.at(-1)?.t ?? 0;
					const b = tl.beats.findLast((x) => x.actionStart <= t)!;
					if (!line && now > 12_000 && b.i >= p.cursor) {
						line = b.i;
						at = now + late * FRAME;
					}
					if (line && now >= at) {
						p.paused = true;
					}
				},
			});
			const still = frames.filter((x) => x.now > at + 200);
			assert.isAbove(still.length, 300);
			assert.strictEqual(new Set(still.map((x) => x.t)).size, 1, `${late}`);
			assert.isAbove(still.at(-1)!.page, line);
		}
	});

	test("gone back, what was asked from further on is not heard", () => {
		let back = 0;
		const { frames, page } = watch({
			behind: 450,
			seconds: 40,
			does: (now, p, seen) => {
				// (As the picture gets to a line, the page yet to hear.)
				const t = seen.at(-1)?.t ?? 0;
				const was = seen.at(-2)?.t ?? 0;
				if (
					!back &&
					now > 20_000 &&
					tl.beats.some((b) => b.actionStart > was && b.actionStart <= t)
				) {
					back = now;
					p.cursor = 0;
				}
			},
		});
		const just = frames.filter((x) => x.now > back && x.now < back + 400);
		assert.isTrue(just.every((x) => x.page === 0));
		const after = frames.filter((x) => x.now > back + 150);
		assert.isBelow(after[0]!.t, 1500);
		assert.isAbove(after.at(-1)!.t, 15_000);
		assert.isAbove(page.cursor, 1);
	});

	test("next play, just as a line is asked for: past what is left of it", () => {
		let at = 0;
		const { frames } = watch({
			behind: 450,
			seconds: 40,
			does: (now, p, seen) => {
				const t = seen.at(-1)?.t ?? 0;
				const was = seen.at(-2)?.t ?? 0;
				const b = tl.beats.find(
					(x) => x.actionStart > was && x.actionStart <= t && x.i > p.cursor,
				);
				if (!at && now > 15_000 && b) {
					at = now;
					p.cursor = b.i + 1;
					p.skips += 1;
				}
			},
		});
		const i = frames.findIndex((x) => x.now > at);
		for (let k = 1; k < frames.length; k++) {
			assert.isAtLeast(frames[k]!.t, frames[k - 1]!.t, `frame ${k}`);
		}
		const beat = tl.beats.findLast((b) => b.actionStart <= frames[i - 1]!.t)!;
		const soon = frames.find((x) => x.now > at + 200)!;
		assert.isAtLeast(soon.t, beat.end);
	});

	test("a page that let one go by is asked again", () => {
		let deaf = 0;
		const { frames, page } = watch({
			behind: 200,
			seconds: 40,
			does: (now, p) => {
				// (Stepped by another device for a moment, say: nothing taken.)
				if (now > 10_000 && now < 14_000) {
					deaf = deaf || p.cursor;
					p.cursor = deaf;
				}
			},
		});
		assert.isAbove(page.cursor, deaf + 5);
		const last = frames.at(-1)!;
		const due = tl.beats.filter((b) => b.actionStart < last.t - 1500).length;
		const up = tl.beats.filter((b) => b.i < last.page).length;
		assert.isAtLeast(up, due);
	});
});
