import { assert, describe, test } from "vitest";
import { planCondensed } from "./condensed.ts";
import { skippedIn } from "./coverage.ts";
import { isLineItem, type CourtTimeline, type RawEvent } from "./director.ts";
import { makeFollow } from "./follow.ts";
import {
	KEY_PLAY_DEFAULTS,
	planKeyPlays,
	type KeySegment,
} from "./keyPlays.ts";
import { courtShow, onCursor, stepPlay } from "./playback.ts";
import { makePlayClock, nextCut } from "./show.ts";
import { compile } from "./testGame.ts";

// WHERE THE PICTURE CUTS TO NEXT, KNOWN BEFORE IT DOES (see show.ts nextCut):
// everybody there is worked out before the cut, a share a frame - where it
// went somewhere else, all of them in the one frame it cut in, the picture
// stopped.

const MOST = 1500;
const FRAME = 1000 / 60;
type Cut = {
	at: number;
	from: number;
	to: number;
	// (Known for how long before it, ms; and what was, the frame before.)
	known: number;
	said: number | undefined;
	since: number;
	kind: "replay" | "back" | "on";
};
const cutsOf = (
	{ tl, events }: { tl: CourtTimeline; events: RawEvent[] },
	plan: KeySegment[] | undefined,
	rate: number,
	seconds: number,
): Cut[] => {
	const n = events.length;
	const lineEnd = (c: number) => {
		let j = c;
		while (j < n && !isLineItem(events[j])) {
			j += 1;
		}
		return Math.min(n, j + 1);
	};
	const s = makePlayClock<any>(false, 0);
	const f = makeFollow();
	let cursor = plan?.[0]?.cursor ?? 0;
	let next = cursor;
	const seen = () =>
		onCursor(s, tl, { cursor, paused: false, skips: 0, follower: false });
	seen();
	const show = courtShow(tl);
	const cuts: Cut[] = [];
	let was: number | undefined;
	let wasReplay = false;
	let said: number | undefined;
	let saidAt = 0;
	let last = 0;
	for (let now = 0; now < seconds * 1000; now += FRAME) {
		stepPlay(
			s,
			{
				cursor,
				paused: false,
				rate,
				follower: false,
				along: false,
				keyPlan: plan,
				eventsLength: n,
				onReady: (to = cursor + 1) => {
					next = Math.max(next, cursor);
					while (next < Math.min(n, to)) {
						next = lineEnd(next);
					}
				},
				onJump: (c: number) => {
					next = Math.max(next, cursor);
					while (next < Math.min(n, c)) {
						next = lineEnd(next);
					}
				},
			},
			f,
			tl,
			false,
			now,
			now,
		);
		s.snapCam = false;
		const t = s.replay ? s.replay.at : s.t;
		if (
			was !== undefined &&
			(t < was ||
				t > was + 400 * Math.max(1, rate) ||
				(!s.replay && skippedIn(tl.skips, was, t)))
		) {
			cuts.push({
				at: now,
				from: was,
				to: t,
				known: said === undefined ? 0 : now - saidAt,
				said,
				since: now - last,
				kind: s.replay ? "replay" : wasReplay ? "back" : "on",
			});
			last = now;
			said = undefined;
		}
		was = t;
		wasReplay = !!s.replay;
		const to = nextCut(s, { show, plan }, rate, MOST)?.t;
		if (to !== said) {
			said = to;
			saidAt = now;
		}
		if (next !== cursor) {
			cursor = next;
			seen();
		}
	}
	return cuts;
};
const allKnown = (cuts: Cut[]) => {
	for (const c of cuts) {
		const told = JSON.stringify(c);
		assert.isDefined(c.said, told);
		// (Where it is a frame's time on from there, at the most.)
		assert.isAtLeast(c.to, c.said! - 1, told);
		assert.isAtMost(c.to, c.said! + 150, told);
		// (As soon as it could be: a second of it, or since the cut before.)
		assert.isAtLeast(c.known, Math.min(1000, c.since - 2 * FRAME), told);
	}
};

describe("where the picture cuts to next, known before it does", () => {
	const game = compile("cuts", 140);

	test("all of a game: past what is not seen of a dead ball, a play shown again, and back", () => {
		const cuts = cutsOf(game, undefined, 1, 600);
		allKnown(cuts);
		for (const kind of ["replay", "back", "on"]) {
			assert.isAtLeast(cuts.filter((c) => c.kind === kind).length, 2, kind);
		}
	});

	test("the key plays: the next of them, not what comes after a look none of it is seen of", () => {
		for (const minutes of [2, 5]) {
			const plan = planKeyPlays(
				game.tl,
				game.events,
				{ ...KEY_PLAY_DEFAULTS, on: true, minutes },
				{ rate: 1.5, numPeriods: 4 },
			);
			const cuts = cutsOf(game, plan, 1.5, 300);
			assert.isAtLeast(cuts.length, plan.length - 1);
			allKnown(cuts);
		}
	});

	test("a condensed game", () => {
		const plan = planCondensed(game.tl, game.events);
		const cuts = cutsOf(game, plan, 1.5, 300);
		assert.isAtLeast(cuts.length, 20);
		allKnown(cuts);
	});
});
