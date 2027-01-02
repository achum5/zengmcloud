import { assert, describe, test } from "vitest";
import {
	chartShots,
	pickShotSpots,
	withShotsAt,
} from "../../../../common/shotSpots.ts";
import { clipOfPlay, isLine } from "../../../util/filterPlayerHighlights.ts";
import { withShotSpots } from "../gamecast/HighlightClip.tsx";
import { compileCourt } from "./director.ts";
import { COURT_H, rimX } from "./geometry.ts";
import { shotSpots } from "./shotSpots.ts";
import { compileStepped, fakeGame } from "./testGame.ts";

describe("the shot chart's spots", () => {
	test("every shot where the court had it let go from, at his own end", () => {
		const { tl } = compileStepped("a", 80);
		const spots = shotSpots(tl);
		const attempts = tl.beats.filter((b) => b.type.startsWith("fga")).length;
		assert.isAbove(spots.length, attempts * 0.9);
		assert.isAtMost(spots.length, attempts);
		const near = spots.filter(
			(s) => Math.hypot(s.x - rimX(s.side), s.y - COURT_H / 2) < 30,
		);
		// (Bar a heave from his own end at the buzzer.)
		assert.isAbove(near.length, spots.length * 0.97);
		assert.isTrue(spots.some((s) => s.made));
		assert.isTrue(spots.some((s) => s.three));
	}, 300_000);

	// The game's own spot for each shot, picked when it was simmed (see
	// common/shotSpots.ts): each jumper goes up from there, out of a set run
	// for it as any other is - not the ball just handed to him there.
	test("a game with its shots' spots: jumpers from them, its sets still run", () => {
		const { events, players } = fakeGame("spots", 90);
		const bare = compileCourt({ events, players, gid: 1 });
		pickShotSpots(events, 1);
		const chart = chartShots(events)!;
		const tl = compileCourt({ events: withShotsAt(events), players, gid: 1 });
		const court = new Map(shotSpots(tl).map((s) => [s.cursor, s]));
		let jumpers = 0;
		let off = 0;
		for (const c of chart) {
			const s = court.get(c.cursor);
			const far = Math.hypot(c.x - rimX(c.side), c.y - COURT_H / 2) > 10;
			if (!s || !far) {
				continue;
			}
			jumpers += 1;
			if (Math.hypot(s.x - c.x, s.y - c.y) > 2) {
				off += 1;
			}
		}
		assert.isAbove(jumpers, 20);
		assert.isBelow(off / jumpers, 0.1);
		// (Over a few games: 17 to 24 in one, and the draw is a third of it.)
		let run = tl.screens?.length ?? 0;
		let had = bare.screens?.length ?? 0;
		for (const seed of ["spots2", "spots3", "spots4", "spots5"]) {
			const game = fakeGame(seed, 90);
			const at = { players: game.players, gid: 1 };
			had += compileCourt({ ...at, events: game.events }).screens?.length ?? 0;
			pickShotSpots(game.events, 1);
			run +=
				compileCourt({ ...at, events: withShotsAt(game.events) }).screens
					?.length ?? 0;
		}
		assert.isAbove(run, had * 0.8);
	}, 600_000);

	// A shot on the chart opened on its own - its clip staged by itself -
	// is taken where the chart has it: not wherever the clip's own staging
	// of the trip would have had him.
	test("a shot's clip is taken where the chart has it", () => {
		const { tl, events, players } = compileStepped("chart", 90);
		const spots = shotSpots(tl);
		const marked = withShotSpots(events, spots);
		let checked = 0;
		let off = 0;
		for (const s of spots.filter((_, k) => k % 3 === 0).slice(0, 20)) {
			// (The shot's row: from the line before its result to the result.)
			const last = s.cursor;
			let first = last - 2;
			while (first > 0 && !isLine(marked[first])) {
				first -= 1;
			}
			const clip = clipOfPlay(marked, first, last);
			const ctl = compileCourt({ events: clip.events, players, gid: 1 });
			const got = shotSpots(ctl).find((x) => x.pid === s.pid);
			if (!got) {
				continue;
			}
			checked += 1;
			// (A jumper right there - or a fadeaway in one of them, on his way
			// back from it as it goes; one in close, from the spot he got to,
			// carried on in by his move a step or two.)
			const close = Math.hypot(s.x - rimX(s.side), s.y - COURT_H / 2) < 10;
			if (Math.hypot(got.x - s.x, got.y - s.y) > (close ? 6 : 1.75)) {
				off += 1;
			}
		}
		assert.isAbove(checked, 10);
		assert.strictEqual(off, 0);
	}, 300_000);

	// A college game (see common/courtMarks.ts): its threes go up from behind
	// the college line - not stepped back out to where a pro three is - and
	// its twos from inside it.
	test("a college game's shots on the college floor", () => {
		const gid = 10_000_001;
		const { events, players } = fakeGame("college", 90);
		pickShotSpots(events, gid);
		const tl = compileCourt({ events: withShotsAt(events), players, gid });
		const behind = (s: { x: number; y: number; side: 0 | 1 }) => {
			const depth = Math.abs(s.x - rimX(s.side)) + 5.25;
			return depth < 5.25 + Math.sqrt(22.146 ** 2 - 21.656 ** 2)
				? Math.abs(s.y - COURT_H / 2) - 21.656
				: Math.hypot(s.x - rimX(s.side), s.y - COURT_H / 2) - 22.146;
		};
		const threes: number[] = [];
		let twosOut = 0;
		let twos = 0;
		for (const s of shotSpots(tl)) {
			const b = behind(s);
			if (b > 15) {
				continue;
			}
			if (s.three) {
				threes.push(b);
			} else {
				twos += 1;
				if (b > 0) {
					twosOut += 1;
				}
			}
		}
		threes.sort((a, b) => a - b);
		assert.isAbove(threes.length, 10);
		assert.isAbove(threes[Math.floor(threes.length * 0.05)]!, 0);
		assert.isBelow(threes[threes.length >> 1]!, 2.8);
		assert.isBelow(twosOut / twos, 0.03);
	}, 300_000);
});
