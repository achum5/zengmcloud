import { assert, describe, test } from "vitest";
import { cutReel } from "../../../../common/recapReel.ts";
import type { CourtPlayer, RawEvent } from "./director.ts";
import { recentFx } from "./evaluate.ts";
import { makeFollow } from "./follow.ts";
import {
	clipStopAt,
	courtShow,
	makeWipe,
	replayDueAt,
	stepPlay,
	wipeAt,
} from "./playback.ts";
import { makePlayClock } from "./show.ts";
import { playedCourt } from "./testGame.ts";

const WINNER = 2;

// A reel of two plays, cut from the end of a game: a layup, then the
// three that won it, with this much left on the clock - and, `after` it, whatever
// the reel leaves out.
const reel = (clock: number, after: RawEvent[] = []) => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (const [j, pos] of ["PG", "SG", "SF", "PF", "C"].entries()) {
			const pid = raw * 10 + j + 1;
			players.push({ pid, team: raw === 0 ? 1 : 0, pos });
			events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
		}
	}
	const keep = new Set<number>();
	const line = (e: RawEvent, kept: boolean) => {
		if (kept) {
			keep.add(events.length);
		}
		events.push(e);
	};
	line({ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 720 }, false);
	for (const period of [2, 3, 4]) {
		events.push({ type: "period", period, clock: 720 });
	}
	line({ type: "fgaAtRim", t: 0, pid: 4, clock: 41 }, true);
	events.push({ type: "stat", t: 0, pid: 4, s: "pts", amt: 2 });
	line({ type: "fgAtRim", t: 0, pid: 4, clock: 40 }, true);
	line({ type: "fgaTp", t: 1, pid: 12, clock: 22 }, false);
	events.push({ type: "stat", t: 1, pid: 12, s: "pts", amt: 3 });
	line({ type: "tp", t: 1, pid: 12, clock: 21 }, false);
	line({ type: "fgaTp", t: 0, pid: WINNER, clock: clock + 0.8 }, true);
	events.push({ type: "stat", t: 0, pid: WINNER, s: "pts", amt: 3 });
	line({ type: "tp", t: 0, pid: WINNER, clock }, true);
	for (const e of after) {
		line(e, false);
	}
	events.push({ type: "gameOver" });
	const cut = cutReel(events, keep);
	const last = cut.map.get(Math.max(...keep))!;
	// (Only the shot that won it shown again, as in the recap's story.)
	const lines = cut.events.map((e, i) =>
		i >= last - 3 ? e : { ...e, replay: false },
	);
	const tl = playedCourt({ events: lines, players, gid: 3 });
	return { tl, events: lines, until: last + 1, last };
};

// The clip played, a frame at a time, as its page plays it: line by line up
// to the last, then no more.
const play = ({ tl, events, until }: ReturnType<typeof reel>) => {
	const s = makePlayClock<any>(false, 0);
	const wipe = makeWipe();
	const seen: { t: number; replay: boolean; u: number | undefined }[] = [];
	let cursor = 0;
	let done = false;
	const p: any = {
		paused: false,
		rate: 1,
		follower: false,
		along: false,
		keyPlan: undefined,
		eventsLength: events.length,
		stopAt: clipStopAt(tl, until),
		until,
		get cursor() {
			return cursor;
		},
		onReady: (to?: number) => {
			if (cursor >= until) {
				done = true;
			} else {
				cursor = to ?? cursor + 1;
			}
		},
	};
	const f = makeFollow();
	for (let now = 0; now < 120_000 && !done; now += 1000 / 60) {
		const { rate } = stepPlay(s, p, f, tl, false, now, now);
		seen.push({
			t: s.t,
			replay: !!s.replay,
			u: wipeAt(wipe, s, now, 1, rate),
		});
	}
	return { done, seen };
};

describe("how a clip ends", () => {
	for (const [what, clock, after] of [
		["at the horn", 0, []],
		["with time left, the rest left out", 2, [{ type: "timeout", clock: 2 }]],
	] as [string, number, RawEvent[]][]) {
		test(`the shot that won it is shown again all the way, and the wipe back is off the picture: ${what}`, () => {
			const got = reel(clock, after);
			const { done, seen } = play(got);
			assert.isTrue(done);
			const again = seen.filter((x) => x.replay);
			assert.isAbove(again.length / 60, 3);
			// Not over in the middle of a wipe.
			assert.isFalse(seen.at(-1)!.replay);
			assert.isUndefined(seen.at(-1)!.u);
		});
	}

	test("shown again once the winners have been seen going off", () => {
		const { tl } = reel(0);
		const horn = tl.beats.at(-1)!;
		assert.strictEqual(horn.type, "gameOver");
		const { cue } = courtShow(tl).replays.at(-1)!;
		assert.isAbove(cue, horn.actionStart + 3000);
		// (The wipe into it in his team's colors.)
		assert.strictEqual(replayDueAt(tl, cue)!.pid, WINNER);
		// A timeout after it: straight away, as in the game.
		const cut = reel(2, [{ type: "timeout", clock: 2 }]);
		const shot = cut.tl.beats.find((b) => b.i === cut.last)!;
		assert.isBelow(
			courtShow(cut.tl).replays.at(-1)!.cue,
			shot.actionStart + 1500,
		);
	});

	test("nothing of the clip before is still going off in the next", () => {
		const { tl } = reel(0);
		const at = tl.clips!.at(-1)!;
		assert.isDefined(recentFx(tl, at - 1, ["cheer"], 60_000));
		assert.isUndefined(recentFx(tl, at + 1, ["cheer"], 60_000));
	});
});
