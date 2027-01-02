import { assert, describe, test } from "vitest";
import {
	BETWEEN_FAST,
	betweenSpeed,
	downTo,
	LAPSE_FROM,
	type Through,
} from "./between.ts";
import { planCondensed } from "./condensed.ts";
import { isLineItem } from "./director.ts";
import { makeFollow } from "./follow.ts";
import {
	KEY_PLAY_DEFAULTS,
	type KeySegment,
	planKeyPlays,
	segmentAt,
} from "./keyPlays.ts";
import { lapseAt, lapseCrew } from "./lapse.ts";
import { courtShow, onCursor, stepPlay } from "./playback.ts";
import { makePlayClock, nextCut, runsOnTo } from "./show.ts";
import { compileStepped } from "./testGame.ts";

// WHAT A REEL LEAVES OUT, RUN THROUGH (see between.ts, lapse.ts).

const FRAME = 1000 / 60;
const { tl, events } = compileStepped("between", 120);
const n = events.length;
const plans: Record<Through, KeySegment[]> = {
	reel: planKeyPlays(
		tl,
		events,
		{ ...KEY_PLAY_DEFAULTS, on: true, minutes: 2 },
		{ rate: 1, numPeriods: 4 },
	),
	condensed: planCondensed(tl, events),
};

// Watched from the start for so long, the page there as soon as it is asked.
// (`staged`: only so many of them staged yet - and whether the part of the game
// with the rest of them is in.)
const watch = (
	through: Through,
	seconds: number,
	staged?: { plays: number; keyIn: boolean },
) => {
	const plan = plans[through].slice(0, staged?.plays);
	const s = makePlayClock<any>(false, 0);
	const f = makeFollow();
	const show = courtShow(tl, { keyPlan: plan, through });
	let cursor = 0;
	const asked: number[] = [];
	const frames: {
		now: number;
		t: number;
		rate: number;
		between: boolean;
		black: boolean;
		cursor: number;
		next: ReturnType<typeof nextCut>;
	}[] = [];
	const seen = () =>
		onCursor(s, tl, {
			cursor,
			paused: false,
			skips: 0,
			follower: false,
			keyPlan: plan,
			through,
		});
	seen();
	for (let now = 0; now < seconds * 1000; now += FRAME) {
		let to = cursor;
		const on = (c: number) => {
			asked.push(now);
			while (to < Math.min(n, c)) {
				while (to < n && !isLineItem(events[to])) {
					to += 1;
				}
				to = Math.min(n, to + 1);
			}
		};
		stepPlay(
			s,
			{
				cursor,
				paused: false,
				rate: 1,
				follower: false,
				along: false,
				keyPlan: plan,
				through,
				keyMore: !!staged,
				keyIn: staged?.keyIn,
				eventsLength: n,
				onReady: (c = cursor + 1) => on(c),
				onJump: () => {
					throw new Error("cut");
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
			rate: show.fastAt(s.t),
			between: !segmentAt(plan, s.t).at,
			black: s.keyHold === now || s.keyDip === now,
			cursor,
			next: s.replay ? undefined : nextCut(s, { show, plan }, 1, 3000),
		});
		if (to !== cursor) {
			cursor = to;
			seen();
		}
	}
	return { plan, show, frames, asked };
};

describe("how fast", () => {
	test("up from real time and back down to it, never over the most", () => {
		for (const kind of ["reel", "condensed"] as const) {
			for (const long of [500, 5000, 60_000, 600_000]) {
				let ms = 0;
				let most = 0;
				for (let t = 0; t < long;) {
					const v = betweenSpeed(kind, t, long - t);
					most = Math.max(most, v);
					t += v;
					ms += 1;
				}
				assert.isAtMost(most, BETWEEN_FAST);
				// (Ten minutes of it in 6 s and the ramps.)
				assert.isBelow(ms, long / BETWEEN_FAST + 900);
			}
			assert.closeTo(betweenSpeed(kind, 0, 1e6), 1, 1e-6);
			assert.closeTo(betweenSpeed(kind, 1e6, 0), 1, 1e-6);
			assert.closeTo(
				betweenSpeed(kind, 1e6, downTo(kind, LAPSE_FROM)),
				LAPSE_FROM,
				0.1,
			);
		}
	});
});

describe("run through", () => {
	for (const kind of ["reel", "condensed"] as const) {
		test(`${kind}: all of the game goes by, on to each of them, never black`, () => {
			// (Long enough for more than the eight plays asked for below, however
			// long this game's own are: some minutes of it have eight, some nine.)
			const { plan, frames, show } = watch(kind, kind === "reel" ? 60 : 90);
			// (But for what of a dead ball is never seen at any speed.)
			const passed = (a: number, b: number) =>
				(show.gaps ?? []).reduce(
					(ms, [from, to]) =>
						ms + Math.max(0, Math.min(b, to) - Math.max(a, from)),
					0,
				);
			for (let i = 1; i < frames.length; i++) {
				const a = frames[i - 1]!;
				const b = frames[i]!;
				assert.isAtLeast(b.t, a.t);
				assert.isFalse(b.black, `${b.now}`);
				if (b.between) {
					// (No more of it a frame than as fast as it goes.)
					assert.isAtMost(
						b.t - a.t - passed(a.t, b.t),
						FRAME * BETWEEN_FAST * 1.05,
						`${b.t}`,
					);
				}
			}
			const there = plan.filter((seg) => frames.some((x) => x.t >= seg.t1));
			assert.isAbove(there.length, kind === "reel" ? 2 : 8);
			for (const seg of there) {
				// The page caught up to it as it starts.
				const x = frames.find((x) => x.t >= seg.t0 + 100)!;
				assert.isAtLeast(x.cursor, seg.cursor);
			}
		});

		test(`${kind}: where it is slow again known well before it is`, () => {
			const { frames } = watch(kind, 60);
			let landed = 0;
			for (let i = 1; i < frames.length; i++) {
				const was = frames[i - 1]!;
				if (was.rate < LAPSE_FROM || frames[i]!.rate >= LAPSE_FROM) {
					continue;
				}
				landed += 1;
				const to = was.next!.t;
				assert.closeTo(to, frames[i]!.t, 400);
				const first = frames.findIndex(
					(x) => x.next && Math.abs(x.next.t - to) < 1,
				);
				assert.isAbove(was.now - frames[first]!.now, 250);
			}
			assert.isAbove(landed, 2);
		});
	}

	test("the rest still to be staged: no further than the last there is, black only till they are in", () => {
		for (const keyIn of [false, true]) {
			const { plan, frames } = watch("reel", 60, { plays: 3, keyIn });
			const end = plan.at(-1)!.t1;
			assert.closeTo(frames.at(-1)!.t, end, 1e-6);
			for (const x of frames) {
				assert.strictEqual(x.black, !keyIn && x.t >= end - 1e-6, `${x.now}`);
			}
		}
	});

	// (None of it was: gone on into its next part, everybody on that was worked
	// out in the one frame - Alex's iPhone, 12-28.)
	test("the next of them in a part just in: known while the last there is still plays, and where it is run through to once it is gone on into", () => {
		const { frames } = watch("reel", 60, { plays: 3, keyIn: true });
		const here = plans.reel.slice(0, 3);
		const last = here.at(-1)!;
		const on = {
			show: courtShow(tl, { keyPlan: plans.reel, through: "reel" }),
			plan: plans.reel,
			from: last.t1,
		};
		const lands = on.show.through!.endsAt(last.t1, 1)!;
		assert.strictEqual(runsOnTo(on, last.t1, 1), lands);
		assert.isUndefined(runsOnTo(on, last.t1 - 500, 1));
		const showing = {
			show: courtShow(tl, { keyPlan: here, through: "reel" }),
			plan: here,
		};
		const over = frames.find((x) => x.t >= last.t1 - 1e-6)!.now;
		let was = Infinity;
		for (const x of frames.filter((x) => x.t > last.t0 && x.now < over)) {
			const next = nextCut(
				{ t: x.t, replay: undefined, replayDue: undefined, nextReplay: 0 },
				showing,
				1,
				60_000,
				on,
			)!;
			assert.strictEqual(next.t, lands);
			assert.isTrue(next.onward);
			// (All of the run through to it counted in: longer than to its end.)
			assert.isAbove(next.ms!, over - x.now + 500);
			assert.isBelow(next.ms!, was);
			was = next.ms!;
		}
		assert.isBelow(was, Infinity);
	});

	test("the page asked for its lines a few times a second, not every frame", () => {
		const { frames, asked } = watch("reel", 60);
		const quick = frames.filter((x) => x.rate > 1.01);
		const during = asked.filter((at) =>
			quick.some((x) => Math.abs(x.now - at) < 1),
		);
		assert.isAbove(during.length, 2);
		assert.isBelow(during.length / ((quick.length * FRAME) / 1000), 6);
	});
});

describe("what is drawn of it", () => {
	const men = [...tl.tracks.keys()].map((pid) => ({ pid }));
	test("those on the floor, none of them further from frame to frame than the game went", () => {
		let was: ReturnType<typeof lapseAt> | undefined;
		let far = 0;
		let all = 0;
		for (let t = 60_000; t < 400_000; t += FRAME * BETWEEN_FAST) {
			const at = lapseAt(tl, t, men, { rate: BETWEEN_FAST, wall: t / 100 });
			// (One coming on as another goes off, now and then.)
			assert.isAtMost(at.players.length, 13);
			assert.isAtLeast(at.players.length, 9);
			for (const p of at.players) {
				assert.isTrue(Number.isFinite(p.x + p.y + p.z + p.yaw));
				const from = was?.players.find((q) => q.pid === p.pid);
				if (from) {
					all += 1;
					far += Math.hypot(p.x - from.x, p.y - from.y) > 30 ? 1 : 0;
				}
			}
			was = at;
		}
		assert.isBelow(far / all, 0.01);
	});

	test("the officials go with it and stop where they are to be; stood still, nobody moves", () => {
		const { players } = lapseAt(tl, 60_000, men, { rate: 100, wall: 0 });
		const crew = players.slice(0, 4);
		const isRef = (pid: number) => pid !== crew[3]!.pid;
		const ball = { x: 80, y: 25 };
		assert.deepEqual(lapseCrew(crew, isRef, ball, 0, 5), crew);
		const lands = crew.map((p) => ({ ...p, x: 20, y: 10 }));
		let on = crew;
		for (let i = 0; i < 60; i++) {
			on = lapseCrew(on, isRef, ball, FRAME, i * FRAME, lands);
		}
		for (const p of on.slice(0, 3)) {
			assert.closeTo(p.x, 20, 0.1);
			assert.strictEqual(p.anim, "easy");
		}
		assert.strictEqual(on[3], crew[3]);
	});
});
