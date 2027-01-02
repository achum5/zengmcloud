import { assert, describe, test, vi } from "vitest";
import { skippedIn } from "./coverage.ts";
import { compileStepped, fakeGame, gidOf } from "./testGame.ts";
import {
	FINISH_MS,
	getKeyPlays,
	KEY_PLAY_DEFAULTS,
	LAST_SHOT_S,
	keyOutAt,
	reelOver,
	parseKeyPlays,
	partsSeen,
	planKeyPlays,
	segmentAt,
	shownFor,
} from "./keyPlays.ts";
import { makeFollow } from "./follow.ts";
import { askForHighlights } from "../../../util/highlightsAsk.ts";
import { stepPlay, type PlayClock } from "./playback.ts";
import { fastAt } from "./pictureSpeed.ts";
import {
	compileCourt,
	compileCourtPart,
	isLineItem,
	type RawEvent,
} from "./director.ts";
import { mergeCourt, partsOf, startsPeriod, type Staged } from "./parts.ts";
import type { KeySegment } from "./keyPlays.ts";

const watchMs = (tl: any, segs: { t0: number; t1: number }[]) => {
	let ms = 0;
	for (const s of segs) {
		for (let t = s.t0; t < s.t1; t += 50) {
			ms += Math.min(50, s.t1 - t) / fastAt(tl, t);
		}
	}
	return ms;
};

describe("3D key plays", () => {
	const { tl, events } = compileStepped("keys", 140);
	const on = { ...KEY_PLAY_DEFAULTS, on: true };

	test("the parts anybody is to be seen in: every stretch of the reel in one, with room round it", () => {
		const opts = { rate: 1, numPeriods: 4 };
		const settings = { ...on, minutes: 2 };
		const parts = partsOf(events);
		const seen = partsSeen(events, parts, settings, opts, tl)!;
		assert.strictEqual(seen.length, parts.length);
		assert.isTrue(seen[0]);
		assert.isTrue(seen.at(-1));
		assert.isTrue(seen.includes(false));
		const partAt = (t: number) => {
			const i = tl.beats.findLast((b) => b.preStart <= t)?.i ?? 0;
			return parts.findIndex((part) => i <= part.to);
		};
		const plan = planKeyPlays(tl, events, settings, opts);
		for (const { t0, t1 } of plan) {
			for (let k = partAt(t0 - 2000); k <= partAt(t1 + 2000); k++) {
				assert.isTrue(seen[k], `part ${k}`);
			}
		}
		// (Nothing of the game in yet: not known.)
		assert.isUndefined(partsSeen(events, parts, settings, opts, undefined));
		const all = plan.reduce((ms, s) => ms + s.t1 - s.t0, 0);
		assert.closeTo(shownFor(plan, -1, tl.end), all, 1e-6);
		assert.strictEqual(shownFor(plan, tl.end, tl.end), 0);
		assert.strictEqual(shownFor(undefined, tl.end - 500, tl.end), 500);
	});

	test("a reel in order: the tip, the plays, the finish, to about the length asked", () => {
		for (const minutes of [2, 5]) {
			const plan = planKeyPlays(
				tl,
				events,
				{ ...on, minutes },
				{
					rate: 1,
					numPeriods: 4,
				},
			);
			assert.strictEqual(plan[0]!.t0, 0);
			assert.strictEqual(plan.at(-1)!.t1, tl.end);
			plan.forEach((s, k) => {
				assert.isBelow(s.t0, s.t1);
				if (k > 0) {
					assert.isAbove(s.t0, plan[k - 1]!.t1);
					assert.isAtLeast(s.cursor, plan[k - 1]!.cursor);
				}
			});
			const ms = watchMs(tl, plan);
			assert.isBelow(ms, minutes * 60_000 * 1.15, `${minutes} min`);
			assert.isAbove(ms, minutes * 60_000 * 0.5, `${minutes} min`);
		}
	}, 60_000);

	// Cut to a key play, the page catches up the lines before it - not the
	// key play's own, which goes up as the court gets to it, not seconds
	// before as the stretch leading into it starts.
	test("cut to a key play, its line is not up on the page before it happens", () => {
		const plan = planKeyPlays(
			tl,
			events,
			{ ...on, minutes: 4 },
			{ rate: 1, numPeriods: 4 },
		);
		const at = new Map(tl.beats.map((b) => [b.i, b.actionStart]));
		let cuts = 0;
		for (const s of plan.slice(1)) {
			// As the page does: a line at a time, each with what came before it.
			let n = 0;
			while (n < s.cursor) {
				let j = n;
				while (j < events.length && !isLineItem(events[j])) {
					j += 1;
				}
				n = j + 1;
			}
			for (let i = 0; i < n; i++) {
				const a = at.get(i);
				if (a !== undefined) {
					assert.isBelow(a, s.t0, `line ${i} up at the cut to ${s.t0}`);
				}
			}
			cuts += 1;
		}
		assert.isAbove(cuts, 5);
	}, 60_000);

	// Played as the page plays it, a frame at a time: each cut on to the
	// next key play comes out of black - the last frames of the one before
	// going down into it, the way the next comes up out of it - not a
	// picture snapped off mid-play.
	test("out of each key play the picture goes down to black, then on to the next", () => {
		const plan = planKeyPlays(
			tl,
			events,
			{ ...on, minutes: 4 },
			{ rate: 1, numPeriods: 4 },
		);
		const s: PlayClock = {
			t: 0,
			w: 0,
			pace: 1,
			paceAt: -1,
			lead: 0,
			last: undefined,
			replay: undefined,
			nextReplay: 0,
			snapCam: true,
			jumpTo: -1,
			keyDip: -Infinity,
			keyHold: -Infinity,
			readyFor: -1,
			stepping: false,
			prevCursor: events.length,
			prevPaused: false,
			prevSkips: 0,
			life: 0,
		};
		const f = makeFollow();
		let cuts = 0;
		let dark = 0;
		for (let now = 0; s.t < tl.end && now < 30 * 60_000; now += 1000 / 60) {
			const was = s.t;
			const shown = s.replay ? 0 : keyOutAt(plan, s.t, s.pace);
			stepPlay(
				s,
				{
					cursor: events.length,
					paused: false,
					rate: 1,
					follower: false,
					along: false,
					keyPlan: plan,
					eventsLength: events.length,
					onReady: () => {},
				},
				f,
				tl,
				false,
				now,
				now,
			);
			if (s.replay) {
				continue;
			}
			// (Past what is not seen of a dead ball in it: a straight cut.)
			if (
				skippedIn(tl.skips, was, s.t) &&
				plan.some((x) => was >= x.t0 && s.t < x.t1)
			) {
				continue;
			}
			if (s.t > was + 2000 && segmentAt(plan, was).at) {
				// On to the next: the last frame of this one was all but black.
				cuts += 1;
				assert.isAbove(shown, 0.9, `into the cut at ${Math.round(was)}`);
			} else if (shown > 0) {
				dark += 1;
			}
		}
		assert.isAbove(cuts, 5);
		// And only its last moments: about a quarter second a cut.
		assert.isBelow(dark / cuts, 20);
		assert.isAbove(dark / cuts, 8);
	}, 60_000);

	test("a basket is seen from the play that gets it up until it is down; no cut with the ball in the air", () => {
		const plan = planKeyPlays(
			tl,
			events,
			{ ...on, minutes: 4 },
			{ rate: 1, numPeriods: 4 },
		);
		const ballAt = (t: number) => tl.ball.findLast((s) => s.t0 <= t);
		const up = (t: number) => {
			const s = ballAt(t);
			return (
				s?.kind === "path" ||
				s?.kind === "bounce" ||
				(s?.kind === "fly" && !("pid" in s.to))
			);
		};
		let baskets = 0;
		for (const s of plan.slice(0, -1)) {
			// (Settled by the cut - or as good as: only a ball that went on
			// bouncing after a basket, long after it went in.)
			const k = tl.beats.findLastIndex((b) => b.actionStart < s.t1);
			const made =
				/^(fg|tp)/.test(tl.beats[k]?.type ?? "") &&
				!/^fga/.test(tl.beats[k]?.type ?? "");
			if (up(s.t1 - 1)) {
				assert.strictEqual(ballAt(s.t1 - 1)?.kind, "bounce", `cut at ${s.t1}`);
				assert.isTrue(made, `cut at ${s.t1}`);
			}
			// Every basket in a clip: its attempt, the shot up, in it too.
			for (const [j, b] of tl.beats.entries()) {
				if (
					b.actionStart >= s.t0 &&
					b.actionStart < s.t1 &&
					/^(fg|tp)/.test(b.type) &&
					!/^fga/.test(b.type) &&
					/^fga/.test(tl.beats[j - 1]?.type ?? "")
				) {
					baskets += 1;
					assert.isAtMost(s.t0, tl.beats[j - 1]!.actionStart);
				}
			}
		}
		assert.isAbove(baskets, 5);
	}, 60_000);

	test("a longer game shows more of it; faster, more again", () => {
		const n = (minutes: number, rate: number) =>
			watchMs(
				tl,
				planKeyPlays(tl, events, { ...on, minutes }, { rate, numPeriods: 4 }),
			);
		assert.isAbove(n(6, 1), n(2, 1));
		assert.isAbove(n(2, 4), n(2, 1));
	}, 60_000);

	// However the game ends - the clock dribbled out, or nothing got up -
	// the reel shows its last seconds up to the horn, not a cut from the
	// last big play straight to the final.
	test("the last seconds of the game, up to the horn, are always in it", () => {
		// (The game won, and the last of the clock dribbled out: a miss, the
		// board, and twenty-odd seconds of it.)
		const game = fakeGame("keys", 140);
		const k = game.events.findLastIndex((e) => e.type === "endOfPeriod");
		const last = game.events.findLast(
			(e, j) => j < k && typeof e.clock === "number",
		)!;
		const winning = 0;
		// (Men on the floor: the last of each side's in the lines.)
		const onFloor = (t: number) =>
			game.events.findLast(
				(e, j) =>
					j < k && e.t === t && typeof e.pid === "number" && e.type !== "stat",
			)!.pid as number;
		const shooter = onFloor(1 - winning);
		const rebounder = onFloor(winning);
		const at = Math.min(30, (last.clock as number) - 2);
		const events: RawEvent[] = [
			...game.events.slice(0, k),
			{ type: "fgaMidRange", t: 1 - winning, pid: shooter, clock: at },
			{ type: "missMidRange", t: 1 - winning, pid: shooter, clock: at - 0.4 },
			{ type: "drb", t: winning, pid: rebounder, clock: at - 0.8 },
			{ type: "endOfPeriod", t: winning, reason: "runOutClock", clock: 0 },
			{ type: "gameOver" },
		];
		const tl = compileCourt({ events, players: game.players, gid: 3 });
		const horn = tl.beats.findLast((b) => b.type === "endOfPeriod")!;
		assert.isAbove(horn.actionStart - horn.preStart, 10_000);
		const from = horn.actionStart - 3000;
		for (const minutes of [1, 3]) {
			const plan = planKeyPlays(
				tl,
				events,
				{ ...on, minutes, closePoints: 0 },
				{ rate: 1, numPeriods: 4 },
			);
			assert.isTrue(
				plan.some((s) => s.t0 <= from && s.t1 >= horn.actionStart),
				`${minutes} min`,
			);
		}
	}, 60_000);

	// A whole game of four quarters (22 possessions each).
	const four = (() => {
		const game = fakeGame("spread", 88);
		return {
			...game,
			tl: compileCourt({
				events: game.events,
				players: game.players,
				gid: gidOf("spread"),
			}),
		};
	})();

	// A game that ends on a shot has no end-of-period line at the final horn
	// (the sim writes one only when the clock runs out with nothing got up) -
	// the last one in the play-by-play is an earlier period's. The reel is
	// still its length: not that period's horn and everything after it.
	test("a game ending on a shot: still the length asked, not the whole last quarter", () => {
		const k = four.events.findLastIndex((e) => e.type === "endOfPeriod");
		const lines = four.events.filter((_e, j) => j !== k);
		const game = compileCourt({
			events: lines,
			players: four.players,
			gid: gidOf("spread"),
		});
		for (const minutes of [2, 3]) {
			const plan = planKeyPlays(
				game,
				lines,
				{ ...on, minutes, closePoints: 0 },
				{ rate: 1, numPeriods: 4 },
			);
			const ms = watchMs(game, plan);
			assert.isBelow(ms, minutes * 60_000 * 1.15, `${minutes} min`);
			assert.strictEqual(plan.at(-1)!.t1, game.end);
		}
	}, 60_000);

	// The length spread through the game: every quarter its share, not most
	// of it on the fourth (however good its plays, and decided or not). (The
	// game's last seconds and the final, always in it, aside: the time set
	// aside for them, not all of the last stretch - a play of the fourth's
	// own can run on into it.)
	test("every quarter gets its share of the length", () => {
		const { tl: game, events: lines } = four;
		// Where each quarter starts on the timeline.
		const starts = game.beats
			.filter((b) => lines[b.i]?.type === "period")
			.map((b) => b.preStart);
		assert.strictEqual(starts.length, 3);
		const quarterAt = (t: number) => starts.filter((s) => s <= t).length;
		for (const minutes of [2, 3]) {
			const plan = planKeyPlays(
				game,
				lines,
				{ ...on, minutes, closePoints: 0 },
				{ rate: 1, numPeriods: 4 },
			);
			const per = [0, 0, 0, 0];
			for (const s of plan) {
				for (let t = s.t0; t < s.t1; t += 50) {
					per[quarterAt(t)]! += Math.min(50, s.t1 - t) / fastAt(game, t);
				}
			}
			per[3]! -= FINISH_MS;
			const all = per.reduce((a, b) => a + b, 0);
			per.forEach((ms, q) => {
				assert.isAbove(ms / all, 0.15, `${minutes} min, Q${q + 1}`);
				assert.isBelow(ms / all, 0.4, `${minutes} min, Q${q + 1}`);
			});
		}
	}, 60_000);

	// A game staged a part at a time (see parts.ts): its reel starts as soon
	// as the first part is in, the plays of each after it on as it comes -
	// and what was planned of the game so far stays as it was, never changed
	// under the picture. Played to the end of what is in, the picture holds
	// there, black, till the next part is: not on into the plays the reel
	// leaves out.
	test("staged a part at a time: the reel so far stays, and holds black for the rest", () => {
		const { events, players } = four;
		const input = { events, players, gid: gidOf("spread") };
		const parts = partsOf(events);
		// (The first period's last.)
		const q1 = parts.findIndex((p) => startsPeriod(events, p.to + 1));
		assert.isAbove(q1, 0);
		const settings = { ...on, minutes: 3 };
		const opts = { rate: 2, numPeriods: 4 };
		const staged: Staged[] = [];
		const plans: KeySegment[][] = [];
		for (let k = 0; k < parts.length; k++) {
			const tl = compileCourtPart(input, parts[k]!, k === parts.length - 1);
			tl.staging = 1;
			const m = staged.at(-1);
			staged.push(m ? mergeCourt(m, tl) : tl);
			plans.push(planKeyPlays(staged.at(-1)!, events, settings, opts));
		}
		const whole = plans.at(-1)!;
		assert.strictEqual(whole.at(-1)!.t1, staged.at(-1)!.end);
		for (let k = 0; k < parts.length - 1; k++) {
			const so = plans[k]!;
			assert.isAtLeast(so.length, plans[k - 1]?.length ?? 1, `part ${k + 1}`);
			assert.deepEqual(so, whole.slice(0, so.length), `part ${k + 1}`);
			assert.isBelow(so.at(-1)!.t1, staged[k]!.end, `part ${k + 1}`);
		}
		// Played on the first period alone, to the end of its reel.
		const tl = staged[q1]!;
		const plan = plans[q1]!;
		assert.isAbove(plan.length, 2);
		const s: PlayClock = {
			t: plan.at(-1)!.t0,
			w: 0,
			pace: 1,
			paceAt: -1,
			lead: 0,
			last: undefined,
			replay: undefined,
			nextReplay: 0,
			snapCam: true,
			jumpTo: -1,
			keyDip: -Infinity,
			keyHold: -Infinity,
			readyFor: -1,
			stepping: false,
			prevCursor: tl.upTo!,
			prevPaused: false,
			prevSkips: 0,
			life: 0,
		};
		const f = makeFollow();
		const end = plan.at(-1)!.t1;
		let held = 0;
		for (let now = 0; now < 60_000; now += 1000 / 60) {
			stepPlay(
				s,
				{
					cursor: tl.upTo!,
					paused: false,
					rate: 1,
					follower: false,
					along: false,
					keyPlan: plan,
					keyMore: true,
					eventsLength: tl.upTo!,
					onReady: () => {},
				},
				f,
				tl,
				false,
				now,
				now,
			);
			assert.isAtMost(s.t, end + 1);
			if (s.t >= end - 1) {
				held += 1;
				// (Held black this frame - see Court3D's dip - or going down.)
				const dark = s.keyHold === now ? 1 : keyOutAt(plan, s.t, s.pace, true);
				assert.isAbove(dark, 0.95, `${Math.round(now)} ms`);
			}
		}
		assert.isAbove(held, 60);
		// Nothing of the reel in yet (a game come to partway): held where it is,
		// not played on through what it leaves out - the picture up, and the
		// court told to go on into the next part as it comes in (see
		// courtFrames.ts reelDone).
		const first = staged[0]!;
		const s0: PlayClock = {
			...s,
			t: 0,
			w: 0,
			paceAt: -1,
			lead: 0,
			last: undefined,
			nextReplay: 0,
			keyDip: -Infinity,
			keyHold: -Infinity,
			readyFor: -1,
			prevCursor: first.upTo!,
		};
		for (let now = 0; now < 5000; now += 1000 / 60) {
			stepPlay(
				s0,
				{
					cursor: first.upTo!,
					paused: false,
					rate: 1,
					follower: false,
					along: false,
					keyPlan: [],
					keyMore: true,
					eventsLength: first.upTo!,
					onReady: () => {},
				},
				makeFollow(),
				first,
				false,
				now,
				now,
			);
			assert.strictEqual(s0.t, 0, `${Math.round(now)} ms`);
			assert.strictEqual(s0.keyHold, -Infinity);
			assert.isTrue(reelOver([], s0.t));
		}
		// (In: straight on to the first of it.)
		const next = plans[q1]!.at(-1)!;
		const s1 = { ...s0 };
		stepPlay(
			s1,
			{
				cursor: tl.upTo!,
				paused: false,
				rate: 1,
				follower: false,
				along: false,
				keyPlan: [next],
				keyMore: true,
				eventsLength: tl.upTo!,
				onReady: () => {},
			},
			makeFollow(),
			tl,
			false,
			5000,
			5000,
		);
		assert.strictEqual(s1.t, next.t0);
	}, 240_000);

	// A shot got up in the last seconds of a period - any period, overtime
	// too - is always in the reel, in or not: the shot and what came of it.
	// (The last shot of each period here has the last few seconds on the
	// clock - the reel goes by the lines for that.)
	test("every shot at the end of a period is in it, made or missed", () => {
		let made = 0;
		let missed = 0;
		for (const seed of ["keys", "a", "b"]) {
			const game = seed === "keys" ? { tl, events } : compileStepped(seed, 140);
			const beats = game.tl.beats;
			const late = new Set<number>();
			const lines = game.events.map((e: any) => ({ ...e }));
			beats.forEach((b, k) => {
				const next = beats.slice(k + 1).find((x) => /^fga/.test(x.type));
				const end = beats
					.slice(k + 1)
					.find((x) => x.type === "endOfPeriod" || x.type === "period");
				if (
					/^fga/.test(b.type) &&
					end &&
					(!next || next.i > end.i) &&
					beats[k + 1]
				) {
					late.add(k);
					lines[b.i].clock = LAST_SHOT_S - 0.5;
					lines[beats[k + 1]!.i].clock = LAST_SHOT_S - 1;
				}
			});
			const plan = planKeyPlays(
				game.tl,
				lines,
				{ ...on, minutes: 2, buzzer: false },
				{ rate: 1, numPeriods: 4 },
			);
			for (const k of late) {
				const b = beats[k]!;
				const out = beats[k + 1]!;
				if (/^(fg|tp)/.test(out.type)) {
					made += 1;
				} else {
					missed += 1;
				}
				const s = segmentAt(plan, b.actionStart).at;
				assert.isDefined(s, `${seed} line ${b.i}`);
				assert.isAtLeast(s!.t1, out.actionStart, `${seed} line ${b.i}`);
			}
		}
		assert.isAbove(made, 0);
		assert.isAbove(missed, 0);
	}, 240_000);

	test("a close finish is every play of it", () => {
		const plan = planKeyPlays(
			tl,
			events,
			{ ...on, minutes: 1, closePoints: 30, closeMinutes: 12 },
			{ rate: 1, numPeriods: 4 },
		);
		// Every line of the fourth quarter happens inside what is shown.
		let period = 1;
		events.forEach((e: any, i: number) => {
			if (e.type === "period") {
				period += 1;
			}
			const b = tl.beats.find((x) => x.i === i);
			if (period >= 4 && b) {
				assert.isDefined(segmentAt(plan, b.actionStart).at, `line ${i}`);
			}
		});
	}, 60_000);

	test("a close finish on top of the length: the rest of the game still gets all of it", () => {
		const minutes = 2;
		const rest = (closeOnTop: boolean, closePoints: number) => {
			const plan = planKeyPlays(
				tl,
				events,
				{ ...on, minutes, closePoints, closeMinutes: 12, closeOnTop },
				{ rate: 1, numPeriods: 4 },
			);
			// (The end of the game, always in it, aside.)
			return {
				rest: watchMs(
					tl,
					plan.slice(0, -1).filter((s) => !s.close),
				),
				close: watchMs(
					tl,
					plan.filter((s) => s.close),
				),
			};
		};
		const none = rest(true, 0);
		const onTop = rest(true, 30);
		const outOf = rest(false, 30);
		assert.isAbove(onTop.close, 0);
		// Out of the length, the finish takes the share of the periods it is
		// in, leaving the rest of the game only theirs; on top of it, the rest
		// gets what it gets with no close finish.
		assert.isBelow(outOf.rest, none.rest * 0.7);
		assert.isAbove(onTop.rest, none.rest * 0.8);
		assert.isAbove(onTop.rest, minutes * 60_000 * 0.6);
	}, 60_000);

	test("settings read back whatever was saved, within bounds", () => {
		const s = parseKeyPlays({
			on: true,
			minutes: 900,
			closePoints: -4,
			dunks: false,
		});
		assert.isTrue(s.on);
		assert.strictEqual(s.minutes, 30);
		assert.strictEqual(s.closePoints, 0);
		assert.isFalse(s.dunks);
		assert.isTrue(s.threes);
		assert.isFalse(s.closeOnTop);
		assert.isTrue(parseKeyPlays({ closeOnTop: true }).closeOnTop);
		assert.deepEqual(parseKeyPlays("junk"), KEY_PLAY_DEFAULTS);
	});

	// This device's own: on or off, the length and what counts as close as
	// saved - a close finish always on top of the length, and the reel made
	// of every kind of big play (whatever an older version saved).
	test("this device's key plays: its length and close game, the rest as standard", () => {
		const saved = new Map<string, string>([
			[
				"bbgmKeyPlays",
				JSON.stringify({
					on: true,
					minutes: 5,
					closePoints: 6,
					closeMinutes: 2,
					closeOnTop: false,
					dunks: false,
					mine: false,
				}),
			],
		]);
		vi.stubGlobal("localStorage", {
			getItem: (k: string) => saved.get(k) ?? null,
		});
		try {
			const s = getKeyPlays();
			assert.isTrue(s.on);
			assert.strictEqual(s.minutes, 5);
			assert.strictEqual(s.closePoints, 6);
			assert.strictEqual(s.closeMinutes, 2);
			assert.isTrue(s.closeOnTop);
			assert.isTrue(s.dunks);
			assert.isTrue(s.mine);
		} finally {
			vi.unstubAllGlobals();
		}
	});

	// A game opened as its highlights (the league home's button): its key
	// plays this once, whatever is saved here - and the next game as saved.
	test("a game asked for as its highlights plays its key plays, that once", () => {
		vi.stubGlobal("window", {
			localStorage: {
				getItem: () => null,
			},
		});
		try {
			assert.isFalse(getKeyPlays().on);
			askForHighlights();
			const s = getKeyPlays();
			assert.isTrue(s.on);
			assert.strictEqual(s.minutes, KEY_PLAY_DEFAULTS.minutes);
			assert.isFalse(getKeyPlays().on);
		} finally {
			vi.unstubAllGlobals();
		}
	});
});
