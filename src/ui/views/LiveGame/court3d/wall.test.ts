import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import { CAMERA_DEFAULTS } from "./cameraSetting.ts";
import { courtHears, type GameEars, makeHeard, playInput } from "./courtEnd.ts";
import { type CourtTimeline, isLineItem } from "./director.ts";
import { makeFollow, type Shown } from "./follow.ts";
import { KEY_PLAY_DEFAULTS, planKeyPlays } from "./keyPlays.ts";
import { onCursor, stepPlay, type PlayClock } from "./playback.ts";
import { SoundScorer } from "./sound/score.ts";
import { compile } from "./testGame.ts";
import {
	type Controls,
	type CourtSays,
	makeWall,
	type PageSays,
} from "./wall.ts";

// THE WALL BETWEEN THE COURT AND THE PAGE (see wall.ts): the court goes by
// what the page says and says what it has to only in plain messages - and
// steps the game just as it did reaching into the page itself.

const clock = (): PlayClock & { covers: never[] } => ({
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
	prevCursor: -1,
	prevPaused: false,
	prevSkips: 0,
	life: 0,
	covers: [],
});

const controlsOf = (c: Partial<Controls>): Controls => ({
	dpr: 1,
	clockOff: 0,
	cursor: 0,
	lines: 0,
	paused: false,
	rate: 1,
	follower: false,
	along: false,
	skips: 0,
	reporting: true,
	jumps: true,
	cuts: false,
	period: "Q1",
	score: [0, 0],
	size: { w: 640, h: 360 },
	narrow: false,
	held: false,
	noCardWait: false,
	cover: undefined,
	keyPlays: undefined,
	condensed: false,
	whole: false,
	...c,
});

// The game on the court (see courtGame.ts): this one picture of it.
const gameOn = (tl: CourtTimeline): GameEars => ({
	live: { timeline: tl },
	touched: () => {},
	hearGame: () => {},
	hearStaged: () => {},
	hearAlong: () => {},
	hearCursor: () => {},
	skipShow: () => {},
});

// A page watching a game in 3D a frame at a time - the key plays on, paused
// a while, "next play" pressed, sped up - its court stepped straight off
// the page (as before the wall) or through it: each frame's moment, and
// what the court asked of the page, in order.
const watch = (through: boolean) => {
	const { tl, events } = compile("wall", 70);
	const n = events.length;
	const keyPlan = planKeyPlays(
		tl,
		events,
		{ ...KEY_PLAY_DEFAULTS, on: true, minutes: 12 },
		{ rate: 1, numPeriods: 4 },
	);
	const lineEnd = (c: number) => {
		let j = c;
		while (j < n && !isLineItem(events[j])) {
			j += 1;
		}
		return Math.min(n, j + 1);
	};
	const out: string[] = [];
	const s = clock();
	const follow = { current: makeFollow() };
	const report: { current: Shown | undefined } = { current: undefined };
	// The page.
	let cursor = 0;
	let next = 0;
	let paused = false;
	let skips = 0;
	let rate = 1;
	const onReady = (to = cursor + 1, from = 0) => {
		out.push(`ready ${from}-${to}`);
		next = Math.max(next, cursor);
		while (next < Math.min(n, to)) {
			next = lineEnd(next);
		}
	};
	const onJump = (c: number) => {
		out.push(`jump ${c}`);
		let x = Math.max(next, cursor);
		while (x < Math.min(n, c)) {
			x = lineEnd(x);
		}
		next = x;
	};
	const wall = makeWall();
	const heard = makeHeard(wall.court);
	const said: (CourtSays | PageSays)[] = [];
	if (through) {
		wall.court.hear(
			courtHears({
				court: wall.court,
				heard,
				play: { current: s },
				follow,
				game: gameOn(tl),
			}),
		);
		wall.page.hear((m) => {
			said.push(m);
			if (m.k === "ready") {
				onReady(m.to, m.from);
			} else if (m.k === "jump") {
				onJump(m.cursor);
			} else if (m.k === "report") {
				report.current = m.at;
			}
		});
	}
	const tell = (m: PageSays) => {
		said.push(m);
		wall.page.say(m);
	};
	let controls: Controls | undefined;
	// (A render: the page's new cursor, its controls told the court as it
	// renders - then, in its effect, the court to follow the cursor.)
	const render = (first: boolean) => {
		const moved =
			first ||
			next !== cursor ||
			s.prevPaused !== paused ||
			s.prevSkips !== skips;
		cursor = Math.max(cursor, next);
		const c = controlsOf({ cursor, lines: n, paused, rate, skips });
		if (through && JSON.stringify(c) !== JSON.stringify(controls)) {
			controls = c;
			tell({ k: "controls", c });
		}
		if (moved) {
			if (through) {
				tell({ k: "cursor", cursor, paused, skips, follower: false });
			} else {
				onCursor(s, tl, { cursor, paused, skips, follower: false });
			}
		}
	};
	const fr = 1000 / 60;
	for (let k = 0, now = 0; k < 20_000 && cursor < n; k++, now += fr) {
		if (k === 1500) {
			paused = true;
		} else if (k === 1700) {
			paused = false;
		} else if (k === 2500) {
			skips += 1;
			next = lineEnd(lineEnd(cursor));
		} else if (k === 3000) {
			rate = 4;
		}
		// (The page drawn again before the frame, with anything new.)
		render(k === 0);
		const staged = {
			keyPlan,
			keyMore: undefined,
			through: undefined,
			fp: undefined,
			staged: undefined,
			stopAt: undefined,
			until: undefined,
		};
		stepPlay(
			s,
			through
				? playInput(wall.court, heard, tl, staged)
				: {
						cursor,
						paused,
						rate,
						follower: false,
						along: false,
						keyPlan,
						eventsLength: n,
						onReady,
						onJump,
						report,
					},
			follow.current,
			tl,
			false,
			now,
			now,
		);
		if (through && heard.report.current) {
			wall.court.say({ k: "report", at: heard.report.current });
			heard.report.current = undefined;
		}
		out.push(
			`${k} ${s.t.toFixed(3)} ${s.replay ? "rp" : ""} ${report.current?.w.toFixed(3)}`,
		);
	}
	return { out, said, cursor, n };
};

describe("the wall between the court and the page", () => {
	test("each message straight to the other end, in order, both ways", () => {
		const wall = makeWall();
		const got: string[] = [];
		// (Said before the court listens: kept for it, and heard first.)
		wall.page.say({ k: "skipIntro" });
		wall.court.hear((m) => got.push(`court ${m.k}`));
		wall.page.hear((m) => {
			got.push(`page ${m.k}`);
			if (m.k === "measure") {
				wall.page.say({ k: "covers", covers: [] });
			}
		});
		wall.court.say({ k: "measure" });
		wall.court.say({ k: "ready" });
		wall.page.say({ k: "test", at: 1 });
		assert.deepEqual(got, [
			"court skipIntro",
			"page measure",
			"court covers",
			"page ready",
			"court test",
		]);
	});

	test("the play-by-play steps the court through it as it did straight", () => {
		const straight = watch(false);
		const walled = watch(true);
		assert.strictEqual(walled.cursor, walled.n);
		assert.isAbove(walled.out.filter((x) => x.startsWith("jump")).length, 2);
		assert.isAbove(walled.out.filter((x) => x.startsWith("ready")).length, 50);
		assert.deepEqual(walled.out, straight.out);
		// (All of it plain data: what goes between threads is a copy.)
		for (const m of walled.said) {
			assert.deepEqual(structuredClone(m), m);
		}
	}, 120_000);

	test("the page's word goes: the camera, the score bug's box, the sound", () => {
		const wall = makeWall();
		const heard = makeHeard(wall.court);
		const s = clock();
		const { tl } = compile("wall", 20);
		wall.court.hear(
			courtHears({
				court: wall.court,
				heard,
				play: { current: s },
				follow: { current: makeFollow() },
				game: gameOn(tl),
			}),
		);
		const settings = { ...CAMERA_DEFAULTS, follow: 31 };
		wall.page.say({ k: "camera", settings });
		assert.strictEqual(heard.camera, settings);
		const box = { x0: 0.1, x1: 0.4, y0: 0.8, y1: 0.95 };
		wall.page.say({ k: "covers", covers: [box] });
		assert.deepEqual(s.covers, [box]);
		assert.isUndefined(heard.scorer);
		wall.page.say({
			k: "sound",
			on: { night: { playoffs: false, full: 0.8 }, era: "system", organ: true },
		});
		assert.instanceOf(heard.scorer, SoundScorer);
		wall.page.say({ k: "sound", on: undefined });
		assert.isUndefined(heard.scorer);
		// (A highlight tapped: that play again.)
		const line = tl.beats.find((b) => b.i > 5)!.i + 1;
		wall.page.say({ k: "again", cursor: line });
		assert.isDefined(s.replay);
	});

	test("each frame's sound is plain data: a copy of it is the same", () => {
		const { tl } = compile("sound", 60);
		const scorer = new SoundScorer({ playoffs: true, full: 1 }, "organ");
		let sounds = 0;
		for (let t = 0, k = 0; t < tl.end; t += 1000 / 60, k++) {
			const cam = makeCamera(
				{ x: 47 + 30 * Math.sin(k / 150), y: 25, width: 60 },
				1280,
				720,
				MAIN_RIG,
			);
			const sc = scorer.frame(tl, t, 1, k % 600 < 560, cam);
			const copy = structuredClone(sc);
			assert.deepEqual(
				{ ...copy, heard: copy.heard.slice(0, copy.n) },
				{ ...sc, heard: sc.heard.slice(0, sc.n) },
			);
			sounds += sc.n;
		}
		assert.isAbove(sounds, 200);
	}, 180_000);
});
