import { assert, describe, test } from "vitest";
import { buildClocks } from "./clock.ts";
import { courtHears, makeHeard } from "./courtEnd.ts";
import { type CourtLook, type GameOf, makeCourtGame } from "./courtGame.ts";
import { compileCourtPart } from "./director.ts";
import { makeFollow, saidAs, stagedAs, stagedFully } from "./follow.ts";
import { KEY_PLAY_DEFAULTS, planKeyPlays } from "./keyPlays.ts";
import { clipStopAt, type PlayClock } from "./playback.ts";
import { mergeCourt, partsOf, type Staged, stagedSpan } from "./parts.ts";
import { buildFouls } from "./scoreBug.ts";
import { fakeGame, stepped } from "./testGame.ts";
import { type Controls, type CourtSays, makeWall } from "./wall.ts";

// THE GAME AS THE COURT HAS IT (see courtGame.ts): worked out on the court's
// side from what the page says - the game staged a part at a time and gone
// on into where each part before ends, the pregame show, the key plays, the
// clocks and fouls, the game's start - as the page's component worked them
// out before, and what the page is to show of it said back to it.

const clock = (): PlayClock => ({
	t: 0,
	w: 0,
	pace: 1,
	paceAt: -1,
	lead: 0,
	last: undefined,
	replay: undefined,
	nextReplay: 0,
	snapCam: false,
	jumpTo: -1,
	keyDip: -Infinity,
	keyHold: -Infinity,
	readyFor: -1,
	stepping: false,
	prevCursor: -1,
	prevPaused: false,
	prevSkips: 0,
});

const LOOK: CourtLook = {
	homePad: "#8c1d40",
	lineColor: "#f8f5f0",
	collegeLines: false,
	apron: "#8c1d40",
	warmups: ["#222222", "#333333"],
	teamColors: [
		["#ffffff", "#000000"],
		["#ff0000", "#0000ff"],
	],
	gym: undefined,
};

const controlsOf = (c: Partial<Controls>): Controls => ({
	dpr: 1,
	cursor: 0,
	lines: 0,
	paused: false,
	rate: 1,
	follower: false,
	along: false,
	skips: 0,
	reporting: false,
	jumps: true,
	cuts: false,
	period: "Q1",
	score: [0, 0],
	size: { w: 640, h: 360 },
	narrow: false,
	held: false,
	noCardWait: false,
	keyPlays: undefined,
	condensed: false,
	whole: false,
	...c,
});

// A game a period at a time, as the staging hands it on: each part put on
// the end of the game so far.
const { events, players } = fakeGame("courtGame", 50);
const roster = players.map((p) => ({ ...p, name: `Player ${p.pid}` }));
const parts = partsOf(events);
const sofar: Staged[] = [];
{
	let m: Staged | undefined;
	for (let k = 0; k < parts.length; k++) {
		const tl = compileCourtPart(
			{ events, players, gid: 3, step: stepped, oneEnd: true },
			parts[k]!,
			k === parts.length - 1,
		);
		tl.staging = 1;
		m = m ? mergeCourt(m, tl) : tl;
		sofar.push(m);
	}
}

const gameOf = (g: Partial<GameOf>): GameOf => ({
	gid: 3,
	events,
	roster,
	preview: false,
	scene: false,
	gym: false,
	until: undefined,
	picks: undefined,
	numPeriods: 4,
	foulsUntilBonus: undefined,
	spread: undefined,
	neutralSite: false,
	starters: [
		roster.filter((p) => p.team === 0).map((p) => p.pid),
		roster.filter((p) => p.team === 1).map((p) => p.pid),
	].map((ps) => ps.slice(0, 5)) as [number[], number[]],
	keys: [undefined, undefined],
	build: "2026.12.14.0400",
	...g,
});

// A court with nothing on the page but what it says: the page's word said
// through the wall, the court's kept in order.
const courtOf = () => {
	const wall = makeWall();
	const heard = makeHeard(wall.court);
	const play = { current: { ...clock(), covers: [] } };
	const scene = { current: undefined };
	const game = makeCourtGame({
		court: wall.court,
		heard,
		play,
		look: { current: LOOK },
		scene,
	});
	wall.court.hear(
		courtHears({
			court: wall.court,
			heard,
			play,
			follow: { current: makeFollow() },
			game,
		}),
	);
	const said: CourtSays[] = [];
	wall.page.hear((m) => {
		said.push(m);
	});
	const say = wall.page.say;
	const lastOf = <K extends CourtSays["k"]>(k: K) =>
		said.findLast((m): m is Extract<CourtSays, { k: K }> => m.k === k);
	return { game, heard, play, say, said, lastOf };
};

describe("the game as the court has it", () => {
	test("staged a part at a time: the show, then on into each part where the one before ends", () => {
		const { game, play, say, said, lastOf } = courtOf();
		const keyPlays = {
			settings: { ...KEY_PLAY_DEFAULTS, on: true, minutes: 12 },
		};
		say({
			k: "controls",
			c: controlsOf({ lines: events.length, keyPlays, whole: true }),
		});
		say({ k: "game", game: gameOf({}) });
		say({ k: "cursor", cursor: 0, paused: false, skips: 0, follower: false });
		game.turn();
		// A game from its start: its pregame show, black while it is planned,
		// then the warm-ups under the board - the game not staged yet.
		assert.deepInclude(lastOf("show"), { on: true, planned: true, n: 1 });
		assert.isTrue(game.showOn);
		assert.isUndefined(game.live.timeline);
		assert.isDefined(game.live.authored);
		assert.strictEqual(game.live.pregame, game.live.authored!.show);
		assert.strictEqual(game.headsPlan?.n, 1);
		assert.deepInclude(lastOf("staging"), { on: false });
		assert.deepInclude(lastOf("showable"), { on: false });

		// Its first part in - the first period's first (see parts.ts's
		// openingCut): key plays not till all of the period is, the warm-ups
		// on meanwhile. Then shown once the show is over - skipped here.
		say({ k: "staged", tl: sofar[0] });
		game.turn();
		assert.deepInclude(lastOf("showable"), { on: false });
		assert.isTrue(game.showOn);
		say({ k: "staged", tl: sofar[1] });
		game.turn();
		assert.deepInclude(lastOf("showable"), { on: true });
		assert.isUndefined(game.live.timeline);
		say({ k: "skipShow" });
		game.turn();
		assert.deepInclude(lastOf("show"), { on: false, over: true });
		const first = sofar[1]!;
		assert.strictEqual(game.live.timeline, first);
		assert.isUndefined(game.live.authored);
		// Onto the game: a cut, to where the page is on it.
		assert.isTrue(play.current.snapCam);
		assert.strictEqual(play.current.prevCursor, 0);
		assert.isTrue(game.fineAfterShow);
		// What the frames go by, as the page's component worked it out.
		assert.deepEqual(game.live.clocks, buildClocks(first, events, false));
		assert.deepEqual(game.live.fouls, buildFouls(first, events, undefined, 4));
		assert.deepEqual(
			game.live.keyPlan,
			planKeyPlays(first, events, keyPlays.settings, {
				rate: 1,
				numPeriods: 4,
			}),
		);
		assert.isTrue(game.live.keyMore);
		assert.deepEqual(game.live.staged, stagedSpan(first));
		assert.strictEqual(
			game.live.fp,
			saidAs(stagedFully(first, parts, "2026.12.14.0400"), true),
		);
		assert.deepEqual(game.live.warmups, LOOK.warmups);

		// The next part in while the first is on the screen: held for where
		// the first ends - then gone on into, not cut to.
		game.drawnTl = first;
		play.current.snapCam = false;
		say({ k: "staged", tl: sofar[2] });
		game.turn();
		assert.strictEqual(game.nextTl, sofar[2]);
		assert.strictEqual(game.live.timeline, first);
		game.nextTl = undefined;
		game.onTl(sofar[2]!);
		game.turn();
		assert.strictEqual(game.live.timeline, sofar[2]);
		assert.isFalse(play.current.snapCam);
		assert.deepEqual(game.live.clocks, buildClocks(sofar[2]!, events, false));

		// What it said is plain data: a copy is the same.
		for (const m of said) {
			assert.deepEqual(structuredClone(m), m);
		}
	}, 120_000);

	test("a clip shown once staged through it, with no show; its stop", () => {
		const { game, say, lastOf } = courtOf();
		const until = parts[1]!.to - 3;
		say({ k: "controls", c: controlsOf({ lines: events.length }) });
		say({ k: "game", game: gameOf({ until }) });
		game.turn();
		assert.deepInclude(lastOf("show"), { on: false, planned: false });
		assert.isDefined(game.live.pregame);
		// (Opened on its play: the warm-ups drawn while it stages kept under
		// black - see courtFrames.ts.)
		assert.isTrue(game.live.clip);
		say({ k: "staged", tl: sofar[0] });
		game.turn();
		assert.deepInclude(lastOf("showable"), { on: false });
		assert.isUndefined(game.live.timeline);
		say({ k: "staged", tl: sofar[1] });
		game.turn();
		assert.deepInclude(lastOf("showable"), { on: true });
		assert.strictEqual(game.live.timeline, sofar[1]);
		assert.strictEqual(game.live.stopAt, clipStopAt(sofar[1]!, until));
	}, 120_000);

	test("playing along: no show, and given up once if the other court staged it otherwise", () => {
		const { game, heard, say, said } = courtOf();
		say({
			k: "controls",
			c: controlsOf({ lines: events.length, along: true }),
		});
		say({ k: "game", game: gameOf({}) });
		say({ k: "staged", tl: sofar[0] });
		game.turn();
		assert.isFalse(game.showOn);
		assert.isFalse(game.live.clip);
		assert.strictEqual(game.live.timeline, sofar[0]);
		const report = (fp: string) => ({
			t: 0,
			w: 0,
			rp: -1,
			cursor: 0,
			paused: false,
			at: 0,
			recv: 0,
			fp,
		});
		// The same staging: nothing said.
		say({ k: "along", report: report(game.live.fp!) });
		game.turn();
		assert.isFalse(said.some((m) => m.k === "lost"));
		// Another (a newer build's): given up, once.
		const theirs = stagedFully(
			{ ...sofar[0]!, opening: 1 },
			parts,
			"2027.01.01.0000",
		);
		assert.notStrictEqual(stagedAs(sofar[0]!), theirs);
		say({ k: "along", report: report(theirs) });
		game.turn();
		say({ k: "along", report: report(`${theirs}x`) });
		game.turn();
		const lost = said.filter((m) => m.k === "lost");
		assert.strictEqual(lost.length, 1);
		assert.isTrue(heard.lostSaid);
	}, 120_000);

	test("the game's start over said once, and begun again for another game", () => {
		const { game, say, said } = courtOf();
		say({ k: "controls", c: controlsOf({ lines: events.length }) });
		say({ k: "game", game: gameOf({}) });
		game.turn();
		game.endStart("test");
		game.endStart("test again");
		assert.strictEqual(said.filter((m) => m.k === "startOver").length, 1);
		assert.isTrue(game.startOver);
		say({ k: "game", game: gameOf({ gid: 4 }) });
		assert.isFalse(game.startOver);
		game.endStart("the next game");
		assert.strictEqual(said.filter((m) => m.k === "startOver").length, 2);
	}, 120_000);
});
