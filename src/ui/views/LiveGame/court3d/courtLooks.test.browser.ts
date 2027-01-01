import { assert, describe, test } from "vitest";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { courtHears, makeHeard } from "./courtEnd.ts";
import { makeCourtLooks } from "./courtLooks.ts";
import { type LooksOf, sameLooks } from "./pageTells.ts";
import { makeCourtGame } from "./courtGame.ts";
import { makeFollow } from "./follow.ts";
import type { PlayClock } from "./playback.ts";
import { fakeGame } from "./testGame.ts";
import { type CourtSays, makeWall } from "./wall.ts";

// THE GAME'S LOOKS AS THE COURT HAS THEM (see courtLooks.ts): worked out on
// the court's side from what the page says - the game, each face as it
// comes in, what only the page can have asked of it over the wall - as the
// page's component worked them out before.

const { players } = fakeGame("courtLooks", 10);
const roster = players.map((p) => ({ ...p, name: `Player ${p.pid}` }));
const team = (
	tid: number,
	colors: [string, string, string],
	jersey?: string,
) => ({
	tid,
	abbrev: `T${tid}`,
	region: `Region ${tid}`,
	name: `Name ${tid}`,
	colors,
	...(jersey ? { jerseySkins: { home: jersey, away: jersey } } : {}),
});
const looksOf = (o: Partial<LooksOf> = {}): LooksOf => ({
	gid: 7,
	season: 2026,
	teams: [
		team(0, ["#123456", "#abcdef", "#ffffff"], "home-skin"),
		team(1, ["#654321", "#fedcba", "#000000"]),
	],
	skinsNow: [undefined, undefined],
	arena: undefined,
	att: 18_000,
	playoffs: false,
	ball: undefined,
	practiceGym: undefined,
	boardAds: undefined,
	ownScene: false,
	roster,
	title: false,
	trophy: undefined,
	starters: [
		roster
			.filter((p) => p.team === 0)
			.map((p) => p.pid)
			.slice(0, 5),
		roster
			.filter((p) => p.team === 1)
			.map((p) => p.pid)
			.slice(0, 5),
	],
	...o,
});

const clock = (): PlayClock & { covers: []; t: number } => ({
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
	life: 0,
	covers: [],
});

// A court and a page over the wall: what the page hears, kept.
const setUp = () => {
	const wall = makeWall();
	const heard = makeHeard(wall.court);
	const play = { current: clock() };
	const scene = { current: undefined };
	const looks = makeCourtLooks({ court: wall.court, scene });
	const game = makeCourtGame({
		court: wall.court,
		heard,
		play,
		look: looks.look,
		scene,
		startDone: looks.startDone,
	});
	wall.court.hear(
		courtHears({
			court: wall.court,
			heard,
			play,
			follow: { current: makeFollow() },
			game,
			looks,
		}),
	);
	const said: CourtSays[] = [];
	wall.page.hear((m) => {
		said.push(m);
	});
	return { wall, looks, said };
};

describe("courtLooks", () => {
	test("each man dressed and the floor's colors, from what the page says", () => {
		const { wall, looks } = setUp();
		wall.page.say({ k: "looks", of: looksOf() });
		const stop = looks.start();
		try {
			assert.deepEqual(
				[...looks.looks.keys()],
				roster.map((p) => p.pid),
			);
			assert.strictEqual(looks.bodies.size, roster.length);
			// (No faces in yet: every one of them still to come.)
			assert.strictEqual(looks.facesDue, roster.length);
			// The home floor in the home team's color; the crew picked.
			assert.strictEqual(looks.look.current.homePad, "#123456");
			assert.strictEqual(looks.look.current.teamColors[1]![0], "#123456");
			assert.isAbove(looks.crew.length, 0);
			assert.strictEqual(looks.crewLooks.size, looks.crew.length);
			// The visitors' road look: the city on the chest.
			const road = roster.find((p) => p.team === 0)!;
			assert.strictEqual(looks.looks.get(road.pid)!.wordmark, "Region 1");
		} finally {
			stop();
		}
	});

	test("a face in: only his look made again, the rest kept", () => {
		const { wall, looks } = setUp();
		wall.page.say({ k: "looks", of: looksOf() });
		const stop = looks.start();
		try {
			const before = new Map(looks.looks);
			const paint = looks.paint;
			const [one, ...rest] = roster;
			const face: PlayerFace = {
				imgURL: "https://example.com/him.png",
				jerseyNumber: "33",
			} as PlayerFace;
			wall.page.say({ k: "face", pid: one!.pid, face });
			looks.turn();
			// A photo: a silhouette in the uniform, his number his own.
			const his = looks.looks.get(one!.pid)!;
			assert.notStrictEqual(his, before.get(one!.pid));
			assert.isTrue(his.silhouette);
			assert.strictEqual(his.jerseyNumber, "33");
			for (const p of rest) {
				assert.strictEqual(looks.looks.get(p.pid), before.get(p.pid));
			}
			assert.strictEqual(looks.facesDue, roster.length - 1);
			// (The building not painted again for a face.)
			assert.strictEqual(looks.paint, paint);
			// The same face again: nothing new.
			const now = looks.looks;
			wall.page.say({ k: "face", pid: one!.pid, face });
			looks.turn();
			assert.strictEqual(looks.looks, now);
		} finally {
			stop();
		}
	});

	test("what only the page has, asked over the wall and answered", async () => {
		const { wall, looks, said } = setUp();
		wall.page.say({ k: "looks", of: looksOf() });
		const stop = looks.start();
		try {
			const ask = said.find((m) => m.k === "ask");
			assert.deepEqual(ask, {
				k: "ask",
				n: 1,
				ask: { what: "jerseySkins", ids: ["home-skin"] },
			});
			// Answered (none to be had): the uniforms as they are, the turn
			// after it comes in.
			wall.page.say({ k: "answer", n: 1, a: {} });
			await new Promise((resolve) => setTimeout(resolve, 10));
			looks.turn();
			assert.strictEqual(looks.looks.size, roster.length);
		} finally {
			stop();
		}
	});

	test("the page tells the court only what changed", () => {
		const a = looksOf();
		assert.isTrue(
			sameLooks(a, {
				...a,
				starters: [[...a.starters[0]], [...a.starters[1]]],
			}),
		);
		assert.isFalse(sameLooks(a, { ...a, gid: 8 }));
		assert.isFalse(sameLooks(a, { ...a, skinsNow: ["x", undefined] }));
		assert.isFalse(sameLooks(undefined, a));
	});
});
