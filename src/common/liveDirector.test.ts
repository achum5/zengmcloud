import { assert, describe, test } from "vitest";
import { createLiveDirector, heatOf, liveStory } from "./liveDirector.ts";
import type { LiveGameFacts, MpLiveGame } from "./types.ts";

const facts = (more: Partial<LiveGameFacts> = {}): LiveGameFacts => ({
	byPeriod: [[], []],
	leaders: [[], []],
	leadChanges: 0,
	swing: 0.15,
	...more,
});
const game = (
	more: Partial<LiveGameFacts> = {},
	score = { pts: [50, 50] as [number, number], q: "Q3", clock: "5:00" },
): MpLiveGame => ({
	gid: 1,
	label: "",
	startedAt: 0,
	paused: false,
	gameOver: false,
	watching: false,
	score,
	facts: facts(more),
});

describe("heatOf", () => {
	test("what's riding on it first, then a run and a big night", () => {
		const plain = heatOf(game());
		assert(heatOf(game({ swing: 0.6 })) > 2 * plain);
		assert(heatOf(game({ run: { side: 0, pts: [12, 2] } })) > plain);
		assert(
			heatOf(game({ leaders: [[{ pid: 1, name: "A B", pts: 52 }], []] })) >
				2 * plain,
		);
		assert(heatOf(game(), true) > plain);
	});

	test("a run in a game long decided is next to nothing", () => {
		assert(
			heatOf(game({ swing: 0.01, run: { side: 0, pts: [14, 0] } })) <
				heatOf(game()) / 2,
		);
	});

	test("a break, or a game held up, is no place to be", () => {
		const half = { pts: [50, 50] as [number, number], q: "Q2", clock: "0:00" };
		assert(heatOf(game({ swing: 0.3 }, half)) < heatOf(game()));
		assert(heatOf({ ...game({ swing: 0.6 }), paused: true }) < heatOf(game()));
	});
});

describe("createLiveDirector", () => {
	const s = 1000;

	test("starts on the best, and stays on it for a while", () => {
		const director = createLiveDirector();
		const games = [
			{ gid: 1, heat: 0.1 },
			{ gid: 2, heat: 0.2 },
		];
		assert.strictEqual(director.next(games, 0), 2);
		director.cut(2, 0);
		const better = [
			{ gid: 1, heat: 0.3 },
			{ gid: 2, heat: 0.2 },
		];
		assert.strictEqual(director.next(better, 10 * s), undefined);
		assert.strictEqual(director.next(better, 21 * s), 1);
	});

	test("goes at once to a finish worth far more", () => {
		const director = createLiveDirector();
		director.cut(2, 0);
		const games = [
			{ gid: 1, heat: 0.7 },
			{ gid: 2, heat: 0.15 },
		];
		assert.strictEqual(director.next(games, 5 * s), undefined);
		assert.strictEqual(director.next(games, 8 * s), 1);
	});

	test("a break isn't sat through", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 0.05, onBreak: true },
			{ gid: 2, heat: 0.1 },
		];
		assert.strictEqual(director.next(games, 4 * s), undefined);
		assert.strictEqual(director.next(games, 6 * s), 2);
	});

	test("a close finish isn't left for an ordinary game, however long", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 0.6 },
			{ gid: 2, heat: 0.2 },
		];
		assert.strictEqual(director.next(games, 1000 * s), undefined);
	});

	test("equals take turns, and none is left out or flitted between", () => {
		const director = createLiveDirector();
		const games = [1, 2, 3, 4].map((gid) => ({ gid, heat: 0.15 }));
		const seen: number[] = [];
		let last = 0;
		for (let t = 0; t < 12 * 60; t++) {
			const next = director.next(games, t * s);
			if (next !== undefined) {
				assert(seen.length === 0 || t - last >= 20);
				last = t;
				seen.push(next);
				director.cut(next, t * s);
			}
		}
		assert(new Set(seen).size === 4, seen.join());
		assert(seen.length >= 5 && seen.length <= 12, seen.join());
	});

	test("a game over is seen out, then left", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [{ gid: 2, heat: 0.2 }];
		assert.strictEqual(director.next(games, 100 * s), undefined);
		assert.strictEqual(director.next(games, 108 * s), 2);
		// (With none to go to, it stays up.)
		assert.strictEqual(director.next([], 200 * s), undefined);
	});

	test("one picked is watched to its end", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 0.01 },
			{ gid: 2, heat: 0.9 },
		];
		assert.strictEqual(director.next(games, 500 * s, true), undefined);
		const over = [{ gid: 2, heat: 0.9 }];
		assert.strictEqual(director.next(over, 501 * s, true), undefined);
		assert.strictEqual(director.next(over, 510 * s, true), 2);
	});

	test("one that wouldn't load is let be for a while", () => {
		const director = createLiveDirector();
		const games = [{ gid: 1, heat: 0.2 }];
		director.failed(1, 0);
		assert.strictEqual(director.next(games, 5 * s), undefined);
		assert.strictEqual(director.next(games, 10 * s), 1);
	});
});

describe("liveStory", () => {
	const abbrevs = ["BOS", "NYK"] as const;
	const late = (home: number, away: number) => ({
		pts: [home, away] as [number, number],
		q: "Q4",
		clock: "1:12",
	});

	test("the most there is to say", () => {
		const leaders: LiveGameFacts["leaders"] = [
			[{ pid: 1, name: "Jayson Tatum", pts: 24 }],
			[{ pid: 2, name: "Jalen Brunson", pts: 41 }],
		];
		assert.strictEqual(
			liveStory(game({ leaders }, late(99, 98)), abbrevs),
			"One-possession game",
		);
		assert.strictEqual(
			liveStory(
				game({ leaders, biggestLead: { side: 0, by: 19 } }, late(99, 95)),
				abbrevs,
			),
			"NYK back from 19 down",
		);
		assert.strictEqual(
			liveStory(game({ leaders }, late(99, 85)), abbrevs),
			"Brunson 41 points",
		);
		assert.strictEqual(
			liveStory(
				game({
					leaders: [leaders[0], []],
					run: { side: 1, pts: [12, 2] },
				}),
				abbrevs,
			),
			"NYK on 12-2 run",
		);
		assert.strictEqual(
			liveStory(game({ leaders: [leaders[0], []] }), abbrevs),
			"Tatum 24 points",
		);
		assert.isUndefined(liveStory(game(), abbrevs));
	});
});
