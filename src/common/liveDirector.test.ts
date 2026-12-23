import { assert, describe, test } from "vitest";
import {
	createLiveDirector,
	createLiveOrder,
	excitementOf,
	heatOf,
	liveStory,
} from "./liveDirector.ts";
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

describe("excitementOf", () => {
	const at = (more: Partial<LiveGameFacts>) => excitementOf(game(more))!;

	test("0 to 100: a blowout, an even game early, a close finish", () => {
		assert(at({ swing: 0 }) === 0);
		assert(at({ swing: 0.02 }) < 10);
		assert(at({ swing: 0.14 }) > 30 && at({ swing: 0.14 }) < 45);
		assert(at({ swing: 0.9 }) > 90);
		assert(at({ swing: 1, leadChanges: 40 }) <= 100);
	});

	test("a comeback and lead changes add to a game still on", () => {
		const back = { biggestLead: { side: 0 as const, by: 20 } };
		assert(at(back) > at({}));
		assert(at({ leadChanges: 15 }) > at({}));
		assert(at({ swing: 0, leadChanges: 15, ...back }) === 0);
	});

	test("a run that makes a rout of it adds nothing", () => {
		const run = { side: 0 as const, pts: [14, 2] as [number, number] };
		const by = (margin: number) => ({
			pts: [50 + margin, 50] as [number, number],
			q: "Q2",
			clock: "5:00",
		});
		assert(excitementOf(game({ run }, by(0)))! > at({}));
		assert.strictEqual(excitementOf(game({ run }, by(25))), at({}));
	});

	test("the more exciting is always the warmer", () => {
		const games = [0.02, 0.1, 0.3, 0.8].map((swing) => game({ swing }));
		for (const [i, g] of games.slice(1).entries()) {
			assert(excitementOf(g)! > excitementOf(games[i]!)!);
			assert(heatOf(g) > heatOf(games[i]!));
		}
	});

	test("said at a break as during play, and not once it's over", () => {
		const half = { pts: [50, 50] as [number, number], q: "HALF", clock: "" };
		assert.strictEqual(excitementOf(game({}, half)), at({}));
		assert.strictEqual(excitementOf({ ...game(), gameOver: true }), undefined);
		assert.strictEqual(
			excitementOf({ ...game(), facts: undefined }),
			undefined,
		);
	});
});

describe("how good the teams are", () => {
	const at = (swing: number, quality?: number) =>
		excitementOf({ ...game({ swing }), quality })!;

	test("a few points between good teams and bad ones, the games as close", () => {
		for (const swing of [0.15, 0.3, 0.6]) {
			const more = at(swing, 0.7) - at(swing, 0.3);
			assert(more >= 3 && more <= 12, `${swing}: ${more}`);
			assert.strictEqual(at(swing, 0.5), at(swing));
		}
	});

	test("never enough to make up for a much closer game, or a rout", () => {
		assert(at(0.3, 0.25) > at(0.15, 0.75));
		assert.strictEqual(at(0, 0.8), 0);
	});
});

describe("createLiveOrder", () => {
	const s = 1000;
	const idle = () => false;
	const of = (...swings: (number | undefined)[]) =>
		swings.map((swing, i) => ({
			...game({ swing }),
			gid: i + 1,
			...(swing === undefined ? { facts: undefined } : {}),
		}));

	test("the most exciting first, one with nothing to go by last", () => {
		const order = createLiveOrder();
		assert.deepStrictEqual(
			order(of(undefined, 0.1, 0.6, 0.3), 0, idle),
			[3, 4, 2, 1],
		);
	});

	test("holds still between times, and while somebody is at it", () => {
		const order = createLiveOrder();
		assert.deepStrictEqual(order(of(0.3, 0.1), 0, idle), [1, 2]);
		const now = of(0.1, 0.3);
		assert.deepStrictEqual(order(now, 5 * s, idle), [1, 2]);
		assert.deepStrictEqual(
			order(now, 11 * s, () => true),
			[1, 2],
		);
		assert.deepStrictEqual(order(now, 12 * s, idle), [2, 1]);
	});

	test("one that comes or goes is seen to at once", () => {
		const order = createLiveOrder();
		order(of(0.3, 0.1), 0, idle);
		assert.deepStrictEqual(
			order(of(0.3, 0.1, 0.2), s, () => true),
			[1, 3, 2],
		);
		assert.deepStrictEqual(order(of(0.3), 2 * s, idle), [1]);
	});
});

describe("createLiveDirector", () => {
	const s = 1000;

	test("starts on the best, and stays on it for a while", () => {
		const director = createLiveDirector();
		const games = [
			{ gid: 1, heat: 10 },
			{ gid: 2, heat: 20 },
		];
		assert.strictEqual(director.next(games, 0), 2);
		director.cut(2, 0);
		const better = [
			{ gid: 1, heat: 30 },
			{ gid: 2, heat: 20 },
		];
		assert.strictEqual(director.next(better, 10 * s), undefined);
		assert.strictEqual(director.next(better, 21 * s), 1);
	});

	test("goes at once to a finish worth far more", () => {
		const director = createLiveDirector();
		director.cut(2, 0);
		const games = [
			{ gid: 1, heat: 70 },
			{ gid: 2, heat: 15 },
		];
		assert.strictEqual(director.next(games, 5 * s), undefined);
		assert.strictEqual(director.next(games, 8 * s), 1);
	});

	test("a break isn't sat through", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 5, onBreak: true },
			{ gid: 2, heat: 10 },
		];
		assert.strictEqual(director.next(games, 4 * s), undefined);
		assert.strictEqual(director.next(games, 6 * s), 2);
	});

	test("a picture slow to come up isn't left for a short break, nor before it was worth the wait", () => {
		const takes = 8 * s;
		const at = (onBreak: boolean) => [
			{ gid: 1, heat: onBreak ? 5 : 30, onBreak },
			{ gid: 2, heat: onBreak ? 10 : 40 },
		];
		const director = createLiveDirector();
		director.cut(1, 0);
		// Over in 20 s, then the next one goes on.
		for (let t = 10; t < 30; t++) {
			assert.isUndefined(director.next(at(true), t * s, { takes }));
		}
		assert.isUndefined(director.next(at(false), 30 * s, { takes }));
		assert.isUndefined(director.next(at(false), 39 * s, { takes }));
		assert.strictEqual(director.next(at(false), 40 * s, { takes }), 2);

		const long = createLiveDirector();
		long.cut(1, 0);
		assert.isUndefined(long.next(at(true), 10 * s, { takes }));
		assert.isUndefined(long.next(at(true), 41 * s, { takes }));
		assert.strictEqual(long.next(at(true), 42 * s, { takes }), 2);

		// (A finish worth far more: as soon as this one's been seen.)
		const far = createLiveDirector();
		far.cut(1, 0);
		const finish = [
			{ gid: 1, heat: 20 },
			{ gid: 2, heat: 90 },
		];
		assert.isUndefined(far.next(finish, 15 * s, { takes }));
		assert.strictEqual(far.next(finish, 16 * s, { takes }), 2);
	});

	test("one left at a break is gone back to soon after it", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const at = (onBreak: boolean) => [
			{ gid: 1, heat: onBreak ? 28 : 56, onBreak },
			{ gid: 2, heat: 40 },
		];
		assert.strictEqual(director.next(at(true), 6 * s), 2);
		director.cut(2, 6 * s);
		assert.isUndefined(director.next(at(true), 16 * s));
		assert.isUndefined(director.next(at(false), 13 * s));
		assert.strictEqual(director.next(at(false), 17 * s), 1);
	});

	test("a close finish isn't left for an ordinary game, however long", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 60 },
			{ gid: 2, heat: 20 },
		];
		assert.strictEqual(director.next(games, 1000 * s), undefined);
	});

	test("the most exciting game is never left for a lesser one", () => {
		// (Spurs-Thunder at 56, Hawks-Pelicans at 47: Alex, 2026-12-22.)
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 56 },
			{ gid: 2, heat: 47 },
			{ gid: 3, heat: 56 },
		];
		for (let t = 0; t < 1000; t++) {
			assert.isUndefined(director.next(games, t * s));
		}
	});

	test("one a little ahead has to stay so, and two close ones don't flip", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = (other: number) => [
			{ gid: 1, heat: 50 },
			{ gid: 2, heat: other },
		];
		// Ahead and behind by turns, every 10 s.
		for (let t = 0; t < 200; t++) {
			const other = Math.floor(t / 10) % 2 === 0 ? 53 : 47;
			assert.isUndefined(director.next(games(other), t * s));
		}
		assert.isUndefined(director.next(games(53), 200 * s));
		assert.isUndefined(director.next(games(53), 229 * s));
		assert.strictEqual(director.next(games(53), 230 * s), 2);
	});

	test("a game over is seen out, then left", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [{ gid: 2, heat: 20 }];
		assert.strictEqual(director.next(games, 100 * s), undefined);
		assert.strictEqual(director.next(games, 101 * s, { playing: false }), 2);
		assert.strictEqual(director.next(games, 108 * s), 2);
		// (With none to go to, it stays up.)
		assert.strictEqual(director.next([], 200 * s), undefined);
	});

	test("one picked is watched to its end", () => {
		const director = createLiveDirector();
		director.cut(1, 0);
		const games = [
			{ gid: 1, heat: 1 },
			{ gid: 2, heat: 90 },
		];
		assert.strictEqual(
			director.next(games, 500 * s, { stay: true }),
			undefined,
		);
		const over = [{ gid: 2, heat: 90 }];
		assert.strictEqual(director.next(over, 501 * s, { stay: true }), undefined);
		assert.strictEqual(director.next(over, 510 * s, { stay: true }), 2);
	});

	test("one that wouldn't load is let be for a while", () => {
		const director = createLiveDirector();
		const games = [{ gid: 1, heat: 20 }];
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
