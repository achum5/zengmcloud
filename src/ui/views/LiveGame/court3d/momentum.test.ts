import { assert, describe, test } from "vitest";
import type { CourtTimeline, Move, Track } from "./director.ts";
import { runSpotOf, shownAt, weightSpotOf } from "./evaluate.ts";
import { keepsMomentum } from "./momentum.ts";
import { compile } from "./testGame.ts";

const FT = 15;
// (From standing, and already at it by the time anything is asked of him.)
const off = (x: number, y: number): Move =>
	({ ...run(0, 1000, x - FT / 2, x, y), v0: 0 }) as Move;
const run = (t0: number, t1: number, x0: number, x1: number, y: number): Move =>
	({
		t0,
		t1,
		from: { x: x0, y },
		to: { x: x1, y },
		anim: "run",
		v0: FT,
		v1: FT,
		steady: true,
	}) as Move;
const manOn = (moves: Move[]): Track =>
	({
		pid: 7,
		team: 0,
		start: { ...moves[0]!.from },
		shown: [[0, true]],
		moves,
		acts: [],
		gestures: [],
		arms: [],
	}) as unknown as Track;
const gameOf = (tr: Track, end: number, over: Partial<CourtTimeline> = {}) =>
	({
		tracks: new Map([[tr.pid, tr]]),
		ball: [],
		cuts: [],
		end,
		...over,
	}) as unknown as CourtTimeline;
// (How hard he is pushed at t, feet a second a second, over a tenth of a second.)
const pushAt = (
	spot: (t: number) => { x: number; y: number },
	t: number,
	ms = 50,
) => {
	const a = spot(t - ms);
	const b = spot(t);
	const c = spot(t + ms);
	return (
		Math.hypot(a.x - 2 * b.x + c.x, a.y - 2 * b.y + c.y) * (1000 / ms) ** 2
	);
};

// (GRIP, and what laying it down as runs rounds off it: at the very turn, half a
// step stood.)
const AS_LAID = 66;

describe("3D game: nobody changes pace in no time", () => {
	test("sent back the way he came at a run, he pulls up, turns and gets going", () => {
		const tr = manOn([
			off(20, 25),
			run(1000, 3000, 20, 50, 25),
			run(3000, 5000, 50, 20, 25),
		]);
		keepsMomentum(gameOf(tr, 5000));
		for (let t = 1100; t < 4900; t += 50) {
			assert.isBelow(
				pushAt((q) => runSpotOf(tr, q), t),
				AS_LAID,
				`${t}`,
			);
		}
		// (Short of where he was to turn, by what pulling up from a run takes: 15
		// ft/s at 40 a second is 2.8 ft.)
		assert.closeTo(runSpotOf(tr, 3000).x, 47.4, 0.6);
		// (A second off it, where he was sent.)
		assert.closeTo(runSpotOf(tr, 1900).x, 33.5, 0.05);
		assert.closeTo(runSpotOf(tr, 4100).x, 33.5, 0.05);
	});

	test("handed on two feet over, he goes over there on the run", () => {
		const tr = manOn([
			off(20, 25),
			run(1000, 3000, 20, 50, 25),
			run(3000, 5000, 50, 80, 26.8),
		]);
		keepsMomentum(gameOf(tr, 5000));
		for (let t = 1100; t < 4900; t += 50) {
			assert.isBelow(
				pushAt((q) => runSpotOf(tr, q), t),
				AS_LAID,
				`${t}`,
			);
		}
		assert.closeTo(runSpotOf(tr, 4000).y, 26.8, 0.05);
	});

	test("cut to somewhere else, he is there", () => {
		const moves = () => [
			off(20, 25),
			run(1000, 3000, 20, 50, 25),
			{ ...run(3000, 5000, 80, 70, 10), v0: 0, v1: 5 },
		];
		const tr = manOn(moves());
		keepsMomentum(gameOf(tr, 5000, { cuts: [3000] }));
		assert.deepEqual(tr.moves, moves());
	});

	test("a way a man can go is left as it was", () => {
		const moves = () => [
			off(20, 25),
			run(1000, 3000, 20, 50, 25),
			{ ...run(3000, 4000, 50, 58, 25), v1: 1 },
		];
		const tr = manOn(moves());
		keepsMomentum(gameOf(tr, 4000));
		assert.deepEqual(tr.moves, moves());
	});

	test("a heavy man pulls up sooner and softer than a light one", () => {
		const hardest = (pounds: number): number => {
			const tr = manOn([
				off(20, 25),
				run(1000, 3000, 20, 50, 25),
				{ ...run(3000, 3450, 50, 53.4, 25), v1: 0 },
			]);
			keepsMomentum(
				gameOf(tr, 5000, {
					gaits: new Map([[7, { pounds }]]) as any,
				}),
			);
			// (Where he was sent, all but.)
			for (let t = 1000; t < 4800; t += 50) {
				assert.closeTo(
					runSpotOf(tr, t).x,
					t < 3000 ? 20 + 0.015 * (t - 1000) : 51.7,
					t < 3000 ? 0.5 : 1.8,
				);
			}
			assert.closeTo(runSpotOf(tr, 4800).x, 53.4, 0.05);
			let most = 0;
			for (let t = 1500; t < 4600; t += 50) {
				most = Math.max(
					most,
					pushAt((q) => runSpotOf(tr, q), t, 100),
				);
			}
			return most;
		};
		const light = hardest(190);
		assert.isBelow(hardest(290), light * 0.9);
		assert.closeTo(hardest(200), light, 1e-9);
	});

	test("all through a game", () => {
		const { tl } = compile("momentum", 24);
		let asked = 0;
		const hard: string[] = [];
		for (const tr of tl.tracks.values()) {
			if (tr.pid < 0) {
				continue;
			}
			for (let t = 1000; t < tl.end - 200; t += 50) {
				if (
					!shownAt(tl, tr.pid, t - 100) ||
					!shownAt(tl, tr.pid, t + 100) ||
					tl.cuts.some((c) => Math.abs(c - t) < 200)
				) {
					continue;
				}
				asked += 1;
				// (Over a fifth of a second, what anybody sees: laid as runs his way is
				// half an inch off here and there.)
				if (pushAt((q) => weightSpotOf(tr, q)!, t, 100) > 55) {
					hard.push(`${tr.pid} at ${t}`);
				}
			}
		}
		assert.isAbove(asked, 10000);
		// (Seven times as many without it. What is left is men shouldering each
		// other, which comes after it.)
		assert.isAtMost(hard.length / asked, 3e-4, hard.join("; "));
	});
});
