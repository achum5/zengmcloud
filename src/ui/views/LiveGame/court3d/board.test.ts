import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	type BoardAsk,
	type BoardBall,
	boardBall,
	boardOnBall,
	type BoardPick,
	pickBoard,
	upTo,
} from "./board.ts";
import { type BallSeg, compileCourt } from "./director.ts";
import { evalBall, floorSpotOf } from "./evaluate.ts";
import { shotWindows, withFloor } from "./floor/inGame.ts";
import { setNets } from "./learned/load.ts";
import { type Nets, parseNets } from "./learned/nets.ts";
import { ballInPlay, findShot, playAt } from "./physics.ts";
import { bodyOf } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

describe("3D game: THE BOARD, a miss off the rim to where the rebounder is", () => {
	const importNode = (name: string) => import(/* @vite-ignore */ name);
	let N: Nets;
	beforeAll(async () => {
		const fs = await importNode("node:fs");
		const buf: Uint8Array = fs.readFileSync(
			"public/img/possessions/engine.bin",
		);
		N = parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		setNets(N);
	});
	afterAll(() => {
		setNets(undefined);
	});

	test("the same man comes down with it when the game has it, from where he is on the floor, at a man's pace", () => {
		// (Over three games: one game has about 20 boards, and one ball more or
		// less come in from 3 ft off its man flips its tenth with how the rest
		// of that game was staged. 17 staged games: 2-3% of boards.)
		const body = bodyOf();
		let seen = 0;
		const far: string[] = [];
		const fast = new Set<string>();
		for (const seed of ["board", "board2", "board3"]) {
			const { events, players } = fakeGame(seed, 60);
			const stage = () =>
				compileCourt({
					events,
					players,
					gid: gidOf(seed),
					step: true,
					possession: true,
				});
			const tl = stage();
			const wins = shotWindows(tl, events, 24_000);
			// Every board the director has, before the floor: who and when.
			const boards = new Map<number, { r: number; top: number }>();
			for (const w of wins) {
				const b = boardBall(tl.ball, w.team, w.release, w.shooter);
				// (A miss: one that goes in is whoever takes it out's, once he gets to
				// it, see floor/offTheNet.ts.)
				if (b && !w.made) {
					boards.set(w.release, { r: b.r, top: b.top });
				}
			}
			const { played } = withFloor(tl, events, players, gidOf(seed), N);
			// (Nothing the game decides moves: the same man has it, from the same
			// moment.)
			for (const { r, top } of boards.values()) {
				assert.isTrue(
					tl.ball.some((s) => s.kind === "hold" && s.pid === r && s.t0 === top),
					`${r} at ${top}`,
				);
			}
			for (const [R, { r, top }] of boards) {
				if (!played.some(([, r2]) => r2 === R)) {
					continue;
				}
				const tr = tl.tracks.get(r)!;
				const at = floorSpotOf(tr, top);
				// The ball as it comes into his hands: right there over him, not
				// swerving in from feet away.
				const b = evalBall(tl, top - 20, () => body);
				if (!at) {
					continue;
				}
				seen += 1;
				if (Math.hypot(b.x - at.x, b.y - at.y) > 3) {
					far.push(`${seed}: ${r} at ${Math.round(top)}`);
				}
				for (let t = R; t < top; t += 100) {
					const a = floorSpotOf(tr, t);
					const c = floorSpotOf(tr, t + 100);
					// (NBA rebounders, 90th percentile: 13.4 ft/s.)
					if (a && c && Math.hypot(c.x - a.x, c.y - a.y) > 1.6) {
						fast.add(`${seed} ${R}`);
					}
				}
			}
			// (The same on every device: staged again, the same to the bit.)
			if (seed === "board") {
				const again = stage();
				withFloor(again, events, players, gidOf(seed), N);
				assert.deepEqual(again.ball, tl.ball);
			}
		}
		assert.isAtLeast(seen, 24);
		assert.isAtMost(far.length, Math.floor(seen * 0.1), far.join(", "));
		assert.isAtMost(fast.size, Math.floor(seen * 0.15));
	}, 600_000);
});

describe("3D game: the man who gets the board goes up for it on the run", () => {
	const p = { x: 12, y: 20 };
	const v = { x: 2, y: -1 };
	const spot = { x: 8, y: 24 };
	const { at, v1 } = upTo(p, v, 1000, 1850, spot);

	test("on his way with the ball already as he takes it, there all the same", () => {
		const ball = { x: 8, y: 0 };
		const run = upTo(p, v, 1000, 1850, spot, ball);
		assert.closeTo(run.at(1850).x, spot.x, 1e-9);
		assert.closeTo(run.at(1850).y, spot.y, 1e-9);
		assert.closeTo(run.v1.x, 0.86 * v1.x + 0.09 * ball.x, 1e-9);
		assert.closeTo(run.v1.y, 0.86 * v1.y, 1e-9);
		assert.closeTo((run.at(1850).x - run.at(1849).x) / 0.001, run.v1.x, 0.05);
	});

	test("off his box-out as he was going, under the ball as it comes down, never stopped", () => {
		assert.closeTo(at(1000).x, p.x, 1e-9);
		assert.closeTo(at(1000).y, p.y, 1e-9);
		assert.closeTo(at(1850).x, spot.x, 1e-9);
		assert.closeTo(at(1850).y, spot.y, 1e-9);
		const speedAt = (t: number) => {
			const a = at(t - 5);
			const b = at(t + 5);
			return { x: (b.x - a.x) / 0.01, y: (b.y - a.y) / 0.01 };
		};
		// (Taking it at 1.5 times his pace all the way less half of how he was
		// going, as NBA men do.)
		assert.closeTo(v1.x, (1.5 * (spot.x - p.x)) / 0.85 - v.x / 2, 1e-9);
		assert.closeTo(v1.y, (1.5 * (spot.y - p.y)) / 0.85 - v.y / 2, 1e-9);
		const pace = Math.hypot(v1.x, v1.y);
		const last = speedAt(1840);
		assert.closeTo(Math.hypot(last.x, last.y), pace, 0.05);
		// (Pushing less and less all the way to it.)
		let hard = Infinity;
		for (let t = 1010; t < 1840; t += 20) {
			const a = speedAt(t);
			const b = speedAt(t + 5);
			const push = Math.hypot(b.x - a.x, b.y - a.y);
			assert.isBelow(push, hard + 1e-6);
			hard = push;
		}
		// (No jerk of it: off as he was going, and pulling up after.)
		let was = v;
		for (let t = 1010; t < 2600; t += 10) {
			const s = speedAt(t);
			assert.isBelow(Math.hypot(s.x - was.x, s.y - was.y), 0.5);
			was = s;
		}
		assert.isBelow(Math.hypot(was.x, was.y), pace / 5);
	});

	test("not on past the lines", () => {
		const run = upTo({ x: 9, y: 25 }, { x: 0, y: 0 }, 0, 800, { x: 2, y: 25 });
		assert.isAtLeast(run.at(3000).x, 1 - 1e-6);
	});
});

describe("3D game: a board put on the ball", () => {
	test("the ball is on its way as it hits the iron, not where the one before it hit", () => {
		const rim = (seed: number) => {
			let k = seed;
			return findShot(
				0,
				{ x: 20, y: 12, z: 8.5 },
				[900, 1100],
				{ made: false },
				() => (k = (k * 16807) % 2147483647) / 2147483647,
			)!;
		};
		let hits = 0;
		for (let i = 1; i < 12; i++) {
			const was = rim(i);
			const found = rim(i * 977);
			const tl = {
				ball: [
					{
						kind: "fly",
						t0: 0,
						t1: 900,
						from: { pid: 1 },
						to: was.p,
					},
					{ ...ballInPlay(was.play, 900), v0: was.v, roll0: 0, spin: 0 },
					{
						kind: "fly",
						t0: 3000,
						t1: 3300,
						from: was.play.end.p,
						to: { pid: 2 },
					},
				] as BallSeg[],
				fx: [],
			};
			boardOnBall(
				tl,
				{ shot: 0, hold: 3, from: { x: 20, y: 12 } } as BoardBall,
				{ found, A: 950, out: 950 + found.play.end.t } as BoardPick,
				0,
				-20,
			);
			const path = tl.ball[1]!;
			assert(path.kind === "path" && path.pts === found.play.pts);
			for (let ms = 1; ms < path.t1 - path.t0; ms++) {
				const a = playAt(path.pts, ms - 1, path.impacts);
				const b = playAt(path.pts, ms, path.impacts);
				assert.isBelow(
					Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z),
					0.1,
					`${i}, ${ms}`,
				);
			}
			hits += was.play.impacts ? 1 : 0;
		}
		assert.isAtLeast(hits, 5);
	});
});

describe("3D game: a board knocked away off him soon after", () => {
	test("is one he can bring to where it is knocked away", () => {
		// (A jumper from the right, long: him either side of the rim.)
		const ask = (seed: number): BoardAsk => ({
			side: 0,
			R: 1000,
			from: { x: 14, y: 10, z: 8.5 },
			flight: [900, 1100],
			kind: "rimOut",
			style: "long",
			line: 2100,
			top: 3000,
			r: 6,
			team: 1,
			P: { x: 10, y: 24 },
			go: 1150,
			was: { x: 10, y: 24 },
			others: [],
			shooter: 5,
			seed,
		});
		let seen = 0;
		let farther = 0;
		for (let i = 0; i < 12; i++) {
			const own = pickBoard(ask(i / 12));
			const lost = { at: { x: 9, y: 17 }, far: 5 };
			const got = pickBoard({ ...ask(i / 12), lost });
			assert.strictEqual(!own, !got);
			if (!own || !got) {
				continue;
			}
			const off = (p: { x: number; y: number }) =>
				Math.hypot(p.x - lost.at.x, p.y - lost.at.y);
			seen += 1;
			farther += off(own.spot) > lost.far + 1 ? 1 : 0;
			assert.isBelow(off(got.spot), lost.far + 1.5, `${i}`);
		}
		assert.isAtLeast(seen, 8);
		assert.isAtLeast(farther, 3);
	});
});
