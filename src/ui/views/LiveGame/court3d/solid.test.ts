import { assert, describe, test } from "vitest";
import {
	BALL_R,
	BLOCKS,
	outOfBlock,
	STANCHION_BACK,
	TABLE_X0,
} from "./geometry.ts";
import { EMBRACES, evalBall, evalPlayer, floorSpotOf } from "./evaluate.ts";
import { bodyOf, overheadHeights } from "./poses.ts";
import { OVER_CLEAR, OVER_ENDS } from "./learned/overTop.ts";
import { BALL_ROOM, BODY_MIN, keepBodiesSolid } from "./solid.ts";
import { compileStepped } from "./testGame.ts";

// BODIES ARE SOLID (see solid.ts): whatever has put each man where he is,
// once it is all done no two men's middles are nearer than BODY_MIN - only
// two meant to be up against each other.

describe("bodies are solid", () => {
	test("no two men inside each other, however they were staged", () => {
		const { tl } = compileStepped("solid", 80);
		const tracks = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
		let looks = 0;
		let inside = 0;
		for (let t = 0; t < tl.end; t += 50) {
			const at = tracks.map((tr) => floorSpotOf(tr, t));
			for (let i = 0; i < at.length; i++) {
				for (let j = i + 1; j < at.length; j++) {
					const a = at[i];
					const b = at[j];
					if (!a || !b) {
						continue;
					}
					looks += 1;
					// (A little under it: eased in and out, a step's worth.)
					if (Math.hypot(a.x - b.x, a.y - b.y) >= BODY_MIN - 0.1) {
						continue;
					}
					const together = [tracks[i]!, tracks[j]!].some((tr) =>
						EMBRACES.has(evalPlayer(tl, tr.pid, t).anim),
					);
					if (!together) {
						inside += 1;
					}
				}
			}
		}
		assert.isAbove(looks, 10000);
		assert.isBelow(inside / looks, 0.0002);
		// (And every step aside a step somewhere: never one with no way to go
		// - a ball straight up over him, or off it as much one way as the
		// other - that leaves him nowhere at all.)
		for (const tr of tracks) {
			for (const u of tr.nudges ?? []) {
				assert.isTrue(
					Number.isFinite(u.dx) && Number.isFinite(u.dy),
					`${tr.pid} at ${u.t0}`,
				);
			}
		}
	}, 300_000);

	// THE BALL IS SOLID TOO: a pass goes by a man, not through him - his
	// middle never nearer its way than BALL_ROOM wherever it is under the top
	// of his head (but a man in his own shot, down on the floor or at the
	// ball himself, who stays where he is).
	test("no pass through a man", () => {
		// (Over three games: which pass goes near whom is another matter each
		// time anything before it is.)
		const games = ["solid", "a", "b"].map(
			(seed) => compileStepped(seed, 80).tl,
		);
		const body = bodyOf();
		const crown = overheadHeights(body).crown;
		let passes = 0;
		let through = 0;
		for (const tl of games) {
			for (let k = 0; k < tl.ball.length; k++) {
				const s = tl.ball[k]!;
				if (s.kind !== "fly" || !("pid" in s.from) || !("pid" in s.to)) {
					continue;
				}
				const A = tl.tracks.get(s.from.pid);
				const C = tl.tracks.get(s.to.pid);
				if (!A || !C || A.team !== C.team) {
					continue;
				}
				passes += 1;
				let hit = false;
				for (let t = s.t0; t <= s.t1 && !hit; t += 10) {
					const b = evalBall(tl, t, () => body);
					const P = floorSpotOf(A, t);
					const Q = floorSpotOf(C, t);
					if (
						!P ||
						!Q ||
						Math.hypot(b.x - P.x, b.y - P.y) < OVER_ENDS ||
						Math.hypot(b.x - Q.x, b.y - Q.y) < OVER_ENDS ||
						b.z - BALL_R >= crown + OVER_CLEAR
					) {
						continue;
					}
					for (const tr of tl.tracks.values()) {
						if (tr === A || tr === C || tr.pid < 0) {
							continue;
						}
						const M = floorSpotOf(tr, t);
						// (Into him, not by him: the ball's middle inside his arm at
						// his side - nearer than that, as drawn, it bows round him
						// (see passedBy in evaluate.ts).)
						if (M && Math.hypot(M.x - b.x, M.y - b.y) < BALL_ROOM - BALL_R) {
							hit = true;
							break;
						}
					}
				}
				through += hit ? 1 : 0;
			}
		}
		assert.isAbove(passes, 100);
		// (About one in 200, over 22 games of them.)
		assert.isBelow(through / passes, 0.015);
	}, 300_000);

	// WHAT STANDS ROUND THE FLOOR IS SOLID TOO: the scorer's table, the
	// baskets' stands.
	test("the way out of the table is the nearest there is", () => {
		const [table, left] = BLOCKS;
		const out = outOfBlock(table!, 47, -5.4, 0.8)!;
		assert.strictEqual(out.x, 0);
		assert.approximately(out.y, 1.2, 1e-9);
		assert.isBelow(outOfBlock(table!, TABLE_X0 + 0.2, -6, 0.8)!.x, 0);
		assert.isUndefined(outOfBlock(table!, 47, -4, 0.8));
		assert.isAbove(outOfBlock(left!, -5.2, 25, 0.8)!.x, 0);
		assert.isBelow(outOfBlock(left!, -STANCHION_BACK, 25, 0.8)!.x, 0);
		assert.isUndefined(outOfBlock(left!, Number.NaN, Number.NaN, 0.8));
	});

	test("nobody runs through the scorer's table", () => {
		const { tl } = compileStepped("solid", 40);
		const inside = (t: number) =>
			[...tl.tracks.values()].filter((tr) => {
				const p = tr.pid >= 0 && floorSpotOf(tr, t);
				return p && BLOCKS.some((b) => outOfBlock(b, p.x, p.y, 0.5));
			}).length;
		let looks = 0;
		let through = 0;
		for (let t = 0; t < tl.end; t += 100) {
			looks += 1;
			through += inside(t);
		}
		assert.isBelow(through / looks, 0.001);
		// (Sent along the inside of its front, whoever sent him.)
		const tr = [...tl.tracks.values()].find(
			(tr) => tr.pid >= 0 && tr.shown[0]?.[1],
		)!;
		tr.moves = [
			{
				t0: 20_000,
				t1: 22_000,
				from: { x: 40, y: -5.4 },
				to: { x: 54, y: -5.4 },
				anim: "run",
			},
		];
		tr.nudges = [];
		keepBodiesSolid(tl, 10_000);
		for (let t = 20_000; t <= 22_000; t += 50) {
			const p = floorSpotOf(tr, t)!;
			assert.isUndefined(outOfBlock(BLOCKS[0]!, p.x, p.y, 0.7), `${t}`);
		}
	}, 300_000);

	test("two running by each other leave room, two at a walk stay as near as they are", () => {
		const { tl } = compileStepped("solid", 40);
		const nearest = (ms: number, apart: number) => {
			const [a, b] = [...tl.tracks.values()].filter(
				(tr) => tr.pid >= 0 && tr.shown[0]?.[1],
			);
			// (Nobody else on the floor, and no ball.)
			tl.tracks = new Map([
				[a!.pid, a!],
				[b!.pid, b!],
			]);
			tl.ball = [];
			tl.cuts = [];
			for (const [tr, way, y] of [
				[a!, 1, 25],
				[b!, -1, 25 + apart],
			] as const) {
				tr.acts = [];
				tr.nudges = [];
				tr.moves = [
					{
						t0: 20_000,
						t1: 20_000 + ms,
						from: { x: 47 - way * 10, y },
						to: { x: 47 + way * 10, y },
						anim: "run",
					},
				];
			}
			const least = () => {
				let d = Infinity;
				for (let t = 20_000; t <= 20_000 + ms; t += 20) {
					const p = floorSpotOf(a!, t)!;
					const q = floorSpotOf(b!, t)!;
					d = Math.min(d, Math.hypot(p.x - q.x, p.y - q.y));
				}
				return d;
			};
			const was = least();
			keepBodiesSolid(tl, 15_000);
			return { was, now: least() };
		};
		// (13 ft/s each, and 1 ft/s each.)
		const near = nearest(1500, 1.2);
		const further = nearest(1500, 2.2);
		const walked = nearest(20_000, 1.4);
		assert.isBelow(near.was, 1.5);
		assert.isAbove(near.now, 1.8);
		assert.isAbove(further.now, near.now);
		assert.approximately(walked.now, walked.was, 0.05);
	}, 300_000);

	test("done again, nobody is moved", () => {
		const { tl } = compileStepped("solid", 40);
		// (It may still say it looked at a man with nowhere to go: by where
		// they all are, then, not by what it says.)
		const were = () =>
			[...tl.tracks.values()].map((tr) => structuredClone(tr.moves));
		const before = were();
		keepBodiesSolid(tl);
		assert.deepEqual(were(), before);
	}, 300_000);
});
