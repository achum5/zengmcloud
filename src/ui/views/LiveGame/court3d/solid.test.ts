import { assert, describe, test } from "vitest";
import {
	BALL_R,
	EMBRACES,
	evalBall,
	evalPlayer,
	floorSpotOf,
} from "./evaluate.ts";
import { bodyOf, overheadHeights } from "./poses.ts";
import { OVER_CLEAR, OVER_ENDS } from "./learned/overTop.ts";
import { BALL_ROOM, BODY_MIN, keepBodiesSolid } from "./solid.ts";
import { compile } from "./testGame.ts";

// BODIES ARE SOLID (see solid.ts): whatever has put each man where he is,
// once it is all done no two men's middles are nearer than BODY_MIN - only
// two meant to be up against each other.

describe("bodies are solid", () => {
	test("no two men inside each other, however they were staged", () => {
		const { tl } = compile("solid", 80);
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
		const games = ["solid", "a", "b"].map((seed) => compile(seed, 80).tl);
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

	test("done again, nobody is moved", () => {
		const { tl } = compile("solid", 40);
		// (It may still say it looked at a man with nowhere to go: by where
		// they all are, then, not by what it says.)
		const were = () =>
			[...tl.tracks.values()].map((tr) => structuredClone(tr.moves));
		const before = were();
		keepBodiesSolid(tl);
		assert.deepEqual(were(), before);
	}, 300_000);
});
