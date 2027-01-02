import { assert, describe, test } from "vitest";
import {
	deadAt,
	floorSpotOf,
	onBallAt,
	shownAt,
	turnedTo,
	weightSpotOf,
} from "./evaluate.ts";
import { compileStepped } from "./testGame.ts";

// (On the clips' own stances: the learned mover puts his hips where he has them.)
describe("3D game: the middle of his weight on his spot, his hips behind it", () => {
	const { tl } = compileStepped("sits", 24);
	const men = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);

	test("in play his hips are behind his spot, the way he faces: further, down on the ball", () => {
		let all = 0;
		let back = 0;
		let onBall = 0;
		let backOnBall = 0;
		for (let t = 1000; t < tl.end; t += 400) {
			if (deadAt(tl, t)) {
				continue;
			}
			const on = onBallAt(tl, t);
			for (const tr of men) {
				if (!shownAt(tl, tr.pid, t)) {
					continue;
				}
				const hips = floorSpotOf(tr, t)!;
				const spot = weightSpotOf(tr, t)!;
				const x = spot.x - hips.x;
				const y = spot.y - hips.y;
				assert.isAtMost(Math.hypot(x, y), 0.5, `${tr.pid} at ${t}`);
				const yaw = turnedTo(tl, tr, t);
				const behind = x * Math.cos(yaw) + y * Math.sin(yaw);
				all += 1;
				back += behind;
				if (on.guard === tr.pid && on.w > 0.9) {
					onBall += 1;
					backOnBall += behind;
				}
			}
		}
		assert.isAbove(all, 200);
		assert.closeTo(back / all, 0.25, 0.08);
		assert.isAbove(onBall, 20);
		assert.isAbove(backOnBall / onBall, back / all);
	});

	test("eased there and back, never put there", () => {
		for (const tr of men) {
			let x = 0;
			let y = 0;
			for (let t = 0; t < tl.end; t += 20) {
				const hips = floorSpotOf(tr, t);
				const spot = weightSpotOf(tr, t);
				if (!hips || !spot) {
					continue;
				}
				const dx = spot.x - hips.x;
				const dy = spot.y - hips.y;
				assert.isBelow(Math.hypot(dx - x, dy - y), 0.06, `${tr.pid} at ${t}`);
				x = dx;
				y = dy;
			}
		}
	});
});
