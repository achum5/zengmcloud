import { assert, describe, test } from "vitest";
import { onWay, wayAlong, wayMs } from "./checkInWalk.ts";

describe("a walk from one place to another", () => {
	const gait = { pace: 3.6 };
	// (The least of his box, a few steps, across it: and round to face back.)
	const ways = [0.07, 0.5, 2, 9].flatMap((far) =>
		[0, 1.2, Math.PI].map((yaw) => ({ far, yaw })),
	);
	test("takes as long as it is said to, and ends facing the way he is to", () => {
		for (const { far, yaw } of ways) {
			const w = wayAlong(
				[
					{ x: 0, y: 0 },
					{ x: far, y: 0 },
				],
				Math.PI / 2,
				yaw,
				gait,
			);
			assert.closeTo(w.ms, wayMs(far, gait), 60, `${far}`);
			const end = onWay(w, w.ms);
			assert.closeTo(end.x, far, 1e-3);
			assert.closeTo(Math.cos(end.yaw - yaw), 1, 1e-3, `${far} ${yaw}`);
		}
	});
	test("he sets off as he is stood, and is never gone on in a frame", () => {
		for (const { far, yaw } of ways) {
			const w = wayAlong(
				[
					{ x: 0, y: 0 },
					{ x: far, y: 0 },
				],
				Math.PI / 2,
				yaw,
				gait,
			);
			assert.closeTo(onWay(w, 0).yaw, Math.PI / 2, 1e-3, `${far} ${yaw}`);
			let was = onWay(w, 0);
			for (let t = 1000 / 60; t < w.ms; t += 1000 / 60) {
				const at = onWay(w, t);
				assert.isBelow(Math.abs(at.x - was.x), (gait.pace * 1.05) / 60);
				was = at;
			}
		}
	});
});
