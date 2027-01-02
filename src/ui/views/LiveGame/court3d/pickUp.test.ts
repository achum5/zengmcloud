import { assert, describe, test } from "vitest";
import { takeOf, takesAt } from "./moves/takes.ts";
import { bodyOf, holdBall, poseNow, skeleton } from "./poses.ts";

// (As long as the director has him over it: PICKUP_FILM_MS.)
const MS = 1100;

describe("picking a ball up off the floor", () => {
	test("he bends to it and comes up with it no quicker than a man can", () => {
		const b = bodyOf();
		const STEP = 1000 / 60;
		let was: number | undefined;
		let least = Infinity;
		for (let t = 0; t <= MS; t += STEP) {
			const head = skeleton(b, poseNow("pickup", t / MS)).head.u;
			if (was !== undefined) {
				const pace = (Math.abs(head - was) * 1000) / STEP;
				assert(pace < 14, `${pace} ft/s at ${t}`);
			}
			was = head;
			least = Math.min(least, head);
		}
		// (Bent over it, not sat on his heels.)
		assert(least > 2.6, `${least}`);
	});

	test("his hands are down at it as he has it", () => {
		const b = bodyOf();
		for (const at of [0.54, 0.58, 0.62]) {
			const { ball } = holdBall(b, poseNow("pickup", at), "pickup");
			assert(ball.u < 0.85, `${ball.u}`);
		}
	});

	test("he goes no lower once it is his", () => {
		const k = takeOf({
			from: "floor",
			caught: 1000,
			landed: 0,
			peak: 0,
			meet: { f: 2.4, s: 0, u: -2.4 },
			waits: 0,
			next: "pass",
			within: 900,
			ends: 500,
			goes: 2000,
			dead: false,
			crowd: 0,
			side: 0,
			big: 0.5,
			own: 0.5,
			one: false,
			draw: [0.5, 0.5, 0.5],
		});
		for (let t = 1000; t < 2500; t += 20) {
			const a = takesAt(k, t);
			assert(!a || ((a.knee ?? 0) === 0 && a.lean === 0), `${t}`);
		}
	});
});
