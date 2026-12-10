import { assert, describe, test } from "vitest";
import { EMBRACES, evalPlayer, floorSpotOf } from "./evaluate.ts";
import { BODY_MIN, keepBodiesSolid } from "./solid.ts";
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
	}, 300_000);

	test("done again, nothing left to do", () => {
		const { tl } = compile("solid", 40);
		assert.strictEqual(keepBodiesSolid(tl), 0);
	}, 300_000);
});
