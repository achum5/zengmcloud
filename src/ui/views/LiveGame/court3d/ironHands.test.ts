import { assert, describe, test } from "vitest";
import { LIP_DOWN, LIP_R, RIM_R, RIM_Z } from "./geometry.ts";
import {
	lipOf,
	lipWithin,
	outOfRing,
	ringBy,
	SLAM_MS,
	slamHand,
} from "./ironHands.ts";
import type { Limb, V3 } from "./poses.ts";

// HANDS AND THE RIM (see ironHands.ts): on the ball till it is down in the
// ring, then on the iron, never up through it.

const RING: V3 = { f: 1.8, s: 0.2, u: 8 };

describe("3D: hands and the rim", () => {
	test("his hand goes down with the ball, then onto the iron, then off it", () => {
		const down = 40;
		for (let ms = 0; ms <= down; ms += 5) {
			assert.strictEqual(slamHand(ms, down).ball, 1, `${ms}`);
		}
		assert.isAbove(slamHand(100, down).lip, 0.95);
		assert.strictEqual(slamHand(100, down).ball, 0);
		assert.strictEqual(slamHand(SLAM_MS, down).lip, 0);
		// (Never in neither, all at once: no more than a third of the way in a
		// frame.)
		for (let ms = 0; ms < SLAM_MS; ms += 16) {
			const a = slamHand(ms, down);
			const b = slamHand(ms + 16, down);
			assert.isBelow(Math.abs(b.ball - a.ball), 0.5);
			assert.isBelow(Math.abs(b.lip - a.lip), 0.35);
		}
	});

	test("hold of the iron from outside it, his hand up and over", () => {
		for (const side of [1, 0, -1] as const) {
			const { wrist, way } = lipOf(RING, { f: 0.9, s: 0.2, u: 8 }, side);
			const f = wrist.f - RING.f;
			const s = wrist.s - RING.s;
			assert.closeTo(Math.hypot(f, s), LIP_R, 1e-9);
			assert.closeTo(wrist.u, RING.u - LIP_DOWN, 1e-9);
			assert.isAbove(way.u, 0);
			assert.isBelow(way.f * f + way.s * s, 0, "in over it");
			if (side !== 0) {
				assert.isAbove(s * side, 0, "each hand to its own side");
			}
		}
	});

	test("the ring he is at", () => {
		assert.closeTo(ringBy(80).x, 88.75, 0.01);
		assert.closeTo(ringBy(10).x, 5.25, 0.01);
		assert.strictEqual(ringBy(10).z, RIM_Z);
	});

	test("no farther than his arm goes", () => {
		const root = { f: 0, s: 0, u: 5 };
		assert.strictEqual(lipWithin(root, { f: 1, s: 0, u: 7 }, 3), 1);
		assert.strictEqual(lipWithin(root, { f: 4, s: 0, u: 8 }, 3), 0);
	});

	test("no forearm or hand up through the ring", () => {
		const len = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
		for (const s of [-0.4, 0, 0.3]) {
			for (const lean of [-0.2, 0, 0.25]) {
				const arm: Limb = {
					root: { f: 0.6, s: 0.5, u: 6 },
					mid: { f: 1.6, s: 0.2 + s, u: 6.9 },
					end: { f: 1.7 + lean, s: 0.2 + s, u: 8 },
					tip: { f: 1.7 + lean, s: 0.2 + s, u: 8.6 },
				};
				const out = outOfRing(arm, RING, 1);
				const joints = [out.mid, out.end, out.tip!];
				for (let i = 0; i < 2; i++) {
					const [a, b] = [joints[i]!, joints[i + 1]!];
					if (a.u < RING.u && b.u >= RING.u) {
						const k = (RING.u - a.u) / (b.u - a.u);
						const r = Math.hypot(
							a.f + (b.f - a.f) * k - RING.f,
							a.s + (b.s - a.s) * k - RING.s,
						);
						assert.isAtLeast(r, RIM_R, `${s} ${lean}`);
					}
				}
				assert.closeTo(len(out.mid, out.end), len(arm.mid, arm.end), 0.02);
				// (And left be with that hand on the iron.)
				assert.strictEqual(outOfRing(arm, RING, 0), arm);
			}
		}
	});
});
