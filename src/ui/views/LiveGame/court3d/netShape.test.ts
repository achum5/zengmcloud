import { assert, describe, test } from "vitest";
import { type HoopFx, hoopRing } from "./arena.ts";
import { COURT_W, RIM_Z } from "./geometry.ts";
import { NET_ROUND, netKnots, netPull } from "./netShape.ts";

// A net like the one built in Blender: `cols` knots round, a row every 0.25
// ft down, narrowing.
const COLS = 12;
const ROWS = 6;
const rest = new Float32Array(
	Array.from({ length: COLS * (ROWS + 1) }, (_, k) => {
		const r = Math.floor(k / COLS);
		const a = ((k % COLS) / COLS) * Math.PI * 2 + (r % 2) * (Math.PI / COLS);
		const across = 0.75 - 0.05 * r;
		return [Math.cos(a) * across, Math.sin(a) * across, -0.25 * r];
	}).flat(),
);
const still: HoopFx = { swish: 0, clank: 0, dunk: 0, t: 1000 };
const knots = (fx: HoopFx, side: 0 | 1 = 0) =>
	netKnots(rest, COLS, ROWS, side, fx, hoopRing(fx));
const knot = (k: Float32Array, i: number) => ({
	x: k[i * 3]!,
	y: k[i * 3 + 1]!,
	z: k[i * 3 + 2]!,
});
const N = COLS * (ROWS + 1);

describe("the net's knots", () => {
	test("hang where they were built, under each rim, with nothing going on", () => {
		for (const side of [0, 1] as const) {
			const k = knots(still, side);
			const rx = side === 0 ? 5.25 : COURT_W - 5.25;
			for (let i = 0; i < N; i++) {
				const p = knot(k, i);
				assert.approximately(p.x, rx + rest[i * 3]!, 1e-5);
				assert.approximately(p.y, 25 + rest[i * 3 + 1]!, 1e-5);
				assert.approximately(p.z, RIM_Z + rest[i * 3 + 2]!, 1e-5);
			}
		}
	});

	test("whip up after a make, the foot most, the top row staying on the iron", () => {
		const k = knots({ ...still, swish: 1 });
		for (let c = 0; c < COLS; c++) {
			assert.approximately(knot(k, c).z, RIM_Z + rest[c * 3 + 2]!, 1e-5);
		}
		const foot = ROWS * COLS * 3 + 2;
		const mid = 3 * COLS * 3 + 2;
		const footUp = k[foot]! - (RIM_Z + rest[foot]!);
		const midUp = k[mid]! - (RIM_Z + rest[mid]!);
		assert.isAbove(footUp, 0.5);
		assert.isAbove(footUp, midUp);
		assert.isAbove(midUp, 0);
	});

	test("go round the ball going down through, not through it, and are pulled down", () => {
		for (const z of [9.4, 9.0, 8.7, 8.4]) {
			for (const off of [0, 0.15, 0.3]) {
				const ball = { x: 5.25 + off, y: 25 - off / 2, z };
				const { inNet } = netPull(ball, 5.25, 25, RIM_Z);
				const k = knots({ ...still, ball });
				for (let i = COLS; i < N; i++) {
					const p = knot(k, i);
					const d = Math.hypot(p.x - ball.x, p.y - ball.y, p.z - ball.z);
					if (inNet === 1) {
						assert.isAtLeast(
							d,
							NET_ROUND - 1e-4,
							`z ${z} off ${off} knot ${i}`,
						);
					}
				}
				// (The top row stays on the iron, wherever the ball is.)
				for (let c = 0; c < COLS; c++) {
					assert.approximately(knot(k, c).z, RIM_Z + rest[c * 3 + 2]!, 1e-5);
				}
			}
		}
		const low = knots({ ...still, ball: { x: 5.25, y: 25, z: 8.4 } });
		const foot = (ROWS * COLS + 3) * 3 + 2;
		assert.isBelow(low[foot]!, RIM_Z + rest[foot]! - 0.2);
	});

	test("are not touched by a ball over the rim or off to the side", () => {
		for (const ball of [
			{ x: 5.25, y: 25, z: 11 },
			{ x: 7, y: 25, z: 9 },
			{ x: 5.25, y: 23.5, z: 8.8 },
		]) {
			assert.strictEqual(netPull(ball, 5.25, 25, RIM_Z).inNet, 0);
			assert.deepEqual(knots({ ...still, ball }), knots(still));
		}
	});
});
