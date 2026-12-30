import { assert, describe, test } from "vitest";
import { type PlayerState, poseOf } from "../evaluate.ts";
import { bodyOf, skeleton } from "../poses.ts";
import { bumpedAt, bumpLands } from "./bumped.ts";
import type { Drift } from "./goingWay.ts";

const AIR = 480;
const WAYS: Drift[] = [
	[-2.4, 0],
	[2.4, 0],
	[0, 2.4],
	[0, -2.4],
	[-2, 2],
	[2, -2],
];

describe("hit while he shoots", () => {
	test("nothing till he is hit, and nothing sent nowhere", () => {
		assert.isUndefined(bumpedAt([0, 2.4], 0, 100, AIR));
		assert.isUndefined(bumpedAt([0, 0], 200, 200, AIR));
		assert.isUndefined(bumpedAt([0, 2.4], 1200, AIR + 700, AIR));
		assert.deepEqual(bumpLands([0, 0]), [
			[0, 0],
			[0, 0],
		]);
	});

	test("sent to his right, his legs do what they do sent to his left, the other way round", () => {
		for (let s = 20; s < 700; s += 40) {
			const l = bumpedAt([0.8, 2], s, s - 60, AIR)!;
			const r = bumpedAt([0.8, -2], s, s - 60, AIR)!;
			for (const k of [0, 1, 2] as const) {
				assert.closeTo(l.legs[0][k], r.legs[1][k], 1e-9);
				assert.closeTo(l.legs[1][k], r.legs[0][k], 1e-9);
			}
		}
	});

	test("his chest goes over off the man who hit him, and the leg on that side out toward him", () => {
		// (Real men, off film: over 5 to 17 degrees; one knee folded 60 to 140.)
		const left = bumpedAt([0, 2.4], 330, 300, AIR)!;
		const right = bumpedAt([0, -2.4], 330, 300, AIR)!;
		assert.isAbove(left.tilt - right.tilt, 4);
		// (Sent to his left he was hit from his right: that leg out, the other folded.)
		assert.isAbove(left.legs[0][2], 0.5);
		assert.isAbove(left.legs[0][2], left.legs[1][2] + 0.5);
		assert.isAbove(left.legs[1][1], 35);
		const back = bumpedAt([-2.4, 0], 330, 300, AIR)!;
		const on = bumpedAt([2.4, 0], 330, 300, AIR)!;
		assert.isBelow(back.lean, on.lean);
		// (Hit from the front, his legs go on ahead; from behind, his heels back.)
		const thighs = (b: typeof back) => (b.legs[0][0] + b.legs[1][0]) / 2;
		assert.isAbove(thighs(back), thighs(on) + 10);
	});

	test("down with his feet wide of where they would be", () => {
		for (const way of WAYS) {
			const [r, l] = bumpLands(way);
			assert.isAbove(l[1] - r[1], 0.4);
		}
	});

	test("never in a jerk", () => {
		for (const way of WAYS) {
			for (const hit of [-150, 0, 150]) {
				let was: number[] | undefined;
				let by: number[] | undefined;
				for (let t = hit; t < AIR + 500; t += 1000 / 60) {
					const b = bumpedAt(way, t - hit, t, AIR);
					const now = b
						? [
								b.lean,
								b.tilt,
								...b.legs[0].map((x, i) => (i === 2 ? 20 * x : x)),
								...b.legs[1].map((x, i) => (i === 2 ? 20 * x : x)),
							]
						: [0, 0, 0, 0, 0, 0, 0, 0];
					const d = now.map((x, i) => x - (was?.[i] ?? 0));
					for (const [i, x] of d.entries()) {
						// (One hit on film folds a knee 72 degrees in .127 s, 570 a second all
						// the way through it, so quicker than this in the middle.)
						assert.isBelow(Math.abs(x), 11, `${way} at ${t}`);
						assert.isBelow(Math.abs(x - (by?.[i] ?? 0)), 6, `${way} at ${t}`);
					}
					was = now;
					by = d;
				}
			}
		}
	});

	test("the arm he shoots with stays pointed as it was, over a chest that has moved", () => {
		const b = bodyOf(79);
		for (const mirror of [false, true]) {
			const st: PlayerState = {
				pid: 7,
				team: 0,
				shown: true,
				moving: false,
				x: 60,
				y: 20,
				z: 1.2,
				yaw: 0,
				anim: "shoot",
				phase: 0.6,
				mirror,
			};
			const arm = (q: ReturnType<typeof poseOf>) => {
				const sk = skeleton(b, q);
				const { mid, end } = mirror ? sk.armL : sk.armR;
				const l = Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u);
				return [(end.f - mid.f) / l, (end.s - mid.s) / l, (end.u - mid.u) / l];
			};
			const plain = poseOf(st);
			for (const way of WAYS) {
				const hit = bumpedAt(way, 420, 330, AIR)!;
				const held = poseOf({ ...st, bumped: [hit, 1, mirror] });
				const over = {
					...plain,
					lean: plain.lean + hit.lean,
					tilt: plain.tilt + hit.tilt,
				};
				const off = (q: ReturnType<typeof poseOf>) => {
					const [p0, p1] = [arm(plain), arm(q)];
					const dot = p0.reduce((sum, x, i) => sum + x * p1[i]!, 0);
					return (Math.acos(Math.min(1, dot)) * 180) / Math.PI;
				};
				assert.isBelow(off(held), 4, `${way}`);
				assert.isBelow(off(held), Math.max(1.5, off(over) * 0.6), `${way}`);
				// (His knees up under him never past what a leg folds.)
				assert.isBelow(Math.max(held.kneeN, held.kneeF), 135);
			}
		}
	});
});
