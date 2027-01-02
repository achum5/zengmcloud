import { assert, describe, test } from "vitest";
import { GRAVITY } from "../bounce.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import type { Pt } from "../geometry.ts";
import { SAMPLE_MS } from "../physics.ts";
import { layTaken, netWayOf, takenAt, takesIt } from "./offTheNet.ts";

// THE BALL OUT OF THE NET (see offTheNet.ts): it falls, bounces and rolls as it
// would for anybody, and is his once he gets to it, wherever that is by then.

const T0 = 1000;
const N = 16;
// Down out of the net, 2 ft/s along the court.
const dropped = (): BallSeg[] => {
	const pts = new Float32Array(N * 3);
	for (let i = 0; i < N; i++) {
		const s = (i * SAMPLE_MS) / 1000;
		pts[i * 3] = 6 + 2 * s;
		pts[i * 3 + 1] = 25;
		pts[i * 3 + 2] = 8.4 - 3 * s - 0.5 * GRAVITY * s * s;
	}
	const t1 = T0 + (N - 1) * SAMPLE_MS;
	return [
		{ kind: "path", t0: T0, t1, pts },
		{
			kind: "fly",
			t0: t1,
			t1: t1 + 200,
			from: {
				x: pts[N * 3 - 3]!,
				y: pts[N * 3 - 2]!,
				z: pts[N * 3 - 1]!,
			},
			to: { pid: 7 },
		},
		{ kind: "hold", t0: t1 + 200, pid: 7, style: "hold" },
	] as BallSeg[];
};
const HAD = T0 + (N - 1) * SAMPLE_MS + 200;
const still = { x: 0, y: 0 };
const gap = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);

describe("3D: the ball out of the net", () => {
	test("falls, bounces lower each time, and slows, never quicker than it left", () => {
		const way = netWayOf(dropped(), T0)!;
		let pace = Infinity;
		let top = Infinity;
		for (let t = T0; t < T0 + 4000; t += 50) {
			const v = gap(way.at(t), way.at(t + 50)) / 0.05;
			assert.isBelow(v, 2.6, `${t}`);
			pace = v;
			if (Number.isFinite(way.top(t))) {
				assert.isAtMost(way.top(t), top + 1e-6);
				top = way.top(t);
			}
		}
		assert.isBelow(pace, 2);
		assert.isBelow(top, 4);
	});

	test("a man near it takes it at once, a man far off once he is there", () => {
		const way = netWayOf(dropped(), T0)!;
		const takes = (p: Pt) =>
			takesIt(way, 7, HAD, T0, p, still, Infinity, undefined)!;
		const near = takes({ x: 7, y: 26 });
		const far = takes({ x: 30, y: 25 });
		// (As soon as his hands are at it.)
		assert.isAtMost(near.t, HAD + 50);
		// (24 ft: no man runs it in under 1.5 s from a stop.)
		assert.isAbove(far.t, T0 + 1500);
		for (const got of [near, far]) {
			assert.isBelow(gap(got.spot, way.at(got.t)), got.how.reach + 0.01);
		}
	});

	test("laid: his from then, never flung to him", () => {
		const ball = dropped();
		const way = netWayOf(ball, T0)!;
		const got = takesIt(
			way,
			7,
			HAD,
			T0,
			{ x: 30, y: 25 },
			still,
			Infinity,
			undefined,
		)!;
		const tr = {
			pid: 7,
			acts: [{ t0: HAD - 100, t1: HAD + 200, anim: "catch" }] as Act[],
		} as Track;
		const tl = { ball } as unknown as CourtTimeline;
		layTaken(tl, tr, HAD, got);
		const hold = tl.ball.at(-1)!;
		assert.strictEqual(hold.kind, "hold");
		assert.strictEqual(hold.t0, got.t);
		for (const [i, s] of tl.ball.entries()) {
			// (One after another, no gap.)
			if (i > 0) {
				assert.closeTo(s.t0, (tl.ball[i - 1] as { t1: number }).t1, 1e-6);
			}
			if (s.kind === "fly" && !("pid" in s.from) && !("pid" in s.to)) {
				assert.isBelow(gap(s.from, s.to) / ((s.t1 - s.t0) / 1000), 2.6);
			}
		}
		// (The one catch, at the ball as he has it.)
		assert.lengthOf(tr.acts, 1);
		assert.isTrue(tr.acts[0]!.t0 <= got.t && tr.acts[0]!.t1 >= got.t);
	});

	test("not there yet when it was to be his: later, where he is", () => {
		const way = netWayOf(dropped(), T0)!;
		const got = takesIt(
			way,
			7,
			HAD,
			T0,
			{ x: 7, y: 26 },
			still,
			Infinity,
			undefined,
		)!;
		// (Held up: he only gets there half a second after.)
		const at = (t: number): Pt =>
			t < got.t + 400 ? { x: 16, y: 25 } : { x: way.at(t).x + 1, y: 25 };
		const really = takenAt(got, at);
		assert.isAbove(really.t, got.t);
	});
});
