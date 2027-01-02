import { assert, describe, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	holdOf,
	keptDribble,
	type PlayerState,
	poseOf,
	withBody,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { KEEP_STEP } from "./keepBall.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { compileStepped } from "./testGame.ts";

// THE BALL KEPT OFF THE MAN ON HIM (see keepBall.ts): the ball and the
// hands on it are hardly ever inside the man guarding the man with it; his
// hands are where the ball is; and it is kept off him as he comes up, not
// thrown round him in a frame.

// (As the awkward-moment scan has it: the ball's middle this near the line
// of his back, from his hips to his chest, or a hand's this near, feet.)
const BALL_IN = 0.85;
const HAND_IN = 0.5;
const toLine = (p: Pt3, a: Pt3, b: Pt3): number => {
	const ab = { x: b.x - a.x, y: b.y - a.y, z: b.z - a.z };
	const L = ab.x * ab.x + ab.y * ab.y + ab.z * ab.z || 1e-9;
	const u = Math.max(
		0,
		Math.min(
			1,
			((p.x - a.x) * ab.x + (p.y - a.y) * ab.y + (p.z - a.z) * ab.z) / L,
		),
	);
	return Math.hypot(
		p.x - a.x - ab.x * u,
		p.y - a.y - ab.y * u,
		p.z - a.z - ab.z * u,
	);
};

describe("the ball kept off the man on him", () => {
	test("hardly ever in him, hands where the ball is, never thrown round him", () => {
		const { tl } = compileStepped("keep", 90);
		const body = bodyOf();
		const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
		const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
		let near = 0;
		let kept = 0;
		const into = [0, 0];
		let apart = 0;
		let held = 0;
		let jump = 0;
		let was: { pid: number; t: number; k: readonly number[] } | undefined;
		for (let t = 0; t < tl.end; t += 1000 / 30) {
			if (fast(t)) {
				was = undefined;
				continue;
			}
			const ball = evalBall(tl, t, () => body);
			if (ball.holder === undefined) {
				was = undefined;
				continue;
			}
			const h: PlayerState = withBody(evalPlayer(tl, ball.holder, t), body);
			if (!h.shown || (!h.holding && h.dribble === undefined)) {
				was = undefined;
				continue;
			}
			const k = h.keep ?? [0, 0, 0];
			// (Never thrown round him: a frame to the next, a little at most.)
			if (was && was.pid === h.pid) {
				const d = Math.hypot(
					k[0] - was.k[0]!,
					k[1] - was.k[1]!,
					k[2] - was.k[2]!,
				);
				if (d * KEEP_STEP > 0.25) {
					jump += 1;
				}
			}
			was = { pid: h.pid, t, k };
			const them = pids
				.map((pid) => evalPlayer(tl, pid, t))
				.filter(
					(q) =>
						q.shown &&
						q.team !== h.team &&
						Math.hypot(q.x - h.x, q.y - h.y) < 3,
				);
			if (them.length === 0) {
				continue;
			}
			near += 1;
			if (h.keep) {
				kept += 1;
			}
			// His hands on it as drawn, and the ball - and as they would be
			// with nothing kept off anybody.
			const bare = { ...h, keep: undefined };
			const c = Math.cos(h.yaw);
			const s = Math.sin(h.yaw);
			const by = {
				x: (k[0] * c + k[1] * s) * KEEP_STEP,
				y: (k[0] * s - k[1] * c) * KEEP_STEP,
				z: k[2] * KEEP_STEP,
			};
			const balls = [
				{ x: ball.x - by.x, y: ball.y - by.y, z: ball.z - by.z },
				ball,
			];
			const hands = [bare, h].map((st) => {
				if (st.holding || st.grip !== undefined) {
					const x = holdOf(st, body, poseOf(st));
					return [x.sk.armR, x.sk.armL];
				}
				const sk = keptDribble(skeleton(body, poseOf(st)), st);
				return [st.dribbleHand === "L" ? sk.armL : sk.armR];
			});
			for (const i of [0, 1]) {
				const inHim = them.some((q) => {
					const sk = skeleton(body, poseOf(q));
					const a = bodyPoint(q, sk.pelvis);
					const b = bodyPoint(q, sk.chest);
					return (
						toLine(balls[i]!, a, b) < BALL_IN ||
						hands[i]!.some(
							(arm) => toLine(bodyPoint(h, arm.end), a, b) < HAND_IN,
						)
					);
				});
				if (inHim) {
					into[i]! += 1;
				}
			}
			// His hands where the ball is: held, the hands on it as far from
			// it as they would be with nothing kept.
			if (h.holding && h.grip === undefined) {
				const x = holdOf(h, body, poseOf(h));
				const at = bodyPoint(h, x.ball);
				held += 1;
				if (Math.hypot(at.x - ball.x, at.y - ball.y, at.z - ball.z) > 0.05) {
					apart += 1;
				}
			}
		}
		// (12-10: 3,311 frames with a man within 3 ft, the ball kept off him
		// in 844; in him 293 -> 29; held 1,929, none apart; no jumps.)
		// (12-22: men stand off each other better, so with nothing kept it is
		// in him half as often, 466 frames of 11,854 in four games - and 98
		// kept, .8% of them, as before. So held to the time a man is near.)
		assert.isAbove(near, 1000);
		assert.isAbove(kept, near * 0.1);
		// (There is something to keep it off: with nothing kept it would be in him
		// this often. 12-23: 103 frames of it -> 93, passes taken where they come
		// to him and brought in, not at arm's length. 12-28: 67 of 2,254, men
		// standing off each other better still, 3% as in three more games - so
		// held to the time a man is near too. What is kept is held as it was. 01-02:
		// 46 -> 37 of 1,870, nobody set going into him in no time.)
		assert.isAbove(into[0]!, near * 0.015);
		assert.isBelow(into[1]!, near * 0.0125);
		assert.isBelow(into[1]!, into[0]! * 0.33);
		assert.isAbove(held, 500);
		assert.isBelow(apart, held * 0.01);
		// (12-23: a frame or two of it is chance in one game, 3 here with men at
		// NBA pace. Over 12 whole games 68 before that and 74 with it, of about
		// 190,000 frames each. So held to the time a man is near, as above.)
		assert.isBelow(jump, near * 0.002);
	}, 300_000);
});
