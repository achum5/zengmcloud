import { assert, describe, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	onRim,
	type PlayerState,
	poseOf,
	pushedOn,
	withBody,
} from "./evaluate.ts";
import { inside } from "./bodyShape.ts";
import { handsKeptOff, handsOffBodies, torsoOf } from "./handsOff.ts";
import { bodyOf, type Limb, skeleton } from "./poses.ts";
import { compile } from "./testGame.ts";

// HIS HANDS NOT INSIDE ANOTHER MAN (see handsOff.ts): a hand of his that
// would be in another man's body as they are drawn stops at it.

// (Arms round one another after a play: his hands are meant to be on him.)
const HUGS = new Set(["dapHug", "dapPat"]);

describe("hands kept off other men", () => {
	test("hardly ever is a hand drawn inside another man", () => {
		const { tl } = compile("hands", 80);
		const body = bodyOf();
		const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
		const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
		let near = 0;
		let seen = 0;
		const into = [0, 0];
		for (let t = 0; t < tl.end; t += 100) {
			if (fast(t)) {
				continue;
			}
			const sts: PlayerState[] = pids
				.map((pid) => evalPlayer(tl, pid, t))
				.filter((st) => st.shown)
				.map((st) => withBody(st, body));
			handsOffBodies(
				sts,
				() => body,
				undefined,
				evalBall(tl, t, () => body),
				{
					tl,
					t,
				},
			);
			const torsos = sts.map((q) =>
				torsoOf(q, body, skeleton(body, poseOf(q))),
			);
			for (const [k, kept] of [
				[0, false],
				[1, true],
			] as const) {
				for (const p of sts) {
					if (
						p.holding ||
						p.grip !== undefined ||
						p.dribble !== undefined ||
						HUGS.has(p.anim)
					) {
						continue;
					}
					const sk0 = pushedOn(onRim(skeleton(body, poseOf(p)), p, body), p);
					const sk = kept ? handsKeptOff(sk0, p) : sk0;
					if (!kept) {
						seen += 1;
					}
					for (const [hand, arm] of [
						["R", sk.armR],
						["L", sk.armL],
					] as const) {
						if (p.push?.[hand]) {
							continue;
						}
						const pts = (a: Limb) => [a.end, a.tip ?? a.end];
						sts.forEach((q, j) => {
							if (q === p || Math.hypot(q.x - p.x, q.y - p.y) > 3) {
								return;
							}
							if (k === 0) {
								near += 1;
							}
							if (
								pts(arm).some((v) => {
									const w = bodyPoint(p, v);
									return inside(torsos[j]!, w.x, w.y, w.z);
								})
							) {
								into[k]! += 1;
							}
						});
					}
				}
			}
		}
		assert.isAbove(near, 1000);
		// (Left: a hand too far into him for his arm to take it out.)
		assert.isBelow(into[1]!, into[0]! * 0.25);
		// (As a share of every man's hands looked at, not only those with
		// another man near: men a step apart on the lane at a free throw,
		// say, are near enough to count but have hands nowhere near him.)
		assert.isBelow(into[1]! / seen, 0.0015);
	}, 300_000);
});
