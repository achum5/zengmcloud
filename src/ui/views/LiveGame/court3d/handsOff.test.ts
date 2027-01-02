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
import { bonesDrawn, handsOffBodies, torsoOf } from "./handsOff.ts";
import { weightAt } from "./limbWeight.ts";
import { bodyOf, type Limb, skeleton, type V3 } from "./poses.ts";
import { compileStepped } from "./testGame.ts";

// HIS ARMS NOT INSIDE ANOTHER MAN (see handsOff.ts): an arm of his that
// would be in another man's body as they are drawn lies along it.

// (Arms round one another after a play: his hands are meant to be on him.)
const HUGS = new Set(["dapHug", "dapPat"]);

describe("hands kept off other men", () => {
	test("hardly ever is a hand drawn inside another man", () => {
		const body = bodyOf();
		let near = 0;
		let seen = 0;
		const into = [0, 0];
		const hugged = [0, 0];
		// (His elbow and along his forearm as well.)
		const armIn = [0, 0];
		let armHugged = 0;
		// (Over a half of each of four games: how much of it there is in any one
		// is mostly which plays it happened to have.)
		for (const seed of ["hands", "h1", "h2", "h5"]) {
			const { tl } = compileStepped(seed, 40);
			const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
			const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
			for (let t = 0; t < tl.end; t += 300) {
				if (fast(t)) {
					continue;
				}
				const sts: PlayerState[] = pids
					.map((pid) => evalPlayer(tl, pid, t))
					.filter((st) => st.shown)
					.map((st) => ({
						...withBody(st, body),
						weight: weightAt(tl, st.pid, t),
					}));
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
						if (p.holding || p.grip !== undefined || p.dribble !== undefined) {
							continue;
						}
						const sk0 = pushedOn(onRim(skeleton(body, poseOf(p)), p, body), p);
						const sk = kept ? bonesDrawn(p, body, poseOf(p), undefined) : sk0;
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
							const fore = (a: Limb) =>
								[0, 0.35, 0.7].map((u) => ({
									f: a.mid.f + (a.end.f - a.mid.f) * u,
									s: a.mid.s + (a.end.s - a.mid.s) * u,
									u: a.mid.u + (a.end.u - a.mid.u) * u,
								}));
							sts.forEach((q, j) => {
								if (q === p || Math.hypot(q.x - p.x, q.y - p.y) > 3) {
									return;
								}
								if (k === 0) {
									near += 1;
								}
								const isIn = (v: V3) => {
									const w = bodyPoint(p, v);
									return inside(torsos[j]!, w.x, w.y, w.z);
								};
								if (pts(arm).some(isIn)) {
									into[k]! += 1;
									hugged[k]! += HUGS.has(p.anim) ? 1 : 0;
								}
								if (fore(arm).some(isIn)) {
									armIn[k]! += 1;
									armHugged += kept && HUGS.has(p.anim) ? 1 : 0;
								}
							});
						}
					}
				}
			}
		}
		assert.isAbove(near, 1000);
		// (Left: a hand too far into him for his arm to take it out.)
		// (Hugs left out: embrace.ts puts those hands where they go, not here.)
		assert.isBelow(into[1]! - hugged[1]!, (into[0]! - hugged[0]!) * 0.15);
		// (As a share of every man's hands looked at, not only those with
		// another man near: men a step apart on the lane at a free throw,
		// say, are near enough to count but have hands nowhere near him.)
		// (As he is drawn: .0020 before an arm was stopped by whoever it meets.)
		assert.isBelow((into[1]! - hugged[1]!) / seen, 0.0017);
		// (Nor his elbow or his forearm, his hand out of him.)
		// (As a share of every man's arms too, the hugs left out: of the arms that
		// would have been in somebody it says less and less, an arm with a hand
		// on a man - see feel.ts - being laid along him in the first place.)
		assert.isAbove(armIn[0]!, 200);
		assert.isBelow((armIn[1]! - armHugged) / seen, 0.0009);
	}, 600_000);
});
