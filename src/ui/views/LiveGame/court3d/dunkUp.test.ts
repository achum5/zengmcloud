import { assert, describe, test } from "vitest";
import { dunkUp, letGoBy, meetsLob, offOneFoot, UP_G } from "./dunkUp.ts";
import {
	ANIMS,
	type AnimName,
	bodyOf,
	dunkKeysOf,
	holdBall,
	keyedPose,
	LOB_MET,
	skeleton,
	standingReach,
	type V3,
} from "./poses.ts";

const body = bodyOf();
const DUNKS = [
	"dunk",
	"dunkKnee",
	"dunk1",
	"dunk1Wing",
	"dunkPump",
	"dunkPump1",
	"windmill",
	"dunk360",
	"tomahawk",
	"tomahawkTwo",
] as const satisfies readonly AnimName[];
const WAYS = [true, false].flatMap((one) =>
	[true, false].map((hung) => [one, hung] as const),
);
const apart = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
const each = (
	run: (
		at: (u: number) => ReturnType<typeof skeleton> & { ball: V3 },
		name: string,
		anim: AnimName,
		one: boolean,
		hung: boolean,
	) => void,
) => {
	for (const anim of DUNKS) {
		for (const [one, hung] of WAYS) {
			const keys = dunkKeysOf(anim, one, hung);
			run(
				(u) => {
					const { sk, ball } = holdBall(body, keyedPose(keys, u), anim);
					return { ...sk, ball };
				},
				`${anim} ${one ? "one foot" : "both"} ${hung ? "hung" : "through"}`,
				anim,
				one,
				hung,
			);
		}
	}
};

describe("how he goes up for a dunk", () => {
	test("the ball is up over his head only near the rim, and over it as he throws it down", () => {
		each((at, name, anim) => {
			const slam = at(0.445).ball;
			// (How far under the most he can reach with his feet on the floor: at
			// the end of an arm straight up.)
			const under = standingReach(body) - slam.u;
			assert.isAbove(under, 0.3, name);
			assert.isBelow(under, 1.45, name);
			// (Over him and a little in front, in line with the shoulder it goes up
			// from: the NBA's, off film, 0.3 to 0.8 ft out from his hips.)
			assert.isAbove(slam.f, 0.4, name);
			assert.isBelow(Math.abs(slam.s), 1.1, name);
			const off = at(0.16);
			if (anim !== "windmill") {
				// (Not up over the top of it yet.)
				assert.isBelow(off.ball.u, off.head.u + body.headR, name);
			}
		});
	});

	test("off one foot, his other knee is up as he leaves the floor", () => {
		each((at, name, anim, one) => {
			const { legR, legL } = at(0.17);
			const lift = legR.mid.u - legL.mid.u;
			if (one && anim !== "dunk360") {
				assert.isAbove(lift, 0.9, name);
			} else {
				assert.isBelow(Math.abs(lift), 0.6, name);
			}
		});
	});

	test("thrown down and not hung on, his arm comes down past his face", () => {
		each((at, name, _anim, _one, hung) => {
			const hand = at(0.6).armR.end.u - at(0.6).head.u;
			if (hung) {
				assert.isAbove(hand, 0.8, name);
			} else {
				assert.isBelow(hand, 0.35, name);
				assert.isBelow(at(0.64).armR.end.u - at(0.64).head.u, 0.15, name);
			}
		});
	});

	test("nothing of him is flung from one moment to the next", () => {
		// (A 60th of a second of the quickest dunk.)
		const step = 0.0125;
		each((at, name) => {
			let was = at(0);
			for (let u = step; u <= 1; u += step) {
				const now = at(u);
				for (const part of ["armR", "armL", "legR", "legL"] as const) {
					assert.isBelow(
						apart(now[part].end, was[part].end),
						0.75,
						`${name} ${part} ${u.toFixed(3)}`,
					);
				}
				was = now;
			}
		});
	});

	test("both feet, one or a 360: every one is kept, its own in ANIMS", () => {
		for (const anim of DUNKS) {
			const a = ANIMS[anim];
			assert.strictEqual(a.kind, "act");
			assert.strictEqual(
				dunkKeysOf(anim, undefined, true),
				a.kind === "act" ? a.keys : undefined,
			);
			assert.strictEqual(
				dunkKeysOf(anim, true, false),
				dunkKeysOf(anim, true, false),
			);
		}
	});

	test("at a run most go up off one foot, stood there nobody does", () => {
		const share = (pace: number) => {
			let n = 0;
			for (let i = 0; i < 40; i++) {
				for (let j = 0; j < 40; j++) {
					n += offOneFoot(pace, (i + 0.5) / 40, (j + 0.5) / 40) ? 1 : 0;
				}
			}
			return n / 1600;
		};
		assert.strictEqual(share(2), 0);
		assert.isBelow(share(6), 0.35);
		assert.isAbove(share(13), 0.7);
		assert.isAbove(share(16), 0.9);
	});

	test("off the floor to the rim about as long as NBA men are", () => {
		for (const one of [true, false]) {
			for (const show of [true, false]) {
				const { loads, up } = dunkUp({
					one,
					show,
					lob: false,
					pace: 12,
					needs: 3.7,
					draw: [0.5, 0.5],
				});
				assert.isAbove(up, 1000 * Math.sqrt((2 * 3.7) / UP_G) - 1);
				assert.isBelow(up, show ? 530 : 460);
				assert.isAtLeast(loads, 220);
				assert.isBelow(loads, 360);
			}
		}
	});

	test("a dunk is off his hands by the end of it, any other shot soon after it begins", () => {
		assert.strictEqual(letGoBy([], 1000), 1800);
		assert.strictEqual(letGoBy([{ t0: 1100, t1: 1500 }], 1000), 1800);
		assert.strictEqual(letGoBy([{ t0: 1200, t1: 2500, rim: {} }], 1000), 2500);
		assert.strictEqual(letGoBy([{ t0: 2000, t1: 3000, rim: {} }], 1000), 1800);
		// (Two strides into a layup, and up.)
		assert.strictEqual(
			letGoBy([{ t0: 1100, t1: 2300, jump: [0.5, 0.9, 1] }], 1000),
			2300,
		);
	});
});

// NBA men on film: both arms low behind them in their last strides, thrown up
// as they leave the floor; the ball met at full stretch on the way up, drawn
// back and thrown down where any dunk is.
describe("a dunk off a lob", () => {
	const LOBS = [
		"dunk",
		"dunkKnee",
		"dunk1",
		"dunk1Wing",
		"dunkPump",
		"dunkPump1",
		"tomahawk",
		"tomahawkTwo",
	] as const satisfies AnimName[];
	const gap = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
	for (const anim of LOBS) {
		for (const one of [false, true]) {
			for (const hung of [false, true]) {
				test(`${anim}, off ${one ? "one foot" : "both"}${hung ? ", hung on" : ""}`, () => {
					const keys = dunkKeysOf(anim, one, hung, true);
					const own = dunkKeysOf(anim, one, hung);
					const sk = (u: number) => skeleton(body, keyedPose(keys, u));
					const held = (u: number) => holdBall(body, keyedPose(keys, u), anim);
					// Arms down behind him, then up.
					assert.isBelow(sk(0.07).armR.end.u, sk(0.07).armR.root.u - 1);
					assert.isBelow(sk(0.07).armR.end.f, sk(0.07).chest.f);
					assert.isAbove(sk(0.21).armR.end.u, sk(0.21).head.u);
					// His hands where the ball comes, not snapped in to it.
					const met = held(LOB_MET);
					assert.isBelow(gap(sk(LOB_MET).armR.end, met.sk.armR.end), 0.4);
					// Up over his head at the reach of his arms: nowhere higher
					// before it's over the rim.
					assert.isAbove(met.ball.u, met.sk.head.u + 1);
					assert.isBelow(held(0.33).ball.u, met.ball.u);
					// Down through the rim from where any dunk of his is.
					assert.isBelow(
						gap(
							held(0.445).ball,
							holdBall(body, keyedPose(own, 0.445), anim).ball,
						),
						0.25,
					);
				});
			}
		}
	}
	test("in his hands when the act has it there", () => {
		const clock: [number, number][] = [
			[0, 0],
			[0.25, 0.16],
			[0.6, 0.445],
			[1, 1],
		];
		assert.deepEqual(meetsLob(clock, 0.4), [
			[0, 0],
			[0.25, 0.16],
			[0.4, LOB_MET],
			[0.6, 0.445],
			[1, 1],
		]);
		assert.deepEqual(meetsLob(meetsLob(clock, 0.4), 0.5), meetsLob(clock, 0.5));
	});
});
