import { assert, describe, test } from "vitest";
import { dunkUp, letGoBy, offOneFoot, UP_G } from "./dunkUp.ts";
import {
	ANIMS,
	type AnimName,
	bodyOf,
	dunkKeysOf,
	holdBall,
	keyedPose,
	skeleton,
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
			assert.isAbove(slam.u, 6.4, name);
			assert.isBelow(slam.u, 7.2, name);
			// (Out in front of him, in line with the shoulder it goes up from -
			// not off out to his side.)
			assert.isAbove(slam.f, 0.8, name);
			assert.isBelow(Math.abs(slam.s), 1.1, name);
			const off = at(0.16);
			if (anim !== "windmill") {
				assert.isBelow(off.ball.u, off.head.u, name);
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
				assert.isBelow(hand, 0.2, name);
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
	});
});
