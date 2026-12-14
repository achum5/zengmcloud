import { assert, test } from "vitest";
import { onRim, type PlayerState } from "./evaluate.ts";
import { type AnimName, bodyOf, holdBall, mirror, poseNow, skeleton } from "./poses.ts";

const body = bodyOf();
const single = ["dunk1", "dunkPump1", "dunk1Wing", "windmill", "tomahawk"] as const;

const hang = (anim: AnimName, left: boolean, grip: number) => {
	const p = poseNow(anim, 0.56);
	const sk = skeleton(body, left ? mirror(p) : p);
	const st: PlayerState = {
		pid: 7, team: 0, shown: true, moving: true,
		x: 0, y: 0, z: 2.5, yaw: 0, phase: 0.56, anim, mirror: left,
		dunk: { leap: 3, rim: { x: 1, y: left ? -1 : 1, z: 10 }, grip },
	};
	return { sk, held: onRim(sk, st, body) };
};

test("one-arm dunks keep the balancing arm free throughout a mirrored hang", () => {
	for (const anim of single) {
		for (const left of [true, false]) {
			for (const grip of [0.25, 0.75, 1]) {
				const { sk, held } = hang(anim, left, grip);
				assert.strictEqual(held[left ? "armR" : "armL"], sk[left ? "armR" : "armL"]);
				assert.notStrictEqual(held[left ? "armL" : "armR"], sk[left ? "armL" : "armR"]);
			}
		}
		const slam = poseNow(anim, 0.446);
		const catchRim = poseNow(anim, 0.502);
		assert.isBelow(catchRim.shF, slam.shF);
		assert.isBelow(Math.abs(catchRim.shF - slam.shF), 25);
	}
});

test("two-hand finishes keep both grips and misses have neither", () => {
	for (const anim of ["dunk", "dunkPump", "tomahawkTwo"] as const) {
		const { sk, held } = hang(anim, false, 1);
		assert.notStrictEqual(held.armR, sk.armR);
		assert.notStrictEqual(held.armL, sk.armL);
		const miss = hang(anim, false, 0);
		assert.strictEqual(miss.sk, miss.held);
	}
});

test("underhand finishes separate at takeoff and mirror the ball through release", () => {
	for (const anim of ["scoop", "fingerRoll"] as const) {
		for (let i = 0; i <= 60; i++) {
			const q = poseNow(anim, i / 100);
			const { ball, sk } = holdBall(body, q, anim);
			const left = holdBall(body, mirror(q), anim, true, true).ball;
			assert.closeTo(left.s, -ball.s, 1e-8);
			assert.closeTo(left.f, ball.f, 1e-8);
			assert.closeTo(left.u, ball.u, 1e-8);
			if (i >= 24) {
				assert.isBelow(ball.s, -0.5);
				assert.closeTo(sk.armL.end.f, skeleton(body, q).armL.end.f, 1e-8);
			}
		}
	}
});
