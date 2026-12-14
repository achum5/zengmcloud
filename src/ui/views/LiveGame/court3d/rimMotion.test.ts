import { assert, test } from "vitest";
import { dunkHeight } from "./dunkFlight.ts";
import { onRim, type PlayerState } from "./evaluate.ts";
import {
	type AnimName,
	bodyOf,
	holdBall,
	mirror,
	poseNow,
	skeleton,
} from "./poses.ts";

const body = bodyOf();
const single = [
	"dunk1",
	"dunkPump1",
	"dunk1Wing",
	"windmill",
	"tomahawk",
] as const;

const hang = (anim: AnimName, left: boolean, grip: number) => {
	const p = poseNow(anim, 0.56);
	const sk = skeleton(body, left ? mirror(p) : p);
	const st: PlayerState = {
		pid: 7,
		team: 0,
		shown: true,
		moving: true,
		x: 0,
		y: 0,
		z: 2.5,
		yaw: 0,
		phase: 0.56,
		anim,
		mirror: left,
		dunk: { leap: 3, rim: { x: 1, y: left ? -1 : 1, z: 10 }, grip },
	};
	return { sk, held: onRim(sk, st, body) };
};

test("one-arm dunks keep the balancing arm free throughout a mirrored hang", () => {
	for (const anim of single) {
		for (const left of [true, false]) {
			for (const grip of [0.25, 0.75, 1]) {
				const { sk, held } = hang(anim, left, grip);
				assert.strictEqual(
					held[left ? "armR" : "armL"],
					sk[left ? "armR" : "armL"],
				);
				assert.notStrictEqual(
					held[left ? "armL" : "armR"],
					sk[left ? "armL" : "armR"],
				);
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

test("one-foot finishes load the plant, drive the opposite knee and extend into takeoff", () => {
	for (const anim of [
		"layup",
		"scoop",
		"fingerRoll",
		"reverseLayup",
		"floater",
	] as const) {
		for (const left of [false, true]) {
			const at = (t: number) => {
				const p = poseNow(anim, t);
				const sk = skeleton(body, left ? mirror(p) : p);
				return left ? sk.legR : sk.legL;
			};
			const start = at(0);
			const plant = at(0.1);
			const off = at(0.24);
			assert.isBelow(plant.root.u, start.root.u - 0.08);
			assert.isAbove(off.root.u, plant.root.u + 0.3);
			assert.isAbove(start.end.f, 0);
			assert.isBelow(off.end.f, 0);
			assert.closeTo(plant.end.u, start.end.u, 1e-6);
			assert.isAbove(poseNow(anim, 0.24).hipN, 65);
		}
	}
});

test("dunk flight keeps every contact height and falls through intermediate keys without stopping", () => {
	const made = [
		[0, 0],
		[0.16, 0],
		[0.4, 4.48],
		[0.445, 4.43],
		[0.502, 3.93],
		[0.66, 3.8],
		[0.9, 0],
		[1, 0],
	] as const;
	const missed = [
		[0, 0],
		[0.16, 0],
		[0.419, 4.48],
		[0.567, 3.68],
		[0.81, 0],
		[1, 0],
	] as const;
	for (const keys of [made, missed]) {
		for (const [t, z] of keys) {
			assert.closeTo(dunkHeight(keys, t), z, 1e-10);
		}
		const h = 1e-7;
		for (const [t, z] of keys.slice(3, -2)) {
			const before = (z - dunkHeight(keys, t - h)) / h;
			const after = (dunkHeight(keys, t + h) - z) / h;
			assert.isBelow(after, 0);
			assert.closeTo(before, after, 0.001);
		}
		const peak = keys[2][0];
		let prior = dunkHeight(keys, peak);
		for (let i = 1; i <= 600; i++) {
			const z = dunkHeight(keys, peak + (1 - peak) * (i / 600));
			assert.isAtMost(z, prior + 1e-10);
			assert.isAtLeast(z, 0);
			prior = z;
		}
	}
});
