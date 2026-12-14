import { assert, test } from "vitest";
import {
	defensiveBrake,
	driven,
	poseOf,
	type PlayerState,
} from "./evaluate.ts";
import { posed } from "./poses.ts";

test("a cut carries the previous lean into a defensive shuffle", () => {
	const state: PlayerState = {
		pid: 7,
		team: 0,
		shown: true,
		moving: true,
		x: 12,
		y: 10,
		z: 0,
		yaw: 0,
		phase: 0.3,
		anim: "shuffle",
	};
	for (const w of [1, 0.75, 0.5, 0.25, 0]) {
		const from = { anim: "run" as const, phase: 0.2, w };
		const flat = poseOf({ ...state, from });
		const cut = poseOf({ ...state, from: { ...from, bank: -1 } });
		assert.closeTo(cut.tilt - flat.tilt, -13 * w, 1e-8);
		assert.closeTo(cut.twist - flat.twist, -5 * w, 1e-8);
	}
});

test("defensive braking absorbs a stop without pumping the arms", () => {
	const q = posed("shuffle", 0.2);
	const stop = driven(q, defensiveBrake(-1), true);
	assert.closeTo(stop.kneeN - q.kneeN, 8, 1e-8);
	assert.equal(stop.shN, q.shN);
	assert.equal(defensiveBrake(1), 0);
});

test("a waiting receiver raises his arms before setting his wrists", () => {
	const at = (w: number) => posed("ready", 0.4, undefined, undefined, w);
	const start = at(0);
	const mid = at(0.5);
	const end = at(1);
	assert.isAbove((mid.shN - start.shN) / (end.shN - start.shN), 0.5);
	assert.isBelow((mid.wrN - start.wrN) / (end.wrN - start.wrN), 0.5);
	assert.equal(mid.kneeN, start.kneeN);
	assert.equal(end.wrN, 50);
});
