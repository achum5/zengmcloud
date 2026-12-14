import { assert, test } from "vitest";
import {
	defensiveBrake,
	driven,
	poseOf,
	type PlayerState,
} from "./evaluate.ts";
import { bodyOf, posed, skeleton } from "./poses.ts";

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

test("braking preserves ankle reach through both halves of the stride", () => {
	const body = bodyOf();
	for (const anim of ["shuffle", "run", "sprint", "jog", "dribble"] as const) {
		const brake = anim === "shuffle" ? defensiveBrake(-1) : -1;
		for (let i = 0; i < 100; i++) {
			const p = posed(anim, i / 100);
			const before = skeleton(body, p);
			const after = skeleton(body, driven(p, brake, true));
			for (const leg of ["legR", "legL"] as const) {
				const a = before[leg];
				const b = after[leg];
				assert.closeTo(b.end.f - b.root.f, a.end.f - a.root.f, 0.0002);
			}
		}
	}
});

test("a lifted leg stays free and an extended trailing leg bends only within reach", () => {
	const p = { ...posed("sprint", 0.3), hipF: 0, kneeF: 110 };
	const q = driven(p, -1, true, [1, 0]);
	assert.equal(q.hipN, p.hipN);
	assert.equal(q.kneeN, p.kneeN);
	assert.isAbove(q.kneeF, p.kneeF);
	assert.isBelow(q.kneeF, p.kneeF + 24);
});
