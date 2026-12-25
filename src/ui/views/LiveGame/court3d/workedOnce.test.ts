import { assert, test } from "vitest";
import { type PlayerState, poseOf, samePose } from "./evaluate.ts";
import { poseFingers } from "./handRig.ts";
import {
	lerpPose,
	newTurn,
	poseAt,
	turnInto,
	turnSums,
	type V3,
} from "./poses.ts";
import { TURN_STEPS, turnShare, untwistTable } from "./sculpt.ts";

// WHAT IS WORKED OUT ONCE AND KEPT, OR WRITTEN OUT THE SHORT WAY, FOR EVERY MAN
// EVERY FRAME, comes out as it does the long way.

const v3 = (f: number, s: number, u: number): V3 => ({ f, s, u });
const same = (a: object, b: object, off = 1e-9) => {
	const A = Object.entries(a);
	assert.sameMembers(Object.keys(b), Object.keys(a));
	for (const [k, v] of A) {
		const w = (b as Record<string, unknown>)[k];
		if (typeof v === "number") {
			assert.closeTo(w as number, v, off, k);
		} else {
			assert.deepEqual(w, v, k);
		}
	}
};

test("his torso's turn undone is that of turnInto, at every step up it", () => {
	const q = {
		...poseAt("run", 0.3),
		lean: 21,
		twist: -34,
		tilt: 9,
		sideBend: 6,
	};
	const table = untwistTable(q);
	const pel = v3(0, 0, 0);
	for (let i = 0; i <= TURN_STEPS; i++) {
		const t = newTurn();
		turnSums(q, 0, turnShare(i / TURN_STEPS), true, t);
		for (let c = 0; c < 3; c++) {
			const to = turnInto(
				pel,
				t,
				true,
				c === 0 ? 1 : 0,
				c === 1 ? 1 : 0,
				c === 2 ? 1 : 0,
				v3(0, 0, 0),
			);
			assert.closeTo(table[i * 9 + c]!, to.f, 1e-12);
			assert.closeTo(table[i * 9 + 3 + c]!, to.s, 1e-12);
			assert.closeTo(table[i * 9 + 6 + c]!, to.u, 1e-12);
		}
	}
});

test("part way between two poses, every angle of him is", () => {
	const a = poseAt("run", 0.2);
	const b = poseAt("guard", 0.6);
	const c = lerpPose(a, b, 0.3);
	assert.deepEqual(Object.keys(c), Object.keys(a));
	for (const k of Object.keys(a) as (keyof typeof a)[]) {
		assert.strictEqual(c[k], a[k] + (b[k] - a[k]) * 0.3, k);
	}
});

test("a hand is held the same whatever another had in it before it", () => {
	const hand = {
		h: v3(0.2, 0.4, 3),
		a: v3(0, 0, -1),
		f: v3(0, 1, 0),
		s: v3(1, 0, 0),
	};
	const bones = (on: Parameters<typeof poseFingers>[3], left = false) => {
		const out: Parameters<typeof poseFingers>[4] = [];
		poseFingers(hand, left, 6.6, on, out, 0);
		return structuredClone(out);
	};
	const first = bones({ grip: "open" });
	const round = { ball: v3(0.2, 0.8, 2.6), ballR: 0.39 };
	const onBall = bones({ grip: "open", ...round });
	assert.notDeepEqual(onBall, first);
	bones({ grip: "ball", ...round }, true);
	bones({ grip: "fist" });
	assert.deepEqual(bones({ grip: "open" }), first);
	assert.deepEqual(bones({ grip: "open", ...round }), onBall);
	assert.notDeepEqual(bones({ grip: "fist" }), first);
});

test("his head turned on the pose he has is him worked out so from the start", () => {
	const st: PlayerState = {
		pid: 7,
		team: 0,
		shown: true,
		x: 20,
		y: 20,
		z: 0,
		yaw: 0.4,
		anim: "easy",
		phase: 0.3,
		moving: false,
		from: { anim: "run", phase: 0.4, w: 0.4 },
		look: 10,
	};
	poseOf(st);
	for (const look of [10, 65]) {
		const next: PlayerState = { ...st, look, bears: [4, 3, 0] };
		samePose(st, next);
		same(poseOf({ ...next }), poseOf(next));
	}
});
