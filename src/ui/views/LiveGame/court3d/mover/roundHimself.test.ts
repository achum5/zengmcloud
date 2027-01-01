import { assert, describe, test } from "vitest";
import { carriedOn } from "../moves/retarget.ts";
import { clearsHim, newSolid, solidInto } from "../ownBody.ts";
import { bodyOf, MESH_BUILD } from "../poses.ts";
import { N3 } from "./body.ts";
import { jointsOf } from "./men.ts";
import { roundHimself } from "./roundHimself.ts";

// A man stood up, square (left and right of each: shoulders, elbows, wrists, hips, knees,
// ankles, toes, heels; neck, head, hands, nose).
const STOOD = [
	[0, 0.55, 4.9],
	[0, -0.55, 4.9],
	[0.1, 0.75, 3.95],
	[0.1, -0.75, 3.95],
	[0.6, 0.65, 3.3],
	[0.6, -0.65, 3.3],
	[0, 0.28, 3.2],
	[0, -0.28, 3.2],
	[0.35, 0.4, 1.75],
	[0.35, -0.4, 1.75],
	[0, 0.45, 0.33],
	[0, -0.45, 0.33],
	[0.58, 0.45, 0.08],
	[0.58, -0.45, 0.08],
	[-0.13, 0.45, 0.16],
	[-0.13, -0.45, 0.16],
	[0.1, 0, 4.9],
	[0.2, 0, 5.4],
	[0.85, 0.6, 3.2],
	[0.85, -0.6, 3.2],
	[0.65, 0, 5.3],
].flat();
const FRAMES = 24;
// His right hand from ahead of him to behind him, straight through his thigh half way.
const swings = (): Float32Array => {
	const X = new Float32Array(FRAMES * N3);
	for (let t = 0; t < FRAMES; t++) {
		X.set(STOOD, t * N3);
		const a = 0.9 - (1.8 * t) / (FRAMES - 1);
		const arm = (p: number, long: number) =>
			X.set(
				[Math.sin(a) * long, -0.55 + 0.1 * long, 4.9 - Math.cos(a) * long],
				t * N3 + p * 3,
			);
		arm(3, 1);
		arm(5, 1.85);
		arm(19, 2.15);
	}
	return X;
};
const joints = (X: Float32Array) => (f: number, yaw: number) => {
	const x = Float64Array.from(X.subarray(f * N3, (f + 1) * N3));
	return jointsOf(x, (x[18]! + x[21]!) / 2, (x[19]! + x[22]!) / 2, yaw);
};
const drawn = bodyOf(79, 225, MESH_BUILD);
const inHimself = (X: Float32Array): number => {
	let n = 0;
	for (let f = 0; f < FRAMES; f++) {
		const { sk } = carriedOn(drawn, joints(X)(f, 0));
		const S = solidInto(newSolid(), drawn, sk, 0, 0);
		n += clearsHim(S, sk.armR, -1) ? 1 : 0;
	}
	return n;
};

describe("his arms round himself", () => {
	test("a hand through his thigh, as he is drawn, goes round it, his arm as long as it is, and no dart", () => {
		const was = swings();
		const X = was.slice();
		assert.isAbove(inHimself(was), 3);
		const raw = { X: was.slice(-8 * N3), at: 0 };
		roundHimself(
			X,
			0,
			FRAMES,
			joints(X),
			() => 1,
			(f) =>
				f >= FRAMES - 8 ? { X: raw.X, at: (f - FRAMES + 8) * N3 } : undefined,
		);
		// (To within half an inch or so: what is over is spread out.)
		assert.isAtMost(inHimself(X), 1);
		const long = (Y: Float32Array, f: number, p: number, q: number) =>
			Math.hypot(
				...[0, 1, 2].map(
					(c) => Y[f * N3 + p * 3 + c]! - Y[f * N3 + q * 3 + c]!,
				),
			);
		const goes = (Y: Float32Array, f: number) =>
			Math.hypot(
				...[0, 1, 2].map(
					(c) => Y[f * N3 + 15 + c]! - Y[(f - 1) * N3 + 15 + c]!,
				),
			);
		const quickest = (Y: Float32Array) =>
			Math.max(...Array.from({ length: FRAMES - 1 }, (_, f) => goes(Y, f + 1)));
		for (let f = 0; f < FRAMES; f++) {
			for (const [p, q] of [
				[1, 3],
				[3, 5],
				[5, 19],
			] as const) {
				assert.closeTo(long(X, f, p, q), long(was, f, p, q), 1e-4);
			}
			// (The rest of him as it was.)
			for (const p of [0, 1, 2, 4, 6, 7, 8, 9, 10, 11, 18]) {
				assert.strictEqual(X[f * N3 + p * 3], was[f * N3 + p * 3]);
			}
		}
		assert.isBelow(quickest(X), 2 * quickest(was));
		// (What he goes on from is moved with it.)
		for (let i = 0; i < raw.X.length; i++) {
			assert.closeTo(raw.X[i]!, X[(FRAMES - 8) * N3 + i]!, 1e-5);
		}
	});

	test("a hand with the ball in it stays on it, and one clear of him where it is", () => {
		const was = swings();
		const X = was.slice();
		roundHimself(X, 0, FRAMES, joints(X), () => 0);
		assert.deepEqual(X, was);
		const S = new Float32Array(FRAMES * N3);
		for (let t = 0; t < FRAMES; t++) {
			S.set(STOOD, t * N3);
		}
		const still = S.slice();
		roundHimself(S, 0, FRAMES, joints(S), () => 1);
		assert.deepEqual(S, still);
	});
});
