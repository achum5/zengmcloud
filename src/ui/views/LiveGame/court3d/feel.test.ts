import { expect, test } from "vitest";
import { outFrom, torsoShape } from "./bodyShape.ts";
import { handOnHim, whichArm } from "./feel.ts";
import { bodyOf, MESH_BUILD } from "./poses.ts";

// A HAND ON THE MAN (see feel.ts): the arm nearest him goes, and its hand
// lies on his body, wherever he is that it gets to.
const body = bodyOf(79, 215, MESH_BUILD);
// (Stood up, his hips at `x`, facing `yaw`.)
const man = (x: number, y: number, yaw: number) => {
	const across = [Math.sin(yaw), -Math.cos(yaw)] as const;
	return torsoShape(
		{ x, y, z: 3.3 },
		{ x, y, z: 4.8 },
		across,
		across,
		{ x, y, z: 6 },
		body,
		0.07,
	);
};

test("the arm on his side of him, none to a man right behind him", () => {
	// (Degrees round to his left.)
	expect(whichArm(70, 0, 0)).toEqual([0, 1]);
	expect(whichArm(-70, 0, 0)).toEqual([1, 0]);
	const [r, l] = whichArm(180, 0, 1);
	expect(r + l).toBe(0);
	// In front of him, the one he would sooner use - and both, if he does.
	expect(whichArm(0, 1, 0)).toEqual([0, 1]);
	expect(whichArm(0, -1, 0)).toEqual([1, 0]);
	expect(whichArm(0, 1, 1)).toEqual([1, 1]);
	// Never from the one to the other in a step.
	for (let deg = -170; deg < 170; deg += 1) {
		const a = whichArm(deg, 0.3, 0);
		const b = whichArm(deg + 1, 0.3, 0);
		expect(Math.abs(a[0] - b[0]) + Math.abs(a[1] - b[1])).toBeLessThan(0.3);
	}
});

test("his hand on the man's body, his palm to it", () => {
	const at = { x: 0, y: 0, z: 0 };
	let n = 0;
	for (const side of [1, -1] as const) {
		// (Facing along x, his left is -y.)
		const root = { x: 0.1, y: -side * 0.75, z: 4.9 };
		for (let d = 1.7; d <= 2.7; d += 0.2) {
			for (let deg = -20; deg <= 100; deg += 20) {
				for (let turn = 0; turn < 6; turn++) {
					for (const [up, round] of [
						[0.1, 0],
						[0.6, -0.8],
						[0.9, 0.8],
					] as const) {
						const w = (-side * deg * Math.PI) / 180;
						const T = man(d * Math.cos(w), d * Math.sin(w), turn);
						const on = handOnHim(root, 0, at, side, T, body, up, round, 1);
						if (!on || on.w < 0.99) {
							continue;
						}
						n += 1;
						// (Its middle, from his wrist.)
						const k = body.handR * 1.1;
						const p = {
							x: on.at.f + on.fingers.f * k,
							y: -(on.at.s + on.fingers.s * k),
							z: on.at.u + on.fingers.u * k,
						};
						const out = outFrom(T, p.x, p.y, p.z);
						expect(out).toBeGreaterThan(0.99);
						expect(out).toBeLessThan(1.12);
						// In to him from there, and his fingers along him.
						const into = {
							x: p.x + on.palm.f * 0.1,
							y: p.y - on.palm.s * 0.1,
						};
						expect(outFrom(T, into.x, into.y, p.z)).toBeLessThan(out);
						expect(
							Math.abs(
								on.palm.f * on.fingers.f +
									on.palm.s * on.fingers.s +
									on.palm.u * on.fingers.u,
							),
						).toBeLessThan(1e-6);
					}
				}
			}
		}
	}
	expect(n).toBeGreaterThan(500);
});

test("a man out of reach: no hand on him", () => {
	expect(
		handOnHim(
			{ x: 0.1, y: 0.75, z: 4.9 },
			0,
			{ x: 0, y: 0, z: 0 },
			-1,
			man(5, 0, 0),
			body,
			0.5,
			0,
			1,
		),
	).toBeUndefined();
});
