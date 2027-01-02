import { expect, test } from "vitest";
import { outFrom, SKIN, skinOf, torsoShape } from "./bodyShape.ts";
import { handOnHim, overHim, rodsOf, wayOpen, whichArm } from "./feel.ts";
import { poseFingers } from "./handRig.ts";
import type { Posed } from "./meshBody.ts";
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

test("no hand on a man with another between the two", () => {
	const from = { x: 0, y: 0.75, z: 4.9 };
	const to = { x: 2.2, y: 0.6, z: 4.2 };
	expect(wayOpen(from, to, [])).toBe(1);
	// In the way of it: none. Beside them both, or behind him: all of it.
	expect(wayOpen(from, to, [man(1.2, 0.6, 0)])).toBe(0);
	expect(wayOpen(from, to, [man(1.2, 3, 0)])).toBe(1);
	expect(wayOpen(from, to, [man(-1.5, 0.75, 0)])).toBe(1);
	// Less and less of it as he comes between them, never all at once.
	let was = 1;
	for (let y = 3; y > 0.6; y -= 0.05) {
		const now = wayOpen(from, to, [man(1.2, y, 0)]);
		expect(now).toBeLessThanOrEqual(was);
		expect(was - now).toBeLessThan(0.35);
		was = now;
	}
});

// (A hand laid on a man in front of him, his fingers along him: across his
// side, up his chest, down over his hip.)
test("his fingers and thumb lie on the man, none of them in him", () => {
	let n = 0;
	let held = 0;
	for (const side of [1, -1] as const) {
		const root = { x: 0.1, y: -side * 0.75, z: 4.9 };
		for (let turn = 0; turn < 6; turn++) {
			for (const up of [0.2, 0.5, 0.8]) {
				const T = man(1.9, 0, turn);
				const on = handOnHim(
					root,
					0,
					{ x: 0, y: 0, z: 0 },
					side,
					T,
					body,
					up,
					0,
					1,
				);
				if (!on || on.w < 0.99) {
					continue;
				}
				const { fingers: a, palm: f, skin } = on;
				const s = {
					f: a.s * f.u - a.u * f.s,
					s: a.u * f.f - a.f * f.u,
					u: a.f * f.s - a.s * f.f,
				};
				const deepest = (kept: boolean) => {
					const out: Posed[] = [];
					poseFingers(
						{ h: on.at, a, f, s },
						side === 1,
						body.H,
						{
							grip: "ball",
							...(kept
								? {
										skin: (x: number, y: number, z: number) => {
											skinOf(skin!, x, y, z);
											return true;
										},
									}
								: {}),
						},
						out,
						0,
					);
					let most = 0;
					for (const { fr } of out) {
						// (Along each bone, from its joint.)
						const p = [0.06, 0.12].map(
							(l) =>
								[
									fr.h.f + fr.a.f * l,
									fr.h.s + fr.a.s * l,
									fr.h.u + fr.a.u * l,
								] as const,
						);
						for (const [x, y, z] of p) {
							skinOf(skin!, x, y, z);
							const off =
								(x - SKIN.f) * SKIN.nf +
								(y - SKIN.s) * SKIN.ns +
								(z - SKIN.u) * SKIN.nu;
							most = Math.max(most, -off);
						}
					}
					return most;
				};
				n += 1;
				held = Math.max(held, deepest(false));
				expect(deepest(true)).toBeLessThan(0.06);
			}
		}
	}
	expect(n).toBeGreaterThan(20);
	// (Curled as they would be round a ball, they would have been.)
	expect(held).toBeGreaterThan(0.1);
});

test("the man's own arm in the way: his hand on top of it, down off it past it", () => {
	const root = { x: 0.1, y: 0.75, z: 4.9 };
	const T = man(1.9, 0, 0);
	const at = { x: 0, y: 0, z: 0 };
	const on = handOnHim(root, 0, at, -1, T, body, 0.6, 0, 1)!;
	// (His arm hung down him under the hand, then further and further round.)
	const over = (y: number) =>
		overHim(
			root,
			0,
			-1,
			T,
			body,
			0.6,
			0,
			rodsOf(
				[
					[
						{ x: on.at.f, y, z: 4.9 },
						{ x: on.at.f, y, z: 3.8 },
						{ x: on.at.f, y, z: 2.9 },
					],
				],
				1,
			),
		);
	const mid = -(on.at.s + on.fingers.s * body.handR * 1.1);
	expect(over(mid)).toBeGreaterThan(0.12);
	expect(over(mid + 2)).toBe(0);
	let was = over(mid);
	for (let y = mid; y < mid + 2; y += 0.01) {
		const now = over(y);
		expect(Math.abs(now - was)).toBeLessThan(0.03);
		was = now;
	}
});

test("a man right up on him: his hand no lower than his elbow, his fingers up", () => {
	for (const side of [1, -1] as const) {
		const root = { x: 0.1, y: -side * 0.75, z: 4.9 };
		for (const far of [1.1, 1.3, 1.5]) {
			const on = handOnHim(
				root,
				0,
				{ x: 0, y: 0, z: 0 },
				side,
				man(far, 0, 0),
				body,
				0.1,
				0,
				1,
			)!;
			expect(root.z - on.at.u).toBeLessThan(body.upper);
			expect(on.fingers.u).toBeGreaterThan(0.2);
		}
	}
});
