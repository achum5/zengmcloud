import { assert, describe, test } from "vitest";
import {
	AXES,
	pictureOf,
	stillKept,
	placeFor,
	type Taken,
	picturesFor,
	UPS,
	WAYS,
	wayOf,
} from "./peoplePictures.ts";

const axis = (w: number, k: number) =>
	Array.from(AXES.subarray(w * 9 + k * 3, w * 9 + k * 3 + 3));
const dot = (a: number[], b: number[]) =>
	a.reduce((n, v, i) => n + v * b[i]!, 0);

describe("the people courtside as pictures of themselves", () => {
	test("each way he is taken from is the one he is seen from there, and the nearest", () => {
		for (let w = 0; w < WAYS; w++) {
			const [x, y, z] = axis(w, 2);
			assert.strictEqual(wayOf(x!, y!, z!), w);
			for (const [a, b] of [
				[0, 0],
				[1, 1],
				[2, 2],
				[0, 1],
				[0, 2],
				[1, 2],
			] as const) {
				assert.closeTo(dot(axis(w, a), axis(w, b)), a === b ? 1 : 0, 1e-6);
			}
		}
		// Anywhere the cameras are: never far round from him, never far over.
		for (let a = 0; a < 360; a += 7) {
			for (let e = -15; e <= 60; e += 5) {
				const c = Math.cos((e * Math.PI) / 180);
				const to = [
					c * Math.cos((a * Math.PI) / 180),
					c * Math.sin((a * Math.PI) / 180),
					Math.sin((e * Math.PI) / 180),
				];
				const w = wayOf(to[0]!, to[1]!, to[2]!);
				const off =
					(Math.acos(Math.min(1, dot(axis(w, 2), to))) * 180) / Math.PI;
				assert.isBelow(off, 16, `${a} round, ${e} up`);
			}
		}
		assert.isAtMost(wayOf(0, 0, 1) % UPS.length, UPS.length - 1);
	});

	const kept = () => {
		const no = () => undefined;
		const gl = new Proxy({}, { get: () => no }) as WebGL2RenderingContext;
		return picturesFor(
			gl,
			{ models: [], bodies: 12, own: [] } as unknown as Taken,
			10,
			"",
			0.1,
		);
	};
	test("asked for once, and none till it is taken", () => {
		const p = kept();
		assert.strictEqual(pictureOf(p, 0, 0, 0, true, 10), -1);
		assert.strictEqual(pictureOf(p, 0, 0, 0, true, 10), -1);
		assert.strictEqual(pictureOf(p, 12, 0, 0, false, 10), -1);
		assert.strictEqual(p.asks.length, 2);
	});

	test("kept from frame to frame while it is there, and never another's in its place", () => {
		const p = kept();
		p.frame = 1;
		pictureOf(p, 0, 3, 5, true, 10);
		const [ask] = p.asks;
		const slot = placeFor(p, ask!);
		p.frame += 5;
		assert.isTrue(stillKept(p, slot, ask!.key));
		// (Looked at now, and so not let go of for another.)
		assert.strictEqual(p.last[slot], p.frame);
		assert.isFalse(stillKept(p, slot, ask!.key + 4));
		p.keys[slot] = -1;
		p.at.delete(ask!.key);
		assert.isFalse(stillKept(p, slot, ask!.key));
	});

	test("each in a place of its own, those in sight never let go of for another", () => {
		const p = kept();
		// (As it comes to any order: the same one every time.)
		let seed = 7;
		const any = (n: number) => {
			seed = (seed * 48271) % 2147483647;
			return seed % n;
		};
		let none = 0;
		for (p.frame = 1; p.frame < 400; p.frame++) {
			const inSight = new Map<number, number>();
			for (let i = 0; i < 90; i++) {
				const model = any(28);
				const px = any(3) === 0 ? 40 : 10;
				const pose = any(model < 12 ? 23 : 1);
				const slot = pictureOf(p, model, pose, any(WAYS), true, px);
				if (slot >= 0) {
					inSight.set(slot, p.keys[slot]!);
				}
			}
			for (const ask of p.asks.slice(0, 16)) {
				none += placeFor(p, ask) < 0 ? 1 : 0;
			}
			p.asks = [];
			p.asked.clear();
			for (const [slot, key] of inSight) {
				assert.strictEqual(p.keys[slot], key);
			}
			// (Four places each a big one's, one a small one's, and none both.)
			const whose = new Set<number>();
			for (const [key, slot] of p.at) {
				assert.strictEqual(p.keys[slot], key);
				const big = (key & 2) !== 0;
				for (const i of big ? [0, 1, 16, 17] : [0]) {
					assert.isFalse(whose.has(slot + i));
					whose.add(slot + i);
					assert.strictEqual(p.first[slot + i], slot);
				}
			}
		}
		assert.isBelow(none, 400 * 16);
	});
});
