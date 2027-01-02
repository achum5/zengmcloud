import { assert, describe, test } from "vitest";
import { type Bounced, topAt } from "./bounces.ts";
import { TOPS } from "./dribbleFilm.ts";

describe("where his hand has it at the top of a bounce", () => {
	const usual: Bounced = { left: false, over: false, gap: 0.7, high: 3.7 };

	test("each of them a place a man's hand can be", () => {
		assert.strictEqual(TOPS.length % 7, 0);
		assert.isAbove(TOPS.length / 7, 200);
		for (let i = 0; i < TOPS.length; i += 7) {
			assert.isBelow(Math.hypot(TOPS[i]!, TOPS[i + 1]!), 30);
			assert(TOPS[i + 2]! > 25 && TOPS[i + 2]! < 60);
		}
	});

	test("to the side of the hand it is in, the one hand's the other's over again", () => {
		for (let seed = 1; seed < 40; seed++) {
			const r = topAt(usual, 0, 5, 0, seed);
			const l = topAt({ ...usual, left: true }, 0, 5, 0, seed);
			assert.closeTo(r.dx, l.dx, 1e-9);
			assert.closeTo(r.dy, -l.dy, 1e-9);
			// (Turned round, the same off the way he faces.)
			const t = topAt(usual, Math.PI / 2, 0, 5, seed);
			assert.closeTo(t.dx, -r.dy, 1e-9);
			assert.closeTo(t.dy, r.dx, 1e-9);
		}
	});

	test("on the run out ahead of him, not the same every time", () => {
		const mean = (v: number) => {
			let sum = 0;
			const all = new Set<number>();
			for (let seed = 1; seed <= 200; seed++) {
				const { dx } = topAt(usual, 0, v, 0, seed * 7919);
				sum += dx / 200;
				all.add(dx);
			}
			assert.isAbove(all.size, 3);
			return sum;
		};
		assert.isAbove(mean(14), mean(0) + 0.2);
	});

	test("where he is to have it, off his man, as real men had it there", () => {
		const mean = (off: { x: number; y: number } | undefined, face = 0) => {
			let x = 0;
			let y = 0;
			for (let seed = 1; seed <= 200; seed++) {
				const { dx, dy } = topAt(
					{ ...usual, off },
					face,
					10 * Math.cos(face),
					10 * Math.sin(face),
					seed * 7919,
				);
				x += dx / 200;
				y += dy / 200;
			}
			return { x, y };
		};
		const back = mean({ x: 0.1, y: -1.8 });
		const out = mean({ x: 1.4, y: -1.2 });
		assert.isBelow(back.x, 0.5);
		assert.isAbove(out.x, 1);
		assert.isBelow(back.y, out.y);
		// (As the floor has it, whichever way he faces.)
		const turned = mean({ x: 1.8, y: 0.1 }, Math.PI / 2);
		assert.closeTo(turned.x, -back.y, 1e-9);
		assert.closeTo(turned.y, back.x, 1e-9);
	});
});
