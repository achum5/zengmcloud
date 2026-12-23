import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W } from "./geometry.ts";
import { offGlass, ontoWay } from "./offGlass.ts";

const rim = { x: 5.25, y: 25 };

describe("3D game: down with the board, on the move", () => {
	// Four even draws to the man, the same every run.
	const draws = (n: number): [number, number, number, number] => [
		(n * 0.618) % 1,
		(n * 0.414) % 1,
		(n * 0.732) % 1,
		(n * 0.236) % 1,
	];

	test("he goes on as he was going, with no jump, and never over a line", () => {
		for (let n = 0; n < 400; n++) {
			const a = n * 0.7;
			const p = {
				x: 3 + ((n * 3.7) % 25),
				y: 3 + ((n * 5.3) % (COURT_H - 6)),
			};
			const v = { x: Math.cos(a) * 7, y: Math.sin(a) * 7 };
			const foes = [{ x: p.x + 2, y: p.y + 1 }];
			const way = offGlass(p, v, 1000, 1200, foes, rim, draws(n));
			assert.deepStrictEqual(way.at(1000), p);
			let was = p;
			let vWas: { x: number; y: number } | undefined;
			for (let t = 1020; t <= 5000; t += 20) {
				const at = way.at(t);
				assert.isAtLeast(at.x, 0);
				assert.isAtMost(at.x, COURT_W);
				assert.isAtLeast(at.y, 0);
				assert.isAtMost(at.y, COURT_H);
				const vNow = { x: (at.x - was.x) / 0.02, y: (at.y - was.y) / 0.02 };
				assert.isAtMost(Math.hypot(vNow.x, vNow.y), 13);
				if (vWas) {
					// (No turn of it sharper than a man can make: 50 ft/s2.)
					assert.isAtMost(
						Math.hypot(vNow.x - vWas.x, vNow.y - vWas.y),
						1,
						`man ${n} at ${t}`,
					);
				}
				was = at;
				vWas = vNow;
			}
		}
	});

	test("still going half a second on, out from under the man on him, and stood by the end", () => {
		const p = { x: 10, y: 20 };
		const v = { x: 0, y: 5 };
		const none: [number, number, number, number] = [1, 0, 1, 0];
		const pace = (way: ReturnType<typeof offGlass>, t: number) => {
			const a = way.at(t - 10);
			const b = way.at(t + 10);
			return Math.hypot(b.x - a.x, b.y - a.y) / 0.02;
		};
		const alone = offGlass(p, v, 0, 200, [], rim, none);
		// (As much of it as his pivot foot leaves him.)
		assert.isAbove(pace(alone, 600), 2);
		assert.isBelow(pace(alone, 6000), 0.2);
		const guarded = offGlass(p, v, 0, 200, [{ x: 8, y: 21 }], rim, none);
		assert.isAbove(guarded.at(1000).x, alone.at(1000).x + 0.3);
	});

	test("onto the way he is to go: from where he is and as he is going, all of it given back", () => {
		const way = ontoWay({ x: 6, y: -3 }, { x: 4, y: 1 }, 500, 1500);
		assert.deepStrictEqual(way(500), { x: 6, y: -3 });
		assert.closeTo((way(501).x - way(500).x) * 1000, 4, 0.1);
		assert.closeTo(way(2000).x, 0, 1e-9);
		assert.closeTo(way(9000).y, 0, 1e-9);
	});
});
