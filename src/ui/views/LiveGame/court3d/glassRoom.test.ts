import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W, rimX } from "./geometry.ts";
import { GLASS_ROOM, glassRoomFor, roomOnGlass } from "./glassRoom.ts";

type Pt = { x: number; y: number };
type Way = (t: number) => Pt;

const H = { x: rimX(0), y: COURT_H / 2 };
const out = H.x > COURT_W / 2 ? -1 : 1;
const R = 5000;
// (Straight there, over a second and a half.)
const goes =
	(from: Pt, to: Pt): Way =>
	(t) => {
		const u = Math.min(1, Math.max(0, (t - R) / 1500));
		return { x: from.x + (to.x - from.x) * u, y: from.y + (to.y - from.y) * u };
	};
const apart = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
const spot = { x: H.x + out * 5, y: H.y };
const times = Array.from({ length: 80 }, (_, i) => R - 200 + i * 50);

describe("3D game: defenders give each other room on the glass, as NBA men do", () => {
	test("two sent to one spot end up side by side, from where each was", () => {
		const men = [
			goes({ x: spot.x + out * 8, y: H.y - 8 }, spot),
			goes({ x: spot.x + out * 8, y: H.y + 8 }, spot),
		];
		const [a, b] = roomOnGlass(men, [], R) as [Way, Way];
		assert.deepEqual(a(R), men[0]!(R));
		assert.deepEqual(b(R - 100), men[1]!(R - 100));
		assert.closeTo(apart(a(R + 2000), b(R + 2000)), GLASS_ROOM[0], 0.05);
		// (Each on the side he came from; and eased over, no faster than a man
		// goes.)
		assert.isBelow(a(R + 2000).y, b(R + 2000).y);
		for (const t of times) {
			assert.isBelow(apart(a(t), a(t + 50)) / 0.05, 14, `${t}`);
		}
	});

	test("off a man whose way is settled, all of it his", () => {
		const man = goes({ x: spot.x + out * 8, y: H.y - 8 }, spot);
		const [a] = roomOnGlass([man], [() => spot], R) as [Way];
		assert.closeTo(apart(a(R + 2000), spot), GLASS_ROOM[0], 0.05);
	});

	test("well apart already, each goes his own way; never nearer than by himself", () => {
		const men = [
			goes({ x: spot.x + out * 8, y: H.y - 12 }, { x: spot.x, y: H.y - 10 }),
			goes({ x: spot.x + out * 8, y: H.y + 12 }, { x: spot.x, y: H.y + 10 }),
		];
		for (const [i, way] of roomOnGlass(men, [], R).entries()) {
			for (const t of times) {
				assert.deepEqual(way(t), men[i]!(t));
			}
		}
		for (let d = 0; d < 12; d += 0.1) {
			assert.isAtLeast(glassRoomFor(d), d);
			assert.isAtLeast(glassRoomFor(d + 0.1), glassRoomFor(d));
		}
	});

	test("nobody over a line for it", () => {
		const corner = { x: H.x + out, y: 1.2 };
		const men = [0, 1, 2].map((i) =>
			goes({ x: H.x + out * (8 + i), y: 4 }, corner),
		);
		for (const way of roomOnGlass(men, [], R)) {
			for (const t of times) {
				assert.isAtLeast(way(t).y, 0.8);
			}
		}
	});
});
