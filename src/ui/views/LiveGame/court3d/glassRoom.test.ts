import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W, rimX } from "./geometry.ts";
import type { GlassStops } from "./glass.ts";
import { GLASS_ROOM, glassRoomFor, roomOnGlass } from "./glassRoom.ts";

type Pt = { x: number; y: number };

const H = { x: rimX(0), y: COURT_H / 2 };
const out = H.x > COURT_W / 2 ? -1 : 1;
const ts = [0, 300, 600, 900, 1200, 1500];
// (Straight there, all the way by the last of them.)
const goes = (from: Pt, to: Pt): GlassStops => ({
	ts,
	at: ts.map((t) => ({
		x: from.x + ((to.x - from.x) * t) / 1500,
		y: from.y + ((to.y - from.y) * t) / 1500,
	})),
	V: { x: 0, y: 0 },
});
const apart = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
const spot = { x: H.x + out * 5, y: H.y };

describe("3D game: defenders give each other room on the glass, as NBA men do", () => {
	test("two sent to one spot end up side by side, from where each was", () => {
		const men = [
			goes({ x: spot.x + out * 8, y: H.y - 8 }, spot),
			goes({ x: spot.x + out * 8, y: H.y + 8 }, spot),
		];
		const [a, b] = roomOnGlass(men, []) as [GlassStops, GlassStops];
		assert.deepEqual(a.at[0], men[0]!.at[0]);
		assert.deepEqual(b.at[0], men[1]!.at[0]);
		assert.closeTo(apart(a.at.at(-1)!, b.at.at(-1)!), GLASS_ROOM[0], 0.05);
		// (Each on the side he came from.)
		assert.isBelow(a.at.at(-1)!.y, b.at.at(-1)!.y);
	});

	test("off a man whose way is settled, all of it his", () => {
		const man = goes({ x: spot.x + out * 8, y: H.y - 8 }, spot);
		const [a] = roomOnGlass([man], [() => spot]) as [GlassStops];
		assert.closeTo(apart(a.at.at(-1)!, spot), GLASS_ROOM[0], 0.05);
	});

	test("well apart already, each goes his own way; never nearer than by himself", () => {
		const men = [
			goes({ x: spot.x + out * 8, y: H.y - 12 }, { x: spot.x, y: H.y - 10 }),
			goes({ x: spot.x + out * 8, y: H.y + 12 }, { x: spot.x, y: H.y + 10 }),
		];
		for (const [i, m] of roomOnGlass(men, []).entries()) {
			assert.deepEqual(m.at, men[i]!.at);
		}
		for (let d = 0; d < 12; d += 0.1) {
			assert.isAtLeast(glassRoomFor(d), d);
			assert.isAtLeast(glassRoomFor(d + 0.1), glassRoomFor(d));
		}
	});
});
