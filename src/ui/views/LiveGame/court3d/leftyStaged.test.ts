import { assert, describe, test } from "vitest";
import { compileCourt } from "./director.ts";
import { leftyByChance } from "./lefty.ts";
import { fakeGame } from "./testGame.ts";

// (Off his own hand whatever side of the rim he is on - see director.ts
// OWN_HAND.)
const OWN = new Set(["shoot", "setShot", "follow", "fade"]);

describe("a man's hand, picked", () => {
	test("he shoots with it", () => {
		const { events, players } = fakeGame("hands", 60);
		// Every man the other hand from his own by chance.
		const flipped = players.map((p) => ({
			...p,
			hand: leftyByChance(p.pid) ? ("R" as const) : ("L" as const),
		}));
		const hand = new Map(flipped.map((p) => [p.pid, p.hand]));
		const tl = compileCourt({ events, players: flipped, gid: 7 });
		const shots = { L: 0, R: 0 };
		for (const tr of tl.tracks.values()) {
			for (const a of tr.acts) {
				if (!OWN.has(a.anim)) {
					continue;
				}
				const off = a.mirror ? "L" : "R";
				assert.strictEqual(off, hand.get(tr.pid), `${a.anim} at ${a.t0}`);
				shots[off] += 1;
			}
		}
		assert.isAbove(shots.L, 20);
		assert.isAbove(shots.R, 2);
	}, 120_000);
});
