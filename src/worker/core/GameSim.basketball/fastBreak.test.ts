import { assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "./realGameForTests.ts";

// FROM THE BALL WON TO THE SHOT (see LIVE in shotChoice.ts): seconds off a steal
// sooner than off a defensive rebound, sooner than off a basket, as in the
// NBA - and a quick one at the rim or from three.

const GAMES = 30;

describe("how soon the shot goes up", () => {
	const after: Record<string, { sec: number; type: string }[]> = {
		drb: [],
		stl: [],
		make: [],
	};

	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			const { events } = await simRealGame(seed);
			let won: { how: string; clock: number; t: number } | undefined;
			for (const e of events) {
				if (e.type === "stat" || typeof e.clock !== "number") {
					continue;
				}
				// (Not the last of a period, run by the horn.)
				if (/^fga/.test(e.type)) {
					if (won?.t === e.t && won!.clock > 45) {
						after[won!.how]!.push({
							sec: won!.clock - e.clock,
							type: e.type,
						});
					}
					won = undefined;
				} else if (e.type === "drb" || (e.type === "stl" && !e.outOfBounds)) {
					won = { how: e.type, clock: e.clock, t: e.t };
				} else if (/^(fg[A-Z]|tp)/.test(e.type)) {
					won = { how: "make", clock: e.clock, t: 1 - e.t };
				} else {
					won = undefined;
				}
			}
		}
	}, 60_000);

	const median = (how: string) => {
		const secs = after[how]!.map((s) => s.sec).sort((a, b) => a - b);
		return secs[Math.floor(secs.length / 2)]!;
	};

	test("off a steal, a rebound, a basket", () => {
		assert.isAbove(after.stl!.length, 200);
		assert.approximately(median("stl"), 5.4, 1);
		assert.approximately(median("drb"), 9.4, 1);
		assert.approximately(median("make"), 15.8, 1);
	});

	test("on the break, at the rim or from three", () => {
		const quick = [...after.drb!, ...after.stl!].filter((s) => s.sec <= 6);
		const share = (type: string) =>
			quick.filter((s) => s.type === type).length / quick.length;
		assert.isAbove(share("fgaAtRim") + share("fgaTp"), 0.65);
		assert.isBelow(share("fgaMidRange"), 0.15);
	});
});
