import { assert, describe, test } from "vitest";
import {
	ANALYST_PID,
	HOST_PID,
	micsAt,
	onAirSpots,
	talkingAt,
	THEIR_CAMERA_PID,
} from "./broadcasters.ts";
import { crewAt, crewFor } from "./crew.ts";
import { evalPlayer } from "./evaluate.ts";
import { stageWarmup, WARMUP_MS } from "./pregame.ts";
import { fakeGame, gidOf } from "./testGame.ts";

describe("the two on the air before the game", () => {
	test("one talks at a time, the other listening, each getting a turn", () => {
		const who = new Set<number>();
		for (let t = 0; t < WARMUP_MS; t += 100) {
			const turn = talkingAt(t).who;
			who.add(turn);
			assert.strictEqual(micsAt(turn, t).anim, "mic");
			assert.strictEqual(micsAt(turn === 0 ? 1 : 0, t).anim, "micLow");
		}
		assert.strictEqual(who.size, 2);
	});

	test("nobody warms up where they stand, nor right in front of their camera", () => {
		const spots = onAirSpots();
		for (const seed of ["air-a", "air-b", "air-c"]) {
			const { players } = fakeGame(seed, 30);
			const warm = stageWarmup(players, gidOf(seed));
			for (const part of warm.parts) {
				for (const [pid] of part.tracks) {
					for (let t = 0; t < WARMUP_MS; t += 500) {
						const st = evalPlayer(part, pid, t);
						for (const at of [spots.host, spots.analyst, spots.cameraman]) {
							assert.isAbove(Math.hypot(st.x - at.x, st.y - at.y), 3, seed);
						}
					}
				}
			}
		}
	});

	test("out there through the warm-ups, turned to their camera, a microphone each", () => {
		const { players } = fakeGame("air-d", 30);
		const { tl } = stageWarmup(players, gidOf("air-d"));
		const crew = crewFor(gidOf("air-d"), undefined, undefined);
		const { lens } = onAirSpots();
		const { states } = crewAt(tl, 3000, crew);
		for (const pid of [HOST_PID, ANALYST_PID]) {
			const st = states.find((s) => s.pid === pid)!;
			assert.isTrue(st.shown);
			const to = Math.atan2(lens.y - st.y, lens.x - st.x);
			assert.isAbove(Math.cos(st.yaw - to), 0.9);
			assert.isTrue(crew.find((m) => m.pid === pid)!.dress.outfit?.mic);
		}
		assert.isDefined(states.find((s) => s.pid === THEIR_CAMERA_PID));
	});
});
