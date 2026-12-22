import { assert, describe, test } from "vitest";
import { type Lamps, LIT_FACE, LIT_FLOATS, litBy } from "./lamps.ts";
import { KEY_LEFT, KEY_TOWARD, keyWay } from "./meshOcclude.ts";
import { LIGHTS } from "./skin.ts";
import { lampsIn, PRESS_LAMPS } from "./teamDay/roomLamps.ts";

// The camera in front of him (up the floor), level.
const TOWARD = [0, 1, 0] as const;
const RIGHT = [1, 0, 0] as const;
const HERE = { x: 0, y: 0, z: 6 };
const lit = (
	lamps: Lamps | undefined,
	at = HERE,
	toward: readonly [number, number, number] = TOWARD,
	right: readonly [number, number, number] = RIGHT,
) => litBy(lamps, at, toward, right, new Float32Array(LIT_FLOATS));
const DARK = {
	front: [0, 0, 0],
	roof: [0, 0, 0],
	floor: [0, 0, 0],
} as const;
const near = (a: number, b: number, off = 1e-4) => {
	assert(Math.abs(a - b) < off, `${a} is not ${b}`);
};

describe("lamps", () => {
	test("in a game, the building's lights as they were", () => {
		const out = lit(undefined);
		const l = Math.hypot(1, KEY_TOWARD, KEY_LEFT);
		near(out[0]!, 1 / l);
		near(out[1]!, KEY_TOWARD / l);
		near(out[2]!, -KEY_LEFT / l);
		for (let c = 0; c < 3; c++) {
			near(out[4 + c]!, LIGHTS.over[c]! * LIGHTS.gain);
			near(out[16 + c]!, LIGHTS.front[c]! * LIGHTS.gain);
			near(out[20 + c]!, LIGHTS.roof[c]! * LIGHTS.gain);
			near(out[24 + c]!, LIGHTS.floor[c]! * LIGHTS.gain);
		}
		near(out[LIT_FACE]!, 1);
	});

	test("the way it gives is the way to the lamp, whichever way he is seen", () => {
		const lamps = {
			...DARK,
			lamps: [{ at: [-6, 5, 10] as const, color: [1, 1, 1] as const }],
		};
		const l = Math.hypot(6, 5, 4);
		// (The second pair not quite square on to one another, as at the side
		// of a picture.)
		for (const [toward, right] of [
			[TOWARD, RIGHT],
			[
				[0.3, 0.95, 0.2],
				[1, 0, 0],
			],
		] as const) {
			const out = lit(lamps, HERE, toward, right);
			const way = keyWay(toward, right, [0, 0, 1], [0, 0, 0], out);
			near(way[0]!, -6 / l, 1e-3);
			near(way[1]!, 5 / l, 1e-3);
			near(way[2]!, 4 / l, 1e-3);
		}
	});

	test("a lamp behind him is his back light, one in front his key", () => {
		const behind = lit({
			...DARK,
			lamps: [{ way: [0, -1, 1], color: [1, 1, 1] }],
		});
		near(behind[4]!, 0);
		near(behind[12]!, 1);
		assert(behind[9]! < 0);
		const front = lit({
			...DARK,
			lamps: [{ way: [0, 1, 1], color: [1, 1, 1] }],
		});
		near(front[4]!, 1);
		near(front[12]!, 0);
	});

	test("nearer a line of windows, more of its light", () => {
		const lamps = {
			...DARK,
			lamps: [
				{
					at: [-20, 5, 4] as const,
					to: [20, 5, 4] as const,
					color: [1, 1, 1] as const,
					reach: 2,
				},
			],
		};
		const by = lit(lamps, { x: 7, y: 2, z: 4 });
		const off = lit(lamps, { x: -12, y: -4, z: 4 });
		assert(by[4]! > off[4]! * 2);
		// (Straight across from it, wherever along it he is.)
		near(by[1]!, 1, 1e-3);
		near(off[1]!, 1, 1e-3);
	});

	test("a press conference is lit from in front of him, to one side", () => {
		const out = lit(PRESS_LAMPS, { x: 0, y: -10.4, z: 5 });
		const [up, toward, side] = out;
		// (30 - 40 degrees up, 40 - 60 round to the camera's left.)
		const rise = (Math.asin(up!) * 180) / Math.PI;
		const round = (Math.atan2(-side!, toward!) * 180) / Math.PI;
		assert(rise > 20 && rise < 45, `${rise} up`);
		assert(round > 35 && round < 65, `${round} round`);
		// (About as light on his face as the building has it.)
		assert(out[LIT_FACE]! > 0.8 && out[LIT_FACE]! < 1.2, `${out[LIT_FACE]}`);
	});

	test("nobody in any room is in the dark, or burnt out", () => {
		for (const scene of [
			"podium",
			"plane",
			"bus",
			"hotel",
			"locker",
			"visitors",
			"oldLocker",
			"gym",
			"roadGym",
			"training",
			"warRoom",
		] as const) {
			for (const night of [false, true]) {
				const lamps = lampsIn(scene, night)!;
				const x = scene === "plane" || scene === "bus" ? 20 : 4;
				const y = scene === "podium" ? -9.6 : 2;
				for (const [toward, right] of [
					[TOWARD, RIGHT],
					[
						[0, -1, 0],
						[-1, 0, 0],
					],
					[
						[1, 0, 0],
						[0, -1, 0],
					],
				] as const) {
					if (scene === "podium" && toward !== TOWARD) {
						continue;
					}
					const face = lit(lamps, { x, y, z: 5 }, toward, right)[LIT_FACE]!;
					assert(face > 0.4 && face < 1.6, `${scene}: ${face}`);
				}
			}
		}
	});
});
