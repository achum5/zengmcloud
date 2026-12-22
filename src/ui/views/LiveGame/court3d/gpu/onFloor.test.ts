import { assert, describe, test } from "vitest";
import { bowlMatrix } from "../bowlData.ts";
import { MAIN_RIG, makeCamera } from "../camera.ts";
import { onFloor } from "./onFloor.ts";

describe("a sheet laid on the floor", () => {
	test("as near as the floor is, wherever on the picture; nearer than it, what stands on it", () => {
		for (const upright of [true, false]) {
			const cam = makeCamera({ x: 40, y: 25, width: 50 }, 800, 450, {
				...MAIN_RIG,
				upright,
			});
			const m = bowlMatrix(cam);
			const quad = onFloor(m)!;
			const see = (x: number, y: number, z: number) => {
				const at = (r: number) =>
					m[r]! * x + m[r + 4]! * y + m[r + 8]! * z + m[r + 12]!;
				return [at(0) / at(3), at(1) / at(3), at(2) / at(3)] as const;
			};
			// (Its depth there, from its corners': lower left, lower right,
			// upper right, upper left.)
			const [ll, lr, , ul] = [0, 1, 2, 3].map((i) => quad[i * 5 + 2]!);
			const depthAt = (x: number, y: number) =>
				ll! + ((lr! - ll!) * (x + 1)) / 2 + ((ul! - ll!) * (y + 1)) / 2;
			for (const [x, y] of [
				[47, 25],
				[10, 45],
				[60, 3],
			] as const) {
				const floor = see(x, y, 0);
				assert.closeTo(floor[2], depthAt(floor[0], floor[1]), 1e-4);
				const head = see(x, y, 5);
				assert.isBelow(head[2], depthAt(head[0], head[1]));
			}
		}
	});
});
