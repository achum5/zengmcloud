import { assert, describe, test } from "vitest";
import { RIBBON_SCORE_FT } from "./arena.ts";
import { bowlMatrix, bowlProject, parseBowl } from "./bowlData.ts";
import { outOfSight, scoreCorners } from "./bowlGl.ts";
import {
	MAIN_RIG,
	makeCamera,
	project,
	REPLAY_RIG,
	type Rig,
	type Shot,
} from "./camera.ts";

describe("the bowl's camera", () => {
	test("puts the floor where the game does, upright or not", () => {
		for (const rig of [MAIN_RIG, REPLAY_RIG]) {
			for (const [w, h] of [
				[536, 302],
				[561, 422],
			] as const) {
				const cam = makeCamera({ x: 30, width: 70, y: 22 }, w, h, rig);
				const m = bowlMatrix(cam);
				const flat = bowlMatrix({ ...cam, upright: false });
				for (const p of [
					{ x: -13, y: -12, z: 0 },
					{ x: 107, y: 62, z: 0 },
					{ x: 47, y: 25, z: 0 },
					{ x: -13, y: 40, z: 0 },
				]) {
					const want = project(cam, p);
					for (const mm of [m, flat]) {
						const got = bowlProject(mm, cam, p);
						assert.closeTo(got.x, want.x, 1e-3);
						assert.closeTo(got.y, want.y, 1e-3);
						assert.closeTo(got.depth, want.depth, 1e-3);
					}
				}
				// (Up off the floor, as the camera has it.)
				const up = { x: 20, y: -30, z: 25 };
				const got = bowlProject(m, cam, up);
				assert.closeTo(got.x, project(cam, up).x, 1e-3);
				assert.closeTo(got.y, project(cam, up).y, 1e-3);
			}
		}
	});
});

describe("the score on the ribbon", () => {
	test("out of sight of the game's camera, in sight of the looks round the building", async () => {
		// (The bowl as bowl.py exports it.)
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		const buf: Uint8Array = fs.readFileSync("public/img/arena/bowl.bin");
		const bowl = parseBowl(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		const corners = scoreCorners(bowl, RIBBON_SCORE_FT);
		const sight = (shot: Shot, rig: Rig) => {
			const cam = makeCamera(shot, 753, 566, rig);
			return !outOfSight(bowlMatrix({ ...cam, upright: false }), corners);
		};
		for (const x of [20, 47, 74]) {
			assert.isFalse(sight({ x, width: 46, y: 24 }, MAIN_RIG));
		}
		// (As scene.ts arenaAim has them: the whole arena from up high, and
		// low in the seats looking up.)
		assert.isTrue(sight({ x: 47, width: 158, y: -27 }, MAIN_RIG));
		assert.isTrue(
			sight(
				{ x: 47, width: 90, y: -14, z: 16 },
				{ back: 60, high: 22, slide: 0.5, upright: false },
			),
		);
	});
});
