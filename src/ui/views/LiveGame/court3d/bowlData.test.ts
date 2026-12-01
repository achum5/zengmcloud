import { assert, describe, test } from "vitest";
import { RIBBON_SCORE_FT } from "./arena.ts";
import {
	BOWL_MATERIALS,
	type BowlMaterial,
	bowlMatrix,
	bowlProject,
	parseBowl,
} from "./bowlData.ts";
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

// The bowl as bowl.py exports it.
const load = async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/bowl.bin");
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("the suites", () => {
	test("lit from in them, every room as wide as a real one round the corners too", async () => {
		const bowl = await load();
		const of = (m: BowlMaterial) => BOWL_MATERIALS.indexOf(m);
		// (The light a point has, as the card draws it.)
		const light = (i: number) =>
			((bowl.lightMat[i * 4]! / 255) ** 2 +
				(bowl.lightMat[i * 4 + 1]! / 255) ** 2 +
				(bowl.lightMat[i * 4 + 2]! / 255) ** 2) *
			(bowl.brightest / 3);
		const sum = new Map<number, [number, number]>();
		const lamps: [number, number, number][] = [];
		for (let i = 0; i < bowl.points; i++) {
			const m = bowl.lightMat[i * 4 + 3]!;
			assert.isBelow(m, BOWL_MATERIALS.length);
			const [t, n] = sum.get(m) ?? [0, 0];
			sum.set(m, [t + light(i), n + 1]);
			if (m === of("suiteLight")) {
				lamps.push([
					bowl.pos[i * 3]! * bowl.unit,
					bowl.pos[i * 3 + 1]! * bowl.unit,
					bowl.pos[i * 3 + 2]! * bowl.unit,
				]);
			}
		}
		const mean = (m: BowlMaterial) => {
			const [t, n] = sum.get(of(m)) ?? [0, 0];
			return n ? t / n : 0;
		};
		// (Their floors, walls and counters lit by their own lights: before,
		// each was baked from behind, dark.)
		for (const m of [
			"suiteFloor",
			"suiteWall",
			"counter",
			"counterTop",
		] as const) {
			assert.isAbove(mean(m), 0.05, m);
		}
		// Each downlight has another a room's width away at most - none of
		// the corners' rooms ten times as wide as the rest.
		assert.isAbove(lamps.length, 500);
		let widest = 0;
		for (const a of lamps) {
			let near = Infinity;
			for (const b of lamps) {
				if (Math.abs(a[2] - b[2]) > 1) {
					continue;
				}
				const d = Math.hypot(a[0] - b[0], a[1] - b[1]);
				if (d > 1.5 && d < near) {
					near = d;
				}
			}
			widest = Math.max(widest, near);
		}
		assert.isBelow(widest, 9);
	});
});

describe("the score on the ribbon", () => {
	test("out of sight of the game's camera, in sight of the looks round the building", async () => {
		const bowl = await load();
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
