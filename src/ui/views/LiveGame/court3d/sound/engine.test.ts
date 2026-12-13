import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "../camera.ts";
import { compile } from "../testGame.ts";
import { crowdOf, HOME, levelAt } from "./crowd.ts";
import { placeOf } from "./engine.ts";

describe("game sound: where it is heard from", () => {
	// (The broadcast camera on the middle of the floor, 60 feet across.)
	const cam = makeCamera({ x: 47, y: 25, width: 60 }, 1280, 720, MAIN_RIG);
	const at = (x: number, y = 25, z = 0) =>
		placeOf(cam, x, y, z, { gain: 0, pan: 0, echo: 0 });

	test("off to the side of the picture it is on", () => {
		assert.isBelow(at(20).pan, -0.3);
		assert.isAbove(at(74).pan, 0.3);
		assert.approximately(at(47).pan, 0, 0.05);
		// (Off the edge of the picture: no further over than all the way.)
		assert.isAtMost(at(94).pan, 0.75);
	});

	test("fainter, and more of the building's echo, the further off", () => {
		const near = at(47, 45);
		const mid = at(47, 25);
		const far = at(47, 2);
		assert.isAbove(near.gain, mid.gain);
		assert.isAbove(mid.gain, far.gain);
		assert.isBelow(near.echo, far.echo + 1e-9);
		assert.approximately(mid.gain, 1, 0.15);
	});

	test("in close on the play, the floor louder", () => {
		const close = makeCamera({ x: 47, y: 25, width: 25 }, 1280, 720, MAIN_RIG);
		const g = placeOf(close, 47, 25, 0, { gain: 0, pan: 0, echo: 0 }).gain;
		assert.isAbove(g, at(47).gain);
	});

	test("the building's own speakers: from everywhere", () => {
		const p = placeOf(cam, undefined, undefined, undefined, {
			gain: 0,
			pan: 1,
			echo: 0,
		});
		assert.strictEqual(p.pan, 0);
		assert.strictEqual(p.gain, 1);
		assert.isAbove(p.echo, 0.2);
	});
});

describe("game sound: the crowd at the line", () => {
	const { tl } = compile("sound", 140);
	const night = { playoffs: false, full: 1 };
	const lines = crowdOf(tl).lines;

	test("hushed for its own shooter, loud for the road team's", () => {
		assert.isAbove(lines.length, 2);
		let hushed = 0;
		let loud = 0;
		for (const l of lines) {
			const mid = (l.a + l.b) / 2;
			const before = levelAt(tl, l.a - 2500, night);
			const there = levelAt(tl, mid, night);
			if (l.home) {
				hushed += there < 0.3 ? 1 : 0;
			} else {
				loud += there > Math.min(before, 0.45) ? 1 : 0;
			}
		}
		const home = lines.filter((l) => l.home).length;
		const road = lines.length - home;
		assert.isAtLeast(hushed, Math.ceil(home * 0.8));
		assert.isAtLeast(loud, Math.ceil(road * 0.8));
		assert.isTrue(lines.every((l) => l.b > l.a));
		assert.isDefined(HOME);
	});
});
