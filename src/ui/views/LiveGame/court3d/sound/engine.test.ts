import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "../camera.ts";
import { compile } from "../testGame.ts";
import { crowdOf, HOME, levelAt } from "./crowd.ts";
import { bedMix } from "./engine.ts";
import { placeOf, soleOf } from "./score.ts";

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

describe("game sound: the crowd as loud as its level", () => {
	// (How loud a mix of the layers is: dB of their weighted power.)
	const heard = (w: number[], loud: number[]) =>
		10 *
		Math.log10(w.reduce((a, x, j) => a + x * x * 10 ** (loud[j]! / 10), 0));
	// The site's layers as cut (uneven steps), and a pack's evenly apart.
	const site = [-30.3, -25.5, -22.6, -16.5];
	const pack = [-30.9, -26.4, -21.9, -17.4];

	test("evenly louder in dB as the level goes up, whatever the layers", () => {
		for (const loud of [site, pack]) {
			const span = loud.at(-1)! - loud[0]!;
			for (let k = 0; k <= 20; k++) {
				const level = k / 20;
				assert.approximately(
					heard(bedMix(level, loud), loud),
					loud[0]! + level * span,
					0.05,
				);
			}
		}
	});

	test("never more than the two layers either side of it", () => {
		for (let k = 0; k <= 20; k++) {
			const w = bedMix(k / 20, site);
			assert.isAtMost(w.filter((x) => x > 0).length, 2);
			assert.isTrue(w.every((x) => x >= 0 && x <= 1));
		}
		assert.deepEqual(bedMix(0, site), [1, 0, 0, 0]);
	});

	test("a pack's layers all as loud: the crowd still swells, in gain", () => {
		const flat = [-24, -24, -24, -24];
		const quiet = heard(bedMix(0, flat), flat);
		const loud = heard(bedMix(1, flat), flat);
		assert.isAbove(loud - quiet, 10);
	});

	test("a layer that didn't come: the others", () => {
		const w = bedMix(0.5, [-30, undefined, -22, -17] as (number | undefined)[]);
		assert.strictEqual(w[1], 0);
		assert.isAbove(w[0]! + w[2]! + w[3]!, 0);
	});
});

describe("game sound: a man's own sneakers", () => {
	test("the same pitch every time, the ten on the floor apart", () => {
		assert.strictEqual(soleOf(7), soleOf(7));
		const all = Array.from({ length: 30 }, (_, pid) => soleOf(pid));
		for (const r of all) {
			assert.isAtLeast(r, 2 ** -0.25);
			assert.isAtMost(r, 2 ** 0.25);
		}
		assert.isAbove(Math.max(...all) / Math.min(...all), 2 ** 0.3);
	});
});
