import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "../camera.ts";
import { compile } from "../testGame.ts";
import { crowdOf, HOME, levelAt } from "./crowd.ts";
import { bedMix, CROWD_SPAN } from "./engine.ts";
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
	const heard = (w: number[], loud: (number | undefined)[]) =>
		10 *
		Math.log10(
			w.reduce((a, x, j) => a + x * x * 10 ** ((loud[j] ?? -99) / 10), 0),
		);
	// The site's three, all cut as loud; a pack's four, each louder; one
	// missing.
	const site = [-20.3, -20.3, -20.3, undefined];
	const pack = [-30.9, -26.4, -21.9, -17.4];
	const some = [-30, undefined, -22, -17];

	test("evenly louder in dB as the level goes up, whatever the layers", () => {
		for (const loud of [site, pack, some]) {
			const quiet = heard(bedMix(0, loud), loud);
			const most = heard(bedMix(1, loud), loud);
			assert.approximately(most - quiet, CROWD_SPAN, 0.05);
			for (let k = 0; k <= 40; k++) {
				const level = k / 40;
				assert.approximately(
					heard(bedMix(level, loud), loud),
					quiet + level * (most - quiet),
					0.05,
				);
			}
		}
	});

	test("one layer at a time, but where one gives way to the next", () => {
		for (const loud of [site, pack, some]) {
			let two = 0;
			const used = new Set<number>();
			for (let k = 0; k <= 200; k++) {
				const on = bedMix(k / 200, loud).flatMap((x, j) => (x > 0 ? [j] : []));
				assert.isAtLeast(on.length, 1);
				assert.isAtMost(on.length, 2);
				two += on.length === 2 ? 1 : 0;
				for (const j of on) {
					used.add(j);
				}
			}
			assert.isBelow(two / 201, 0.35);
			assert.strictEqual(used.size, loud.filter((q) => q !== undefined).length);
		}
		assert.isAbove(bedMix(0, site)[0]!, 0);
		assert.isAbove(bedMix(1, site)[2]!, 0);
	});

	test("only one layer, or none", () => {
		const loud = [undefined, -25, undefined, undefined];
		assert.isAbove(bedMix(1, loud)[1]!, bedMix(0, loud)[1]!);
		assert.deepEqual(bedMix(0.5, [undefined, undefined]), [0, 0]);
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
