import { assert, describe, test } from "vitest";
import { compile } from "../testGame.ts";
import { HOME, crowdOf, possAt } from "./crowd.ts";
import { MUSIC_KINDS, musicAt } from "./music.ts";

describe("game sound: the building's music", () => {
	const { tl } = compile("sound", 140);
	const samples: { t: number; m: ReturnType<typeof musicAt> }[] = [];
	for (let t = 0; t < tl.end; t += 250) {
		samples.push({ t, m: musicAt(tl, t) });
	}

	test("never out of bounds, one kind at a time", () => {
		for (const { m } of samples) {
			let on = 0;
			for (const k of MUSIC_KINDS) {
				assert.isAtLeast(m[k], 0);
				assert.isAtMost(m[k], 1);
				if (m[k] > 0.05) {
					on++;
				}
			}
			assert.isAtMost(on, 1);
		}
	});

	test("in play each side's own beat, under some of its possessions", () => {
		let road = 0;
		let home = 0;
		for (const { t, m } of samples) {
			if (m.musicDefense > 0) {
				assert.notStrictEqual(possAt(tl, t), HOME);
				road++;
			}
			if (m.musicOffense > 0) {
				assert.strictEqual(possAt(tl, t), HOME);
				home++;
			}
		}
		assert.isAbove(road, 20);
		assert.isAbove(home, 20);
		// (Not wall to wall: about a third of a broadcast's play.)
		assert.isBelow((road + home) / samples.length, 0.45);
	});

	test("cut as the shot goes up", () => {
		let cut = 0;
		for (const f of crowdOf(tl).flights) {
			const m = musicAt(tl, f.t0 + 350);
			assert.strictEqual(m.musicOffense + m.musicDefense, 0);
			const before = musicAt(tl, f.t0 - 50);
			cut += before.musicOffense + before.musicDefense > 0 ? 1 : 0;
		}
		assert.isAbove(cut, 5);
	});

	test("up through a timeout", () => {
		const long = crowdOf(tl).breaks.filter(([a, b]) => b - a > 8000);
		assert.isAbove(long.length, 0);
		for (const [a, b] of long) {
			assert.isAbove(musicAt(tl, (a + b) / 2).musicBreak, 0.5);
		}
	});
});
