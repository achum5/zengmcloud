import { assert, describe, test } from "vitest";
import { compileStepped } from "../testGame.ts";
import { HOME, crowdOf, possAt } from "./crowd.ts";
import { MUSIC_KINDS } from "./tunes.ts";
import { musicAt } from "./music.ts";

describe("game sound: the building's music", () => {
	const { tl } = compileStepped("sound", 140);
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
		// (Most of it, but not wall to wall.)
		assert.isAbove((road + home) / samples.length, 0.2);
		assert.isBelow((road + home) / samples.length, 0.7);
	});

	test("in again once a miss comes back to them", () => {
		const { flights } = crowdOf(tl);
		let again = 0;
		let kept = 0;
		for (const [k, f] of flights.entries()) {
			const next = flights[k + 1];
			if (f.made || f.free || next?.team !== f.team || next.free) {
				continue;
			}
			if (next.t0 - f.t1 < 5000) {
				continue;
			}
			kept++;
			const m = musicAt(tl, next.t0 - 100);
			again +=
				m.musicOffense + m.musicDefense + m.chantDefense + m.musicSting > 0
					? 1
					: 0;
		}
		assert.isTrue(kept === 0 || again > 0);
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

	test("a hit after a big one at home, gone before the other side shoots", () => {
		const big = tl.fx.filter(
			(f) => (f.kind === "roar" || f.kind === "block") && f.team === HOME,
		);
		let was = 0;
		let hits = 0;
		for (let t = 0; t < tl.end; t += 50) {
			const now = musicAt(tl, t).musicSting;
			if (now > 0 && was === 0) {
				hits++;
				assert.isTrue(big.some((f) => t - f.t > 200 && t - f.t < 800));
			}
			was = now;
		}
		assert.isAbove(hits, 0);
		assert.isBelow(hits, big.length + 1);
		for (const f of crowdOf(tl).flights) {
			assert.strictEqual(musicAt(tl, f.t0 + 1).musicSting, 0);
		}
	});

	test("M-V-P for the home side's best on a big night, nobody else", () => {
		// (The game's own, its home scoring all made one man's - or no one's
		// to speak of.)
		const line = tl.beats.findLast(
			(b) => b.type === "ft" && possAt(tl, b.actionStart) === HOME,
		)!;
		assert.isDefined(line);
		const star = crowdOf(tl).flights.find(
			(f) => f.free && f.t0 >= line.preStart && f.t0 <= line.end,
		)!.pid!;
		assert.isDefined(star);
		const chants = (pid: number, n: number) => {
			const game = {
				...tl,
				fx: [
					...Array.from({ length: n }, (_, k) => ({
						kind: "cheer" as const,
						t: k,
						team: HOME,
						pid,
					})),
					...tl.fx.filter((f) => f.kind !== "cheer"),
				],
			};
			let most = 0;
			for (let t = line.preStart; t < line.end; t += 100) {
				most = Math.max(most, musicAt(game, t).chantMvp);
			}
			return most;
		};
		assert.isAbove(chants(star, 14), 0.5);
		assert.strictEqual(chants(star, 3), 0);
		assert.strictEqual(chants(-5, 14), 0);
	});
});
