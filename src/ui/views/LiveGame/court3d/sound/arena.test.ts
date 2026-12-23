import { assert, describe, test } from "vitest";
import { compile } from "../testGame.ts";
import { arenaSoundOf } from "./arena.ts";
import { lifeAt } from "./mics.ts";
import { musicAt } from "./music.ts";
import { Order } from "./order.ts";

const NAMES = [
	"TD Garden",
	"Ball Arena",
	"Madison Square Garden",
	"Gila Center",
];

describe("game sound: each arena its own", () => {
	test("the same building always the same, two never alike", () => {
		const horns = NAMES.map((n) => arenaSoundOf(n).horn);
		assert.strictEqual(new Set(horns).size, NAMES.length);
		for (const name of NAMES) {
			const a = arenaSoundOf(name);
			assert.strictEqual(arenaSoundOf(name), a);
			const own = a.own("musicOffense", 8)!;
			assert.isAtLeast(own.length, 3);
			assert.strictEqual(new Set(own).size, own.length);
			assert.isTrue(own.every((k) => k >= 0 && k < 8));
			// (The crowd and the floor: all of them, everywhere.)
			assert.isUndefined(a.own("bed0", 18));
		}
		const crates = NAMES.map((n) => arenaSoundOf(n).own("musicOffense", 8));
		assert.isAbove(new Set(crates.map(String)).size, 1);
	});

	test("one puts more on under play than another", () => {
		const { tl } = compile("sound", 140);
		const share = (name: string) => {
			let on = 0;
			for (let t = 0; t < tl.end; t += 250) {
				const m = musicAt(tl, t, "system", arenaSoundOf(name));
				on += m.musicOffense > 0 || m.musicDefense > 0 ? 1 : 0;
			}
			return on;
		};
		const byMost = Array.from({ length: 30 }, (_, k) => `Arena ${k}`).sort(
			(p, q) => arenaSoundOf(p).offense - arenaSoundOf(q).offense,
		);
		assert.isBelow(share(byMost[0]!), share(byMost.at(-1)!));
	}, 60_000);
});

describe("game sound: the order recordings come in", () => {
	test("none again too soon, all of them heard, no two games alike", () => {
		const run = (seed: number) => {
			const o = new Order([0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 1, seed);
			return Array.from({ length: 200 }, () => {
				const k = o.get();
				o.on();
				return k;
			});
		};
		const a = run(1);
		assert.strictEqual(new Set(a).size, 10);
		for (let k = 1; k < a.length; k++) {
			assert.notInclude(a.slice(Math.max(0, k - 5), k), a[k]);
		}
		assert.notDeepEqual(run(2), a);
		assert.deepEqual(run(1), a);
	});

	test("with only one, or two at once: still one to play", () => {
		for (const [n, ahead] of [
			[1, 1],
			[2, 2],
			[3, 2],
		] as const) {
			const o = new Order(
				Array.from({ length: n }, (_, k) => k),
				ahead,
				5,
			);
			for (let k = 0; k < 10; k++) {
				o.on(ahead);
				assert.strictEqual(new Set(o.next()).size, ahead);
				assert.isTrue(o.next().every((j) => j >= 0 && j < n));
			}
		}
	});
});

describe("game sound: the ten of them, as the microphones hear them", () => {
	test("louder with everybody round a basket than out by the middle", () => {
		const { tl } = compile("sound", 60);
		let least = Infinity;
		let most = 0;
		for (let t = 0; t < tl.end; t += 200) {
			const v = lifeAt(tl, t);
			assert.isTrue(v > 0.5 && v < 2);
			least = Math.min(least, v);
			most = Math.max(most, v);
		}
		assert.isAbove(most / least, 1.6);
	}, 60_000);
});
