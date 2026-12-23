// The man with the ball changes pace as NBA men did (changePace.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { changeTo, type HandlerPace, likeliestPace } from "./changePace.ts";
import { type Nets, parseNets } from "./nets.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

const him = (o: Partial<HandlerPace>): HandlerPace => ({
	pace: 7,
	was: 7,
	into: 0,
	r: 26,
	far: 5,
	ahead: 4,
	off: 1,
	mate: 20,
	closing: 0,
	since: -1,
	till: 0,
	screener: 0,
	...o,
});

test("a man quickening goes on quickening, one slowing on slowing", () => {
	for (const pace of [4, 7, 10, 13]) {
		const on = likeliestPace(him({ pace, was: pace }));
		expect(likeliestPace(him({ pace, was: pace - 2 }))).toBeGreaterThan(
			on + 0.5,
		);
		expect(likeliestPace(him({ pace, was: pace + 2 }))).toBeLessThan(on - 0.5);
	}
	// (As NBA men did: 4.3 ft/s on average slowing from 5-8, 13.6 quickening
	// at 11 and more.)
	expect(likeliestPace(him({ pace: 6.4, was: 8.2 }))).toBeCloseTo(4.3, 0);
	expect(likeliestPace(him({ pace: 13, was: 11.5, into: 9 }))).toBeCloseTo(
		13.6,
		0,
	);
});

test("he quickens to a screen coming, and his draw says how much", () => {
	const alone = likeliestPace(him({}));
	expect(likeliestPace(him({ till: 6, screener: 9, mate: 6 }))).toBeGreaterThan(
		alone + 0.5,
	);
	for (const v of [0.5, 3, 8, 13, 20]) {
		let was = -1;
		for (const u of [0, 0.1, 0.3, 0.5, 0.7, 0.9, 1]) {
			const to = changeTo(v, u);
			expect(to).toBeGreaterThanOrEqual(was);
			was = to;
		}
	}
});

test("played, a brake or a burst is seen through", () => {
	// (Of the tenths he goes 5 ft/s or more and has just changed his pace by
	// 1 to 3 ft/s in 0.2 s: how much more the same way over the next 0.2 s.)
	const seenThrough = (changeW?: number) => {
		const nets = { ...N, settings: { ...N.settings, changeW } };
		let sum = 0;
		let n = 0;
		for (const { start, result } of cases) {
			for (let seed = 1; seed <= 6; seed++) {
				const { frames } = playLearned(nets, start, result, seed);
				const pace = (f: number, m: number) =>
					5 *
					Math.hypot(
						frames[f]!.xy[2 * m]! - frames[f - 2]!.xy[2 * m]!,
						frames[f]!.xy[2 * m + 1]! - frames[f - 2]!.xy[2 * m + 1]!,
					);
				for (let f = 4; f < frames.length - 2; f++) {
					const m = frames[f]!.holder;
					if (
						m < 0 ||
						frames[f - 4]!.holder !== m ||
						frames[f + 2]!.holder !== m
					) {
						continue;
					}
					const now = pace(f, m);
					const by = now - pace(f - 2, m);
					if (now > 5 && Math.abs(by) > 1 && Math.abs(by) < 3) {
						sum += Math.sign(by) * (pace(f + 2, m) - now);
						n++;
					}
				}
			}
		}
		expect(n).toBeGreaterThan(200);
		return sum / n;
	};
	const now = seenThrough();
	const without = seenThrough(0);
	console.log(
		`seen through ${now.toFixed(2)} ft/s, without ${without.toFixed(2)}`,
	);
	expect(now).toBeGreaterThan(without);
	// (NBA men 1.3.)
	expect(now).toBeGreaterThan(1);
}, 120_000);
