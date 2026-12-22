// Each man told one way at a time (oneWay.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import {
	FORM_WAY,
	formWay,
	goingOn,
	holdFor,
	leftOf,
	smoothOn,
} from "./oneWay.ts";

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

test("the smoothest way to a place gets there, from any way he is going", () => {
	expect(leftOf(10, 4, -8, 3, 1.5, 1.5)).toBeCloseTo(0);
	// (Going there already, at the pace it takes: straight on.)
	expect(leftOf(15, 0, 10, 0, 1.5, 0.4)).toBeCloseTo(11);
	// (Going the other way: still farther from it than he was.)
	expect(leftOf(10, 0, -10, 0, 1.5, 0.4)).toBeGreaterThan(10);
	// (None of what is left made up yet, all of it by then.)
	expect(smoothOn(2, 0)).toBe(0);
	expect(smoothOn(2, 2)).toBe(1);
	expect(goingOn(-1)).toBe(0);
	expect(goingOn(12)).toBe(goingOn(5));
	for (const u of [0, 0.5, 0.999]) {
		expect(holdFor(1, u)).toBeGreaterThan(holdFor(15, u));
	}
});

test("fewer men on the run are brought to a stop or turned about", () => {
	// (Of the offense's tenths at 6 ft/s or more, those where 0.4 s on he is
	// going under 1 ft/s that way: what every run out and straight back begins
	// with, and there are enough of them here to count. Without goOn.ts, which
	// keeps most of them from it either way.)
	const stopped = (oneWay: number) => {
		let count = 0;
		let all = 0;
		const nets = { ...N, settings: { ...N.settings, oneWay, goOnW: 0 } };
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 60; seed++) {
				const { frames } = playLearned(nets, c.start, c.result, q * 37 + seed);
				const step = (f: number, k: number) =>
					frames[f]!.xy[k]! - frames[f - 1]!.xy[k]!;
				for (const [m, man] of c.start.men.entries()) {
					for (let f = 1; man.off && f + 4 < frames.length; f++) {
						const vx = step(f, 2 * m);
						const vy = step(f, 2 * m + 1);
						const v = Math.hypot(vx, vy);
						if (v >= 0.6) {
							all++;
							const on =
								(step(f + 4, 2 * m) * vx + step(f + 4, 2 * m + 1) * vy) / v;
							if (on < 0.1) {
								count++;
							}
						}
					}
				}
			}
		}
		return count / all;
	};
	const [before, now] = [stopped(0), stopped(1)];
	// (By little here: men kept where they can still turn to a catch or a shot
	// from - goOn.ts CATCH_TURN - are stopped less often either way.)
	expect(now).toBeLessThan(before);
}, 600_000);

test("a man on the move has his key laid on from the way he is going", () => {
	for (const left of [1.5, 3, 5]) {
		for (const pace of [4, 7, 12]) {
			const row = formWay(FORM_WAY, left, pace);
			// (Rather some way on than where he is, or back from there.)
			expect(row(8)).toBeGreaterThan(row(0));
			expect(row(8)).toBeGreaterThan(row(-8));
			// (Between its steps, and level past its ends.)
			expect(row(6)).toBeCloseTo((row(4) + row(8)) / 2);
			expect(row(60)).toBe(row(32));
			expect(row(-60)).toBe(row(-16));
		}
	}
});
