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
	FORM_MISS,
	FORM_WAY,
	formMiss,
	formWay,
	goingOn,
	holdFor,
	inLine,
	keyHold,
	keyMost,
	LINE_IN,
	leftOf,
	smoothOn,
	toCatch,
	toSpotUp,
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
	// keeps most of them from it either way. 60 goes at each case were too few
	// to tell the two apart.)
	const stopped = (oneWay: number) => {
		let count = 0;
		let all = 0;
		const nets = { ...N, settings: { ...N.settings, oneWay, goOnW: 0 } };
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 120; seed++) {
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

test("a man is laid near where he is going, the nearer the sooner it is", () => {
	for (const left of [0.5, 1, 1.6]) {
		for (const pace of [0, 2, 4, 7, 12]) {
			const worth = formMiss(FORM_MISS, left, 20, 25, pace, 0);
			const on = 20 + pace * Math.min(left, 1.2);
			for (const far of [6, 12, 25]) {
				expect(worth(on, 25 + far)).toBeLessThan(worth(on, 25));
			}
			// (As much either side of it.)
			expect(worth(on, 31)).toBeCloseTo(worth(on, 19));
		}
	}
	// (A man standing still 8 ft off: hardly in half a second, well in five.)
	const off = (left: number) => {
		const worth = formMiss(FORM_MISS, left, 20, 25, 0, 0);
		return worth(20, 25) - worth(20, 33);
	};
	expect(off(0.5)).toBeGreaterThan(off(1.6));
	expect(off(1.6)).toBeGreaterThan(off(5));
});

test("the sooner he is due the closer he is held to his way, with less to make up", () => {
	expect(keyHold(0.5)).toBeGreaterThan(keyHold(1.2));
	expect(keyHold(1.2)).toBeGreaterThan(keyHold(3));
	expect(keyMost(0.5)).toBeLessThan(1);
	expect(keyMost(1)).toBeLessThan(keyMost(2));
});

test("he eases in to his catch: there on time, not at a run", () => {
	// (20 ft off with 2 s left, going 6 ft/s.)
	let left = 20;
	let pace = 6;
	let most = 0;
	for (let T = 2; T > 0.05; T -= 0.4) {
		const [a, b] = toCatch(T);
		const go = left * a + pace * 0.4 * b;
		pace = go / 0.4;
		left -= go;
		most = Math.max(most, pace);
	}
	expect(Math.abs(left)).toBeLessThan(0.5);
	expect(pace).toBeLessThan(most);
	// (With long left he goes on as he is.)
	expect(toCatch(3)[1]).toBeGreaterThan(0.85);
	expect(toCatch(9)).toEqual(toCatch(3));
});

test("mates off the ball keep inside the lines", () => {
	expect(inLine(0)).toBe(2 * LINE_IN);
	expect(inLine(-3)).toBe(2 * LINE_IN);
	expect(inLine(9)).toBe(9);
	let all = 0;
	let over = 0;
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= 20; seed++) {
			const { frames } = playLearned(N, c.start, c.result, q * 37 + seed);
			for (const { holder, xy } of frames) {
				for (const [m, man] of c.start.men.entries()) {
					if (man.off && m !== holder) {
						const x = xy[2 * m]!;
						const y = xy[2 * m + 1]!;
						all++;
						over += x < 0 || y < 0 || y > 50 ? 1 : 0;
					}
				}
			}
		}
	}
	// (NBA men 0.3% of the time.)
	expect(over / all).toBeLessThan(0.01);
}, 600_000);

test("a man who is to shoot a three is off to it long before, and eases in", () => {
	// (A third less of his pace kept up at a run, 2 s from it, than to any catch.)
	expect(toSpotUp(2)[1]).toBeLessThan(toCatch(2)[1]);
	expect(toSpotUp(8)[0]).toBeGreaterThan(0);
	const off = (driftW: number, before: number) => {
		const M = { ...N, settings: { ...N.settings, driftW } };
		let feet = 0;
		let n = 0;
		for (const [q, c] of cases.entries()) {
			const { shooter, spot, kind, t } = c.result;
			if (kind !== "three" || c.start.holder === shooter || t < before + 2) {
				continue;
			}
			for (let seed = 1; seed <= 25; seed++) {
				const { frames } = playLearned(M, c.start, c.result, q * 37 + seed);
				const { xy } = frames.at(-1 - before * 10)!;
				feet += Math.hypot(
					xy[2 * shooter]! - spot[0]!,
					xy[2 * shooter + 1]! - spot[1]!,
				);
				n++;
			}
		}
		return feet / n;
	};
	// (NBA men 7.8 ft off it 2 s before, 12.7 at 4.)
	expect(off(8, 4)).toBeLessThan(off(0, 4) - 1.5);
	expect(off(8, 2)).toBeLessThan(off(0, 2) - 1);
}, 600_000);
