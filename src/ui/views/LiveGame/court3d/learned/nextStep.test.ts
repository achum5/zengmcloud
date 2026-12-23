// The man with the ball goes step by step as NBA men did (nextStep.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { type HandlerStep, likeliestStep, stepTo } from "./nextStep.ts";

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

// (Going across and in, ft/s, over each of his last four 0.2 s.)
const him = (...went: [number, number][]): HandlerStep => ({
	went,
	r: 26,
	far: 4,
	mate: 20,
	left: 2,
	shoots: false,
});

test("a man who brakes across his man comes back the other way", () => {
	// (8 ft/s across, braked to 2: on his way back, not to a stop.)
	const cut = likeliestStep(him([2, 0], [6, 0], [8, 0], [8, 0]));
	expect(cut.across).toBeLessThan(0);
	// (Slowing as gently, he goes on.)
	expect(
		likeliestStep(him([6, 0], [7, 0], [8, 0], [8, 0])).across,
	).toBeGreaterThan(3);
	// (To his left as to his right.)
	const other = likeliestStep(him([-2, 0], [-6, 0], [-8, 0], [-8, 0]));
	expect(other.across).toBeCloseTo(-cut.across, 6);
	expect(other.pace).toBeCloseTo(cut.pace, 6);
});

test("a man at a stand mostly stays there; his draw says how far", () => {
	const still = him([0.3, 0], [0.3, 0.2], [0.2, 0], [0.4, 0]);
	const far = [0.02, 0.1, 0.3, 0.5, 0.7, 0.9, 0.98].map((u) =>
		Math.hypot(...stepTo(still, u, 0.5)),
	);
	expect(far[3]).toBeLessThan(1);
	for (const [k, d] of far.slice(1).entries()) {
		expect(d).toBeGreaterThanOrEqual(far[k]!);
	}
	// (And one going hard hardly turns, whatever his draw.)
	const hard = him([0, 13], [0, 13], [0, 12.5], [0, 12]);
	for (const v of [0.04, 0.5, 0.96]) {
		const [across, into] = stepTo(hard, 0.5, v);
		expect(Math.abs(Math.atan2(across, into))).toBeLessThan(0.5);
	}
});

test("with it a while yet he stays out; about to shoot it he goes in", () => {
	const jog = him([0, 3], [0, 3], [0, 3], [0, 3]);
	const into = (p: Partial<HandlerStep>) =>
		likeliestStep({ ...jog, ...p }).into;
	for (const shoots of [false, true]) {
		for (const r of [14, 20, 26]) {
			expect(into({ r, shoots, left: 6 })).toBeLessThan(
				into({ r, shoots, left: 1.4 }),
			);
		}
	}
	expect(into({ r: 22, left: 1.7, shoots: true })).toBeGreaterThan(
		into({ r: 22, left: 1.7 }),
	);
	// (No jump between one row and the next, nor past the last.)
	expect(into({ left: 3.499 })).toBeCloseTo(into({ left: 3.501 }), 1);
	expect(into({ left: 60 })).toBeCloseTo(into({ left: 8 }), 6);
});

test("bringing it up he walks it steadily, by the rim he does not", () => {
	const jog = him([0, 4], [0, 4], [0, 4], [0, 4]);
	const strays = (r: number) => {
		const p = { ...jog, r };
		const likely = likeliestStep(p).into;
		let sum = 0;
		for (let u = 0.05; u < 1; u += 0.1) {
			for (let v = 0.05; v < 1; v += 0.1) {
				sum += Math.abs(stepTo(p, u, v)[1] - likely);
			}
		}
		return sum;
	};
	expect(strays(39)).toBeLessThan(0.7 * strays(24));
	expect(strays(30)).toBeLessThan(strays(24));
});

test("played, he cuts hard one way and back the other", () => {
	// (Across the way to the rim at 3 ft/s and more one way, and within 0.6 s
	// back the other: times a minute with it.)
	const cuts = (stepW?: number) => {
		const nets = { ...N, settings: { ...N.settings, stepW } };
		let n = 0;
		let tenths = 0;
		for (const { start, result } of cases) {
			// (Enough of them: over 6 the count swings by a quarter.)
			for (let seed = 1; seed <= 18; seed++) {
				const { frames } = playLearned(nets, start, result, seed);
				let last = -9;
				for (let f = 5; f < frames.length - 3; f++) {
					const m = frames[f]!.holder;
					if (
						m < 0 ||
						frames[f - 5]!.holder !== m ||
						frames[f + 3]!.holder !== m
					) {
						continue;
					}
					tenths++;
					const at = (k: number) => [
						frames[k]!.xy[2 * m]!,
						frames[k]!.xy[2 * m + 1]!,
					];
					const [x, y] = at(f) as [number, number];
					const r = Math.max(1, Math.hypot(5.25 - x, 25 - y));
					const across = (k: number) => {
						const [a, b] = at(k) as [number, number];
						const [c, d] = at(k - 2) as [number, number];
						return (5 * ((b - d) * (5.25 - x) - (a - c) * (25 - y))) / r;
					};
					if (
						f - last > 6 &&
						across(f - 3) * across(f + 3) < 0 &&
						Math.min(Math.abs(across(f - 3)), Math.abs(across(f + 3))) >= 3
					) {
						n++;
						last = f;
					}
				}
			}
		}
		expect(tenths).toBeGreaterThan(2000);
		return (n * 600) / tenths;
	};
	const now = cuts();
	const without = cuts(0);
	console.log(
		`hard cuts a minute ${now.toFixed(1)}, without ${without.toFixed(1)}`,
	);
	expect(now).toBeGreaterThan(1.3 * without);
}, 120_000);
