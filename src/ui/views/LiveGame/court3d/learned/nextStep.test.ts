// The man with the ball goes step by step as NBA men did (nextStep.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import {
	asHeCan,
	type HandlerStep,
	likeliestStep,
	stepTo,
} from "./nextStep.ts";
import { THROW_HAD, throwHadOf, throwHadRow } from "./throwFrom.ts";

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

test("he heads for where he lets it go, the harder the less time he has", () => {
	const jog = him([0, 3], [0, 3], [0, 3], [0, 3]);
	const step = (p: Partial<HandlerStep>) => likeliestStep({ ...jog, ...p });
	// (12 ft in, and to one side of him and the other.)
	for (const left of [0.7, 1.2, 2]) {
		const nowhere = step({ left });
		expect(step({ left, to: [0, 12] }).into).toBeGreaterThan(
			nowhere.into + 0.5,
		);
		expect(step({ left, to: [8, 0] }).across).toBeGreaterThan(0.5);
		expect(step({ left, to: [-8, 0] }).across).toBeLessThan(-0.5);
	}
	expect(step({ left: 1, to: [0, 12] }).into).toBeGreaterThan(
		step({ left: 3, to: [0, 12] }).into + 1,
	);
	// (Going in with a while to go yet and nowhere to be, he slows.)
	const run = him([0, 8], [0, 8], [0, 8], [0, 8]);
	expect(
		likeliestStep({ ...run, r: 18, left: 5, to: [0, 0] }).into,
	).toBeLessThan(7.5);
	// (No jump between one row and the next, nor past the last.)
	const to: [number, number] = [4, 10];
	expect(step({ to, left: 3.199 }).into).toBeCloseTo(
		step({ to, left: 3.201 }).into,
		1,
	);
	expect(step({ left: 60 }).into).toBeCloseTo(step({ left: 8 }).into, 6);
	// (He shoots it from there, he throws it from about there: no braking hard
	// for the inch of it at the last, all the same on his way.)
	const there = { left: 0.3, to: [0, 0] as [number, number] };
	const brake = (throws: boolean) =>
		run.went[0]![1] - likeliestStep({ ...run, ...there, throws }).into;
	expect(brake(true)).toBeLessThan(0.5 * brake(false));
	expect(step({ left: 2.5, to, throws: true }).into).toBeCloseTo(
		step({ left: 2.5, to }).into,
		6,
	);
});

test("no harder than a man can: a change of way over that, only so much of it", () => {
	// (As hard as NBA men do most of the time: all of it.)
	expect(asHeCan([0, 6], [2, 9])).toEqual([2, 9]);
	// (10 ft/s in 0.2 s, that none of them do: less than two thirds, the same
	// way.)
	const [across, into] = asHeCan([0, 10], [6, 2]);
	expect(Math.hypot(across, into - 10)).toBeGreaterThan(5);
	expect(Math.hypot(across, into - 10)).toBeLessThan(6.5);
	expect((into - 10) / across).toBeCloseTo(-8 / 6, 6);
});

test("keeping it out top with no screen for him, he throws it from up there", () => {
	// (Got 27 ft out: 12 ft from the rim over 27, by how long he has had it.)
	const deep = [0.5, 2, 4].map((held) => {
		const row = throwHadRow(27, held, THROW_HAD[0]!);
		return throwHadOf(row, 12) - throwHadOf(row, 27);
	});
	expect(deep[1]).toBeLessThan(deep[0]!);
	expect(deep[2]).toBeLessThan(deep[0]!);
	expect(deep.every(Number.isFinite)).toBe(true);
	// (No jump from one row to the next.)
	const near = (held: number) =>
		throwHadOf(throwHadRow(26, held, THROW_HAD[1]!), 15);
	expect(near(2.001)).toBeCloseTo(near(1.999), 1);
});

test("step after step he is there as he lets it go, and not before", () => {
	// (Out top, to throw it from 9 ft from the rim: NBA men threw from 13 ft
	// with .5 s left, and were 24 ft out with 2 s to go and 26 with 3.)
	const out: number[][] = [];
	for (let draw = 0; draw < 60; draw++) {
		let x = 0;
		let y = 27;
		const went: [number, number][] = Array.from({ length: 4 }, () => [0, 0]);
		const by: number[] = [];
		for (let left = 3.6; left > 0.3; left -= 0.2) {
			// (The rim straight up the floor from the start, at 0, 0.)
			const r = Math.hypot(x, y);
			by.push(r);
			const e = [-x / r, -y / r] as const;
			const inHis = ([vx, vy]: readonly [number, number]): [number, number] => [
				vy * e[0] - vx * e[1],
				vx * e[0] + vy * e[1],
			];
			const draws = [7, 13].map(
				(k) => ((draw + 0.5) * k * 0.618 + left * k) % 1,
			);
			const [a, b] = stepTo(
				{
					went: went.map(inHis),
					r,
					far: 4,
					mate: 20,
					left,
					to: inHis([-x, 9 - y]),
				},
				draws[0]!,
				draws[1]!,
			);
			const v: [number, number] = [b * e[0] - a * e[1], b * e[1] + a * e[0]];
			x += v[0] / 5;
			y += v[1] / 5;
			went.unshift(v);
			went.pop();
		}
		by.push(Math.hypot(x, y));
		out.push(by);
	}
	const mean = (k: number) =>
		out.reduce((sum, by) => sum + by.at(k)!, 0) / out.length;
	expect(mean(-1)).toBeLessThan(14);
	expect(mean(-10)).toBeGreaterThan(18);
	expect(mean(-15)).toBeGreaterThan(22);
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
	expect(strays(39)).toBeLessThan(0.75 * strays(24));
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
