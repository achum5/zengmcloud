// Men settle: no harder starts and stops than NBA ones' (steady.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { roundWith } from "./steady.ts";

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

// How often a man is well off where going on as he was would have him, 0.4 s on.
const hard = (set: Partial<Nets["settings"]>, offense: boolean) => {
	const nets = { ...N, settings: { ...N.settings, ...set } };
	let far = 0;
	let n = 0;
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= 8; seed++) {
			const F = playLearned(nets, c.start, c.result, q * 37 + seed).frames;
			for (let f = 8; f + 4 < F.length; f += 2) {
				for (const [i, man] of c.start.men.entries()) {
					if (!!man.off !== offense || F[f]!.holder === i) {
						continue;
					}
					const at = (d: number, k: number) => F[f + d]!.xy[i * 2 + k]!;
					const x = at(4, 0) - 3 * at(0, 0) + 2 * at(-2, 0);
					const y = at(4, 1) - 3 * at(0, 1) + 2 * at(-2, 1);
					far += Math.hypot(x, y) > 1.5 ? 1 : 0;
					n += 1;
				}
			}
		}
	}
	return far / n;
};

test("defenders set off and stop as hard as NBA ones, not over and over", () => {
	// (By the moves alone: his own next step - guardStep.ts, helpStep.ts - has
	// him steadier by itself.)
	const alone = { guardW: 0, helpStepW: 0 };
	const before = hard({ ...alone, steadyW: [0, 0] }, false);
	const now = hard(alone, false);
	expect(now).toBeLessThan(before * 0.85);
}, 300_000);

test("so do mates off the ball, asked for what they can do", () => {
	const before = hard({ asCan: 0, toCatchW: 0, steadyW: [8, 8, 0, 0] }, true);
	const now = hard({}, true);
	expect(now).toBeLessThan(before * 0.85);
}, 300_000);

test("a man running round a bend is held to the bend, not to the straight line out of it", () => {
	const way = (deg: number, pace: number): [number, number] => [
		(pace / 10) * Math.cos((deg * Math.PI) / 180),
		(pace / 10) * Math.sin((deg * Math.PI) / 180),
	];
	const round = (from: number, to: number, pace: number) => {
		const [x, y] = roundWith(
			...way(to, pace),
			...way(from, pace),
			...way(to, pace),
			1,
		);
		expect(Math.hypot(x, y)).toBeCloseTo(pace / 10, 6);
		return (Math.atan2(y, x) * 180) / Math.PI - to;
	};
	// On round the way he was turning, either way, more so the faster he goes.
	expect(round(0, 20, 14)).toBeGreaterThan(15);
	expect(round(0, -20, 14)).toBeLessThan(-15);
	expect(round(0, 20, 6)).toBeLessThan(0.6 * round(0, 20, 14));
	expect(round(0, 20, 6)).toBeGreaterThan(5);
	// Straight on, straight on; and turned right about, as he now goes.
	expect(round(30, 30, 14)).toBeCloseTo(0, 6);
	expect(round(0, 120, 9)).toBeCloseTo(0, 6);
});

test("mates run round corners, not only up to them and back", () => {
	// Runs turned a right angle or more inside 1.2 s, never under 6 ft/s.
	const bends = (set: Partial<Nets["settings"]>) => {
		const nets = { ...N, settings: { ...N.settings, ...set } };
		let n = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 24; seed++) {
				const F = playLearned(nets, c.start, c.result, q * 37 + seed).frames;
				for (const [i, man] of c.start.men.entries()) {
					if (!man.off) {
						continue;
					}
					const way = (f: number) => [
						(F[f + 1]!.xy[2 * i]! - F[f - 1]!.xy[2 * i]!) * 5,
						(F[f + 1]!.xy[2 * i + 1]! - F[f - 1]!.xy[2 * i + 1]!) * 5,
					];
					for (let f = 1; f + 13 < F.length; f++) {
						const [ax, ay] = way(f) as [number, number];
						let least = Math.hypot(ax, ay);
						for (let d = 1; d <= 12 && least >= 6; d++) {
							const [bx, by] = way(f + d) as [number, number];
							least = Math.min(least, Math.hypot(bx, by));
							if (least >= 6 && ax * bx + ay * by < 0) {
								n++;
								f += d;
								break;
							}
						}
					}
				}
			}
		}
		return n;
	};
	const straight = { steadyArc: [0, 0, 0, 0], steadyRun: [0, 0, 3.5, 6] };
	// (123 to 88: over 8 seeds, 37 to 41, chance had it.)
	expect(bends({})).toBeGreaterThan(1.2 * bends(straight));
}, 300_000);
