// Each man told one way at a time (oneWay.ts): fewer run out and straight
// back.
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { goingOn, holdFor, leftOf } from "./oneWay.ts";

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
	expect(goingOn(-1)).toBe(0);
	expect(goingOn(12)).toBe(goingOn(5));
	for (const u of [0, 0.5, 0.999]) {
		expect(holdFor(1, u)).toBeGreaterThan(holdFor(15, u));
	}
});

test("fewer men run one way and straight back", () => {
	// (Two runs over 6 ft/s, 6 and 5 ft long, 0.8 s or less between them, 150
	// degrees or more apart, by anybody.)
	const turns = (oneWay: number) => {
		let count = 0;
		const nets = { ...N, settings: { ...N.settings, oneWay } };
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 6; seed++) {
				const { frames } = playLearned(nets, c.start, c.result, q * 37 + seed);
				for (let m = 0; m < 10; m++) {
					const at = (f: number) => [
						frames[f]!.xy[2 * m]!,
						frames[f]!.xy[2 * m + 1]!,
					];
					const runs: [number, number][] = [];
					for (let f = 1; f < frames.length; f++) {
						const [x, y] = at(f);
						const [px, py] = at(f - 1);
						if (Math.hypot(x! - px!, y! - py!) > 0.6) {
							if (runs.at(-1)?.[1] === f - 1) {
								runs.at(-1)![1] = f;
							} else {
								runs.push([f - 1, f]);
							}
						}
					}
					for (let k = 1; k < runs.length; k++) {
						const way = ([a, b]: [number, number]) => {
							const [x, y] = at(b);
							const [px, py] = at(a);
							return [x! - px!, y! - py!];
						};
						const [ax, ay] = way(runs[k - 1]!);
						const [bx, by] = way(runs[k]!);
						const a = Math.hypot(ax!, ay!);
						const b = Math.hypot(bx!, by!);
						if (
							runs[k]![0] - runs[k - 1]![1] <= 8 &&
							a >= 6 &&
							b >= 5 &&
							ax! * bx! + ay! * by! <= Math.cos((150 * Math.PI) / 180) * a * b
						) {
							count++;
						}
					}
				}
			}
		}
		return count;
	};
	const before = turns(0);
	const now = turns(1);
	expect(now).toBeLessThan(0.9 * before);
}, 240_000);
