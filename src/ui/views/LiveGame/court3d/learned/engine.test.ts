// The engine as the game runs it, on real held-out starts (where the ten were
// as the half-court part began, and what the possession came to).
import { beforeAll, describe, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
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

describe("learned engine", () => {
	test("plays to the sim's result, on the floor, at human paces", () => {
		const miss: number[] = [];
		let ended = 0;
		for (const [q, c] of cases.entries()) {
			const g = playLearned(N, c.start, c.result, q + 1);
			expect(g.frames.length).toBe(Math.round(c.result.t * 10) + 1);
			if (g.endHolder === c.result.shooter) {
				ended++;
				miss.push(g.shotMiss);
			}
			for (const [f, fr] of g.frames.entries()) {
				for (let m = 0; m < 10; m++) {
					const x = fr.xy[2 * m]!;
					const y = fr.xy[2 * m + 1]!;
					expect(x).toBeGreaterThan(-1.5);
					expect(y).toBeGreaterThan(-1.5);
					expect(y).toBeLessThan(51.5);
					if (f > 0) {
						const p = g.frames[f - 1]!.xy;
						// (Nobody covers more than 3.2 ft in a tenth: 32 ft/s.)
						expect(Math.hypot(x - p[2 * m]!, y - p[2 * m + 1]!)).toBeLessThan(
							3.2,
						);
					}
				}
			}
		}
		expect(ended).toBeGreaterThanOrEqual(cases.length - 1);
		miss.sort((a, b) => a - b);
		expect(miss[Math.floor(miss.length / 2)]).toBeLessThan(1.5);
	});
	test("the same seed plays the same possession", () => {
		const c = cases[0]!;
		const a = playLearned(N, c.start, c.result, 7);
		const b = playLearned(N, c.start, c.result, 7);
		expect(Array.from(a.frames.at(-1)!.xy)).toEqual(
			Array.from(b.frames.at(-1)!.xy),
		);
	});
});
