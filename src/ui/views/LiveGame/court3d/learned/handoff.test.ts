// A handoff called is the next pass (handoff.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { HAND_AT, HAND_FT, handAt } from "./handoff.ts";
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

test("an NBA handoff has the two of them at arm's length, wherever they were", () => {
	expect(HAND_AT.length).toBe(4);
	const rim = [5.25, 25] as const;
	for (const tenths of [3, 10, 20, 60]) {
		for (const far of [6, 15, 30]) {
			for (let q = 0; q < 1; q += 1 / 24) {
				const [x, y, px, py] = handAt(tenths, q, [30, 25], [30, 25 + far], rim);
				expect(Math.hypot(x - px, y - py)).toBeLessThan(HAND_FT + 0.1);
				// (The other way up the floor, the same thing in a mirror.)
				const m = handAt(tenths, q, [30, 25], [30, 25 - far], rim);
				expect(m[0]).toBeCloseTo(x);
				expect(m[1]).toBeCloseTo(50 - y);
			}
		}
	}
});

test("a handoff called is handed over, and no other pass is", () => {
	// (Of the handoffs called, those where his next pass went to that man from
	// within an arm's length; and of all other passes, those that did.)
	// (Over many seeds: an arm's length off by chance is 7 in 100 passes.)
	const run = (handoffs: number) => {
		let called = 0;
		let done = 0;
		let passes = 0;
		let near = 0;
		// (More of them than the league calls: there are few cases here.)
		const actOdds = [0, 0.5, 1.5, 0, 0, 0, 0, 0];
		const nets = {
			...N,
			settings: { ...N.settings, handoffs, actOdds },
		};
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 60; seed++) {
				const g = playLearned(nets, c.start, c.result, q * 37 + seed);
				let from = -1;
				let left = 0;
				for (const [f, { holder }] of g.frames.entries()) {
					if (holder < 0) {
						continue;
					}
					if (from >= 0 && holder !== from) {
						const at = g.frames[f]!.xy;
						const d = Math.hypot(
							at[2 * holder]! - at[2 * from]!,
							at[2 * holder + 1]! - at[2 * from + 1]!,
						);
						const mine = g.actions.some(
							(a) =>
								a.ty === 2 &&
								a.men[0] === from &&
								a.men[1] === holder &&
								Math.abs(a.t * 10 - left) < 12,
						);
						if (mine) {
							done += d < HAND_FT + 1 ? 1 : 0;
						} else {
							passes++;
							near += d < HAND_FT ? 1 : 0;
						}
					}
					from = holder;
					left = f;
				}
				called += g.actions.filter((a) => a.ty === 2).length;
			}
		}
		return { done: done / called, near: near / passes, called };
	};
	const [before, now] = [run(0), run(1)];
	expect(now.done).toBeGreaterThan(before.done + 0.15);
	expect(now.near).toBeLessThan(0.7 * before.near);
}, 600_000);
