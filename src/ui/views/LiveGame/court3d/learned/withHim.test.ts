// Defenders off the ball go along with their men as NBA ones do (withHim.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { WITH_GAP, WITH_OUT, WITH_SIDE, withHim } from "./withHim.ts";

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

test("the way his man is off and he is not, less the farther apart they are", () => {
	expect(WITH_OUT.length).toBe(WITH_GAP.length);
	expect(WITH_SIDE.length).toBe(WITH_GAP.length);
	// (Going as he goes, or nowhere near him: nothing to it.)
	expect(withHim(2, 0, 1, 1, 1, 1)).toEqual([0, 0]);
	expect(withHim(WITH_GAP.at(-1)!, 0, 1, 1, 0, 0)).toEqual([0, 0]);
	// (Across him, whichever way round the two stand.)
	expect(withHim(2, 0, 0, 1, 0, 0)[1]).toBeCloseTo(WITH_SIDE[1]!);
	expect(withHim(0, 2, -1, 0, 0, 0)[0]).toBeCloseTo(-WITH_SIDE[1]!);
	expect(withHim(2, 0, 1, 0, 0, 0)[0]).toBeCloseTo(WITH_OUT[1]!);
	expect(withHim(6, 0, 0, 1, 0, 0)[1]).toBeLessThan(
		withHim(3, 0, 0, 1, 0, 0)[1],
	);
});

test("up on his man inside, he stays on him", () => {
	// (Of the men inside with their own man within 2.5 ft, off the ball: how
	// many still have him there 0.4 s on.)
	const stay = (more: Partial<Nets["settings"]>) => {
		const nets = { ...N, settings: { ...N.settings, ...more } };
		let on = 0;
		let n = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 24; seed++) {
				const { frames } = playLearned(nets, c.start, c.result, q * 37 + seed);
				const apart = (f: number, a: number, b: number) => {
					const { xy } = frames[f]!;
					return Math.hypot(
						xy[a * 2]! - xy[b * 2]!,
						xy[a * 2 + 1]! - xy[b * 2 + 1]!,
					);
				};
				for (let f = 10; f < frames.length - 4; f += 2) {
					const { xy, mu, holder } = frames[f]!;
					for (const [i, man] of c.start.men.entries()) {
						const own = mu[i]!;
						if (man.off || own < 0 || own === holder || holder < 0) {
							continue;
						}
						if (Math.hypot(xy[own * 2]! - 5.25, xy[own * 2 + 1]! - 25) > 16) {
							continue;
						}
						if (apart(f, i, own) < 2.5) {
							n += 1;
							on += apart(f + 4, i, own) < 2.5 ? 1 : 0;
						}
					}
				}
			}
		}
		return on / n;
	};
	const none = WITH_GAP.map(() => 0);
	// (By the moves alone: his own next step, helpStep.ts, has its own say.)
	const moves = { guardW: 0, helpStepW: 0 };
	const now = stay(moves);
	const without = stay({ ...moves, withHim: [none, none] });
	// (0.68 and 0.55; NBA 0.71. 0.70 and 0.67 with men stood in the lane as
	// long as they liked, the easiest to stay on: see rules.ts THREE SECONDS. With 36 draws of each
	// 0.63, and 0.61 since mates go in behind drives; with helpStep.ts and
	// guardStep.ts, as games are played, 0.59 and 0.60. 12 draws ran 0.61 to
	// 0.65 of the same engine.)
	expect(now).toBeGreaterThan(0.57);
	expect(now).toBeGreaterThan(without + 0.06);
}, 240_000);
