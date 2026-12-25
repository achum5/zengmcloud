// A man coming in at the rim is met, and closed in on as he goes up (meetRim.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { meetRimBy, UP_RIM_FROM, UP_RIM_SHOT, upRimBy } from "./meetRim.ts";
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
const RIM = [5.25, 25] as const;

test("a helper in his way comes out at him, one behind him trails, and a higher draw is farther off", () => {
	const helper = (rd: number, vc: number, u = 0.5) =>
		meetRimBy(7, vc, rd, 11, 9, false, u, 4);
	expect(helper(4, 8)).toBeLessThan(-2);
	expect(helper(15, -3)).toBeGreaterThan(helper(4, 8) + 2);
	for (let u = 0; u < 1; u += 0.1) {
		expect(helper(6, 4, u + 0.1)).toBeGreaterThanOrEqual(helper(6, 4, u));
	}
	// (Half as far in half the time.)
	expect(meetRimBy(7, 8, 4, 11, 9, false, 0.5, 2)).toBeCloseTo(
		helper(4, 8) / 2,
	);
});

test("as he goes up the ones far off come in, and the one on him stays", () => {
	const far = upRimBy(10, 16, 4, 10, 12, 9, false, 3, 8, 20, 0.5, 4);
	const on = upRimBy(10, 2.5, 0, 10, 12, 9, true, 0, 2.5, 12, 0.5, 4);
	expect(far).toBeLessThan(-1.5);
	expect(Math.abs(on)).toBeLessThan(1);
});

test("defenders are up on a man letting a layup go", () => {
	// (The mean of how far off him the nearest two are as he lets it go, ft:
	// 4.5, a tenth or so either way over this many. 5.2 while their own steps,
	// helpStep.ts, had been learned against NBA offenses alone. Those bring them
	// there: over 700 layups it is the same to .02 with meetRimW and without.)
	const off = () => {
		let sum = 0;
		let n = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 40; seed++) {
				const g = playLearned(N, c.start, c.result, q * 37 + seed);
				const { xy, holder } = g.frames.at(-1)!;
				if (holder < 0) {
					continue;
				}
				const x = xy[holder * 2]!;
				const y = xy[holder * 2 + 1]!;
				if (Math.hypot(x - RIM[0], y - RIM[1]) > UP_RIM_SHOT) {
					continue;
				}
				const d = c.start.men
					.flatMap((m, i) =>
						m.off ? [] : [Math.hypot(xy[i * 2]! - x, xy[i * 2 + 1]! - y)],
					)
					.sort((a, b) => a - b);
				sum += d[0]! + d[1]!;
				n += 2;
			}
		}
		return [sum / n, n] as const;
	};
	const [now, n] = off();
	expect(UP_RIM_FROM).toBeGreaterThan(4);
	expect(n).toBeGreaterThan(20);
	expect(now).toBeLessThan(4.9);
}, 240_000);
