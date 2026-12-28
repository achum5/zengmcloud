// A pass taken in by each of them at a moment of his own (takesIn.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { takenIn, TAKES } from "./takesIn.ts";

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

test("he goes over to it bit by bit, all of him in the end", () => {
	for (const who of Object.keys(TAKES) as (keyof typeof TAKES)[]) {
		let last = 0;
		for (let s = -2; s <= 2; s += 0.1) {
			const k = takenIn(s, who, 0, 0);
			expect(k).toBeGreaterThanOrEqual(last);
			expect(k - last).toBeLessThan(0.2);
			last = k;
		}
		expect(takenIn(-2, who, 0, 0)).toBe(0);
		expect(last).toBe(1);
	}
});

test("his own man is about to get it: he is first; who reads it late is later", () => {
	expect(takenIn(0, "his", 0, 0)).toBeGreaterThan(takenIn(0, "rest", 0, 0));
	expect(takenIn(0, "rest", 0, 0)).toBeGreaterThan(takenIn(0, "passer", 0, 0));
	expect(takenIn(0.3, "rest", 0, 0.2)).toBeLessThan(
		takenIn(0.3, "rest", 0, -0.2),
	);
});

// How often a man of theirs is well off where going on as he was would have
// him .2 s on, in the two tenths either side of a pass let go, beside usual.
const together = (takesIn: number): number => {
	const nets = { ...N, settings: { ...N.settings, takesIn } };
	const at = { let: 0, any: 0 };
	const n = { let: 0, any: 0 };
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= 12; seed++) {
			const F = playLearned(nets, c.start, c.result, q * 37 + seed).frames;
			for (let f = 6; f + 4 < F.length; f++) {
				const left = [f - 1, f, f + 1, f + 2].some(
					(g) => F[g]!.holder < 0 && F[g - 1]!.holder >= 0,
				);
				for (const [i, man] of c.start.men.entries()) {
					if (man.off) {
						continue;
					}
					const p = (g: number, k: 0 | 1) => F[g]!.xy[i * 2 + k]!;
					const off = Math.hypot(
						p(f + 2, 0) - 2 * p(f, 0) + p(f - 2, 0),
						p(f + 2, 1) - 2 * p(f, 1) + p(f - 2, 1),
					);
					n.any++;
					at.any += off > 0.4 ? 1 : 0;
					if (left) {
						n.let++;
						at.let += off > 0.4 ? 1 : 0;
					}
				}
			}
		}
	}
	return at.let / n.let / (at.any / n.any);
};

test("the five of them do not all set off as a pass is let go", () => {
	const [then, now] = [together(0), together(1)];
	expect(now).toBeLessThan(then * 0.85);
}, 300_000);
