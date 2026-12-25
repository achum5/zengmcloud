// Men settle: no harder starts and stops than NBA ones' (steady.ts), the
// next catcher's man among them (nextOff.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { NEXT_ON, NEXT_TO, nextOn } from "./nextOff.ts";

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

test("the man on the next catcher goes on as he is, and comes back at the last", () => {
	for (const [c, row] of NEXT_ON.entries()) {
		expect(row.length).toBe(NEXT_TO.length);
		// (On his way out he goes on out, on his way in on in.)
		expect(nextOn(c, 18, 10, 8)).toBeGreaterThan(9.5);
		expect(nextOn(c, 18, 6, 8)).toBeLessThan(6.5);
		expect(nextOn(c, 6, 8, 8)).toBeLessThan(nextOn(c, 12, 8, 8));
	}
});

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
