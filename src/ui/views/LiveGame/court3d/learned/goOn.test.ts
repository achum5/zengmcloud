// Every man goes on the way he is going as NBA men did (goOn.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { goOnFar, goOnWho } from "./goOn.ts";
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

test("how far off his way a man may be goes with his draw and his pace", () => {
	expect(goOnWho(true, true)).toBe(3);
	expect(goOnWho(false, true)).toBe(1);
	for (const who of [0, 1, 2, 3]) {
		for (const v of [0, 3, 9, 14, 30]) {
			let was = 0;
			for (const u of [0, 0.25, 0.5, 0.75, 1]) {
				const far = goOnFar(who, v, u, false);
				expect(far).toBeGreaterThan(was);
				was = far;
			}
			// (Due somewhere: as far as any of them, whatever his draw.)
			expect(goOnFar(who, v, 0, true)).toBeCloseTo(was);
			expect(was).toBeLessThan(4);
		}
	}
});

test("defenders and offense on the run are stopped far less often", () => {
	// (Of the tenths at 6 ft/s or more, those where 0.4 s on he is going under
	// 1 ft/s that way. Many tries at each: the offense is few such tenths.)
	const stopped = (goOnW: number | undefined) => {
		const count = [0, 0];
		const all = [0, 0];
		const nets = { ...N, settings: { ...N.settings, goOnW } };
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 12; seed++) {
				const { frames } = playLearned(nets, c.start, c.result, q * 37 + seed);
				const step = (f: number, k: number) =>
					frames[f]!.xy[k]! - frames[f - 1]!.xy[k]!;
				for (const [m, man] of c.start.men.entries()) {
					const o = man.off ? 1 : 0;
					for (let f = 1; f + 4 < frames.length; f++) {
						const vx = step(f, 2 * m);
						const vy = step(f, 2 * m + 1);
						const v = Math.hypot(vx, vy);
						if (v >= 0.6) {
							all[o]!++;
							const on =
								(step(f + 4, 2 * m) * vx + step(f + 4, 2 * m + 1) * vy) / v;
							if (on < 0.1) {
								count[o]!++;
							}
						}
					}
				}
			}
		}
		return count.map((n, o) => n / all[o]!);
	};
	const before = stopped(0);
	const now = stopped(undefined);
	for (const o of [0, 1]) {
		expect(now[o]!).toBeLessThan(0.7 * before[o]!);
	}
}, 240_000);
