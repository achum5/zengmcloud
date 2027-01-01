// The whole possession at once, on real held-out starts (as engine.test.ts).
import { beforeAll, describe, expect, test, vi } from "vitest";
import type { LearnedResult, LearnedStart } from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { cameBy, openWhole, playWhole, type Whole } from "./whole.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const DIR = "public/img/possessions/";
const fs = await importNode("node:fs");
const read = (name: string): ArrayBuffer => {
	const buf: Uint8Array = fs.readFileSync(DIR + name);
	return buf.buffer.slice(
		buf.byteOffset,
		buf.byteOffset + buf.byteLength,
	) as ArrayBuffer;
};
let W: Whole;
beforeAll(async () => {
	W = await openWhole(read("whole.bin"));
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

describe("the whole possession", () => {
	test("goes on from where they are to the sim's shot, at human paces", () => {
		let ended = 0;
		let fast = 0;
		let steps = 0;
		for (const [q, c] of cases.entries()) {
			const g = playWhole(W, c.start, c.result, q + 1);
			const n = Math.round(c.result.t * 10);
			expect(g.frames.length).toBe(n + 1);
			ended += g.endHolder === c.result.shooter ? 1 : 0;
			const last = g.frames[n]!.xy;
			expect(
				Math.hypot(
					last[2 * c.result.shooter]! - c.result.spot[0],
					last[2 * c.result.shooter + 1]! - c.result.spot[1],
				),
			).toBeLessThan(0.1);
			for (let m = 0; m < 10; m++) {
				expect(
					Math.hypot(
						g.frames[0]!.xy[2 * m]! - c.start.hist[0]![m]![0],
						g.frames[0]!.xy[2 * m + 1]! - c.start.hist[0]![m]![1],
					),
				).toBeLessThan(0.5);
			}
			for (let f = 1; f <= n; f++) {
				const p = g.frames[f - 1]!.xy;
				const { xy } = g.frames[f]!;
				for (let m = 0; m < 10; m++) {
					const ft = Math.hypot(
						xy[2 * m]! - p[2 * m]!,
						xy[2 * m + 1]! - p[2 * m + 1]!,
					);
					// (Nobody covers more than 3.2 ft in a tenth: 32 ft/s.)
					expect(ft).toBeLessThan(3.2);
					fast += ft > 2.4 ? 1 : 0;
					steps++;
				}
			}
		}
		expect(ended).toBe(cases.length);
		expect(fast / steps).toBeLessThan(0.002);
	});
	test("everybody has a man of theirs, and nobody two", () => {
		const { start, result } = cases[0]!;
		const { frames } = playWhole(W, start, result, 5);
		for (const fr of frames) {
			expect(new Set(fr.mu).size).toBe(10);
			for (let m = 0; m < 10; m++) {
				expect(fr.mu[fr.mu[m]!]).toBe(m);
				expect(start.men[fr.mu[m]!]!.off).toBe(!start.men[m]!.off);
			}
		}
	});
	test("the same seed plays the same, another another", () => {
		const { start, result } = cases[1]!;
		const at = (seed: number) =>
			playWhole(W, start, result, seed).frames.map((f) => [...f.xy]);
		expect(at(3)).toEqual(at(3));
		expect(at(3)).not.toEqual(at(4));
	});
	// (One of them on an old iPhone, the other on a new: the same game on both.)
	test("plays the same, to the bit, in a browser without four sums at once", async () => {
		const old = vi.spyOn(WebAssembly, "validate").mockReturnValue(false);
		const plain = vi.fn(async () => read("whole-plain.wasm"));
		const P = await openWhole(read("whole.bin"), plain);
		old.mockRestore();
		expect(plain).toHaveBeenCalledOnce();
		for (const { start, result } of cases.slice(0, 4)) {
			expect(playWhole(P, start, result, 7)).toEqual(
				playWhole(W, start, result, 7),
			);
		}
	});
	test("how they came by the ball", () => {
		const by = (...types: string[]) =>
			cameBy(
				types.map((type) => ({ type })),
				types.length,
			);
		expect(by("drb", "bringUp")).toBe("board");
		expect(by("orb")).toBe("oboard");
		expect(by("stl", "init")).toBe("steal");
		expect(by("tp")).toBe("made");
		expect(by("ft")).toBe("dead");
		expect(by("stat")).toBe("cut");
	});
});
