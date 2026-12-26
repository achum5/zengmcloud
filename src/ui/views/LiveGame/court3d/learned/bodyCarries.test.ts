// His body carries him: no twitching there and back (bodyCarries.ts), and a
// man at a run keeps his line (steady.ts).
import { beforeAll, expect, test } from "vitest";
import { CARRIES, carried, carriesOf } from "./bodyCarries.ts";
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

const through = (x: number[], y: number[], by = 2.3) => {
	const xs = Float64Array.from(x);
	const ys = Float64Array.from(y);
	carried(xs, ys, new Float64Array(x.length).fill(by), x.length, [4, 1]);
	return { xs, ys };
};
const tenths = Array.from({ length: 60 }, (_, k) => k);

test("a run, and a turn that lasts, are left as they were", () => {
	const x = tenths.map((k) => k * 0.9);
	const y = tenths.map((k) => 10 + 8 * Math.sin(k / 15));
	const { xs, ys } = through(x, y);
	for (const k of tenths) {
		expect(Math.abs(xs[k]! - x[k]!)).toBeLessThan(1e-3);
		expect(Math.abs(ys[k]! - y[k]!)).toBeLessThan(0.02);
	}
});

test("a twitch there and back within a second mostly goes, the ends stay", () => {
	const x = tenths.map((k) => k * 0.4);
	const y = tenths.map((k) => 25 + 0.3 * Math.sin((k * 2 * Math.PI) / 6));
	const { xs, ys } = through(x, y);
	const most = Math.max(...[...ys.slice(10, 50)].map((v) => Math.abs(v - 25)));
	expect(most).toBeLessThan(0.1);
	for (const k of [0, 1, 2, 3, 59]) {
		expect(xs[k]).toBeCloseTo(x[k]!, 4);
		expect(ys[k]).toBeCloseTo(y[k]!, 4);
	}
});

test("a defender near the ball is carried the most", () => {
	expect(carriesOf(false, false, 5)).toBe(CARRIES.near);
	expect(carriesOf(false, false, 30)).toBe(CARRIES.far);
	expect(carriesOf(true, true, 0)).toBe(CARRIES.has);
	expect(carriesOf(true, false, 8)).toBe(CARRIES.mate);
});

let asIs: ReturnType<typeof play> | undefined;
const play = (set: Partial<Nets["settings"]>) => {
	const nets = { ...N, settings: { ...N.settings, ...set } };
	return cases.flatMap((c, q) =>
		[1, 2, 3, 4, 5, 6].map((seed) => ({
			c,
			...playLearned(nets, c.start, c.result, q * 37 + seed),
		})),
	);
};

test("the same trip, twitching far less, the ball in his hands, the shot from its spot", () => {
	const with_ = (asIs ??= play({}));
	const without = play({ carries: { near: 0, far: 0, mate: 0, has: 0 } });
	// How suddenly defenders' pushes change, all told.
	const sudden = (all: typeof with_) => {
		let sum = 0;
		for (const { c, frames: F } of all) {
			for (let f = 3; f < F.length; f++) {
				for (const [i, man] of c.start.men.entries()) {
					if (man.off) {
						continue;
					}
					for (const k of [2 * i, 2 * i + 1]) {
						const d =
							F[f]!.xy[k]! -
							3 * F[f - 1]!.xy[k]! +
							3 * F[f - 2]!.xy[k]! -
							F[f - 3]!.xy[k]!;
						sum += d * d;
					}
				}
			}
		}
		return sum;
	};
	expect(sudden(with_)).toBeLessThan(0.25 * sudden(without));
	const far: number[] = [];
	for (const [q, a] of with_.entries()) {
		const b = without[q]!;
		expect(a.shotMiss).toBe(b.shotMiss);
		expect(a.frames.length).toBe(b.frames.length);
		for (const [f, fr] of a.frames.entries()) {
			expect(fr.holder).toBe(b.frames[f]!.holder);
			if (fr.holder >= 0) {
				expect(fr.ball[0]).toBeCloseTo(fr.xy[2 * fr.holder]!, 2);
				expect(fr.ball[1]).toBeCloseTo(fr.xy[2 * fr.holder + 1]!, 2);
			}
			for (let i = 0; i < 10; i++) {
				far.push(
					Math.hypot(
						fr.xy[2 * i]! - b.frames[f]!.xy[2 * i]!,
						fr.xy[2 * i + 1]! - b.frames[f]!.xy[2 * i + 1]!,
					),
				);
			}
		}
	}
	far.sort((a, b) => a - b);
	expect(far[Math.floor(far.length / 2)]).toBeLessThan(0.05);
	expect(far[Math.floor(far.length * 0.999)]).toBeLessThan(0.6);
});

test("mates at a run turn sharply less often", () => {
	const turns = (all: ReturnType<typeof play>) => {
		let n = 0;
		for (const { c, frames: F } of all) {
			for (let f = 3; f + 3 < F.length; f++) {
				for (const [i, man] of c.start.men.entries()) {
					if (!man.off || F[f]!.holder === i) {
						continue;
					}
					const way = (a: number, b: number) => [
						(F[b]!.xy[2 * i]! - F[a]!.xy[2 * i]!) * 5,
						(F[b]!.xy[2 * i + 1]! - F[a]!.xy[2 * i + 1]!) * 5,
					];
					const [ax, ay] = way(f - 3, f - 1) as [number, number];
					const [bx, by] = way(f + 1, f + 3) as [number, number];
					const a = Math.hypot(ax, ay);
					const b = Math.hypot(bx, by);
					if (a > 5 && b > 5 && ax * bx + ay * by < Math.SQRT1_2 * a * b) {
						n++;
					}
				}
			}
		}
		return n;
	};
	const off = { steadyRun: [0, 0, 0, 0], steadyStill: [0, 0, 0, 0] };
	expect(turns((asIs ??= play({})))).toBeLessThan(0.95 * turns(play(off)));
});
