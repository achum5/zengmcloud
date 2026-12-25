// Every man goes on the way he is going as NBA men did (goOn.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import {
	goOnFar,
	goOnGround,
	goOnWho,
	offFloor,
	screenGives,
	SETS_FROM,
	USES_FROM,
} from "./goOn.ts";
import { type Nets, parseNets } from "./nets.ts";
import { OVER_HALF } from "../rules.ts";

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
			// (The man with it has the whole of their draw, from none on.)
			for (const u of [0.05, 0.25, 0.5, 0.75, 1]) {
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

test("in a screen he may change his way more, the most as it is set", () => {
	for (const from of [SETS_FROM, USES_FROM]) {
		const before = screenGives(-from - 5, from);
		const on = screenGives(0, from);
		const after = screenGives(12, from);
		expect(before).toBeGreaterThan(1);
		expect(on).toBeGreaterThan(before);
		expect(after).toBeGreaterThan(1);
		expect(after).toBeLessThan(on);
		expect(screenGives(40, from)).toBe(1);
	}
});

test("over half court with it he may not take it back", () => {
	// (Going out at 5 ft/s, a foot inside it; and in.)
	expect(offFloor(OVER_HALF - 1, 25, 0.5, 0, OVER_HALF)).toBe(true);
	expect(offFloor(OVER_HALF - 1, 25, -0.5, 0, OVER_HALF)).toBe(false);
	expect(offFloor(OVER_HALF - 1, 25, 0.5, 0)).toBe(false);
	let back = 0;
	for (const { start, result } of cases) {
		for (let seed = 1; seed <= 6; seed++) {
			let over = false;
			for (const { holder, xy } of playLearned(N, start, result, seed).frames) {
				if (holder >= 0) {
					over ||= xy[2 * holder]! < 45;
					if (over && xy[2 * holder]! > 47.5) {
						back++;
						break;
					}
				}
			}
		}
	}
	// (Once in 130 of these: 11 times in 1,430, 130 seeds of them. So in these
	// 66, two at the most.)
	expect(back).toBeLessThanOrEqual(2);
}, 60_000);

test("the ground asked of him is some he can cover", () => {
	for (const v of [0, 4, 9, 16]) {
		const ground = 0.4 * v;
		const far = goOnFar(3, v, 0.5, false);
		const [least, most] = goOnGround(ground, far);
		expect(least).toBeGreaterThanOrEqual(0);
		expect(least).toBeLessThanOrEqual(ground);
		expect(most).toBeGreaterThan(ground);
		expect(most - ground).toBeCloseTo(far);
	}
});

test("the man with the ball turns no harder than NBA men with it", () => {
	// (At 7 ft/s and more, how far he is 0.4 s on from where going on would
	// have had him: NBA men's 90th percentile 1.85 ft, in 21 games inside 33
	// ft, and 1.89 by a screen; these plays' was 2.2 before he was held harder
	// than the rest. 8 games staged again are at 1.89 by a screen - 1.66
	// before he came to one as they do - and 1.97 over all, 2 inches harder
	// than theirs; these few plays read a tenth of a foot over the games.
	// At 12 tries each the same engine read 2.02 to 2.12, by the draw.)
	const off: number[] = [];
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= 60; seed++) {
			const { frames } = playLearned(N, c.start, c.result, q * 37 + seed);
			for (let f = 1; f + 4 < frames.length; f++) {
				const m = frames[f]!.holder;
				if (m < 0 || frames[f + 4]!.holder !== m) {
					continue;
				}
				const at = (g: number, k: number) => frames[g]!.xy[2 * m + k]!;
				const dx = at(f, 0) - at(f - 1, 0);
				const dy = at(f, 1) - at(f - 1, 1);
				if (Math.hypot(dx, dy) >= 0.7) {
					off.push(
						Math.hypot(
							at(f + 4, 0) - at(f, 0) - 4 * dx,
							at(f + 4, 1) - at(f, 1) - 4 * dy,
						),
					);
				}
			}
		}
	}
	off.sort((a, b) => a - b);
	expect(off.length).toBeGreaterThan(300);
	expect(off[Math.floor(0.9 * off.length)]!).toBeLessThan(2.1);
}, 240_000);

test("defenders and offense on the run are stopped far less often", () => {
	// (Of the tenths at 6 ft/s or more, those where 0.4 s on he is going under
	// 1 ft/s that way. Many tries at each: the offense is few such tenths.
	// Without steady.ts, which has defenders go on as they are too.)
	const stopped = (goOnW: number | undefined) => {
		const count = [0, 0];
		const all = [0, 0];
		const nets = {
			...N,
			settings: { ...N.settings, goOnW, steadyW: [0, 0] },
		};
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
