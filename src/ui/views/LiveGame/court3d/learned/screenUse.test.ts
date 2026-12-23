import { beforeAll, describe, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { comeIn, comeZ, dueIn, walkBy } from "./screenCome.ts";
import {
	type AtScreen,
	inLeft,
	screenGround,
	screenPlace,
	screenZ,
	wayAfter,
	wayTo,
} from "./screenUse.ts";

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

const PLACES = [-2.6, -1.5, -0.7, 0, 0.7, 1.5, 2.6];
// (One planned for him, so many tenths off; one set so long ago; and a mate
// coming to his man unlooked for.)
const coming = (till: number, screener: number): AtScreen => ({
	since: -1,
	till,
	mate: 5,
	screener,
	closing: 1,
});
const set = (since: number, screener: number, closing: number): AtScreen => ({
	since,
	till: 0,
	mate: Infinity,
	screener,
	closing,
});
const unplanned = (mate: number, screener: number): AtScreen => ({
	...coming(0, screener),
	mate,
});

describe("a man with it coming to a screen", () => {
	test("waits, then goes: quicker the sooner it is, and as quick as it is set", () => {
		for (const hk of [6, 9, 14]) {
			const at = (till: number) => screenGround(coming(till, hk), 0);
			expect(at(6)).toBeGreaterThan(at(10) + 0.5);
			expect(at(8)).toBeGreaterThan(at(16) + 0.5);
		}
		// (11 ft/s or so by the screener as it is set, slower with a way to go
		// yet, or once he has left him.)
		const now = screenGround(set(0, 3, 1), 0);
		expect(now).toBeGreaterThan(4.3);
		expect(now).toBeLessThan(5.2);
		expect(now).toBeGreaterThan(screenGround(set(0, 9, 1), 0) + 0.7);
	});
	test("the higher his place, the more ground, nowhere more than a man can run", () => {
		const all = [
			...[1, 4, 9, 16, 25].flatMap((till) =>
				[2, 5, 9, 15, 30].map((hk) => coming(till, hk)),
			),
			...[0, 3, 8, 19].flatMap((since) =>
				[2, 5, 9, 15, 30].flatMap((hk) =>
					[-2, 0, 2].map((closing) => set(since, hk, closing)),
				),
			),
			...[0, 2, 6, 11, 14].flatMap((mate) =>
				[2, 5, 9, 15, 30].map((hk) => unplanned(mate, hk)),
			),
		];
		for (const at of all) {
			let was = 0;
			for (const z of PLACES) {
				const ft = screenGround(at, z);
				expect(ft).toBeGreaterThanOrEqual(was);
				expect(ft).toBeLessThan(9);
				was = ft;
			}
			// (And the place of a man who covers so much is that one.)
			for (const z of [-1, 0, 1]) {
				expect(screenPlace(at, 0, screenGround(at, z))).toBeCloseTo(z, 5);
			}
		}
	});
	test("a quick man stays one a while, and not for good", () => {
		let last: [number, number] = [screenZ(undefined, [1.5, 1.5], 0), 1.5];
		expect(last[0]).toBeGreaterThan(0.9);
		const zs: number[] = [];
		for (let k = 0; k < 15; k++) {
			// (Going as he is asked to.)
			const z = screenZ(last, [(last[0] + last[1]) / 2, 0], 0);
			last = [z, last[0]];
			zs.push(z);
		}
		expect(zs[1]).toBeGreaterThan(0.5);
		expect(Math.abs(zs[14]!)).toBeLessThan(0.3);
	});
	test("goes at the screener, the more so the more ground he covers", () => {
		for (const at of [coming(4, 6), coming(6, 8), coming(9, 12)]) {
			expect(wayTo(at, 4.5, 0.5)).toBeGreaterThan(0.7);
			expect(wayTo(at, 4.5, 0.5)).toBeGreaterThan(wayTo(at, 0.8, 0.5));
			expect(wayTo(at, 4.5, 0.9)).toBeGreaterThan(wayTo(at, 4.5, 0.1));
		}
	});
	test("off it, the quicker he goes the straighter at the rim", () => {
		for (const tau of [3, 6, 10, 15, 19]) {
			for (const v of [0.2, 0.5, 0.8]) {
				expect(wayAfter(tau, 0.95, v)).toBeGreaterThan(wayAfter(tau, 0.1, v));
				expect(wayAfter(tau, 0.5, v)).toBeLessThanOrEqual(1);
				expect(wayAfter(tau, 0.5, v)).toBeGreaterThanOrEqual(-1);
			}
		}
	});
	test("played, he waits on it and then goes hard at it", () => {
		// (A mate up on the man on him, 5 ft and less, from farther off: his
		// pace then, and 1 s before, ft/s.)
		const into = (): [number, number] => {
			let then = 0;
			let before = 0;
			let n = 0;
			for (const { start, result } of cases) {
				// (12 of them see some 30 screens: too few, 8.6 to 10.2 by the draw.)
				for (let seed = 1; seed <= 48; seed++) {
					const { frames } = playLearned(N, start, result, seed);
					const at = (f: number, m: number) => [
						frames[f]!.xy[2 * m]!,
						frames[f]!.xy[2 * m + 1]!,
					];
					const apart = (f: number, a: number, b: number) =>
						Math.hypot(
							at(f, a)[0]! - at(f, b)[0]!,
							at(f, a)[1]! - at(f, b)[1]!,
						);
					const pace = (f: number, m: number) =>
						(10 / 3) *
						Math.hypot(
							at(f, m)[0]! - at(f - 3, m)[0]!,
							at(f, m)[1]! - at(f - 3, m)[1]!,
						);
					let last = -20;
					for (let f = 16; f < frames.length; f++) {
						const m = frames[f]!.holder;
						if (m < 0 || f - last < 20 || frames[f - 15]!.holder !== m) {
							continue;
						}
						const men = [...Array(10).keys()];
						const mates = men.filter((k) => k !== m && k < 5 === m < 5);
						const g = men
							.filter((k) => k < 5 !== m < 5)
							.sort((a, b) => apart(f, a, m) - apart(f, b, m))[0]!;
						if (
							mates.some(
								(k) =>
									apart(f, k, g) < 3 &&
									apart(f, k, m) < 6 &&
									apart(f - 8, k, g) > 7,
							)
						) {
							then += pace(f, m);
							before += pace(f - 10, m);
							n++;
							last = f;
						}
					}
				}
			}
			console.log(
				`screens ${n}: 1 s before ${(before / n).toFixed(1)}, then ${(then / n).toFixed(1)} ft/s`,
			);
			expect(n).toBeGreaterThan(10);
			return [before / n, then / n];
		};
		// (NBA men 5.6 and 10.6; without all this, 6.6 and 9.)
		const [before, then] = into();
		expect(before).toBeLessThan(6.6);
		expect(then).toBeGreaterThan(9);
	}, 240_000);
});

describe("off a screen", () => {
	test("he goes in to shoot it, and stays out with it a while yet", () => {
		for (const r of [18, 22, 26]) {
			expect(inLeft(1, r, true)).toBeGreaterThan(0);
			expect(inLeft(5, r, true)).toBeLessThan(-0.3);
			expect(inLeft(5, r, false)).toBeLessThan(inLeft(1, r, false));
		}
	});
});

describe("a screener coming to a screen", () => {
	test("goes most of the way to the spot, the man on the ball run into him for the rest", () => {
		for (const far of [6, 10, 15]) {
			// (At his median draw, looked up again each 0.2 s from 2.5 s out.)
			let d = far;
			for (let ts = 25; ts > 0; ts -= 2) {
				d = Math.max(0, d - (walkBy(ts, d, 0.5) * 2) / Math.min(4, ts));
			}
			expect(d).toBeLessThan(0.6 * far);
		}
	});
	test("there early he waits; near the end he is no runner, whatever is left", () => {
		expect(Math.abs(walkBy(8, 1, 0.5))).toBeLessThan(1.5);
		for (const d of [2, 4, 6]) {
			// (Ft in 0.4 s: under 5 ft/s, and one in ten no more than 8.)
			expect(walkBy(4, d, 0.5)).toBeLessThan(2);
			expect(walkBy(4, d, 0.9)).toBeLessThan(3.2);
		}
	});
});

describe("a screen planned", () => {
	test("is due no sooner than its screener could be there", () => {
		for (let ft = 3; ft < 28; ft++) {
			expect(dueIn(ft + 1)).toBeGreaterThanOrEqual(dueIn(ft));
			// (No quicker than a man can run.)
			expect(ft / (dueIn(ft) / 10)).toBeLessThan(22);
		}
		expect(dueIn(1)).toBeLessThanOrEqual(1);
	});
	const onWay = (spot: number, man: number) => ({
		spot,
		man,
		nearSpot: 0.8,
		nearMan: 1.2,
	});
	test("is due sooner the nearer the two are to it", () => {
		// (NBA ones, a median: 16 tenths with 11 and 15 ft to go, 4 with 4 and 8.)
		expect(comeIn(onWay(11, 15), 0)).toBeGreaterThan(11);
		expect(comeIn(onWay(11, 15), 0)).toBeLessThan(18);
		expect(comeIn(onWay(4, 8), 0)).toBeLessThan(6);
		for (let ft = 2; ft < 20; ft++) {
			expect(comeIn(onWay(ft + 1, ft + 4), 0)).toBeGreaterThan(
				comeIn(onWay(ft, ft + 3), 0),
			);
		}
	});
	test("comes as late as planned, within what NBA ones did", () => {
		const c = onWay(8, 12);
		const most = comeIn(c, 0);
		expect(comeIn(c, comeZ(c, most * 1.2))).toBeCloseTo(most * 1.2, 5);
		expect(comeIn(c, comeZ(c, 60))).toBeLessThan(2.5 * most);
		expect(comeIn(c, comeZ(c, 1))).toBeGreaterThan(most / 2.5);
	});
});
