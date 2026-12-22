import { describe, expect, test } from "vitest";
import { sideNext, underOdds } from "./screenRoute.ts";
import { screensOf } from "./inGame.ts";

describe("over the screen or under it", () => {
	test("worse shooters are gone under more, and from deeper past him", () => {
		for (const tau of [-10, -6, -3, 0]) {
			expect(underOdds(30, 24, 0, tau)).toBeGreaterThan(
				underOdds(50, 24, 0, tau),
			);
			expect(underOdds(50, 24, 0, tau)).toBeGreaterThan(
				underOdds(70, 24, 0, tau),
			);
			expect(underOdds(50, 24, 2, tau)).toBeGreaterThan(
				underOdds(50, 24, 0, tau),
			);
			expect(underOdds(50, 24, 0, tau)).toBeGreaterThan(
				underOdds(50, 24, -2, tau),
			);
			// (Not rated: as a 50.)
			expect(underOdds(undefined, 24, 0, tau)).toBe(underOdds(50, 24, 0, tau));
		}
		// (Above the screener, as NBA men were most of the time: 1 in 4 or so,
		// a 100 from three to a 0.)
		for (const tp of [0, 35, 62, 100]) {
			for (const rim of [14, 20, 26, 34]) {
				const p = underOdds(tp, rim, -1.5, -6);
				expect(p).toBeGreaterThan(0.05);
				expect(p).toBeLessThan(0.5);
			}
		}
		// (Past him by 2 ft as it is set: nearly always under.)
		expect(underOdds(60, 25, 2.5, 0)).toBeGreaterThan(0.9);
	});
	test("gone his way, he is deeper going under it than over it", () => {
		for (let tau = -6; tau <= 8; tau++) {
			for (const g of [-3, -1, 0, 1]) {
				for (const u of [0.2, 0.5, 0.8]) {
					expect(sideNext(true, tau, g, u)).toBeGreaterThan(
						sideNext(false, tau, g, u),
					);
				}
				// (No farther from where he is than a man can go in 0.4 s; the
				// more his draw, the deeper.)
				for (const under of [true, false]) {
					const m = sideNext(under, tau, g, 0.5);
					expect(Math.abs(m - g)).toBeLessThan(5);
					expect(sideNext(under, tau, g, 0.9)).toBeGreaterThan(m);
				}
			}
		}
	});
});

describe("a screen as it is set", () => {
	// Offense 0-4, defense 5-9. The man with it (0) comes left to right
	// along y = 20 at 10 ft/s, his man (5) 3 ft in front of him; the
	// screener (1) walks up to x = 20 by the 10th tenth and stands there,
	// then rolls away from the 16th. The rest stand far off.
	const n = 30;
	const frames = Array.from({ length: n }, (_, f) => {
		const xy = new Float32Array(20);
		const hx = 5 + f;
		xy.set([hx, 20], 0);
		xy.set([hx + 3, 20.5], 10);
		const sx = f < 10 ? 20 - (10 - f) * 0.4 : f < 16 ? 20 : 20 + (f - 16) * 0.6;
		xy.set([sx, 22 - (f < 10 ? (10 - f) * 0.3 : 0)], 2);
		for (let m = 2; m < 5; m++) {
			xy.set([40, 5 + 10 * m], 2 * m);
			xy.set([41, 5 + 10 * m], 2 * (m + 5));
		}
		xy.set([40, 45], 2 * 6);
		const mu = Int8Array.from([5, 6, 7, 8, 9, 0, 1, 2, 3, 4]);
		return { xy, holder: 0, mu };
	});
	const dist = (f: number, a: number, b: number) => {
		const xy = frames[f]!.xy;
		return Math.hypot(xy[2 * a]! - xy[2 * b]!, xy[2 * a + 1]! - xy[2 * b + 1]!);
	};
	const pace = (f: number, m: number) => {
		const a = frames[Math.max(0, f - 1)]!.xy;
		const b = frames[Math.min(n - 1, f + 1)]!.xy;
		const dt = (Math.min(n - 1, f + 1) - Math.max(0, f - 1)) / 10;
		return (
			Math.hypot(b[2 * m]! - a[2 * m]!, b[2 * m + 1]! - a[2 * m + 1]!) / dt
		);
	};
	test("set from his man coming on till he has left the spot", () => {
		const s = screensOf(frames, [0, 1, 2, 3, 4], [5, 6, 7, 8, 9], pace, dist);
		const on = s.map((r) => r[1]);
		const first = on.indexOf(1);
		const last = on.lastIndexOf(1);
		// (Met nearest as the defender passes x = 20, the 12th tenth.)
		let t0 = 0;
		for (let f = 0; f < n; f++) {
			if (dist(f, 1, 5) < dist(t0, 1, 5)) {
				t0 = f;
			}
		}
		expect(first).toBeLessThan(t0 - 2);
		expect(dist(first, 1, 5)).toBeLessThanOrEqual(5.5);
		expect(dist(Math.max(0, first - 1), 1, 5)).toBeGreaterThan(5.5);
		expect(last).toBeGreaterThan(16);
		expect(last).toBeLessThan(21);
		// (Nobody else screens, the man with it never.)
		for (const r of s) {
			expect(r[0]).toBe(0);
			expect(r[2]).toBe(0);
		}
	});
});
