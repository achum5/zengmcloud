import { readFileSync, writeFileSync } from "node:fs";
import { test } from "vitest";
import {
	playLearned,
	type LearnedResult,
	type LearnedStart,
} from "../../src/ui/views/LiveGame/court3d/learned/engine.ts";
import fx from "../../src/ui/views/LiveGame/court3d/learned/engine.fixture.json" with { type: "json" };
import { parseNets } from "../../src/ui/views/LiveGame/court3d/learned/nets.ts";
test("diag", () => {
	const buf = readFileSync(process.env.AP_BIN ?? "/home/user/ap/engine_ap.bin");
	const N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
	const cases = fx as unknown as {
		start: LearnedStart;
		result: LearnedResult;
	}[];
	const cnt: Record<number, number> = {};
	const miss: number[][] = [[], [], [], []];
	let poss = 0;
	let dur = 0;
	const scr: number[] = [];
	let bs = 0;
	let roll = 0;
	let pop = 0;
	let proll = 0;
	let bs2 = 0;
	let roll2 = 0;
	let pop2 = 0;
	const lag: number[] = [];
	const prof: number[][] = Array.from({ length: 31 }, () => []);
	let ppop = 0;
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= Number(process.env.AP_SEEDS ?? 4); seed++) {
			const g = playLearned(N, c.start, c.result, q * 37 + seed);
			poss++;
			dur += g.frames.length / 10;
			for (const sc of g.screens) {
				const f0 = Math.round(sc.t * 10);
				if (f0 < g.frames.length) {
					const s = sc.s;
					const u = sc.u;
					const X = g.frames[f0]!.xy;
					let best = Infinity;
					for (let d = 0; d < 10; d++)
						if (!c.start.men[d]!.off) {
							const du = Math.hypot(
								X[2 * d]! - X[2 * u]!,
								X[2 * d + 1]! - X[2 * u + 1]!,
							);
							const ds = Math.hypot(
								X[2 * d]! - X[2 * s]!,
								X[2 * d + 1]! - X[2 * s + 1]!,
							);
							if (du < 8) best = Math.min(best, ds);
						}
					scr.push(best);
				}
			}
			for (const a of g.actions ?? []) {
				cnt[a.ty] = (cnt[a.ty] ?? 0) + 1;
				{
					const f0 = Math.round(a.t * 10);
					const f2 = f0 + 20;
					const k = a.men[1]!;
					if (a.ty === 1 && k >= 0 && f2 < g.frames.length) {
						const rim = (f: number) =>
							Math.hypot(
								g.frames[f]!.xy[2 * k]! - 5.25,
								g.frames[f]!.xy[2 * k + 1]! - 25,
							);
						const dr = rim(f2) - rim(f0);
						bs++;
						roll += dr < -6 ? 1 : 0;
						// (From contact, as the labeller has it: the screener within
						// 4.5 ft of the nearest defender to the handler.)
						const u = a.men[0]!;
						let tc = -1;
						for (
							let f = Math.max(0, f0 - 10);
							f < Math.min(g.frames.length - 20, f0 + 20) && tc < 0;
							f++
						) {
							const X = g.frames[f]!.xy;
							let gd = Infinity;
							let gi = -1;
							for (let d = 0; d < 10; d++)
								if (!c.start.men[d]!.off) {
									const e = Math.hypot(
										X[2 * d]! - X[2 * u]!,
										X[2 * d + 1]! - X[2 * u + 1]!,
									);
									if (e < gd) {
										gd = e;
										gi = d;
									}
								}
							if (
								Math.hypot(
									X[2 * gi]! - X[2 * k]!,
									X[2 * gi + 1]! - X[2 * k + 1]!,
								) < 4.5
							)
								tc = f;
						}
						for (let o = -20; o <= 10; o++) {
							const f = f0 + o;
							if (f < 0 || f >= g.frames.length) continue;
							const X = g.frames[f]!.xy;
							let gd = Infinity;
							let gi = -1;
							for (let d = 0; d < 10; d++)
								if (!c.start.men[d]!.off) {
									const e = Math.hypot(
										X[2 * d]! - X[2 * u]!,
										X[2 * d + 1]! - X[2 * u + 1]!,
									);
									if (e < gd) {
										gd = e;
										gi = d;
									}
								}
							prof[o + 20]!.push(
								Math.hypot(
									X[2 * gi]! - X[2 * k]!,
									X[2 * gi + 1]! - X[2 * k + 1]!,
								),
							);
						}
						if (tc >= 0) {
							bs2++;
							lag.push(tc - f0);
							const d2 = rim(tc + 20) - rim(tc);
							roll2 += d2 < -6 ? 1 : 0;
							pop2 += d2 > 4 ? 1 : 0;
						}
						const pr = Math.hypot(a.wp[2]! - 5.25, a.wp[3]! - 25) - rim(f0);
						proll += pr < -6 ? 1 : 0;
						ppop += pr > 4 ? 1 : 0;
						pop += dr > 4 ? 1 : 0;
					}
				}
				const f = Math.round(a.t * 10) + 15;
				if (f < g.frames.length) {
					for (let r = 0; r < 4; r++) {
						const i = a.men[r]!;
						if (i >= 0 && !Number.isNaN(a.wp[2 * r]!)) {
							miss[r]!.push(
								Math.hypot(
									g.frames[f]!.xy[2 * i]! - a.wp[2 * r]!,
									g.frames[f]!.xy[2 * i + 1]! - a.wp[2 * r + 1]!,
								),
							);
						}
					}
				}
				if (false) {
					const f0 = Math.round(a.t * 10);
					if (f0 < g.frames.length) {
						const s = a.men[1]!;
						const u = a.men[0]!;
						const X = g.frames[f0]!.xy;
						let best = Infinity;
						for (let d = 0; d < 10; d++)
							if (!c.start.men[d]!.off) {
								const du = Math.hypot(
									X[2 * d]! - X[2 * u]!,
									X[2 * d + 1]! - X[2 * u + 1]!,
								);
								const ds = Math.hypot(
									X[2 * d]! - X[2 * s]!,
									X[2 * d + 1]! - X[2 * s + 1]!,
								);
								if (du < 8) best = Math.min(best, ds);
							}
						scr.push(best);
					}
				}
			}
		}
	}
	const med = (a: number[]) =>
		[...a].sort((x, y) => x - y)[Math.floor(a.length / 2)]?.toFixed(1);
	(globalThis as any).__o =
		((globalThis as any).__o ?? "") +
		"\n" +
		[
			"poss",
			poss,
			"sec",
			dur.toFixed(0),
			"actions per poss",
			JSON.stringify(
				Object.fromEntries(
					Object.entries(cnt).map(([k, v]) => [k, (v / poss).toFixed(2)]),
				),
			),
		].join(" ");
	(globalThis as any).__o =
		((globalThis as any).__o ?? "") +
		"\n" +
		[
			"waypoint miss median by role",
			miss.map(med).join(" "),
			"n",
			miss.map((m) => m.length).join(" "),
		].join(" ");
	(globalThis as any).__o =
		((globalThis as any).__o ?? "") +
		"\n" +
		[
			"screener to defender at start median",
			med(scr),
			"within 4.5 ft",
			(scr.filter((x) => x < 4.5).length / scr.length).toFixed(2),
			scr.length,
		].join(" ");
	(globalThis as any).__o +=
		`\nball screens ${bs} roll ${(roll / bs).toFixed(2)} pop ${(pop / bs).toFixed(2)} planned roll ${(proll / bs).toFixed(2)} pop ${(ppop / bs).toFixed(2)} | from contact ${bs2} roll ${(roll2 / bs2).toFixed(2)} pop ${(pop2 / bs2).toFixed(2)} contact lag median ${med(lag)}`;
	(globalThis as any).__o +=
		`\nscreener to handler's D by tenth from start (-20..10 step 2): ${prof
			.filter((_, j) => j % 2 === 0)
			.map(med)
			.join(" ")}`;
	writeFileSync("/tmp/diag.txt", (globalThis as any).__o);
}, 600000);
