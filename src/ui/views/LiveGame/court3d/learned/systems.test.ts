// Each team's system of play (systems.ts): its own, and it shows in what the
// engine has the team run.
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import nx from "./nets.fixture.json" with { type: "json" };
import { formLogits, type Nets, parseNets } from "./nets.ts";
import { SYS_LEAN, systemIndexOf, systemsOf } from "./systems.ts";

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

test("a league's teams each run a system of their own", () => {
	const S = N.settings.sets!;
	const n = S.o.length;
	expect(n).toBe(30);
	expect(S.d.length).toBe(n);
	expect(
		new Set(Array.from({ length: n }, (_, tid) => systemIndexOf(tid, n))).size,
	).toBe(n);
	// (An All-Star team's id is below 0.)
	for (const tid of [-3, -1, 0, 29, 364]) {
		const i = systemIndexOf(tid, n);
		expect(i).toBeGreaterThanOrEqual(0);
		expect(i).toBeLessThan(n);
	}
	const none = systemsOf(S, undefined, undefined);
	expect(none.o.every((x) => x === 0)).toBe(true);
	expect(none.d.every((x) => x === 0)).toBe(true);
	expect(none.o.length).toBe(8);
	expect(none.d.length).toBe(5);
});

test("a team's own way is in where its men go and who has it next, too", () => {
	const S = N.settings.sets!;
	const i = systemIndexOf(4, S.o.length);
	const own = systemsOf(S, 4, 5);
	const none = systemsOf(S, undefined, 5);
	for (const k of ["f", "p", "m"] as const) {
		expect(S[k]!.length).toBe(S.o.length);
		expect(own[k]).toEqual(S[k]![i]!.map((x) => x * SYS_LEAN[k]));
		expect(none[k]!.every((x) => x === 0)).toBe(true);
	}
	// (The Knicks of 2015-16, the triangle, had 10 in 100 of the men off the
	// ball in the corners, the Heat 24: laid from the same moments, so here.)
	const corners = (team: number) => {
		const [nX, nY, gw] = N.settings.formGrid;
		let sum = 0;
		for (const c of nx.formation) {
			const lg = formLogits(
				N,
				Float32Array.from(c.ctx),
				Float32Array.from(c.per.flat()),
				Float32Array.from(c.pos0.flat()),
				Float32Array.from(c.vel0.flat()),
				c.dt,
				Float32Array.from(c.endk.flat()),
				c.placed,
				c.j,
				c.pre,
				S.f![team]!.map((x) => x * SYS_LEAN.f),
			);
			const top = Math.max(...lg);
			let all = 0;
			let there = 0;
			for (let a = 0; a < nX; a++) {
				for (let b = 0; b < nY; b++) {
					const w = Math.exp(lg[a * nY + b]! - top);
					all += w;
					if ((a + 0.5) * gw < 14 && Math.abs((b + 0.5) * gw - 25) > 21) {
						there += w;
					}
				}
			}
			sum += there / all;
		}
		return sum / nx.formation.length;
	};
	expect(corners(11)).toBeGreaterThan(1.1 * corners(15));
});

test("a team whose system is ball screens sets more of them", () => {
	const S = N.settings.sets!;
	const byBs = S.o
		.map((o, i) => ({ i, bs: o[4]! }))
		.sort((a, b) => a.bs - b.bs);
	const planned = (i: number) => {
		let bs = 0;
		for (const [q, c] of cases.entries()) {
			// (Enough of them that the count isn't the dice: 1.9 times as many
			// over 28 seeds, anything from 1.4 over 4.)
			for (let seed = 1; seed <= 12; seed++) {
				const g = playLearned(
					N,
					{ ...c.start, sys: { o: S.o[i]!, d: S.d[i]! } },
					c.result,
					q * 37 + seed,
				);
				bs += g.actions.filter((a) => a.ty === 1).length;
			}
		}
		return bs;
	};
	const few = planned(byBs[0]!.i);
	const many = planned(byBs.at(-1)!.i);
	expect(many).toBeGreaterThan(1.5 * few);
}, 120_000);
