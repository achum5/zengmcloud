// Each team's system of play (systems.ts): its own, and it shows in what the
// engine has the team run.
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { systemIndexOf, systemsOf } from "./systems.ts";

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

test("a team whose system is ball screens sets more of them", () => {
	const S = N.settings.sets!;
	const byBs = S.o
		.map((o, i) => ({ i, bs: o[4]! }))
		.sort((a, b) => a.bs - b.bs);
	const planned = (i: number) => {
		let bs = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 4; seed++) {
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
