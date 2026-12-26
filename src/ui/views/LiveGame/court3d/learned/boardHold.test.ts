// Off the glass the next man has it when NBA rebounders gave theirs up
// (boardHold.ts), wherever his mates are as he comes down with it.
import { expect, test } from "vitest";
import { boardLogs } from "./boardHold.ts";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { parseNets } from "./nets.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);

test("down with an offensive board he gives it up as soon as NBA men did", async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	const N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
	const cases = (
		fx as unknown as { start: LearnedStart; result: LearnedResult }[]
	).filter((c) => c.start.holder !== c.result.shooter && c.result.t > 6);
	const kept: number[] = [];
	for (let q = 0; q < 90; q++) {
		const { start, result } = cases[q % cases.length]!;
		// (He has just come down with it, 6 ft from the rim, the rest where they
		// are.)
		const hist = start.hist.map((row) =>
			row.map((at, m): [number, number] =>
				m === start.holder ? [9.5, 20.8] : at,
			),
		);
		const { frames } = playLearned(
			N,
			{ ...start, hist, held: 1, board: true },
			result,
			31 * q + 7,
		);
		const next = frames.findIndex(
			(f) => f.holder >= 0 && f.holder !== start.holder,
		);
		if (next > 0) {
			kept.push(next + 1);
		}
	}
	const logs = new Float64Array(80);
	boardLogs(6, 0, logs);
	const p = [...logs].map((l) => Math.exp(l));
	const nba =
		p.reduce((a, b, h) => a + b * h, 0) / p.reduce((a, b) => a + b, 0);
	const ours = kept.reduce((a, b) => a + b, 0) / kept.length;
	expect(kept.length).toBeGreaterThan(60);
	// (Tenths. 2.1 too long with where his mates could be counted twice.)
	expect(Math.abs(ours - nba)).toBeLessThan(1.5);
}, 60_000);
