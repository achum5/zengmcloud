import { readFileSync, writeFileSync } from "node:fs";
import { test } from "vitest";
import {
	actionsPlace,
	parseNets,
} from "../../src/ui/views/LiveGame/court3d/learned/nets.ts";
test("wh", () => {
	const buf = readFileSync(process.env.WH_BIN!);
	const N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
	const out: number[][] = [];
	for (let q = 0; q < 6; q++) {
		const e = new Float32Array(128);
		for (let i = 0; i < 128; i++)
			e[i] = Math.max(0, Math.sin(i * 0.37 + q * 1.3)) * 1.5;
		const w = actionsPlace(N, e, 0.2 * q, q % 4, (q % 6) - 1);
		out.push([...w.lw, ...w.mu, ...w.ls]);
	}
	writeFileSync("/tmp/chk/ts.json", JSON.stringify(out));
});
