import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague } from "./proCollegeRun.ts";

// The draft board right after the college level arrives (declare.ts): the
// best 120 with each one's odds, and the expected leavers by class year.
// Skipped unless DECLARE_DIAG names a file to write.
import { g } from "../../worker/util/index.ts";
import {
	boardRows,
	rankBoard,
} from "../../worker/core/collegeLevel/declare.ts";

const env = (globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(2);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

test.skipIf(!env.DECLARE_DIAG)(
	"declare board diag",
	{ timeout: 3600_000 },
	async () => {
		await createLeague(8802, true);
		const season = g.get("season");
		const rows = await boardRows(season);
		const odds = rankBoard(rows, () => undefined);
		const sorted = [...rows].sort((a, b) => b.p.value - a.p.value);
		const lines: string[] = [];
		for (const [i, row] of sorted.slice(0, 120).entries()) {
			const r = row.p.ratings.at(-1)!;
			const o = odds.get(row.p.pid);
			lines.push(
				`${i + 1} y${row.year ?? (row.p.school ? "S" : "O")} age${season - row.p.born.year} ovr${r.ovr} pot${r.pot} v${row.p.value.toFixed(1)} ${o ? `pick${o.pick.toFixed(1)} ch${o.chance.toFixed(2)} dec${o.declare.toFixed(2)}` : ""}`,
			);
		}
		for (const y of [1, 2]) {
			const ys = sorted.filter((row) => row.year === y).slice(0, 8);
			for (const row of ys) {
				const r = row.p.ratings.at(-1)!;
				const o = odds.get(row.p.pid)!;
				lines.push(
					`  y${y} age${season - row.p.born.year} ovr${r.ovr} pot${r.pot} v${row.p.value.toFixed(1)} rseason${r.season} pick${o.pick.toFixed(1)} ch${o.chance.toFixed(2)}`,
				);
			}
		}
		const sum = [0, 0, 0, 0];
		const dec = [0, 0, 0, 0];
		for (const row of rows) {
			const o = odds.get(row.p.pid);
			if (o && row.year) {
				sum[row.year - 1]! += o.chance;
				dec[row.year - 1]! += o.declare;
			}
		}
		lines.push(
			`expected leave by year ${sum.map((x) => x.toFixed(1))}`,
			`expected declare by year ${dec.map((x) => x.toFixed(1))}`,
		);
		const fs = await importNode("node:fs");
		fs.writeFileSync(env.DECLARE_DIAG, lines.join("\n"));
	},
);
