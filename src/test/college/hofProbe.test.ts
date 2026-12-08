import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { isSchoolTid } from "../../common/college.ts";

// College Hall of Fame probe: plays HOF_PROBE_SEASONS seasons of a
// random-players league with college on and writes every college player's
// college lines (WS, EWA...), awards and where he is now to
// HOF_PROBE_OUT.<season>.json at each draft lottery, to set the college bar
// of madeHof (COLLEGE_HOF_SCALE: a career's sum of its (WS + EWA) / 2 lines
// plus its best five, against 170 x the scale). Skipped unless HOF_PROBE_OUT
// is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.HOF_PROBE_OUT as string | undefined;
const SEASONS = Number(env.HOF_PROBE_SEASONS ?? 6);

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(Number(env.HOF_PROBE_SEED ?? 1));
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

test.skipIf(!OUT)("college hof probe", { timeout: 7200_000 }, async () => {
	const fs = await importNode("node:fs");
	await createLeague(9901, true);
	await runSeasons({
		seasons: SEASONS,
		college: true,
		write: () => {},
		heapMB: () => 0,
		sizes: async () => ({}),
		atDraftLottery: async (season) => {
			await idb.cache.flush();
			const rows = [];
			for (const p of await idb.league.getAll("players")) {
				const lines = p.stats.filter((row) => isSchoolTid(row.tid));
				if (lines.length === 0) {
					continue;
				}
				rows.push({
					pid: p.pid,
					tid: p.tid,
					year0: p.school?.year0,
					draftYear: p.draft.year,
					inHof: p.collegeHof === 1,
					awards: p.awards,
					lines: lines.map((row: any) => ({
						season: row.season,
						playoffs: row.playoffs,
						tid: row.tid,
						gp: row.gp,
						min: row.min,
						pts: row.pts,
						ws: (row.ows ?? 0) + (row.dws ?? 0),
						ewa: row.ewa,
					})),
				});
			}
			fs.writeFileSync(`${OUT}.${season}.json`, JSON.stringify(rows));
			console.log(`dumped ${season}: ${rows.length}`);
		},
	});
});
