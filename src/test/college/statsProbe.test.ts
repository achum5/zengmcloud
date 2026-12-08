import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { COLLEGE_RULES } from "../../worker/core/collegeLevel/sim.ts";
import { COLLEGE_TUNING } from "../../worker/core/collegeLevel/simGame.ts";
import { getCollegeSeasonLines } from "../../worker/core/collegeLevel/read.ts";

// College stats probe (the 12-08 audit against real D1): plays one season of
// a random-players league with college on and writes every college player's
// regular-season line, with his ratings, to COLLEGE_STATS_OUT as JSON.
// COLLEGE_STATS_RULES / COLLEGE_STATS_TUNING (JSON) try other college rules
// (sim.ts COLLEGE_RULES) or game sim tuning (simGame.ts COLLEGE_TUNING).
// About 3 minutes. Skipped unless COLLEGE_STATS_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.COLLEGE_STATS_OUT as string | undefined;
if (env.COLLEGE_STATS_RULES) {
	Object.assign(COLLEGE_RULES, JSON.parse(env.COLLEGE_STATS_RULES));
}
if (env.COLLEGE_STATS_TUNING) {
	Object.assign(COLLEGE_TUNING, JSON.parse(env.COLLEGE_STATS_TUNING));
}

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(Number(env.COLLEGE_STATS_SEED ?? 1));
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const STATS = [
	"gp",
	"min",
	"pts",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"tov",
	"stl",
	"blk",
	"pf",
] as const;
const RATINGS = [
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
	"ovr",
] as const;

test.skipIf(!OUT)("college stats probe", { timeout: 3600_000 }, async () => {
	const fs = await importNode("node:fs");
	await createLeague(9900, true);
	let done = false;
	await runSeasons({
		seasons: 1,
		college: true,
		write: () => {},
		heapMB: () => 0,
		sizes: async () => ({}),
		atDraftLottery: async (season) => {
			if (done) {
				return;
			}
			done = true;
			const rows = [];
			for (const line of (await getCollegeSeasonLines(season)) as any[]) {
				if (line.playoffs) {
					continue;
				}
				const p: any =
					(await idb.cache.players.get(line.pid)) ??
					(await idb.league.get("players", line.pid));
				const r =
					p.ratings.findLast((row: any) => row.season === season) ??
					p.ratings.at(-1);
				const row: Record<string, number> = { pid: line.pid };
				for (const key of STATS) {
					row[key] = line[key];
				}
				for (const key of RATINGS) {
					row[`r_${key}`] = r[key];
				}
				rows.push(row);
			}
			fs.writeFileSync(OUT, JSON.stringify(rows));
		},
	});
});
