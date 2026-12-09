import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { isCollegeTid, isSchoolTid } from "../../common/college.ts";
import {
	collegeHonors,
	honorBar,
	honorPoints,
} from "../../worker/core/collegeLevel/retiredJerseys.ts";

// Retired jerseys probe (collegeLevel/retiredJerseys.ts): plays
// JERSEY_PROBE_SEASONS seasons of a random-players league with college on
// and writes, at each preseason, every school's retired numbers and the
// honors of every finished college career (its points against its school's
// bar) to JERSEY_PROBE_OUT.<season>.json, to check how often schools retire
// numbers against real ones. Skipped unless JERSEY_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.JERSEY_PROBE_OUT as string | undefined;
const SEASONS = Number(env.JERSEY_PROBE_SEASONS ?? 6);

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(Number(env.JERSEY_PROBE_SEED ?? 1));
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

test.skipIf(!OUT)("retired jerseys probe", { timeout: 7200_000 }, async () => {
	const fs = await importNode("node:fs");
	await createLeague(9901, true);
	const dump = async (season: number) => {
		await idb.cache.flush();
		const schools = (await idb.cache.teams.getAllSchools()).map((t: any) => ({
			tid: t.tid,
			name: t.name,
			prestige: t.prestige,
			retired: t.retiredJerseyNumbers ?? [],
		}));
		const prestige = new Map(schools.map((s) => [s.tid, s.prestige]));
		const careers = [];
		for (const p of await idb.league.getAll("players")) {
			if (
				isCollegeTid(p.tid) ||
				!p.stats.some((row: any) => isSchoolTid(row.tid))
			) {
				continue;
			}
			for (const h of await collegeHonors(p)) {
				careers.push({
					pid: p.pid,
					hof: p.hof === 1,
					last: Math.max(
						...p.stats
							.filter((row: any) => row.tid === h.tid)
							.map((row: any) => row.season),
					),
					...h,
					points: honorPoints(h),
					bar: honorBar(prestige.get(h.tid) ?? 50),
				});
			}
		}
		fs.writeFileSync(
			`${OUT}.${season}.json`,
			JSON.stringify({ season, schools, careers }),
		);
		const retired = schools.reduce((sum, s) => sum + s.retired.length, 0);
		console.log(
			`dumped ${season}: ${careers.length} careers, ${retired} retired`,
		);
	};
	await runSeasons({
		seasons: SEASONS,
		college: true,
		write: () => {},
		heapMB: () => 0,
		sizes: async () => ({}),
		atPreseason: async (season) => {
			await dump(season);
		},
	});
	await dump(9999);
});
