import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { COLLEGE_RULES } from "../../worker/core/collegeLevel/sim.ts";
import { NON_PRO_TUNING } from "../../worker/core/collegeLevel/setup.ts";

// Pro + college probe: a random-players pro league with its college level
// on (PRO_COLLEGE_LEVEL=0 for the same league without it), played for
// PRO_COLLEGE_SEASONS seasons. One JSON line a season to PRO_COLLEGE_OUT:
// time, memory, database size by store, and a look at the college season.
// Skipped unless PRO_COLLEGE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.PRO_COLLEGE_OUT as string | undefined;
const SEASONS = Number(env.PRO_COLLEGE_SEASONS ?? 2);
const SEED = Number(env.PRO_COLLEGE_SEED ?? 1);
const COLLEGE = env.PRO_COLLEGE_LEVEL !== "0";
// PRO_COLLEGE_3PT: try another college threePointTendencyFactor.
if (env.PRO_COLLEGE_3PT) {
	COLLEGE_RULES.threePointTendencyFactor = Number(env.PRO_COLLEGE_3PT);
}

// PRO_COLLEGE_TUNE='{"rawTop":32,"slopeBelow":1}': try other non-pro
// ratings (setup.ts NON_PRO_TUNING) or college rules.
if (env.PRO_COLLEGE_TUNE) {
	const tune = JSON.parse(env.PRO_COLLEGE_TUNE);
	Object.assign(NON_PRO_TUNING, tune.nonPro ?? {});
	Object.assign(COLLEGE_RULES, tune.rules ?? {});
}

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

test.skipIf(!OUT)(
	"pro + college probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const t0 = performance.now();
		let profiling: any;
		await createLeague(8800 + SEED, COLLEGE);
		// PRO_COLLEGE_ATTRS='{"collegeRealignment":true}': league settings.
		if (env.PRO_COLLEGE_ATTRS) {
			const { league } = await import("../../worker/core/index.ts");
			await league.setGameAttributes(JSON.parse(env.PRO_COLLEGE_ATTRS));
		}
		fs.appendFileSync(
			OUT,
			JSON.stringify({
				created: true,
				secs: Math.round((performance.now() - t0) / 100) / 10,
				college: COLLEGE,
			}) + "\n",
		);
		await runSeasons({
			seasons: SEASONS,
			college: COLLEGE,
			// PRO_COLLEGE_SCHEDULE_OUT=dir: each season's college games as
			// dir/season-<season>.json (calendar audit).
			dumpSchedule: env.PRO_COLLEGE_SCHEDULE_OUT
				? (season, dump) => {
						fs.writeFileSync(
							`${env.PRO_COLLEGE_SCHEDULE_OUT}/season-${season}.json`,
							JSON.stringify(dump),
						);
					}
				: undefined,
			write: (line) => {
				fs.appendFileSync(OUT, JSON.stringify(line) + "\n");
			},
			heapMB: () =>
				Math.round((globalThis as any).process.memoryUsage().heapUsed / 1e6),
			sizes: async () => {
				const out: Record<string, unknown> = {};
				for (const store of Array.from(
					(idb.league as any).objectStoreNames as string[],
				)) {
					const rows = await (idb.league as any).getAll(store);
					const size = JSON.stringify(rows).length;
					if (size > 50000) {
						out[store] = [rows.length, Math.round(size / 1e5) / 10];
					}
				}
				return out;
			},
			// PRO_COLLEGE_PROFILE=<file>: a CPU profile of the last season.
			atPreseason: async (season, target) => {
				if (env.PRO_COLLEGE_PROFILE && !profiling && season === target - 1) {
					const inspector = await importNode("node:inspector/promises");
					profiling = new inspector.Session();
					profiling.connect();
					await profiling.post("Profiler.enable");
					await profiling.post("Profiler.setSamplingInterval", {
						interval: 2000,
					});
					await profiling.post("Profiler.start");
				}
			},
		});
		if (profiling) {
			const { profile } = await profiling.post("Profiler.stop");
			fs.writeFileSync(env.PRO_COLLEGE_PROFILE, JSON.stringify(profile));
		}
	},
);
