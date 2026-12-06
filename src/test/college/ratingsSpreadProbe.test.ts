import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { RATINGS } from "../../common/constants.ts";
import { SCHOOL_TID_OFFSET } from "../../common/college.ts";

// Ratings spread probe: plays a pro + college league and writes, each
// preseason, every pro roster player's and every school player's ratings row
// to RATINGS_PROBE_OUT/season-<season>.json, to fit the college colour scale
// (common/ratingsColorScale.ts). Skipped unless RATINGS_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.RATINGS_PROBE_OUT as string | undefined;
const SEASONS = Number(env.RATINGS_PROBE_SEASONS ?? 3);
const SEED = Number(env.RATINGS_PROBE_SEED ?? 1);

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

const keys = ["ovr", "pot", ...RATINGS] as const;
const row = (r: any) => keys.map((key) => r[key]);

test.skipIf(!OUT)(
	"ratings spread probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		fs.mkdirSync(OUT, { recursive: true });
		await createLeague(9800 + SEED, true);
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: async () => {},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atPreseason: async () => {
				const season = g.get("season");
				const college = (await collegeLevelPlayers())
					.filter((p) => p.school && p.school.exit === undefined)
					.map((p) => row(p.ratings.at(-1)));
				const pro = (
					await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
				)
					.filter((p) => p.tid < SCHOOL_TID_OFFSET)
					.map((p) => row(p.ratings.at(-1)));
				fs.writeFileSync(
					`${OUT}/season-${season}.json`,
					JSON.stringify({ season, keys, college, pro }),
				);
				console.log(
					`season ${season}: ${pro.length} pro, ${college.length} college`,
				);
			},
		});
	},
);
