import { afterAll, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { draft, phase } from "../../worker/core/index.ts";
import {
	collectDraftProjectionDetails,
	draftProjectionDetails,
	draftProjections,
} from "../../worker/core/collegeLevel/draftProjection.ts";
import { getRecruits } from "../../worker/core/collegeLevel/recruiting.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { conditions, createLeague, runSeasons } from "./proCollegeRun.ts";

// Recruits' projected draft years (draftProjection.ts) against what
// happened: a played pro league with college, each recruiting class in
// DP_PROBE_CLASSES (season numbers from 1) projected when it arrives, then
// the league played on until every class is through college. Writes one
// JSON line per recruit to DP_PROBE_OUT: projected {year, pick} and actual
// {year, pick} (drafted) or none. Skipped unless DP_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.DP_PROBE_OUT as string | undefined;
const CLASSES = String(env.DP_PROBE_CLASSES ?? "1,7")
	.split(",")
	.map(Number);
const SEED = Number(env.DP_PROBE_SEED ?? 1);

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
	"draft projection probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		await createLeague(8803, true);
		const season1 = g.get("season");
		const projected = new Map<
			number,
			{
				cls: number;
				year?: number;
				pick?: number;
				stars: number;
				rank: number;
				byYear?: unknown;
			}
		>();
		const lastClass = Math.max(...CLASSES);
		const seasons = lastClass + 6;
		const opts = {
			college: true,
			write: () => {},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atDraft: async () => {
				await draft.runPicks({ type: "untilEnd" }, conditions);
			},
		};
		for (let i = 1; i <= seasons; i++) {
			if (g.get("phase") === PHASE.PRESEASON) {
				await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
			}
			if (CLASSES.includes(i)) {
				const season = g.get("season");
				const recruits = await getRecruits(season);
				const t0 = performance.now();
				collectDraftProjectionDetails(true);
				const proj = await draftProjections(recruits);
				fs.appendFileSync(
					`${OUT}.log`,
					`class ${season}: ${recruits.length} recruits, ${proj.size} projected, ${Math.round(performance.now() - t0)} ms\n`,
				);
				for (const p of recruits) {
					const x = proj.get(p.pid);
					projected.set(p.pid, {
						cls: season,
						year: x?.year,
						pick: x?.pick,
						stars: p.recruit!.stars,
						rank: p.recruit!.rank,
						byYear: draftProjectionDetails?.get(p.pid),
					});
				}
			}
			await runSeasons({ ...opts, seasons: 1 });
			fs.appendFileSync(
				`${OUT}.log`,
				`season ${i} done (${g.get("season")})\n`,
			);
		}
		const lines: string[] = [];
		for (const [pid, x] of projected) {
			const p =
				(await idb.cache.players.get(pid)) ??
				(await idb.league.get("players", pid));
			const drafted =
				p && p.tid !== PLAYER.UNDRAFTED && (p.draft.round ?? 0) > 0;
			lines.push(
				JSON.stringify({
					pid,
					...x,
					actual: drafted
						? {
								year: p.draft.year,
								pick:
									(p.draft.round - 1) * g.get("numActiveTeams") + p.draft.pick,
							}
						: undefined,
					gone: !p,
				}),
			);
		}
		fs.writeFileSync(OUT!, lines.join("\n"));
		console.log(`first season ${season1}`);
	},
);
