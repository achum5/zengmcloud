import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PLAYER } from "../../common/constants.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";

// Realistic Draft Prospects in a played league: a random-players pro league
// (its college level on unless RP_PROBE_COLLEGE=0), the setting on with
// RP_PROBE_REALISTIC=1, played RP_PROBE_SEASONS seasons. At each draft
// lottery, every prospect in that season's class as one JSON line to
// RP_PROBE_OUT: his ratings then, where he came from (his college class
// year, or none: overseas or a made-up prospect) and his value. Skipped
// unless RP_PROBE_OUT is set. Classes from the first six seasons or so are
// mostly made-up draft prospects moved to college when the league began; the
// ones after are all college recruits. (realisticProspectsCalibration.test.ts
// has a quicker check without college games.)

const env = (globalThis as any).process?.env ?? {};
const OUT = env.RP_PROBE_OUT as string | undefined;
const SEASONS = Number(env.RP_PROBE_SEASONS ?? 6);
const SEED = Number(env.RP_PROBE_SEED ?? 1);
const COLLEGE = env.RP_PROBE_COLLEGE !== "0";
const REALISTIC = env.RP_PROBE_REALISTIC === "1";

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

const KEYS = [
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
	"pot",
] as const;

test.skipIf(!OUT)(
	"realistic draft classes probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		await createLeague(9100 + SEED, COLLEGE, {
			realisticDraftProspects: REALISTIC,
		});
		await runSeasons({
			seasons: SEASONS,
			college: COLLEGE,
			write: () => {},
			heapMB: () => undefined,
			sizes: async () => ({}),
			atDraftLottery: async (season) => {
				const prospects = (
					await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
				).filter((p) => p.draft.year === season);
				const lines = prospects.map((p) => {
					const r = p.ratings.at(-1) as any;
					return JSON.stringify({
						season,
						pid: p.pid,
						year:
							p.school?.exit === "draft"
								? season - p.school.year0 + 1
								: undefined,
						real: p.real ? 1 : undefined,
						age: season - p.born.year,
						value: Math.round(p.value * 10) / 10,
						r: Object.fromEntries(KEYS.map((key) => [key, r[key]])),
					});
				});
				fs.appendFileSync(OUT, lines.join("\n") + "\n");
				console.log(`season ${season}: ${prospects.length} prospects`);
			},
		});
	},
);
