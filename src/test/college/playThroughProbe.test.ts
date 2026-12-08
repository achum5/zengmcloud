import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../../worker/db/index.ts";
import { createLeague, runSeasons } from "./proCollegeRun.ts";
import {
	collegePlayThroughWatch,
	type Stage,
} from "../../worker/core/smartCpu/collegePlayThrough.ts";
import { smartClock } from "../../worker/core/smartCpu/clock.ts";
import { isSchoolTid } from "../../common/college.ts";

// CPU schools' calls on their hurt players (smartCpu/collegePlayThrough.ts),
// a season or more of a random-players league with its college level and
// the smart CPU on: by where the season is, how often a man with so many
// games left plays, what the calls cost, and (from the box scores) the
// games hurt men played. COLLEGE_PT_OFF=1: the schools keep the default
// (never play hurt), the A/B's other side. Writes one JSON line a season to
// COLLEGE_PT_OUT; skipped unless it's set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.COLLEGE_PT_OUT as string | undefined;
const SEASONS = Number(env.COLLEGE_PT_SEASONS ?? 1);
const SEED = Number(env.COLLEGE_PT_SEED ?? 1);

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
	collegePlayThroughWatch.onCall = undefined;
	collegePlayThroughWatch.off = undefined;
});

type Tally = Record<string, { calls: number; plays: number }>;

test.skipIf(!OUT)(
	"college play through probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		collegePlayThroughWatch.off = env.COLLEGE_PT_OFF === "1";
		await createLeague(9100 + SEED, true, { smartCpu: true });
		let tally: Tally = {};
		// Each man's call at each count of games left (a night can be weighed
		// again before it's played, and a school's off night again): the last.
		const calls = new Map<
			string,
			{ stage: Stage; kind?: string; days: number; limit: number }
		>();
		collegePlayThroughWatch.onCall = (call) => {
			calls.set(`${call.pid}:${call.days}`, call);
		};
		const flush = () => {
			for (const call of calls.values()) {
				const bucket = call.days <= 2 ? "1-2" : call.days <= 5 ? "3-5" : "6-10";
				const stage =
					call.stage === "regular"
						? call.kind === "conf"
							? "regular conf"
							: "regular nonconf"
						: call.stage;
				for (const k of [stage, `${stage} ${bucket}`]) {
					const t = (tally[k] ??= { calls: 0, plays: 0 });
					t.calls += 1;
					t.plays += call.limit >= call.days ? 1 : 0;
				}
			}
			calls.clear();
		};
		await runSeasons({
			seasons: SEASONS,
			college: true,
			write: (line: any) => {
				fs.appendFileSync(
					OUT,
					JSON.stringify({ secs: line.secs, phaseSecs: line.phaseSecs }) + "\n",
				);
			},
			heapMB: () => 0,
			sizes: async () => ({}),
			atDraftLottery: async (season: number) => {
				flush();
				// Box scores: college games a hurt man played in, by kind.
				const played: Record<string, number> = {};
				const hurtGames: Record<string, number> = {};
				for (const game of await idb.merged.games.getAll({
					collegeSeason: season,
				})) {
					if (!isSchoolTid(game.teams[0].tid)) {
						continue;
					}
					const kind = (game as any).kind ?? "?";
					for (const t of game.teams) {
						for (const p of t.players) {
							const inj = (p as any).injuryAtStart ?? p.injury;
							if (inj && inj.gamesRemaining > 0 && !inj.newThisGame) {
								hurtGames[kind] = (hurtGames[kind] ?? 0) + 1;
								if (p.min > 0) {
									played[kind] = (played[kind] ?? 0) + 1;
								}
							}
						}
					}
				}
				const clock = Object.fromEntries(
					Object.entries(smartClock)
						.filter(
							([k]) => k.startsWith("college play through") && !k.includes("@"),
						)
						.map(([k, v]) => [k, { n: v.n, ms: Math.round(v.ms) }]),
				);
				fs.appendFileSync(
					OUT,
					JSON.stringify({
						season,
						off: collegePlayThroughWatch.off,
						tally,
						hurtGames,
						played,
						clock,
					}) + "\n",
				);
				tally = {};
			},
		} as any);
	},
);
