import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../common/random.ts";
import { PHASE, PLAYER } from "../common/constants.ts";
import type { Player } from "../common/types.ts";
import { idb } from "../worker/db/index.ts";
import { g } from "../worker/util/index.ts";
import { last } from "../common/utils.ts";
import { team } from "../worker/core/index.ts";
import { createLeague, runSeasons } from "./college/proCollegeRun.ts";

// Daily progs league probe: a random-players league played DAILY_PROBE_SEASONS
// seasons with daily progs on (DAILY_PROBE_ON=0 for the same league with
// BBGM's preseason progs), DAILY_PROBE_COLLEGE=1 with its college level on.
// One JSON line a season to DAILY_PROBE_OUT when the year closes (draft
// lottery): ratings by age, the year's change by age, stars, team spread,
// players whose year never closed, and at opening night the players in a
// year and each age's ovr then, to set the two runs side by side (2026-12-18,
// seeds 1-2, 20 seasons: the year's change by age within noise of BBGM's).
// ~45 s a season, ~5 GB by the 20th. Skipped unless DAILY_PROBE_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.DAILY_PROBE_OUT as string | undefined;
const SEASONS = Number(env.DAILY_PROBE_SEASONS ?? 20);
const SEED = Number(env.DAILY_PROBE_SEED ?? 1);
const ON = env.DAILY_PROBE_ON !== "0";
const COLLEGE = env.DAILY_PROBE_COLLEGE === "1";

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

const round2 = (x: number) => Math.round(100 * x) / 100;
const mean = (xs: number[]) =>
	xs.length > 0 ? round2(xs.reduce((a, b) => a + b, 0) / xs.length) : null;
const ovrOf = (p: Player) => last(p.ratings).ovr;
const ageOf = (p: Player, season: number) => season - p.born.year;
const AGES = [
	19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35,
];
const ageKey = (age: number) =>
	age <= AGES[0]! ? AGES[0]! : age >= AGES.at(-1)! ? AGES.at(-1)! : age;

const pros = async () =>
	(
		await idb.cache.players.indexGetAll("playersByTid", [
			PLAYER.FREE_AGENT,
			Infinity,
		])
	).filter((p) => p.tid < 100000);

const byAge = (
	list: Player[],
	season: number,
	value: (p: Player) => number,
) => {
	const groups = new Map<number, number[]>();
	for (const p of list) {
		const key = ageKey(ageOf(p, season));
		groups.set(key, [...(groups.get(key) ?? []), value(p)]);
	}
	return Object.fromEntries(
		AGES.map((age) => [
			age,
			[groups.get(age)?.length ?? 0, mean(groups.get(age) ?? [])],
		]),
	);
};

// Each player's ovr when the last year closed, by pid.
let lastClose = new Map<number, number>();
let opening = new Map<number, number>();
let openingLine: Record<string, unknown> = {};

test.skipIf(!OUT)(
	"daily progs league probe",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (line: unknown) =>
			fs.appendFileSync(OUT, JSON.stringify(line) + "\n");
		await createLeague(7700 + SEED, COLLEGE, { dailyProgs: ON });
		write({ created: true, on: ON, college: COLLEGE, seed: SEED });
		let seasonLine: any;
		await runSeasons({
			seasons: SEASONS,
			college: COLLEGE,
			heapMB: () =>
				Math.round(
					((globalThis as any).process.memoryUsage().heapUsed as number) / 1e6,
				),
			sizes: async () => ({}),
			write: (snap: any) => {
				seasonLine = { secs: snap.secs, phaseSecs: snap.phaseSecs };
			},
			afterPhase: async (ph: number) => {
				if (ph !== PHASE.PRESEASON) {
					return;
				}
				// Opening night.
				const season = g.get("season");
				const list = await pros();
				const all = await idb.cache.players.getAllWithSchools();
				opening = new Map(list.map((p) => [p.pid, ovrOf(p)]));
				openingLine = {
					inYear: all.filter((p) => p.dailyProgs?.season === season).length,
					schoolInYear: all.filter(
						(p) => p.dailyProgs?.season === season && p.tid >= 100000,
					).length,
					withOpening: list.filter((p) => last(p.ratings).opening).length,
					pros: list.length,
				};
			},
			atDraftLottery: async (season: number) => {
				const list = await pros();
				const all = await idb.cache.players.getAllWithSchools();
				const ovrs = list.map(ovrOf).sort((a, b) => b - a);
				const teams = new Map<number, Player[]>();
				for (const p of list) {
					if (p.tid >= 0) {
						teams.set(p.tid, [...(teams.get(p.tid) ?? []), p]);
					}
				}
				const teamOvrs = [...teams.values()].map((players) =>
					team.ovr(
						players.map((p) => ({
							pid: p.pid,
							injury: { type: "Healthy", gamesRemaining: 0 },
							value: p.value,
							ratings: {
								ovr: ovrOf(p),
								ovrs: last(p.ratings).ovrs,
								pos: last(p.ratings).pos,
							},
						})),
					),
				);
				const teamMean = teamOvrs.reduce((a, b) => a + b, 0) / teamOvrs.length;
				const yearChange = list.filter((p) => lastClose.has(p.pid));
				const seasonShape = list.filter((p) => opening.has(p.pid));
				write({
					season,
					on: ON,
					...seasonLine,
					...openingLine,
					// Players still in a year after it closed (should be 0).
					leftInYear: all.filter((p) => p.dailyProgs).length,
					n: list.length,
					mean: mean(ovrs),
					top1: ovrs[0],
					top10: mean(ovrs.slice(0, 10)),
					top50: mean(ovrs.slice(0, 50)),
					count60: ovrs.filter((x) => x >= 60).length,
					count65: ovrs.filter((x) => x >= 65).length,
					count70: ovrs.filter((x) => x >= 70).length,
					teamSd: round2(
						Math.sqrt(
							teamOvrs.reduce((a, b) => a + (b - teamMean) ** 2, 0) /
								teamOvrs.length,
						),
					),
					ovrByAge: byAge(list, season, ovrOf),
					potByAge: byAge(list, season, (p) => last(p.ratings).pot),
					// Last close to this one, same players.
					changeByAge: byAge(
						yearChange,
						season,
						(p) => ovrOf(p) - lastClose.get(p.pid)!,
					),
					// Opening night to this close, same players.
					inSeasonByAge: byAge(
						seasonShape,
						season,
						(p) => ovrOf(p) - opening.get(p.pid)!,
					),
				});
				lastClose = new Map(list.map((p) => [p.pid, ovrOf(p)]));
			},
		} as any);
	},
);
