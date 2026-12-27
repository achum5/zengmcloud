import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { addDays } from "../../common/calendarDates.ts";
import type { Game, LiveShown } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { simRecapLeague, withSeededRandom } from "../../test/recapLeague.ts";
import { idb } from "../db/index.ts";
import {
	previewsOf,
	type HubPreview,
	type PreviewGame,
} from "./gamePreviews.ts";
import { computeStandingsAsOf } from "./getDayGamesForRecap.ts";
import { g } from "./index.ts";
import { inContext, previewContext } from "./previewContext.ts";

// A SEASON'S NIGHTS PREVIEWED BY THE REAL PATH: a seeded league played with
// the real engine, then each night's games told as they stood that morning.
//
// A short run is checked here. To read a long one:
//
//   PREVIEW_LOG=/tmp/previews.txt PREVIEW_DAYS=60 npx vitest --run \
//     --project basketball src/worker/util/gamePreviewsSimmed.test.ts
const nodeEnv: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const LOG = nodeEnv.PREVIEW_LOG;
const DAYS = Number(nodeEnv.PREVIEW_DAYS ?? 14);
const SEED = Number(nodeEnv.PREVIEW_SEED ?? 5);
const OPENING_NIGHT = "2026-10-20";

type Told = { day: number; games: PreviewGame[]; previews: HubPreview[] };
const nights: Told[] = [];
let savedLeague: unknown;

// The league as it was before a night: its players' seasons from their games
// till then, and who was hurt for it.
const asOf = (games: readonly Game[], day: number, season: number) => {
	const rows = new Map<number, any>();
	const hurt = new Map<number, any>();
	for (const game of games) {
		for (const t of game.teams) {
			for (const p of t.players as any[]) {
				if (game.day === day && !p.injury.newThisGame) {
					hurt.set(p.pid, p.injury);
				}
				if (game.day! < day && p.min > 0 && !game.playoffs) {
					const row = rows.get(p.pid) ?? {
						season,
						tid: t.tid,
						playoffs: false,
						gp: 0,
					};
					row.gp += 1;
					for (const key of ["pts", "orb", "drb", "ast", "tp", "stl", "blk"]) {
						row[key] = (row[key] ?? 0) + p[key];
					}
					rows.set(p.pid, row);
				}
			}
		}
	}
	return {
		player: (p: any) => ({
			...p,
			stats: [
				...p.stats.filter((row: any) => row.season < season),
				...(rows.has(p.pid) ? [rows.get(p.pid)] : []),
			],
			injury: hurt.get(p.pid) ?? { type: "Healthy", gamesRemaining: 0 },
		}),
		hides: () => false,
	} as unknown as LiveShown;
};

beforeAll(async () => {
	savedLeague = (idb as any).league;
	await withSeededRandom(SEED, async () => {
		const { season, lastDay } = await simRecapLeague({
			days: DAYS,
			seed: SEED,
			playoffs: true,
		});

		// Last season: a record for every team, and for some men another club.
		for (let tid = 0; tid < 30; tid++) {
			const row = (await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[season - 1, tid],
			))!;
			row.won = tid === 13 ? 66 : 17 + ((tid * 19) % 48);
			row.lost = 82 - row.won;
			row.playoffRoundsWon = tid === 13 ? 4 : row.won > 41 ? tid % 3 : -1;
			await idb.cache.teamSeasons.put(row);
		}
		for (const p of await idb.cache.players.getAll()) {
			if (p.pid % 7 === 0 && p.tid >= 0) {
				p.stats = [
					{
						season: season - 1,
						tid: (p.tid + 5) % 30,
						playoffs: false,
						gp: 80,
						pts: 1400,
						orb: 80,
						drb: 300,
						ast: 200,
					} as any,
				];
				await idb.cache.players.put(p);
			}
		}

		// (The names the league's teams have, as a loaded league's cache does.)
		g.setWithoutSavingToDB(
			"teamInfoCache",
			(await idb.cache.teams.getAll()).map((t) => ({
				abbrev: t.abbrev,
				disabled: false,
				imgURL: "",
				imgURLSmall: "",
				name: t.name,
				region: t.region,
			})),
		);

		const games = (await idb.cache.games.getAll()) as Game[];
		for (const game of games) {
			game.date = addDays(OPENING_NIGHT, game.day! - 1);
		}
		const schedule = idb.cache.schedule.getAll;
		const rowOf = (game: Game) => ({
			gid: game.gid,
			day: game.day!,
			date: game.date,
			homeTid: game.teams[0].tid,
			awayTid: game.teams[1].tid,
		});
		const seriesWon = (tid: number, opp: number, day: number) =>
			games.filter(
				(x) =>
					x.playoffs && x.day! < day && x.won.tid === tid && x.lost.tid === opp,
			).length;
		const playoffSeries = await idb.cache.playoffSeries.get(season);
		try {
			for (let day = 1; day <= lastDay; day++) {
				const tonight = games.filter((game) => game.day === day);
				const before = games.filter((game) => game.day! < day);
				if (tonight.length === 0) {
					continue;
				}
				const playoffs = !!tonight[0]!.playoffs;
				(idb.cache.schedule as any).getAll = async () =>
					games.filter((x) => x.day! >= day && !x.playoffs).map(rowOf);
				const round = playoffSeries?.series.findIndex((matchups) =>
					matchups.some((m) => m.gids?.includes(tonight[0]!.gid)),
				);
				if (playoffSeries && playoffs) {
					playoffSeries.currentRound = round!;
					await idb.cache.playoffSeries.put(playoffSeries);
				}
				const standings = await computeStandingsAsOf(season, day - 1, games);
				const context = await previewContext({
					college: false,
					games: before,
					liveShown: asOf(games, day, season),
					playoffs,
					season,
					standings: playoffs ? undefined : standings,
					toCome: tonight.map(rowOf),
				});
				const previews = tonight.map((game) => {
					const side = (tid: number, opp: number) => {
						const conf = standings.confs.find((c) =>
							c.teams.some((t) => t.tid === tid),
						)!;
						const row = conf.teams.find((t) => t.tid === tid)!;
						const info = g.get("teamInfoCache")[tid];
						return {
							tid,
							name: row.name || info?.name || "",
							region: row.region,
							won: row.won,
							lost: row.lost,
							...(playoffs
								? { series: seriesWon(tid, opp, day) }
								: {
										conf: conf.name,
										rank: row.rank,
										gb: row.gb,
										...(row.streak ? { streak: row.streak } : {}),
									}),
						};
					};
					const [home, away] = [game.teams[0].tid, game.teams[1].tid];
					return inContext(
						{
							gid: game.gid,
							home: side(home, away),
							away: side(away, home),
							...(playoffs ? { toWin: 4, finals: round === 3 } : {}),
						},
						context,
					);
				});
				nights.push({
					day,
					games: previews,
					previews: previewsOf(previews, LOG ? 15 : 6),
				});
			}
		} finally {
			(idb.cache.schedule as any).getAll = schedule;
		}
	});
	if (LOG) {
		const { writeFileSync } = await import(("node" + ":fs") as any);
		const text = nights.map(({ day, previews }) =>
			[
				`\nDAY ${day}`,
				...previews.map(
					(p) =>
						`${p.weight.toFixed(0).padStart(4)}  ${p.headline}${p.man ? `  [${p.man.name} ${p.man.pts.toFixed(1)}]` : ""}\n        ${p.text}`,
				),
			].join("\n"),
		);
		writeFileSync(LOG, text.join("\n"));
	}
}, 600_000);

afterAll(async () => {
	(idb as any).league = savedLeague;
	resetG();
	await resetCache();
});

describe("a season's previews", () => {
	const all = () => nights.flatMap((night) => night.previews);

	test("every one reads as written", () => {
		assert.isAbove(all().length, 60);
		for (const p of all()) {
			assert.notMatch(p.headline, /\.$/);
			assert.match(p.text, /\.$/);
			for (const text of [p.headline, p.text]) {
				assert.notMatch(
					text,
					/undefined|NaN|Infinity|\[object| {2}|^[a-z]|[{}]|(?<!No)\. [a-z]|\.\.|\bthe the\b/,
				);
			}
			assert.isAtMost(p.headline.length, 100, p.headline);
		}
	});

	test("nothing said twice under one headline", () => {
		for (const p of all()) {
			const said = [p.headline, ...p.text.split(/(?<=\.) (?=[A-Z])/)];
			assert.strictEqual(new Set(said).size, said.length, p.headline);
		}
	});
});
