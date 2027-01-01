import { PLAYER_GAME_STATS } from "../../common/constants.ts";
import type { Game } from "../../common/types.ts";
import formatScoreWithShootout from "../../common/formatScoreWithShootout.ts";
import getWinner from "../../common/getWinner.ts";
import { defineView } from "../util/defineView.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { getCommon, playerCollege } from "./player.ts";
import { filterPlayerStats } from "../../common/filterPlayerStats.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	ALL_STAR_GAME_ABBREV,
	isAllStarTid,
} from "../../common/specialGames.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { gameRank } from "../core/collegeLevel/ranks.ts";
import { statsRowsAt } from "../../common/college.ts";

const processInputs = (params: RouteParams<"playerGameLog">) => {
	return {
		pid: params.pid !== undefined ? Number.parseInt(params.pid) : undefined,
		season: validateSeason(params.season),
		// The college side: his college career's game log.
		college: params.page === "college" && !!g.get("collegeLevel"),
	};
};

export default defineView({
	id: "playerGameLog",
	processInputs,
	load: async ({
		inputs: { pid, season, college },
		updateEvents,
		prevInputs,
	}) => {
		if (
			updateEvents.has("firstRun") ||
			prevInputs?.pid !== pid ||
			prevInputs?.season !== season ||
			prevInputs?.college !== college ||
			prevInputs?.season === g.get("season")
		) {
			// (The college side: the same page on his college lines.)
			const level = college ? "college" : "pro";
			const topStuff = await getCommon(pid, season, "player_game_log", level);

			if (topStuff.type === "error") {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage: topStuff.errorMessage,
				};
				return returnValue;
			}

			const seasonsWithStats = Array.from(
				new Set(
					topStuff.player.stats
						.filter((row) => row.gp! > 0)
						.map((row) => row.season),
				),
			).reverse();
			// (The Pro/College switch: his game log on the other side, its newest
			// season.)
			const otherSideSeason = g.get("collegeLevel")
				? statsRowsAt(topStuff.pRaw.stats, college ? "pro" : "college")
						.filter((row) => (row.gp ?? 0) > 0)
						.at(-1)?.season
				: undefined;

			// In school now: the top of the page as his player page's.
			const inSchool = g.get("collegeLevel")
				? (await playerCollege(topStuff.pRaw))?.current
				: undefined;
			const superCols = [
				{
					title: "",
					colspan: 7,
				},
			];
			const stats: string[] = [];

			const allStats = Array.from(
				new Set(Object.values(PLAYER_GAME_STATS).flatMap((x) => x.stats)),
			);

			// (Not a game still being played live - see util/liveGameGate.ts.)
			const hidden =
				season === g.get("season") ? (await getLiveGate()).hidden : undefined;

			// Only keep games this player played in, rather than every game this season
			// (Whose game it was is asked first: a past season's box scores are
			// packed, and only his own teams' need opening.)
			const tids = new Set(
				topStuff.player.stats
					.filter((row) => row.season === season)
					.map((row) => row.tid),
			);
			const playedIn = (game: Game) =>
				!hidden?.has(game.gid) &&
				(tids.size === 0 ||
					game.teams.some((t) => tids.has(t.tid) || isAllStarTid(t.tid))) &&
				game.teams.some((t) => t.players.some((p) => p.pid === pid));
			// (College games are read a school at a time: his schools that
			// season, from his college lines.)
			const games = college
				? (
						await Promise.all(
							Array.from(
								new Set(
									topStuff.player.stats
										.filter((row) => row.season === season && row.tid >= 0)
										.map((row) => row.tid),
								),
								(schoolTid) =>
									idb.merged.games.getAll(
										{ schoolTid, season },
										{ filter: playedIn },
									),
							),
						)
					)
						.flat()
						.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid)
				: await idb.merged.games.getAll({ season }, { filter: playedIn });

			// Which of these games have a saved live play-by-play, so the game log can
			// offer a per-game "Highlights" reel (basketball only - the reel filters
			// basketball play types). One durable-keys lookup, not a per-game probe.
			let replayGids: Set<number> | undefined;
			if (__SPORT === "basketball") {
				try {
					const keys = await idb.league.getAllKeys("liveGamePlayByPlay");
					replayGids = new Set(keys as number[]);
				} catch {
					// Store missing / read failed - just no highlights buttons.
				}
			}

			const abbrevsByTid: Record<number, string> = {};
			const getAbbrev = async (tid: number) => {
				if (isAllStarTid(tid)) {
					return ALL_STAR_GAME_ABBREV;
				}

				let abbrev = abbrevsByTid[tid];
				if (abbrev === undefined) {
					const info = await getTeamInfoBySeason(tid, season);
					abbrev = info?.abbrev ?? "???";
					abbrevsByTid[tid] = abbrev;
				}
				return abbrev;
			};

			let showDecisionColumn = false;

			const gameLog = [];
			for (const game of games) {
				let row = game.teams[0].players.find((p) => p.pid === pid);
				let t0: 0 | 1 = 0;
				if (!row) {
					row = game.teams[1].players.find((p) => p.pid === pid);
					t0 = 1;
				}
				if (!row) {
					continue;
				}

				const t1 = t0 === 0 ? 1 : 0;

				const winner = getWinner(game.teams);
				const result = winner === t0 ? "W" : winner === t1 ? "L" : "T";

				const overtimeText = helpers.overtimeText(
					game.overtimes,
					game.numPeriods,
				);
				const overtimes = overtimeText === "" ? "" : ` (${overtimeText})`;

				const processed = processPlayerStats(row, allStats);
				const p = {
					...row,
					processed,
				};

				let types = [];
				for (const [type, { stats }] of Object.entries(PLAYER_GAME_STATS)) {
					if (filterPlayerStats(p, stats, type)) {
						types.push(type);
					}
				}
				if (__SPORT === "baseball") {
					// bestPos is career, would be better to look at just this season, but that should very rarely matter
					if (
						(topStuff.bestPos === "SP" || topStuff.bestPos === "RP") &&
						types.includes("pitching") &&
						types.includes("batting")
					) {
						// Primarily a pitcher, so show pitching stats first - keep in sync with player.ts
						types = types.map((type) => {
							if (type === "pitching") {
								return "batting";
							}

							if (type === "batting") {
								return "pitching";
							}

							return type;
						});
					}
				}

				const tid = game.teams[t0].tid;
				const oppTid = game.teams[t1].tid;

				const abbrev = await getAbbrev(tid);
				const oppAbbrev = await getAbbrev(oppTid);

				const gameStats: Record<string, number> & {
					seasonStats?: Record<string, number>;
				} = {};
				for (const type of types) {
					const info = PLAYER_GAME_STATS[type]!;

					// Filter gets rid of dupes, like how fmbLost appears for both Passing and Rushing in FBGM
					const newStats = info.stats.filter((stat) => !stats.includes(stat));

					if (newStats.length > 0) {
						stats.push(...newStats);
						superCols.push({
							title: info.name,
							colspan: newStats.length,
						});
					}

					for (const stat of info.stats) {
						gameStats[stat] = p.processed[stat];
					}

					if (__SPORT === "baseball") {
						const extraBaseballStats = ["w", "l", "sv", "bs", "hld"];
						gameStats.seasonStats = {};
						for (const key of extraBaseballStats) {
							gameStats.seasonStats[key] = p.seasonStats[key];
							gameStats[key] = p[key];
							if (gameStats[key]! > 0) {
								showDecisionColumn = true;

								// seasonStats is from before game, so add to reflect after game
								gameStats.seasonStats[key]! += gameStats[key]!;
							}
						}
					}
				}

				const record = {
					won: 0,
					lost: 0,
					tied: 0,
					otl: 0,
					seed: undefined as number | undefined,
					oppSeed: undefined as number | undefined,
					wonConf: undefined as number | undefined,
					lostConf: undefined as number | undefined,
				};
				const playoffsInfo = game.playoffs
					? game.teams[t0].playoffs
					: undefined;
				if (playoffsInfo) {
					record.won = playoffsInfo.won;
					record.lost = playoffsInfo.lost;
					record.seed = playoffsInfo.seed;
					record.oppSeed = game.teams[t1].playoffs?.seed;
				} else if (!game.playoffs || college) {
					// (A college postseason game: the school's record after it.)
					for (const key of [
						"won",
						"lost",
						"tied",
						"otl",
						// (A school's conference record too.)
						"wonConf",
						"lostConf",
					] as const) {
						const value = game.teams[t0][key];
						if (value !== undefined) {
							record[key] = value;
						}
					}
				}

				gameLog.push({
					gid: game.gid,
					away: t0 === 1,
					hasReplay: replayGids?.has(game.gid) ?? false,
					tid,
					abbrev,
					oppTid,
					oppAbbrev,
					// (A school's Top 25 rank going in.)
					oppRank: gameRank(game, t1),
					result: `${result} ${formatScoreWithShootout(game.teams[t0], game.teams[t1])}${overtimes}`,
					diff: game.teams[t0].pts - game.teams[t1].pts,
					playoffs: game.playoffs,
					stats: gameStats,
					injury: row.injury,
					...record,
				});
			}

			if (showDecisionColumn && superCols[1]) {
				superCols[1].colspan += 1;
			}

			return {
				...topStuff,
				college,
				inSchool,
				otherSideSeason,
				showDecisionColumn,
				gameLog,
				numGamesPlayoffSeries: college
					? [1]
					: g.get("numGamesPlayoffSeries", season),
				season,
				seasonsWithStats,
				stats,
				superCols: superCols.length > 2 ? superCols : undefined,
			};
		}
	},
});
