// LIVE LINES CALIBRATION HARNESS - how the live lines are measured against the
// engine, kept runnable for when either changes.
//
// Skipped unless LIVE_CALIBRATION is set (to a folder to write to). It makes a
// league of random players, plays LIVE_CALIBRATION_GAMES games between its
// teams (default 1,000), stops each at LIVE_CALIBRATION_STOPS moments (default
// 4) and, from what a live game's row says of that moment and nothing else
// (common/liveFacts.ts gameSoFar), plays the rest LIVE_CALIBRATION_SIMS times
// (default 40). Each moment is a line of <seed>.jsonl: how the game stood, how
// it ended, and what the engine and the formulas (common/liveOdds.ts) said.
// `python3 tools/liveCalibration.py folder/*.jsonl` grades them.
import { test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { PHASE } from "../../../common/constants.ts";
import { player, team } from "../index.ts";
import GameSim from "../GameSim.basketball/index.ts";
import { processTeam } from "../game/loadTeams.ts";
import { createRandomPlayers } from "../league/create/createRandomPlayers.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { getGameSpread } from "../../../common/getGameSpread.ts";
import { pregameLineupSynergy } from "../GameSim.basketball/synergy.ts";
import { encodeBoxLog, encodeTimeline } from "../../util/gameTimeline.ts";
import { gameSoFar, liveBook } from "../../../common/liveFacts.ts";
import { clockGame, clockGameScore } from "../../../common/clockGame.ts";
import { mulberry32 } from "../../../common/sportsbookOdds.ts";

const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const OUT = env.LIVE_CALIBRATION;
const GAMES = Number(env.LIVE_CALIBRATION_GAMES ?? 1000);
const STOPS = Number(env.LIVE_CALIBRATION_STOPS ?? 4);
const SIMS = Number(env.LIVE_CALIBRATION_SIMS ?? 40);
const SEED = Number(env.LIVE_CALIBRATION_SEED ?? 1);
const NUM_TEAMS = 30;
const STATS = ["min", "pts", "trb", "ast", "stl", "blk", "tp", "tov"] as const;

test.skipIf(!OUT || __SPORT !== "basketball")(
	"live lines vs the engine",
	{ timeout: 7_200_000 },
	async () => {
		const fs = await import(("node" + ":fs") as any);
		fs.mkdirSync(OUT!, { recursive: true });
		const file = `${OUT}/${SEED}.jsonl`;
		fs.writeFileSync(file, "");
		const realRandom = Math.random;
		Math.random = mulberry32(SEED * 7919);
		try {
			resetG();
			g.setWithoutSavingToDB("numActiveTeams", NUM_TEAMS);
			g.setWithoutSavingToDB("numTeams", NUM_TEAMS);
			g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
			g.setWithoutSavingToDB("userTids", []);
			if (env.LIVE_CALIBRATION_SMART) {
				g.setWithoutSavingToDB("smartLateGame", true);
			}
			const teams: any[] = [];
			for (let tid = 0; tid < NUM_TEAMS; tid++) {
				teams.push(
					team.generate({
						tid,
						cid: 0,
						did: 0,
						region: `Region${tid}`,
						name: `Name${tid}`,
						abbrev: `T${tid}`,
						pop: 1,
						imgURL: "",
					} as any),
				);
			}
			const players = await createRandomPlayers({
				activeTids: teams.map((t) => t.tid),
				onlyFreeAgents: false,
				scoutingLevel: DEFAULT_LEVEL,
				teams,
			});
			await resetCache({ players, teams, draftPicks: [] });
			for (let tid = 0; tid < NUM_TEAMS; tid++) {
				const t = (await idb.cache.teams.get(tid))!;
				await idb.cache.teamSeasons.add(team.genSeasonRow(t) as any);
			}
			for (const p of await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			])) {
				await player.updateValues(p);
				p.injury = { type: "Healthy", gamesRemaining: 0 };
				await idb.cache.players.put(p);
			}
			const sides: any[] = [];
			for (let tid = 0; tid < NUM_TEAMS; tid++) {
				const t = await idb.cache.teams.get(tid);
				const ts = await idb.cache.teamSeasons.indexGet(
					"teamSeasonsBySeasonTid",
					[g.get("season"), tid],
				);
				const ps = await idb.cache.players.indexGetAll("playersByTid", tid);
				sides.push(await processTeam(t!, ts!, ps));
			}
			const syn = sides.map((t) => pregameLineupSynergy(t.player)!);
			const play = (home: number, away: number, soFar?: any): any =>
				new GameSim({
					gid: 1,
					day: 1,
					teams: helpers.deepCopy([sides[home], sides[away]]) as any,
					doPlayByPlay: false,
					homeCourtFactor: 1,
					neutralSite: false,
					allStarGame: false,
					baseInjuryRate: g.get("injuryRate"),
					soFar,
				} as any).run();

			for (let k = 0; k < GAMES; k++) {
				const home = Math.floor(Math.random() * NUM_TEAMS);
				const away =
					(home + 1 + Math.floor(Math.random() * (NUM_TEAMS - 1))) % NUM_TEAMS;
				const result = play(home, away);
				const row = {
					...encodeTimeline(result.timeline),
					boxLog: encodeBoxLog(result.timeline),
					numPeriods: 4,
					onClock: { tipAt: 0, msPerMinute: 1000 },
					teams: result.team.map((t: any) => ({
						players: t.player.map((p: any) => ({
							pid: p.id,
							name: p.name,
							pos: p.pos,
							injury: { newThisGame: p.newInjury },
						})),
					})),
				} as any;
				const spread = getGameSpread({
					ovr0: sides[home].ovr,
					ovr1: sides[away].ovr,
					homeCourtAdvantage: g.get("homeCourtAdvantage"),
					neutralSite: false,
					numPeriods: 4,
					quarterLength: 12,
					synergyDiff: syn[home]! - syn[away]!,
				})!;
				const book = liveBook(row)!;
				const game = clockGame(row)!;
				const final = [result.team[0].stat.pts, result.team[1].stat.pts];
				for (let s = 0; s < STOPS; s++) {
					// (A quarter of them in the last three minutes, and one of a game
					// that had an overtime in the first of those. Never by how long
					// the game went: that would say how it ended.)
					const regulation = book.periodEnds[3]!;
					const extra = book.periodEnds[4];
					const played =
						s === 0 && extra !== undefined
							? Math.floor(
									regulation + 1 + Math.random() * (extra - regulation - 1),
								)
							: Math.random() < 0.25
								? Math.floor(regulation - 180 * Math.random())
								: Math.floor(Math.random() * regulation);
					const period = game.periods.findIndex((p) => played <= p.to);
					const { from, to, startsAt, endsAt } = game.periods[period]!;
					const now =
						startsAt +
						((played - from + 0.01) / (to - from)) * (endsAt - startsAt);
					const score = clockGameScore(game, now);
					const soFar = gameSoFar(book, score)!;
					const sims: any[] = [];
					for (let i = 0; i < SIMS; i++) {
						sims.push(play(home, away, soFar));
					}
					const pts = sims.map((x) => x.team.map((t: any) => t.stat.pts));
					const men = (SIMS > 0 ? [0, 1] : []).flatMap((t) =>
						soFar.teams[t as 0 | 1]
							.map((man) => {
								const line = (x: any) => {
									const { stat } = x.team[t].player.find(
										(p: any) => p.id === man.pid,
									);
									return { ...stat, trb: stat.orb + stat.drb };
								};
								const end = line(result);
								const all = sims.map(line);
								const sofar: any = {
									...man,
									min: man.spans.reduce((a, [x, y]) => a + (y - x) / 60, 0),
								};
								return {
									out: man.out,
									...Object.fromEntries(
										STATS.map((stat) => [
											stat,
											[
												sofar[stat],
												all.reduce((a, x) => a + x[stat], 0) / SIMS,
												end[stat],
												all.filter((x) => x[stat] < end[stat]).length / SIMS,
												all.filter((x) => x[stat] <= end[stat]).length / SIMS,
											].map((x) => Math.round(1000 * x) / 1000),
										]),
									),
								};
							})
							.filter((man: any) => man.min[1] >= 8),
					);
					fs.appendFileSync(
						file,
						`${JSON.stringify({
							home,
							away,
							spread,
							period: soFar.period,
							left: soFar.left,
							pts: score.pts,
							ball: soFar.ball,
							final,
							ot: result.overtimes,
							sims: pts,
							simsOt:
								sims.filter((x) => x.overtimes > 0).length / Math.max(1, SIMS),
							men,
						})}\n`,
					);
				}
			}
		} finally {
			Math.random = realRandom;
		}
	},
);
