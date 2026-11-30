import { test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	advanceSeasons,
	createArenaLeague,
} from "../../../test/arena/runLeague.ts";
import { game, phase, season, team } from "../index.ts";
import getSchedule from "../season/getSchedule.ts";
import { injuryTicksUntil } from "../game/calendarTicks.ts";
import { PLAYOFF_CLASSIC_DAYS_PER_DAY } from "../game/calendarTicks.ts";
import { getInjuryClock } from "../game/classicDays.ts";
import { calendarPlayThrough } from "../game/calendarPlayThrough.ts";
import {
	BASKETBALL_PLAYOFF_HCA_FACTOR,
	gameLengthFactor,
	homeCourtAdvantagePoints,
} from "../../../common/getGameSpread.ts";
import {
	BASKETBALL_MARGIN_SHRINK,
	MARGIN_SIGMA,
} from "../../../common/sportsbookOdds.ts";
import {
	simulatePlayoffBracket,
	type BracketMatchup,
} from "../../../common/sportsbookFutures.ts";
import {
	getTeamSpreadBias,
	SPREAD_BIAS_SD,
	spreadBiasPriorGames,
} from "../../util/getTeamSpreadBias.ts";
import { buildGameLinePricer } from "./gameLines.ts";
import { FUTURES_PLAYOFF_MODEL_ERROR, getLines } from "./getLines.ts";
import { bracketRatingsByDay, getLinesModelRatings } from "./futuresRatings.ts";

// THE PLAYOFF FUTURES AGAINST THE GAME LINES AND WHAT HAPPENED. Random leagues
// played into and through the playoffs by the real sim; every playoff night
// the whole board is taken - tonight's moneylines, the title and conference
// markets - with each series' score, and at the end who won every series.
// Scored by tools/playoffFuturesProbe.py: a team facing elimination tonight
// can never be a better title or conference bet than tonight's game, and the
// series markets (conference finals, Finals) are graded on the results.
// Never part of the normal run.
//
//   PLAYOFF_PROBE_OUT=/tmp/probe.jsonl PLAYOFF_PROBE_SEEDS=1,2 \
//   ARENA_LEAGUE='{"smartCpu":true,"nbaCalendar":true}' \
//     npx vitest run --project basketball \
//       src/worker/core/sportsbook/playoffFuturesProbe.test.ts
//
// Same seed, same season: the book never touches Math.random, so a code
// change compares on identical playoffs.

const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);
const conditions = {} as any;

const seriesState = async () => {
	const ps = await idb.cache.playoffSeries.get(g.get("season"));
	if (!ps) {
		return undefined;
	}
	const rnd = ps.currentRound;
	return {
		round: rnd,
		series:
			rnd < 0
				? []
				: (ps.series[rnd] ?? []).map((m) => [
						m.home.tid,
						m.home.won,
						m.away?.tid ?? -1,
						m.away?.won ?? 0,
						m.home.cid,
					]),
	};
};

// Every series in the round being played, priced two ways on the same night:
// the bracket as it was (one strength per team, its playoff overall averaged
// over six days a round still to play, no smart CPU play-through calls) and
// night by night off tonight's game-line pricer. Each entry: home, away, the
// score, P(home wins the series) old and new. Same league, same nights, so the
// two are graded on identical series.
const pairedSeries = async () => {
	const season = g.get("season");
	const ps = await idb.cache.playoffSeries.get(season);
	if (!ps || ps.currentRound < 0) {
		return [];
	}
	const rnd = ps.currentRound;
	const teams = (
		await team.getFormattedAll({
			attrs: [
				"tid",
				"cid",
				"disabled",
				"playThroughInjuries",
				"playThroughInjuryDays",
				"playThroughPlan",
			],
			seasonAttrs: ["won", "lost"],
			stats: ["pts", "oppPts", "gp"],
			season,
			showNoStats: true,
		})
	).filter((t) => !t.disabled);
	const seasonGames = await idb.merged.games.getAll({ season });
	const spreadBiases = await getTeamSpreadBias(season, seasonGames);
	const schedule = await getSchedule();
	const injuryClock = await getInjuryClock();
	const pricer = await buildGameLinePricer({
		activeTeams: teams as any,
		season,
		todayDay: schedule[0]?.day ?? 0,
		ticksUntil: injuryTicksUntil(schedule, injuryClock),
		calendar: calendarPlayThrough(schedule, injuryClock),
		spreadBiases,
	});
	const lengthFactor = gameLengthFactor(
		g.get("numPeriods"),
		g.get("quarterLength"),
	);
	const numGamesPlayoffSeries = g.get("numGamesPlayoffSeries");
	const roundsLeft = Math.max(1, numGamesPlayoffSeries.length - rnd);
	// The old ratings: as they were read before, with no play-through plan.
	const old = await getLinesModelRatings({
		teams: teams.map((t) => ({
			tid: t.tid,
			playThroughInjuries: t.playThroughInjuries,
		})),
		season,
		daysLeft: 6 * roundsLeft,
		inPlayoffs: true,
		spreadBiases,
		lengthFactor,
	});
	const onTonight = new Set<number>();
	for (const m of schedule) {
		if (m.day === schedule[0]!.day) {
			onTonight.add(m.homeTid);
			onTonight.add(m.awayTid);
		}
	}
	const matchups: BracketMatchup[] = (ps.series[rnd] ?? []).map((m) => ({
		home: { tid: m.home.tid, cid: m.home.cid, won: m.home.won },
		away: m.away
			? { tid: m.away.tid, cid: m.away.cid, won: m.away.won }
			: undefined,
		nextDay: !m.away || onTonight.has(m.home.tid) ? 0 : 1,
	}));
	const tids = matchups.flatMap((m) =>
		m.away ? [m.home.tid, m.away.tid] : [m.home.tid],
	);
	const meanGp =
		teams.reduce((sum, t) => sum + t.seasonAttrs.won + t.seasonAttrs.lost, 0) /
		teams.length;
	const k = spreadBiasPriorGames();
	const uncertainty = Math.hypot(
		SPREAD_BIAS_SD * Math.sqrt(k / (k + meanGp)),
		Math.sqrt(
			Math.max(0, FUTURES_PLAYOFF_MODEL_ERROR ** 2 - SPREAD_BIAS_SD ** 2),
		),
	);
	const seedOrder = new Map(
		[...teams]
			.sort(
				(a, b) =>
					b.seasonAttrs.won /
						Math.max(1, b.seasonAttrs.won + b.seasonAttrs.lost) -
					a.seasonAttrs.won /
						Math.max(1, a.seasonAttrs.won + a.seasonAttrs.lost),
			)
			.map((t, i) => [t.tid, i]),
	);
	const common = {
		matchups,
		startRound: rnd,
		numGamesPlayoffSeries,
		iterations: 4000,
		seed: 1 + rnd,
		ratingUncertainty: uncertainty,
		sigma: (MARGIN_SIGMA * Math.sqrt(lengthFactor)) / BASKETBALL_MARGIN_SHRINK,
		hcaPoints:
			homeCourtAdvantagePoints(g.get("homeCourtAdvantage")) *
			BASKETBALL_PLAYOFF_HCA_FACTOR *
			lengthFactor,
		seedOrder,
	};
	const before = simulatePlayoffBracket({
		...common,
		ratings: new Map(tids.map((tid) => [tid, old.get(tid)?.playoffs ?? 0])),
	});
	const after = simulatePlayoffBracket({
		...common,
		ratings: new Map(),
		ratingsByDay: bracketRatingsByDay({
			pricer,
			tids,
			numDays: numGamesPlayoffSeries
				.slice(rnd)
				.reduce((sum, games) => sum + games, 0),
			calendarDaysPerDay: injuryClock ? 1 / PLAYOFF_CLASSIC_DAYS_PER_DAY : 0,
			spreadBiases,
			lengthFactor,
		}),
	});
	return matchups
		.filter((m) => m.away)
		.map((m) => [
			m.home.tid,
			m.away!.tid,
			m.home.won,
			m.away!.won,
			before.seriesProb.get(m.home.tid)!,
			after.seriesProb.get(m.home.tid)!,
		]);
};

test.skipIf(!env.PLAYOFF_PROBE_OUT)(
	"playoff futures probe: record",
	{ timeout: 86_400_000 },
	async () => {
		const fs = await importNode("node:fs");
		await importNode("fake-indexeddb/auto");
		for (const seed of (env.PLAYOFF_PROBE_SEEDS ?? "1")
			.split(",")
			.map(Number)) {
			const realRandom = Math.random;
			Math.random = makeSeededRandom(seed);
			(idb as any).league = undefined;
			await createArenaLeague(40_000 + seed);
			const warmup = Number(env.PLAYOFF_PROBE_WARMUP ?? 0);
			if (warmup > 0) {
				if (g.get("phase") !== PHASE.PRESEASON) {
					await phase.newPhase(PHASE.PRESEASON, conditions);
				}
				await advanceSeasons(warmup);
			}
			await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
			while (g.get("phase") < PHASE.PLAYOFFS) {
				const left = await season.getDaysLeftSchedule();
				if (left === 0) {
					await phase.newPhase(PHASE.PLAYOFFS, conditions);
					break;
				}
				await game.play(left, conditions);
			}
			const nights: any[] = [];
			while (g.get("phase") === PHASE.PLAYOFFS) {
				const started = Date.now();
				const board = await getLines();
				const ms = Date.now() - started;
				const state = await seriesState();
				nights.push({
					...state,
					ms,
					games: board.games.map((gm) => [
						gm.home.tid,
						gm.away.tid,
						gm.moneyline.home,
						gm.moneyline.away,
						gm.spread.line,
					]),
					title: board.championship.map((r) => [r.tid, r.americanOdds]),
					conf: board.conferences.map((c) => [
						c.cid,
						c.teams.map((r) => [r.tid, r.americanOdds]),
					]),
					paired: await pairedSeries(),
				});
				await game.play(1, conditions);
			}
			const ps = await idb.cache.playoffSeries.get(g.get("season"));
			fs.appendFileSync(
				env.PLAYOFF_PROBE_OUT,
				JSON.stringify({
					seed,
					calendar: !!g.get("nbaCalendar"),
					numGamesPlayoffSeries: g.get("numGamesPlayoffSeries"),
					nights,
					results: (ps?.series ?? []).map((round) =>
						round.map((m) => [
							m.home.tid,
							m.home.won,
							m.away?.tid ?? -1,
							m.away?.won ?? 0,
						]),
					),
				}) + "\n",
			);
			Math.random = realRandom;
		}
	},
);
