import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import type {
	ByConf,
	PlayoffSeries,
	PlayoffSeriesTeam,
	Team,
} from "../../../common/types.ts";
import { getNextRoundMatchups } from "../season/playoffBracket.ts";
import {
	TIERED_BONUS_PER_DRY_YEAR,
	TIERED_NUM_TO_PICK,
	getTieredChances,
} from "../../../common/tieredLottery.ts";

// Tiered lottery (Alex and Dominic's rules): every team that doesn't reach the
// conference finals (the final four) is in a draw for the top 7 picks. Balls
// go purely by record among them: the worst 7 get 10 each, the next 7 get 7,
// then 4 teams get 4, 4 get 2 and 4 get 1 (with 30 teams, 26 in the lottery,
// 147 balls). Everybody not drawn picks by record, worst first, and after
// them the final four: conference finals losers by record, the finals loser,
// the champion.
//
// Bonus balls: each straight season a team is in the lottery without its pick
// landing in the top 7 adds 12.5% to its balls the next time, no cap. A top 7
// pick or a conference finals trip wipes it. It belongs to the team the pick
// came from, wherever the pick went.

export { TIERED_NUM_TO_PICK, getTieredChances };

// Teams that reach the conference finals: the last 2 rounds of the playoffs
export const getNumTieredFinalFour = (numPlayoffRounds: number) => {
	return numPlayoffRounds >= 2 ? 4 : 2 ** Math.max(0, numPlayoffRounds);
};

export const getTieredFinalFourRoundsWon = (numPlayoffRounds: number) => {
	return Math.max(0, numPlayoffRounds - 2);
};

// Until the conference finals are set, who'd be in them as things stand: in every series the team that's ahead goes through, or the better record if it's level or hasn't started. tidsByRecord has the best record first.
export const projectTieredFinalFour = async ({
	byConf,
	reseed,
	series,
	tidsByRecord,
}: {
	byConf: ByConf;
	reseed: boolean;
	series: PlayoffSeries["series"];
	tidsByRecord: number[];
}) => {
	const finalFourRound = getTieredFinalFourRoundsWon(series.length);

	const ranks = new Map(tidsByRecord.map((tid, i) => [tid, i]));
	const byRecord = (a: PlayoffSeriesTeam, b: PlayoffSeriesTeam) =>
		(ranks.get(a.tid) ?? ranks.size) - (ranks.get(b.tid) ?? ranks.size);

	let round = Math.min(
		finalFourRound,
		Math.max(
			0,
			series.findLastIndex((matchups) => matchups.length > 0),
		),
	);
	let matchups = series[round] ?? [];
	while (round < finalFourRound) {
		const teamsWon = matchups.map(({ home, away }) => {
			const homeAhead =
				!away || (home.won - away.won || byRecord(away, home)) > 0;

			// Nobody has won anything in the next round yet
			return { ...(homeAhead ? home : away), won: 0 };
		});
		matchups = await getNextRoundMatchups({
			orderAcrossConfs: (teams) => teams.toSorted(byRecord),
			playoffsByConf: byConf,
			reseed,
			teamsWon,
		});
		round += 1;
	}

	return matchups.flatMap(({ home, away }) =>
		away ? [home.tid, away.tid] : [home.tid],
	);
};

const roundBalls = (balls: number) => Math.round(balls * 1000) / 1000;

// Straight seasons without a top 7 pick or a conference finals trip that count
// toward this season's lottery. Once this season's lottery has updated the
// count, the one from before it still applies to this season.
export const getDryYears = (t: Pick<Team, "draftLottery">) => {
	if (t.draftLottery?.type !== "tiered") {
		return 0;
	}
	if (t.draftLottery.season === g.get("season")) {
		return t.draftLottery.dryYearsBefore ?? 0;
	}
	return t.draftLottery.dryYears;
};

export const applyTieredBonus = (
	chances: number[],
	teams: Pick<Team, "draftLottery">[],
) => {
	for (let i = 0; i < chances.length; i++) {
		const t = teams[i];
		if (t) {
			chances[i] = roundBalls(
				chances[i]! * (1 + TIERED_BONUS_PER_DRY_YEAR * getDryYears(t)),
			);
		}
	}
};

// After the lottery: teams whose own pick landed in the top 7 and teams in the
// conference finals start over, everybody else adds a season. Safe to run
// again for the same season (a lottery run twice counts once).
export const updateTieredAfterLottery = async (drawnTids: number[]) => {
	const season = g.get("season");
	const finalFourRoundsWon = getTieredFinalFourRoundsWon(
		g.get("numGamesPlayoffSeries", season).length,
	);
	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	);
	const playoffRoundsWonByTid = new Map(
		teamSeasons.map((ts) => [ts.tid, ts.playoffRoundsWon]),
	);

	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.disabled) {
			continue;
		}

		const dryYearsBefore = getDryYears(t);
		const reset =
			drawnTids.includes(t.tid) ||
			(playoffRoundsWonByTid.get(t.tid) ?? -1) >= finalFourRoundsWon;

		t.draftLottery = {
			type: "tiered",
			dryYears: reset ? 0 : dryYearsBefore + 1,
			season,
			dryYearsBefore,
		};
		await idb.cache.teams.put(t);
	}
};

// The teams whose own picks went in the top 7 of a season's draft, from the
// lottery result, the draft picks and the drafted players. undefined if any of
// those picks can't be found, so that season can't be counted.
const getTopPickOriginalTids = async (season: number, numPicks: number) => {
	const byPick = new Map<number, number>();
	const add = (pick: number | undefined, originalTid: number) => {
		if (pick !== undefined && pick >= 1 && pick <= numPicks) {
			byPick.set(pick, originalTid);
		}
	};

	const draftLotteryResult = await idb.merged.draftLotteryResults.get(season);
	for (const row of draftLotteryResult?.result ?? []) {
		add(row.pick, row.originalTid);
	}
	for (const dp of await idb.cache.draftPicks.getAll()) {
		if (dp.season === season && dp.round === 1 && dp.pick > 0) {
			add(dp.pick, dp.originalTid);
		}
	}
	if (byPick.size < numPicks) {
		for (const p of await idb.merged.players.getAll({ draftYear: season })) {
			if (p.draft.round === 1) {
				add(p.draft.pick, p.draft.originalTid);
			}
		}
	}

	if (byPick.size < numPicks) {
		return;
	}
	return new Set(byPick.values());
};

// Dry years carried over from the league's past, counted the same way
// updateTieredAfterLottery counts them: going back from the last lottery, each
// season a team didn't make the conference finals and its own pick didn't land
// in the top 7 adds one, until one where it did, or the team or its draft
// isn't on record.
export const getPastDryYears = async () => {
	const currentSeason = g.get("season");

	const seasonData = new Map<
		number,
		| {
				roundsWonByTid: Map<number, number>;
				finalFourRoundsWon: number;
				topPickTids: Set<number>;
		  }
		| undefined
	>();
	const getSeasonData = async (season: number) => {
		if (!seasonData.has(season)) {
			const teamSeasons = await idb.merged.teamSeasons.getAll({ season });
			const topPickTids =
				teamSeasons.length > 0
					? await getTopPickOriginalTids(
							season,
							Math.min(TIERED_NUM_TO_PICK, teamSeasons.length),
						)
					: undefined;
			seasonData.set(
				season,
				topPickTids
					? {
							roundsWonByTid: new Map(
								teamSeasons.map((ts) => [ts.tid, ts.playoffRoundsWon]),
							),
							finalFourRoundsWon: getTieredFinalFourRoundsWon(
								g.get("numGamesPlayoffSeries", season).length,
							),
							topPickTids,
						}
					: undefined,
			);
		}
		return seasonData.get(season);
	};

	// This season counts once its lottery is done
	let lastSeason: number | undefined;
	if (
		g.get("phase") >= PHASE.DRAFT_LOTTERY &&
		(await getSeasonData(currentSeason))
	) {
		lastSeason = currentSeason;
	} else if (await getSeasonData(currentSeason - 1)) {
		lastSeason = currentSeason - 1;
	}

	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);

	const countFrom = async (startSeason: number) => {
		const dryYears = new Map<number, number>();
		const counting = new Set(teams.map((t) => t.tid));
		for (let season = startSeason; counting.size > 0; season--) {
			const data = await getSeasonData(season);
			if (!data) {
				break;
			}
			for (const tid of counting) {
				const roundsWon = data.roundsWonByTid.get(tid);
				if (
					roundsWon === undefined ||
					roundsWon >= data.finalFourRoundsWon ||
					data.topPickTids.has(tid)
				) {
					counting.delete(tid);
				} else {
					dryYears.set(tid, (dryYears.get(tid) ?? 0) + 1);
				}
			}
		}
		return dryYears;
	};

	const dryYearsByTid = new Map<
		number,
		{ dryYears: number; dryYearsBefore: number }
	>();
	if (lastSeason !== undefined) {
		// The count as of the last lottery, and as of the one before it
		const after = await countFrom(lastSeason);
		const before = await countFrom(lastSeason - 1);
		for (const t of teams) {
			dryYearsByTid.set(t.tid, {
				dryYears: after.get(t.tid) ?? 0,
				dryYearsBefore: before.get(t.tid) ?? 0,
			});
		}
	}

	return { lastSeason, dryYearsByTid };
};

// Switching to the tiered lottery: teams carry over the dry years they already
// have in the league's history (getPastDryYears). Teams that already have a
// count keep it (an imported league).
export const initializeTiered = async () => {
	const { lastSeason, dryYearsByTid } = await getPastDryYears();
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.draftLottery?.type === "tiered") {
			continue;
		}

		const past = dryYearsByTid.get(t.tid);
		if (t.disabled || !past || lastSeason === undefined) {
			if (t.draftLottery) {
				delete t.draftLottery;
				await idb.cache.teams.put(t);
			}
			continue;
		}

		t.draftLottery = {
			type: "tiered",
			dryYears: past.dryYears,
			season: lastSeason,
			dryYearsBefore: past.dryYearsBefore,
		};
		await idb.cache.teams.put(t);
	}
};

export const disableTiered = async () => {
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.draftLottery?.type === "tiered") {
			delete t.draftLottery;
			await idb.cache.teams.put(t);
		}
	}
};
