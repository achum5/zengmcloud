import {
	COLA_ALPHA,
	COLA_OPT_OUT_PENALTY,
	PHASE,
} from "../../../common/constants.ts";
import type { Team } from "../../../common/types.ts";
import { assertDefined, groupByUnique, range } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import helpers from "../../util/helpers.ts";
import logEvent from "../../util/logEvent.ts";
import getNumPlayoffTeams from "../season/getNumPlayoffTeams.ts";

// All teams up to the final 3 rounds of playoffs
export const getNumColaLotteryTeams = async () => {
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;
	let numPlayoffTeams;
	if (numPlayoffRounds <= 3) {
		// This handles byes
		numPlayoffTeams = (await getNumPlayoffTeams(g.get("season")))
			.numPlayoffTeams;
	} else {
		// Final 3 rounds
		numPlayoffTeams = 2 ** 3;
	}

	return g.get("numActiveTeams") - numPlayoffTeams;
};

const logChange = (
	before: number,
	after: number,
	t: Team,
	direction: "increased" | "decreased",
	reason: string,
) => {
	const text = `The lottery chances for the <a href="${helpers.leagueUrl([
		"roster",
		`${t.abbrev}_${t.tid}`,
		g.get("season"),
	])}">${t.name}</a> ${direction} from ${before} to ${after}${reason}.`;

	logEvent({
		type: "draftLottery",
		text,
		showNotification: false,
		pids: [],
		tids: [t.tid],
		score: 0,
	});
};

// Champion gets their lottery chances multiplied by 0. Loser of the finals, 0.25. Loser of the semifinals, 0.5. Loser of the quarterfinals, 0.75.
export const PLAYOFF_FACTORS = [0.75, 0.5, 0.25, 0];

// Reaching the final three rounds is what costs a team its stockpile, and it is
// the same line that keeps a team out of the draw - getNumColaLotteryTeams
// counts everybody below it. One predicate, so the two cannot drift apart.
const playoffFactor = (playoffRoundsWon: number) => {
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;
	const offset = numPlayoffRounds - PLAYOFF_FACTORS.length + 1;
	if (playoffRoundsWon < 0) {
		return undefined;
	}
	return PLAYOFF_FACTORS[playoffRoundsWon - offset];
};

// Call this at the end of the playoffs
export const updateColaAfterPlayoffs = async () => {
	if (g.get("draftType") !== "cola") {
		return;
	}

	const season = g.get("season");
	const teamSeasons = await idb.merged.teamSeasons.getAll({ season });
	for (const row of teamSeasons) {
		const t = await idb.cache.teams.get(row.tid);
		assertDefined(t);
		if (t.draftLottery?.type !== "cola") {
			t.draftLottery = {
				type: "cola",
				chances: 0,
			};
		}

		// Chance changes compound (+= alpha, *= playoff factor), so this update
		// must run exactly once per team per season no matter how many times the
		// surrounding phase change executes (replay, race, double-trigger).
		if (t.draftLottery.updatedAfterPlayoffs === season) {
			continue;
		}
		t.draftLottery.updatedAfterPlayoffs = season;

		const before = t.draftLottery.chances;

		const factor = playoffFactor(row.playoffRoundsWon);
		if (factor !== undefined) {
			t.draftLottery.chances = Math.round(t.draftLottery.chances * factor);
			logChange(
				before,
				t.draftLottery.chances,
				t,
				"decreased",
				" due to their playoff success",
			);
		} else {
			t.draftLottery.chances += COLA_ALPHA;
			logChange(before, t.draftLottery.chances, t, "increased", "");
		}

		await idb.cache.teams.put(t);
	}
};

// Top 4 picks have their draft index multiplied by this amount
export const DRAFT_LOTTERY_FACTORS = [0, 0.25, 0.5, 0.75];

export const updateColaAfterLottery = async (tids: number[]) => {
	for (const [i, tid] of tids.entries()) {
		const factor = DRAFT_LOTTERY_FACTORS[i];
		if (factor === undefined) {
			continue;
		}

		const t = await idb.cache.teams.get(tid);
		assertDefined(t);
		if (t.draftLottery?.type !== "cola") {
			t.draftLottery = {
				type: "cola",
				chances: 0,
			};
		}
		const before = t.draftLottery.chances;
		t.draftLottery.chances = Math.round(t.draftLottery.chances * factor);
		await idb.cache.teams.put(t);

		logChange(
			before,
			t.draftLottery.chances,
			t,
			"decreased",
			` due to winning the ${helpers.ordinal(i + 1)} pick`,
		);
	}

	await chargeColaOptOuts();
};

// An opt out is declared before the draw and paid for after it. Charging it is
// separate from the draw itself because a COLA league can reach draft day
// without one - genOrder falls back to "noLottery" when too few teams hold a
// first rounder - and a flag left standing there would sit a team out for free,
// every season, forever.
export const chargeColaOptOuts = async () => {
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.draftLottery?.type === "cola" && t.draftLottery.optOut) {
			const before = t.draftLottery.chances;
			t.draftLottery.chances = Math.max(
				0,
				t.draftLottery.chances - COLA_OPT_OUT_PENALTY,
			);

			logChange(
				before,
				t.draftLottery.chances,
				t,
				"decreased",
				" due to opting out of the lottery",
			);

			delete t.draftLottery.optOut;

			await idb.cache.teams.put(t);
		}
	}
};

// This season's updates that have happened by now
const getColaProgress = async () => {
	const phase = g.get("phase");
	return {
		afterPlayoffs: phase > PHASE.PLAYOFFS,
		afterLottery:
			phase > PHASE.DRAFT_LOTTERY ||
			(await idb.merged.draftLotteryResults.get(g.get("season"))) !== undefined,
	};
};

// Switching from COLA to another draft type. A team's chances are the result of its whole history, opt outs included, which can't be worked out again exactly. So put them aside, in case the league switches back.
export const setColaAside = async () => {
	const progress = await getColaProgress();
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.draftLottery?.type === "cola") {
			t.colaAside = {
				chances: t.draftLottery.chances,
				season: g.get("season"),
				...progress,
			};
			delete t.draftLottery;
			await idb.cache.teams.put(t);
		}
	}
};

// The teams that got the top 4 picks of a season's draft, by pick
const getTop4Tids = async (season: number) => {
	const players = await idb.merged.players.getAll({ draftYear: season });
	const drafted = players.filter(
		(p) => p.draft.round === 1 && p.draft.pick >= 1 && p.draft.pick <= 4,
	);
	if (drafted.length < 4) {
		// The lottery might be over with some of them still to be drafted
		const draftLotteryResult = await idb.merged.draftLotteryResults.get(season);
		if (draftLotteryResult) {
			return draftLotteryResult.result.filter((row) => row.pick <= 4);
		}
	}

	return drafted.map((p) => ({ tid: p.draft.tid, pick: p.draft.pick }));
};

export const initializeCola = async () => {
	const teams = await idb.cache.teams.getAll();
	const teamsByTid = groupByUnique(teams, "tid");

	// Look back to the past 20 completed seasons
	const season = g.get("season");
	const progress = await getColaProgress();
	const offset = progress.afterPlayoffs ? 0 : -1;
	const seasons = [season - 20 + offset, season + offset] as const;

	const colaByTid: Record<number, number> = {};
	for (const t of teams) {
		if (t.colaAside) {
			colaByTid[t.tid] = t.colaAside.chances;
		}
	}

	// Chances put aside already include everything up to then
	const isAlreadyIncluded = (
		tid: number,
		eventSeason: number,
		event: "afterPlayoffs" | "afterLottery",
	) => {
		const aside = teamsByTid[tid]?.colaAside;
		return (
			aside !== undefined &&
			(eventSeason < aside.season ||
				(eventSeason === aside.season && aside[event]))
		);
	};

	for (const season of range(seasons[0], seasons[1] + 1)) {
		const teamSeasons = await idb.merged.teamSeasons.getAll({ season });
		if (teamSeasons.length === 0) {
			// No log of playoff history, so just skip this season
			continue;
		}

		// Increase/decrease based on playoff success
		for (const row of teamSeasons) {
			const t = teamsByTid[row.tid]!;
			if (t.disabled || isAlreadyIncluded(t.tid, season, "afterPlayoffs")) {
				continue;
			}

			let cola = colaByTid[t.tid] ?? 0;

			if (row.playoffRoundsWon < 0) {
				cola += COLA_ALPHA;
			} else {
				const numPlayoffRounds = g.get(
					"numGamesPlayoffSeries",
					row.season,
				).length;
				const offset = numPlayoffRounds - PLAYOFF_FACTORS.length + 1;
				const factor = PLAYOFF_FACTORS[row.playoffRoundsWon - offset];
				if (factor === undefined) {
					// In the lottery
					cola += COLA_ALPHA;
				} else {
					// In the final 3 rounds of playoffs
					cola = Math.round(cola * factor);
				}
			}

			colaByTid[t.tid] = cola;
		}

		// Decrease based on lotery success
		for (const { tid, pick } of await getTop4Tids(season)) {
			if (isAlreadyIncluded(tid, season, "afterLottery")) {
				continue;
			}
			const factor = DRAFT_LOTTERY_FACTORS[pick - 1];
			assertDefined(factor);
			colaByTid[tid] ??= 0;
			colaByTid[tid] = Math.round(colaByTid[tid] * factor);
		}
	}

	for (const t of teams) {
		if (t.disabled) {
			continue;
		}

		// type check is for importing leagues, cause this gets run but might already have a value
		if (t.draftLottery?.type !== "cola") {
			t.draftLottery = {
				type: "cola",
				chances: colaByTid[t.tid] ?? 0,
			};
		} else if (!t.colaAside) {
			continue;
		}

		delete t.colaAside;
		await idb.cache.teams.put(t);
	}
};
