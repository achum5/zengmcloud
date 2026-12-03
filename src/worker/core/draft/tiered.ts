import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import type { Team, TeamFiltered } from "../../../common/types.ts";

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

export const TIERED_NUM_TO_PICK = 7;

const TIER_SIZES = [7, 7, 4, 4, 4];
const TIER_BALLS = [10, 7, 4, 2, 1];
const BONUS_PER_DRY_YEAR = 0.125;

// Teams that reach the conference finals: the last 2 rounds of the playoffs
export const getNumTieredFinalFour = (numPlayoffRounds: number) => {
	return numPlayoffRounds >= 2 ? 4 : 2 ** Math.max(0, numPlayoffRounds);
};

export const getTieredFinalFourRoundsWon = (numPlayoffRounds: number) => {
	return Math.max(0, numPlayoffRounds - 2);
};

// Balls for each lottery team by record (worst first). Other league sizes keep
// the same shape: tier sizes scale with the number of lottery teams.
export const getTieredChances = (numLotteryTeams: number) => {
	const total = TIER_SIZES.reduce((sum, size) => sum + size, 0);
	const exact = TIER_SIZES.map((size) => (size * numLotteryTeams) / total);
	const sizes = exact.map(Math.floor);
	let left = numLotteryTeams - sizes.reduce((sum, size) => sum + size, 0);
	const byRemainder = exact
		.map((x, i) => ({ i, remainder: x - Math.floor(x) }))
		.sort((a, b) => b.remainder - a.remainder || a.i - b.i);
	for (const { i } of byRemainder) {
		if (left <= 0) {
			break;
		}
		sizes[i]! += 1;
		left -= 1;
	}

	return sizes.flatMap((size, i) =>
		new Array<number>(size).fill(TIER_BALLS[i]!),
	);
};

const roundBalls = (balls: number) => Math.round(balls * 1000) / 1000;

// Teams tied on record share their balls evenly, like the NBA does. teams must
// be in lottery order (worst record first).
export const shareTiedChances = (
	chances: number[],
	teams: TeamFiltered<[], ["pts", "winp"], any, number>[],
) => {
	const usePts = g.get("pointsFormula", "current") !== "";

	let start = 0;
	while (start < chances.length) {
		const record = (i: number) => {
			const t = teams[i];
			return usePts ? t?.seasonAttrs.pts : t?.seasonAttrs.winp;
		};
		let end = start + 1;
		while (end < chances.length && record(end) === record(start)) {
			end += 1;
		}
		if (end - start > 1) {
			const each = roundBalls(
				Math.sumPrecise(chances.slice(start, end)) / (end - start),
			);
			chances.fill(each, start, end);
		}
		start = end;
	}
};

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
				chances[i]! * (1 + BONUS_PER_DRY_YEAR * getDryYears(t)),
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

// Switching to the tiered lottery: everybody starts with no bonus. Teams that
// already have a count keep it (an imported league).
export const initializeTiered = async () => {
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.draftLottery && t.draftLottery.type !== "tiered") {
			delete t.draftLottery;
			await idb.cache.teams.put(t);
		}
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
