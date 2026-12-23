import { PHASE } from "../../../common/constants.ts";
import {
	gradeSeriesPick,
	sameSeries,
	type SeriesMarket,
	type SeriesScore,
} from "../../../common/seriesBets.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";

// GRADING A SERIES BET: on the bracket's own count of the games won, as soon as
// how the series stands decides it. The game that decided it goes on the bet
// (`decidedGid`), so it's shown, and paid, with that game: not before the final
// buzzer when it's being played live.

const findSeries = async ({ season, tids }: SeriesMarket) => {
	const playoffSeries = await idb.merged.playoffSeries.get(season);
	for (const [round, matchups] of (playoffSeries?.series ?? []).entries()) {
		for (const { away, home } of matchups) {
			if (away && sameSeries([home.tid, away.tid], tids)) {
				const wonBy = (tid: number) =>
					(tid === home.tid ? home.won : away.won) ?? 0;
				return {
					bestOf: g.get("numGamesPlayoffSeries", season)[round] ?? 7,
					won: tids.map(wonBy) as SeriesScore,
				};
			}
		}
	}
};

export const gradeSeries = async (
	m: SeriesMarket,
): Promise<"won" | "lost" | "void" | undefined> => {
	const series = await findSeries(m);
	const over =
		g.get("season") > m.season ||
		(g.get("season") === m.season && g.get("phase") > PHASE.PLAYOFFS);
	return (
		(series && gradeSeriesPick(m.pick, m.tids, series.bestOf, series.won)) ??
		// (Not in the bracket any more, or never finished: it can't be decided.)
		(over || !series ? "void" : undefined)
	);
};

// The bet with the game that decided it on it, if its box score is still here.
export const withDecidingGame = async (
	m: SeriesMarket,
): Promise<SeriesMarket> => {
	const series = await findSeries(m);
	if (!series) {
		return m;
	}
	const isOne = (game: {
		season: number;
		playoffs?: boolean;
		teams: { tid: number }[];
	}) =>
		game.season === m.season &&
		!!game.playoffs &&
		sameSeries([game.teams[0]!.tid, game.teams[1]!.tid], m.tids);
	let games = (await idb.cache.games.getAll()).filter(isOne);
	if (games.length === 0) {
		games = (await idb.merged.games.getAll({ season: m.season })).filter(isOne);
	}
	const won: SeriesScore = [0, 0];
	for (const { gid, won: winner } of games.sort((a, b) => a.gid - b.gid)) {
		won[winner.tid === m.tids[0] ? 0 : 1] += 1;
		if (gradeSeriesPick(m.pick, m.tids, series.bestOf, won) !== undefined) {
			return { ...m, decidedGid: gid };
		}
	}
	return m;
};
