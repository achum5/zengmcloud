import {
	tourneyGameLine,
	tourneyGamesOfRows,
	type CollegeTourneyGame,
} from "../../../common/collegeTourneyNames.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";

// WHICH TOURNAMENT A COLLEGE GAME IS IN, its region and round and each
// side's seed (common/collegeTourneyNames.ts tourneyGameInRow), for every
// page that labels one: from the season's tournament rows, with the School
// Info file's names (the game's own without one).

export const collegeTourneyGames = async (
	season: number,
): Promise<Map<number, CollegeTourneyGame>> =>
	tourneyGamesOfRows(
		await idb.merged.playoffSeries.getCollege(season),
		g.get("collegeTourneyNames"),
	);

// One game's, or undefined (a regular season game, or not a college game).
export const collegeTourneyGame = async (gid: number, season: number) => {
	if (!g.get("collegeLevel") || !isCollegeGid(gid)) {
		return undefined;
	}
	return (await collegeTourneyGames(season)).get(gid);
};

// What a game's card, box score and header show: the tournament's line
// ("NCAA Tournament · East · First Round") and each side's seed, and where
// the line links: its tournament's page (none: the national one's).
export type TourneyLabel = {
	tourney?: string;
	tourneyPage?: string;
};

// A game (a copy) with its line, and each side with its seed.
export const withTourney = <
	T extends { gid: number; teams: readonly { tid: number }[] },
>(
	game: T,
	games: Map<number, CollegeTourneyGame>,
): T & TourneyLabel => {
	const info = games.get(game.gid);
	if (!info) {
		return game;
	}
	return {
		...game,
		tourney: tourneyGameLine(info),
		...(info.page !== undefined ? { tourneyPage: info.page } : {}),
		teams: game.teams.map((t) => {
			const seed = info.seeds?.[t.tid];
			return seed !== undefined ? { ...t, seed } : t;
		}),
	} as T & TourneyLabel;
};

// The same, in place, for a box score being put together.
export const addTourney = async (game: {
	gid: number;
	season: number;
	teams: { tid: number; seed?: number }[];
	tourney?: string;
	tourneyPage?: string;
}) => {
	try {
		const info = await collegeTourneyGame(game.gid, game.season);
		if (!info) {
			return;
		}
		game.tourney = tourneyGameLine(info);
		if (info.page !== undefined) {
			game.tourneyPage = info.page;
		}
		for (const t of game.teams) {
			const seed = info.seeds?.[t.tid];
			if (seed !== undefined) {
				t.seed = seed;
			}
		}
	} catch (error) {
		// Cosmetic: the game just isn't labeled.
		console.error(error);
	}
};
