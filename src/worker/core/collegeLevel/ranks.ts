import { isSchoolTid, sidOfTid } from "../../../common/college.ts";
import { pollRanks } from "../../../common/collegeTypes.ts";
import g from "../../util/g.ts";

// Top 25 ranks beside school names (common/collegeTypes.ts pollRanks): now,
// by sid.
export const schoolRanksNow = () =>
	pollRanks(g.get("schoolPolls"), g.get("season"));

// A side's rank going into a game: kept on the game (collegeLevel/sim.ts),
// or for one played before ranks were kept, the poll out before its day.
export const gameRank = (
	game: {
		season: number;
		day?: number;
		teams: { tid: number; rank?: number }[];
	},
	i: number,
) => {
	const t = game.teams[i];
	if (!t || !isSchoolTid(t.tid)) {
		return undefined;
	}
	if (t.rank !== undefined) {
		return t.rank;
	}
	return pollRanks(g.get("schoolPolls"), game.season, game.day).get(
		sidOfTid(t.tid),
	);
};

// A school's games with each side's rank going in, for the pages that list
// them (copies: the games may be the cache's).
export const withGameRanks = <
	T extends {
		season: number;
		day?: number;
		teams: { tid: number; rank?: number }[];
	},
>(
	games: T[],
): T[] =>
	games.map((game) => {
		const ranks = game.teams.map((_, i) => gameRank(game, i));
		if (ranks.every((rank, i) => rank === game.teams[i]!.rank)) {
			return game;
		}
		return {
			...game,
			teams: game.teams.map((t, i) =>
				ranks[i] === undefined ? t : { ...t, rank: ranks[i] },
			),
		};
	});
