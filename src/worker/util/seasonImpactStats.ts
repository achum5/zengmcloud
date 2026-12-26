import { isSchoolTid } from "../../common/college.ts";
import type { Game, Player } from "../../common/types.ts";
import { computeImpactStats } from "./impactStats.basketball.ts";
import g from "./g.ts";

// RAPM, EPM and DARKO (impactStats.basketball.ts) of these pros, from this
// season's games of one kind.
export const seasonImpactStats = ({
	players,
	games,
	playoffs,
}: {
	players: readonly Pick<Player, "pid" | "born" | "stats">[];
	games: readonly Game[];
	playoffs: boolean;
}) => {
	const season = g.get("season");
	return computeImpactStats({
		players,
		games: games.filter(
			(game) => game.season === season && !!game.playoffs === playoffs,
		),
		playoffs,
		season,
		isPro: (tid) => !isSchoolTid(tid),
	});
};
