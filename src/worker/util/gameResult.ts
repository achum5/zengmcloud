import type { Game } from "../../common/types.ts";

// A game down to how it came out: what standings, records and lines are
// worked out from. A Game is one; a season of box scores kept only for its
// results is kept as these.
type SideResult = Pick<Game["teams"][number], "tid" | "pts" | "sPts" | "ovr">;
export type GameResult = Pick<
	Game,
	| "gid"
	| "day"
	| "date"
	| "playoffs"
	| "overtimes"
	| "neutralSite"
	| "spread"
	| "numPeriods"
> & { teams: [SideResult, SideResult] };

const side = ({ tid, pts, sPts, ovr }: SideResult): SideResult => ({
	tid,
	pts,
	sPts,
	ovr,
});

export const gameResult = (game: GameResult): GameResult => ({
	gid: game.gid,
	day: game.day,
	date: game.date,
	playoffs: game.playoffs,
	overtimes: game.overtimes,
	neutralSite: game.neutralSite,
	spread: game.spread,
	numPeriods: game.numPeriods,
	teams: [side(game.teams[0]), side(game.teams[1])],
});
