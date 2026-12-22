import type { LiveScore, MpLiveGame } from "../../common/types.ts";

// A GAME ON THIS DEVICE'S SCREEN IN 3D, BY THE LEAGUE'S CLOCK, as its picture
// has it. The clock takes a minute of a game in seconds on a short league day
// (common/clockGame.ts), and a play takes as long to watch as it does to
// play: its picture is into a play before the clock gets to it, and shows the
// shot go down as it does (court3d/clockReel.ts). So the game's own clock,
// watched, is not quite the even one every other game goes by - up to most of
// a minute of it ahead - and wherever the device says how it stands, the one
// being watched is the one it says: a game has one score and one clock on a
// screen. (Everybody else's is the league's, as ever.)
export type LiveShown = { gid: number; score: LiveScore };

export const asShown = (
	games: MpLiveGame[],
	shown: readonly LiveShown[],
): MpLiveGame[] => {
	const scoreOf = (gid: number) => shown.find((one) => one.gid === gid)?.score;
	return games.some(({ gid }) => scoreOf(gid))
		? games.map((game) => {
				const score = scoreOf(game.gid);
				return score ? { ...game, score } : game;
			})
		: games;
};
