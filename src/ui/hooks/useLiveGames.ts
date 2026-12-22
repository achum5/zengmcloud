import isEqual from "fast-deep-equal";
import { useMemo } from "react";
import type { LiveGameFacts, MpLiveGame } from "../../common/types.ts";
import { local } from "../util/local.ts";

// THE GAMES BEING PLAYED LIVE (mpLiveGames), for what shows them. On a league
// night there's a dozen at once, every one's clock moving every second: each
// of these is drawn again only when what it asked for changes, so a second
// going by redraws the scores on a page and not the page.

// One of them, as it stands.
export const useLiveGame = (gid: number | undefined): MpLiveGame | undefined =>
	local(
		(state) =>
			gid === undefined
				? undefined
				: state.mpLiveGames.find((game) => game.gid === gid),
		isEqual,
	);

// Its score (home, away).
export const useLivePts = (
	gid: number | undefined,
): [number, number] | undefined =>
	local(
		(state) =>
			gid === undefined
				? undefined
				: state.mpLiveGames.find((game) => game.gid === gid)?.score?.pts,
		isEqual,
	);

// Something of how it's going (common/liveFacts.ts).
export const useLiveFacts = <T>(
	gid: number,
	pick: (facts: LiveGameFacts) => T,
): T | undefined =>
	local((state) => {
		const facts = state.mpLiveGames.find((game) => game.gid === gid)?.facts;
		return facts ? pick(facts) : undefined;
	}, isEqual);

// What it went in with: colors, records, network.
export const useLiveGoingIn = (gid: number | undefined) =>
	local((state) =>
		gid === undefined ? undefined : state.mpLiveGamesGoingIn[gid],
	);

export const useNumLiveGames = () => local((state) => state.mpLiveGames.length);

// Which games are, and the league mate playing each (none, for one on the
// league's clock).
const sameGames = (a: readonly MpLiveGame[], b: readonly MpLiveGame[]) =>
	a.length === b.length &&
	a.every((game, i) => {
		const other = b[i]!;
		return game.gid === other.gid && game.byName === other.byName;
	});
export const useWhosLive = (): ReadonlyMap<number, string | undefined> => {
	const games = local((state) => state.mpLiveGames, sameGames);
	return useMemo(
		() => new Map(games.map((game) => [game.gid, game.byName])),
		[games],
	);
};
