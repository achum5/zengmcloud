// THE GAMES A DEVICE IS LIKELY TO WATCH NEXT, the likeliest first, of a
// night's games (see the worker api's courtGamesAhead, which the 3D court
// stages them ahead from - court3d/ahead.ts): its own team's (`userTid`),
// then a league-mate's game it is being asked to watch (`offered`), then
// those on now on the league's clock (`live`, as the scores along the top
// have them: any of them a tap away), then any other team that is its own (`own` - in a league played on this device
// alone, the others it has; in one shared with league-mates, none: each of
// theirs is a user's team too, but not this device's). Ben's iPhone, 12-18:
// every user's team's game taken by its gid, a league-mate's staged ahead as
// he opened his own, which was not begun.
export const gamesLikeliestWatched = (
	night: readonly { gid: number; teams: readonly { tid: number }[] }[],
	userTid: number,
	own: readonly number[],
	offered: number | undefined,
	live: readonly number[] = [],
): number[] => {
	const playing = (tids: readonly number[]) =>
		night
			.filter((game) => game.teams.some((t) => tids.includes(t.tid)))
			.map((game) => game.gid);
	return [
		...new Set([
			...playing([userTid]),
			...(offered !== undefined ? [offered] : []),
			...live,
			...playing(own),
		]),
	];
};
