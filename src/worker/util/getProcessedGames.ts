import { idb } from "../db/index.ts";
import type { Game } from "../../common/types.ts";
import { isAllStarGame } from "../../common/specialGames.ts";
import { isSchoolTid } from "../../common/college.ts";
import { withGameRanks } from "../core/collegeLevel/ranks.ts";

/**
 * Generate a game log list.
 *
 * @memberOf helpers
 * @param {string} abbrev Abbrev of the team for the list of games.
 * @param {number} season Season for the list of games.
 * @param {number} gid Integer game ID for the box score (a negative number means no box score), which is used only for highlighting the relevant entry in the list.
 * @param {Array.<Object>} gid Array of already-loaded games. If this is not empty, then only new games that are not already in this array will be passed to the callback.
 * @return {Promise.<Array.<Object>>} Resolves to a list of game objects.
 */
export const getProcessedGames = async ({
	tid,
	season,
	loadedGames = [],
	includeAllStarGame = false,
}: {
	tid: number;
	season: number;
	loadedGames?: Game[];
	includeAllStarGame?: boolean;
}) => {
	let maxGid;

	if (loadedGames[0]) {
		maxGid = loadedGames[0].gid; // Load new games
	} else {
		maxGid = -1; // Load all games
	}

	// A school's (college games, saved as pro games). Newest first by day: an
	// early-season event's later rounds are drawn, and numbered, after the
	// schedule, so its games' gids aren't in the order they're played (and
	// the new ones are the ones not loaded yet, whatever their gids).
	if (isSchoolTid(tid)) {
		const loaded = new Set(loadedGames.map((gm) => gm.gid));
		// (Each side with its Top 25 rank going in.)
		return withGameRanks(
			(await idb.merged.games.getAll({ schoolTid: tid, season }))
				.filter((gm) => !loaded.has(gm.gid))
				.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid),
		);
	}

	// Only keep new games involving this team, rather than every game this season
	const games = await idb.merged.games.getAll(
		{ season },
		{
			filter: (gm) =>
				gm.gid > maxGid &&
				(gm.teams[0].tid === tid ||
					gm.teams[1].tid === tid ||
					(includeAllStarGame &&
						isAllStarGame(gm.teams[0].tid, gm.teams[1].tid))),
		},
	);

	// Newest first
	return games.reverse();
};
