import { rowOfCollegeAwards } from "../../../common/college.ts";
import type { Awards, Conditions } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { getCollegeSeasonPlayers } from "../../db/merged/players.ts";
import { player } from "../index.ts";
import {
	getAwardsByPlayer,
	type PlayerAwardAs,
	updatePlayerAwards,
} from "./awardsByPlayer.ts";

// GOD MODE: a season's awards edited (Edit Award Winners). The winners taken
// off lose the award from their lists, the new ones get it, with the news.
// college: the college level's season (collegeLevel/awards.ts), its row keyed
// apart and its players' lists keeping its awards as it gives them.
export const updateAwards = async (
	newAwards: Pick<Awards, "awards" | "season">,
	conditions: Conditions,
	college?: {
		playerAwardAs: PlayerAwardAs;
	},
) => {
	const oldAwards = college
		? await idb.merged.awards.getCollege(newAwards.season)
		: await idb.merged.awards.get(newAwards.season);

	if (!oldAwards) {
		throw new Error("oldAwards not found");
	}

	const playersAll = college
		? await getCollegeSeasonPlayers(newAwards.season)
		: await idb.merged.players.getAll({
				activeSeason: newAwards.season,
			});
	const players = await player.formatAll(playersAll, {
		attrs: ["name", "pid"],
	});

	const awardsToDelete = getAwardsByPlayer(oldAwards.awards, players);
	const awardsToSave = getAwardsByPlayer(newAwards.awards, players);

	const row = {
		...oldAwards,
		...newAwards,
	};
	await idb.cache.awards.put(college ? rowOfCollegeAwards(row) : row);

	await updatePlayerAwards({
		awardsToDelete,
		awardsToSave,
		logEventInfo: {
			conditions,
		},
		season: newAwards.season,
		playerAwardAs: college?.playerAwardAs,
	});
};
