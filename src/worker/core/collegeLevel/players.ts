import {
	collegeTidOf,
	isCollegeTid,
	SCHOOL_TID_OFFSET,
} from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";

// The college level's players are saved as BBGM saves a team's (conversion
// step 8): one on a school's roster has its tid, everyone else at the
// college level (recruits, signees not enrolled yet, transfers in the
// portal) PLAYER.COLLEGE. See collegeTidOf in common/college.ts.

// Everyone at the college level now: schools' rosters, then the rest.
export const collegeLevelPlayers = async (): Promise<Player[]> => [
	...(await idb.cache.players.indexGetAll("playersByTid", [
		SCHOOL_TID_OFFSET,
		Infinity,
	])),
	...(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)),
];

// His tid from where he is (his school, his recruiting, his class): true if
// it changed, for the caller to put him.
export const placeCollegePlayer = (
	p: Pick<Player, "tid" | "school" | "recruit">,
	season = g.get("season"),
) => {
	if (!isCollegeTid(p.tid)) {
		return false;
	}
	const tid = collegeTidOf(p, season);
	if (tid === p.tid) {
		return false;
	}
	p.tid = tid;
	return true;
};

// Everyone at the college level where he belongs: run whenever rosters
// change in bulk (signing day, the portal, a new season, turning it on).
export const placeCollegePlayers = async () => {
	const season = g.get("season");
	for (const p of await collegeLevelPlayers()) {
		if (placeCollegePlayer(p, season)) {
			await idb.cache.players.put(p);
		}
	}
};
