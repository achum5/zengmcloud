import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import type { School } from "../../common/collegeTypes.ts";
import type { Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { lineupOrder, playingTimeOf } from "../core/collegeLevel/lineup.ts";
import { isCoachedSchool } from "../core/collegeLevel/stay.ts";
import g from "./g.ts";

// A team's players now, as the pro pages read them (playersByTid), for a
// school too: its players this season (not next season's signees), with the
// roster order and playing time its games take, which its coach keeps on the
// school (collegeLevel/lineup.ts). A school's are copies: change nothing on
// them.
export const rosterOf = async (tid: number): Promise<Player[]> => {
	if (!isSchoolTid(tid)) {
		return idb.cache.players.indexGetAll("playersByTid", tid);
	}
	const school = await idb.cache.schools.get(sidOfTid(tid));
	if (!school) {
		return [];
	}
	const season = g.get("season");
	const players = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
	).filter((p) => p.school?.sid === school.sid && p.school.year0 <= season);
	return lineupOrder(players, school).map((p, i) => ({
		...p,
		rosterOrder: i,
		ptModifier: playingTimeOf(school, p.pid),
	}));
};

// The school this device's user coaches, if tid is it: he sets its lineup
// and rotation, as a pro user does his team's.
export const userSchool = async (tid: number): Promise<School | undefined> => {
	if (!isSchoolTid(tid) || g.get("userSid") !== sidOfTid(tid)) {
		return undefined;
	}
	const school = await idb.cache.schools.get(sidOfTid(tid));
	return isCoachedSchool(school) ? school : undefined;
};
