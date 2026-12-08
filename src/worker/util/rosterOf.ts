import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import type { School } from "../../common/collegeTypes.ts";
import type { Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { playingTimeOf } from "../core/collegeLevel/lineup.ts";
import { isCoachedSchool } from "../core/collegeLevel/stay.ts";
import g from "./g.ts";

// A team's players now, as the pro pages read them (playersByTid), for a
// school too: its players this season (not next season's signees), in the
// roster order its coach or the sort left them (p.rosterOrder, as a pro
// team's), with the playing time its games take: a computer school's are 1,
// as processTeam treats a CPU team's (copies then: change nothing on them).
export const rosterOf = async (tid: number): Promise<Player[]> => {
	const players = await idb.cache.players.indexGetAll("playersByTid", tid);
	if (!isSchoolTid(tid)) {
		return players;
	}
	const school = await idb.cache.schools.get(sidOfTid(tid));
	if (!school) {
		return [];
	}
	return players.map((p) => {
		const ptModifier = playingTimeOf(school, p);
		return ptModifier === p.ptModifier ? p : { ...p, ptModifier };
	});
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

// This device's user runs the team: one of his pro teams (unless he only
// watches the pros), or the school he coaches.
export const isUserTeam = async (tid: number) =>
	isSchoolTid(tid)
		? (await userSchool(tid)) !== undefined
		: g.get("userTids").includes(tid) && !g.get("spectator");
