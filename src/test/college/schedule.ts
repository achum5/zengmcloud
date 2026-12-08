import type { CollegeScheduleGame } from "../../common/collegeTypes.ts";
import type {
	CollegeScheduleRules,
	CollegeScheduleTeam,
} from "../../worker/core/collegeLevel/schedule.ts";
import { season as seasonCore } from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";

// A college season's schedule for the season g is on, made and saved the way
// startCollegeSeason does it (BBGM's schedule maker with the college rules,
// then setSchedule): its rows as saved, in gid order. Needs a cache
// (resetCache).
export const saveCollegeSchedule = async (
	schools: CollegeScheduleTeam[],
	rules: Omit<CollegeScheduleRules, "season"> = {},
): Promise<CollegeScheduleGame[]> => {
	const { tids, dates, college } = seasonCore.newCalendarSchedule(
		schools,
		undefined,
		undefined,
		{ ...rules, season: g.get("season") },
	);
	await seasonCore.setSchedule(tids, dates, college);
	return (await idb.cache.collegeSchedule()).sort((a, b) => a.gid - b.gid);
};
