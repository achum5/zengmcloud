import { isSchoolTid } from "../../../common/college.ts";
import { isImpactStat } from "../../../common/impactStats.ts";
import stats from "./stats.ts";

// A new stats row with nothing in it yet (also how a college stat line
// starts, collegeLevel/stats.ts).
export const newStatsRow = (season: number, tid: number, playoffs: boolean) => {
	const statsRow: any = {
		playoffs,
		season,
		tid,
		yearsWithTeam: 1,
	};

	for (const key of stats.derived) {
		if (isSchoolTid(tid) && isImpactStat(key)) {
			continue;
		}
		statsRow[key] = 0;
	}

	for (const key of stats.raw) {
		statsRow[key] = 0;
	}

	for (const key of stats.max) {
		// Will be set to [max, gid] later. Needs to be null rather than undefined so it persists in JSON, otherwise player.formatAll career totals will not know about these fields.
		statsRow[key] = null;
	}

	if (stats.byPos) {
		for (const key of stats.byPos) {
			// Will get one entry per position
			statsRow[key] = [];
		}
	}
	if (__SPORT === "baseball") {
		statsRow.rfld = [];
	}

	return statsRow;
};
