import { helpers } from "../../util/index.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import teamStatsInfo from "../team/stats.ts";

// How a game's team line goes into a team's stats row (and its opponent's
// line into the row's opp stats): the pro writer's own math
// (writeTeamStats.ts), shared with the college level, whose schools' season
// stats are pro teamStats rows (collegeLevel/sim.ts).
export const addGameToTeamStatsRow = (
	teamStats: any,
	stat: any,
	oppStat: any,
) => {
	// For historical reasons, "ba" is special in basketball (stored in box score, not in team stats)
	const skip = new Set(
		bySport({
			basketball: ["ptsQtrs", "gp", "ba"],
			default: ["ptsQtrs", "gp"],
		}),
	);

	for (const key of Object.keys(stat)) {
		if (skip.has(key)) {
			continue;
		}

		teamStats[key] ??= 0;

		if (__SPORT === "football" && key.endsWith("Lng")) {
			if (stat[key] > teamStats[key]) {
				teamStats[key] = stat[key];
			}
		} else if (teamStatsInfo.byPos && teamStatsInfo.byPos.includes(key)) {
			for (let i = 0; i < stat[key].length; i++) {
				const value = stat[key][i];
				if (value !== undefined) {
					teamStats[key][i] ??= 0;
					teamStats[key][i] += value;
				}
			}
		} else {
			teamStats[key] += stat[key];
		}

		if (key !== "min") {
			const oppKey = `opp${helpers.upperCaseFirstLetter(key)}`;

			// Deal with upgraded leagues, and some stats that don't have opp versions
			if (teamStats[oppKey] !== undefined) {
				if (__SPORT === "football" && key.endsWith("Lng")) {
					if (oppStat[key] > teamStats[oppKey]) {
						teamStats[oppKey] = oppStat[key];
					}
				} else if (
					teamStatsInfo.byPos &&
					teamStatsInfo.byPos.includes(oppKey)
				) {
					for (let i = 0; i < oppStat[key].length; i++) {
						const value = oppStat[key][i];
						if (value !== undefined) {
							teamStats[oppKey][i] ??= 0;
							teamStats[oppKey][i] += value;
						}
					}
				} else {
					teamStats[oppKey] += oppStat[key];
				}
			}
		}
	}

	// Track this separately, because a team can get a shutout with multiple goalies, and then there is no player shutout
	if (__SPORT === "hockey") {
		if (oppStat.pts === 0) {
			teamStats.so += 1;
		}
		if (stat.pts === 0) {
			teamStats.oppSo += 1;
		}
	}

	teamStats.gp += 1;
};
