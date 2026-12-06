import { g, helpers } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import {
	averageTeamStats,
	defaultTeamOpponent,
	getSeasonsWithGames,
	getStats,
	ignoreStats,
} from "./teamStats.ts";
import { TEAM_STATS_TABLES } from "../../common/constants.ts";
import { season } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	validateOption,
	validatePlayoffs,
	validateTeam,
} from "../util/processInputs.ts";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import { isSchoolTid } from "../../common/college.ts";

const processInputs = (params: RouteParams<"leagueStats">) => {
	return {
		// Every school ("college") or one too, on a league with the college
		// level: schools read as teams.
		team: g.get("collegeLevel")
			? validateTeam(params.team, ["all", "college"], true)
			: validateTeam(params.team, ["all"]),
		teamOpponent: validateOption(
			params.teamOpponent,
			dropdownKeys.teamAdvanced,
			defaultTeamOpponent,
		),
		playoffs:
			params.playoffs === "collegePlayoffs"
				? ("playoffs" as const)
				: validatePlayoffs(params.playoffs),
	};
};

export default defineView({
	id: "leagueStats",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			inputs.team !== prevInputs?.team ||
			inputs.playoffs !== prevInputs?.playoffs ||
			inputs.teamOpponent !== prevInputs?.teamOpponent
		) {
			return proLeagueStats(inputs);
		}
	},
});

const proLeagueStats = async (inputs: ReturnType<typeof processInputs>) => {
	const college =
		inputs.team === "college" ||
		(typeof inputs.team === "number" && isSchoolTid(inputs.team));

	const statsTable = TEAM_STATS_TABLES[inputs.teamOpponent];

	// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
	if (!statsTable) {
		throw new Error(`Invalid statType: "${inputs.teamOpponent}"`);
	}

	let ties = false;
	let otl = false;

	let stats: string[] = [];

	const pointsFormula = college ? "" : g.get("pointsFormula");
	const usePts = pointsFormula !== "";

	const seasons = [];
	for (const season of getSeasonsWithGames(
		inputs.playoffs === "playoffs",
		college,
	)) {
		// Get all team stats for this season
		// Would be nice to do all seasons in one call....
		const output = await getStats({
			season,
			playoffs: inputs.playoffs === "playoffs",
			statsTable,
			usePts,
			tid: typeof inputs.team === "number" ? inputs.team : undefined,
			noDynamicAvgAge: true,
			college,
		});
		stats = output.stats;
		const output2 = averageTeamStats(output, {
			otl,
			ties,
			tid: typeof inputs.team === "number" ? inputs.team : undefined,
		});
		otl = output2.otl;
		ties = output2.ties;

		if (output2.row) {
			seasons.push({
				season,
				numTeams: output.teams.length,
				stats: output2.row,
			});
		}
	}

	const lengthBefore = stats.length;
	stats = stats.filter((stat) => !ignoreStats.includes(stat));
	const lengthAfter = stats.length;

	// Adjust superCols if ignoreStats removed some
	const superCols = helpers.deepCopy(statsTable.superCols);
	if (superCols?.[0] && lengthBefore !== lengthAfter) {
		const diff = lengthAfter - lengthBefore;
		superCols[0].colspan += diff;
	}

	return {
		college,
		playoffs: inputs.playoffs,
		seasons,
		stats,
		superCols,
		team: inputs.team,
		teamOpponent: inputs.teamOpponent,
		ties: season.hasTies(Infinity) || ties,
		otl: g.get("otl") || otl,
		usePts,
	};
};
