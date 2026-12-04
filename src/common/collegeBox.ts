import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeBoxPlayer,
	type CollegeBoxPlayerRow,
	type CollegeBoxStat,
	type CollegeBoxTeam,
	type CollegeStatsRow,
	type CollegeTeamStat,
} from "./collegeTypes.ts";

// Reading the college level's compact box scores (see CollegeBoxTeam).

export const decodeBoxPlayer = (row: CollegeBoxPlayerRow): CollegeBoxPlayer => {
	const out: any = { pid: row[0], name: row[1], pos: row[2] };
	for (const [i, key] of COLLEGE_BOX_STATS.entries()) {
		out[key] = row[3 + i] ?? 0;
	}
	const injury = row[3 + COLLEGE_BOX_STATS.length];
	if (typeof injury === "string") {
		out.injury = injury;
	}
	return out;
};

export const decodeBoxTeam = (team: CollegeBoxTeam) => {
	const stats = {} as Record<CollegeTeamStat, number>;
	for (const [i, key] of COLLEGE_TEAM_STATS.entries()) {
		stats[key] = team.stats[i] ?? 0;
	}
	return {
		...stats,
		sid: team.sid,
		ptsQtrs: team.ptsQtrs,
		players: team.players?.map(decodeBoxPlayer),
	};
};

export const decodeStatsRow = (row: CollegeStatsRow) => {
	const stats = {} as Record<CollegeBoxStat, number>;
	for (const [i, key] of COLLEGE_BOX_STATS.entries()) {
		stats[key] = row.stats[i] ?? 0;
	}
	return {
		...stats,
		pid: row.pid,
		season: row.season,
		sid: row.sid,
		gp: row.gp,
	};
};
