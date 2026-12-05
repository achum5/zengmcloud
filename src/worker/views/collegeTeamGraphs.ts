import { RATINGS, TEAM_STATS_TABLES } from "../../common/constants.ts";
import { choice } from "../../common/random.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { g, helpers } from "../util/index.ts";
import { collegeLeagueFinances } from "./collegeFinances.ts";
import { collegePowerRankings } from "./collegePowerRankings.ts";
import { collegeTeamStats } from "./collegeStats.ts";

// The college level on Team Graphs: an axis set to "College" plots a
// season's schools as the pro axes plot its teams - standings, power
// rankings, finances and the Team Stats page's tables. Two college axes
// plot school against school (the page matches its axes by team).

export const COLLEGE_TEAM_GRAPH_STAT_TYPES = [
	"team",
	"opponent",
	"advanced",
	"standings",
	"powerRankings",
	"finances",
];

const STANDINGS_STATS = [
	"won",
	"lost",
	"winp",
	"wonHome",
	"lostHome",
	"wonAway",
	"lostAway",
	"wonConf",
	"lostConf",
];

const FINANCES_STATS = [
	"pop",
	"att",
	"revenue",
	"profit",
	"cash",
	"payrollOrSalaryPaid",
	"scoutingLevel",
	"coachingLevel",
	"healthLevel",
	"facilitiesLevel",
];

// The stats an axis can pick, as teamGraphs.ts getStats.
export const collegeTeamGraphStats = (statType: string) => {
	if (statType === "standings") {
		return STANDINGS_STATS;
	}
	if (statType === "finances") {
		return FINANCES_STATS;
	}
	if (statType === "powerRankings") {
		const stats = ["avgAge", "rank"];
		if (!g.get("challengeNoRatings") && !g.get("hideTeamRatings")) {
			stats.push("ovr", "ovrCurrent");
		}
		for (const rating of RATINGS) {
			stats.push(`rank_${rating}`, `rankCurrent_${rating}`);
		}
		return stats;
	}
	return [...(TEAM_STATS_TABLES[statType]?.stats ?? [])];
};

export const collegeTeamGraphTeams = async (
	statTypeInput: string | undefined,
	season: number,
) => {
	const statType =
		statTypeInput !== undefined &&
		COLLEGE_TEAM_GRAPH_STAT_TYPES.includes(statTypeInput)
			? statTypeInput
			: choice(COLLEGE_TEAM_GRAPH_STAT_TYPES);
	const stats = collegeTeamGraphStats(statType);

	let teams: {
		tid: number;
		abbrev: string;
		seasonAttrs: Record<string, unknown>;
		stats: Record<string, unknown>;
		powerRankings?: unknown;
	}[];

	if (statType === "standings") {
		const schools = await getSchools();
		teams = [];
		for (const ss of await getSchoolSeasons(season)) {
			const s = schools.get(sidOfTid(ss.tid));
			if (!s || ss.won + ss.lost === 0) {
				continue;
			}
			const imgURL = schoolLogo(s);
			teams.push({
				tid: schoolTid(sidOfTid(ss.tid)),
				abbrev: s.abbrev,
				seasonAttrs: {
					season,
					abbrev: s.abbrev,
					region: s.region,
					name: s.name,
					imgURL,
					imgURLSmall: s.imgURLSmall ?? imgURL,
					won: ss.won,
					lost: ss.lost,
					winp: helpers.calcWinp({ won: ss.won, lost: ss.lost }),
					wonHome: ss.wonHome,
					lostHome: ss.lostHome,
					wonAway: ss.wonAway,
					lostAway: ss.lostAway,
					wonConf: ss.wonConf,
					lostConf: ss.lostConf,
				},
				stats: { gp: ss.won + ss.lost },
			});
		}
	} else if (statType === "finances") {
		const { teams: rows } = await collegeLeagueFinances(season);
		teams = rows.map((t) => ({
			tid: t.tid,
			abbrev: t.seasonAttrs.abbrev,
			seasonAttrs: { ...t.seasonAttrs, season },
			stats: {},
		}));
	} else if (statType === "powerRankings") {
		const { teams: rows } = await collegePowerRankings(season);
		teams = rows.map((t) => ({
			tid: t.tid,
			abbrev: t.seasonAttrs.abbrev,
			seasonAttrs: { ...t.seasonAttrs, season },
			stats: t.stats,
			powerRankings: t.powerRankings,
		}));
	} else {
		const { teams: rows } = await collegeTeamStats({
			season,
			teamOpponent: statType as "team",
		});
		teams = rows.map((t) => ({
			tid: t.tid,
			abbrev: t.seasonAttrs.abbrev,
			seasonAttrs: { ...t.seasonAttrs, season },
			stats: t.stats,
		}));
	}

	return { teams, stats, statType };
};
