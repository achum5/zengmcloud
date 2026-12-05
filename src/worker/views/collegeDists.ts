import { RATINGS } from "../../common/constants.ts";
import { getNumericStat } from "../../common/statValue.ts";
import type { PlayerStatType } from "../../common/types.ts";
import { getCollegePlayers } from "./collegePlayers.ts";
import { collegeSeasonPlayerStats } from "./playerStats.ts";
import { collegeTeamStats, seasonStatRows, totalsOf } from "./collegeStats.ts";
import { collegePerOfRows } from "./collegeShared.ts";

// The college level on the pro Rating, Player Stat and Team Stat
// Distributions pages: the same box plots, of a season's college players or
// schools.

const pushTo = (out: Record<string, number[]>, key: string, value: unknown) => {
	const numeric = getNumericStat(value);
	if (numeric === undefined || Number.isNaN(numeric)) {
		return;
	}
	(out[key] ??= []).push(numeric);
};

export const collegeRatingDists = async (season: number) => {
	const players = await getCollegePlayers(
		season,
		undefined,
		[],
		["ovr", "pot", ...RATINGS],
		[],
	);
	// (Insertion order is the page's order, as the pro one's.)
	const ratingsAll: Record<string, number[]> = {};
	for (const p of players) {
		for (const rating of ["ovr", "pot", ...RATINGS]) {
			pushTo(ratingsAll, rating, (p as any).ratings?.[rating]);
		}
	}
	return { college: true as const, season, ratingsAll };
};

// Box score stats only (no advanced or shot location tables): per game, per
// 36 or totals.
export const collegeStatType = (statType: string): PlayerStatType =>
	statType === "per36" || statType === "totals" ? statType : "perGame";

export const collegeStatDists = async (season: number, statType: string) => {
	const type = collegeStatType(statType);
	const players = await collegeSeasonPlayerStats(season, type);
	const statRows = await seasonStatRows(season);
	const perOf = collegePerOfRows(statRows);
	const perByPid = new Map<number, number>();
	for (const row of statRows) {
		perByPid.set(row.pid, perOf(totalsOf(row).line));
	}

	const statsAll: Record<string, number[]> = {};
	for (const p of players) {
		for (const [stat, value] of Object.entries(p.stats)) {
			if (stat === "season" || stat === "tid" || stat === "per") {
				continue;
			}
			pushTo(statsAll, stat, value);
		}
		pushTo(statsAll, "per", perByPid.get(p.pid));
	}
	return { college: true as const, season, statsAll, statType: type };
};

// The stats the pro page plots (teamStatDists.ts, basketball).
const TEAM_DIST_STATS = [
	"fg",
	"fga",
	"fgp",
	"tp",
	"tpa",
	"tpp",
	"ft",
	"fta",
	"ftp",
	"orb",
	"drb",
	"trb",
	"ast",
	"tov",
	"stl",
	"blk",
	"pf",
	"pts",
];

export const collegeTeamStatDists = async (season: number) => {
	const team = await collegeTeamStats({ season, teamOpponent: "team" });
	const opponent = await collegeTeamStats({
		season,
		teamOpponent: "opponent",
	});
	const oppPtsByTid = new Map(
		opponent.teams.map((t) => [t.tid, (t.stats as any).oppPts]),
	);

	const statsAll: Record<string, number[]> = {};
	for (const t of team.teams) {
		pushTo(statsAll, "won", t.seasonAttrs.won);
		pushTo(statsAll, "lost", t.seasonAttrs.lost);
		for (const stat of TEAM_DIST_STATS) {
			pushTo(statsAll, stat, (t.stats as any)[stat]);
		}
		pushTo(statsAll, "oppPts", oppPtsByTid.get(t.tid));
	}
	return { college: true as const, season, statsAll };
};
