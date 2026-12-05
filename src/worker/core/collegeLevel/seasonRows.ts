import genSeasonRow from "../team/genSeasonRow.ts";
import teamStatsInfo from "../team/stats.ts";
import { helpers } from "../../../common/helpers.ts";
import { schoolTid } from "../../../common/college.ts";
import {
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
	type School,
	type SchoolSeason,
} from "../../../common/collegeTypes.ts";
import type { TeamStats } from "../../../common/types.ts";

// A SCHOOL'S SEASON IS A PRO TEAM SEASON (common/collegeTypes.ts
// SchoolSeason): its row made by the pro maker, its stats rows the pro
// team stats rows.

type SchoolLike = Pick<
	School,
	| "sid"
	| "cid"
	| "region"
	| "name"
	| "abbrev"
	| "colors"
	| "prestige"
	| "pop"
	| "stadiumCapacity"
	| "imgURL"
	| "imgURLSmall"
>;

// The school's row for a season, as team.genSeasonRow makes a team's, with
// the college's own parts. cash carries over from the season before, as a
// pro team's.
export const newSchoolSeason = (
	s: SchoolLike,
	season: number,
	cash = 0,
): Omit<SchoolSeason, "rid"> => {
	const row = genSeasonRow(
		{
			tid: schoolTid(s.sid),
			cid: s.cid,
			// No divisions in college: each conference is its own.
			did: s.cid,
			region: s.region,
			name: s.name,
			abbrev: s.abbrev,
			imgURL: s.imgURL,
			imgURLSmall: s.imgURLSmall,
			colors: s.colors,
			pop: s.pop,
			stadiumCapacity: s.stadiumCapacity,
		} as any,
		undefined,
		season,
		s.stadiumCapacity,
	);
	delete row.ownerMood;
	return {
		...row,
		// Hype is the program's prestige (1-100) as the season starts.
		hype: helpers.bound(s.prestige / 100, 0, 1),
		cash,
		revenues: { ticket: 0, media: 0, donations: 0, tourney: 0 },
		expenses: { coaching: 0, facilities: 0, health: 0, scouting: 0, nil: 0 },
		expenseLevels: {
			coaching: 0,
			facilities: 0,
			health: 0,
			scouting: 0,
			games: 0,
		},
		payrollEndOfSeason: -1,
		prestige: s.prestige,
		confTourneyRoundsWon: 0,
		h2h: {},
		h2hPost: {},
	};
};

// A school's team stats row, as team.genStatsRow makes a team's (the
// postseason's is the playoffs row).
export const newSchoolStatsRow = (
	sid: number,
	season: number,
	playoffs: boolean,
): TeamStats => {
	const row: any = { playoffs, season, tid: schoolTid(sid) };
	for (const key of teamStatsInfo.derived) {
		row[key] = 0;
	}
	for (const key of teamStatsInfo.raw) {
		row[key] = 0;
	}
	return row;
};

// A row saved before 12-05 (LegacySchoolSeason) as the pro rows: its season
// row and one team stats row (the season's totals, postseason included, as
// those rows kept them; the regular season row).
export const legacySchoolSeasonRows = (
	old: LegacySchoolSeason,
	school: SchoolLike | undefined,
) => {
	const s: SchoolLike = school ?? {
		sid: old.sid,
		cid: old.cid,
		region: "School",
		name: String(old.sid),
		abbrev: `S${old.sid}`,
		colors: ["#000000", "#cccccc", "#ffffff"],
		prestige: old.prestige,
		pop: 1,
		stadiumCapacity: 10000,
	};
	const fresh = newSchoolSeason({ ...s, cid: old.cid }, old.season, old.cash);
	const teamSeason: Omit<SchoolSeason, "rid"> = {
		...fresh,
		won: old.won,
		lost: old.lost,
		wonConf: old.wonConf,
		lostConf: old.lostConf,
		wonHome: old.wonHome,
		lostHome: old.lostHome,
		wonAway: old.wonAway,
		lostAway: old.lostAway,
		streak: old.streak,
		playoffRoundsWon: old.tourneyRoundsWon,
		hype: helpers.bound(old.prestige / 100, 0, 1),
		prestige: old.prestige,
		confTourneyRoundsWon: old.confTourneyRoundsWon,
		att: old.att ?? 0,
		gpHome: old.gpHome ?? 0,
		cash: old.cash ?? 0,
	};
	if (old.revenues) {
		teamSeason.revenues = old.revenues;
	}
	if (old.expenses) {
		teamSeason.expenses = old.expenses;
	}
	if (old.expenseLevels) {
		teamSeason.expenseLevels = old.expenseLevels;
	}
	for (const key of [
		"note",
		"noteBool",
		"seed",
		"tourneyRegion",
		"tourneyOpening",
		"secondSeed",
		"secondRoundsWon",
		"confTourneyWon",
		"eventWon",
		"confSeed",
		"rank",
		"nilBudget",
		"nilPayroll",
		"h2h",
		"h2hPost",
	] as const) {
		if (old[key] !== undefined) {
			(teamSeason as any)[key] = old[key];
		} else {
			delete (teamSeason as any)[key];
		}
	}

	const stats: any = newSchoolStatsRow(old.sid, old.season, false);
	stats.gp = old.gp;
	stats.pts = old.pts;
	stats.oppPts = old.oppPts;
	if (old.stats && old.oppStats) {
		for (const [i, key] of COLLEGE_TEAM_STATS.entries()) {
			stats[key] = old.stats[i] ?? 0;
			stats[`opp${helpers.upperCaseFirstLetter(key)}`] = old.oppStats[i] ?? 0;
		}
	}
	// Five on the floor for two 20-minute halves, and five minutes an
	// overtime.
	stats.min = 5 * (old.gp * 40 + (old.overtimes ?? 0) * 5);

	return { teamSeason, teamStats: [stats as TeamStats] };
};

export const isLegacySchoolSeason = (row: any): row is LegacySchoolSeason =>
	typeof row?.rid === "string" && typeof row.sid === "number";
