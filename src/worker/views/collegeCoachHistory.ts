import { schoolTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import type { TeamSeason } from "../../common/types.ts";
import { g } from "../util/index.ts";
import { getSchools, getSchoolSeasonsOf } from "../core/collegeLevel/read.ts";
import { getHistoryTeam } from "./teamHistory.ts";
import {
	HISTORY_STATS,
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
	schoolSeasonPlayers,
} from "./collegeHistory.ts";
import { userSidIn } from "./collegeAwardsPages.ts";
import { firstCollegeSeason } from "./collegeStats.ts";

// GM History on the college side (gm_history/college): the page BBGM keeps
// for every team its user ran, for every school this device's user coached
// (userSidHistory), season by season, with the players who played for him.

export const collegeCoachHistory = async () => {
	const schools = await getSchools();

	// The user's seasons, a run at one school at a time.
	const runs: { sid: number; seasons: number[] }[] = [];
	for (let season = firstCollegeSeason(); season <= g.get("season"); season++) {
		const sid = userSidIn(season);
		if (sid === undefined || !schools.has(sid)) {
			continue;
		}
		const last = runs.at(-1);
		if (last && last.sid === sid && last.seasons.at(-1) === season - 1) {
			last.seasons.push(season);
		} else {
			runs.push({ sid, seasons: [season] });
		}
	}

	if (runs.length === 0) {
		return { errorMessage: "You haven't coached a school." };
	}

	const schoolSeasonsBySid = new Map<number, Map<number, SchoolSeason>>();
	for (const { sid } of runs) {
		if (!schoolSeasonsBySid.has(sid)) {
			schoolSeasonsBySid.set(
				sid,
				new Map((await getSchoolSeasonsOf(sid)).map((ss) => [ss.season, ss])),
			);
		}
	}

	const roundsWonText = (sid: number) => (season: number) => {
		const ss = schoolSeasonsBySid.get(sid)?.get(season);
		return ss ? schoolRoundsWonText(ss) : "";
	};

	// A run's seasons as getHistoryTeam takes a team's.
	const runTeamSeasons = ({ sid, seasons }: (typeof runs)[number]) => {
		const school = schools.get(sid)!;
		const tid = schoolTid(sid);
		const rows = [];
		for (const season of seasons) {
			const ss = schoolSeasonsBySid.get(sid)?.get(season);
			if (!ss) {
				continue;
			}
			rows.push({
				season,
				won: ss.won,
				lost: ss.lost,
				tied: 0,
				otl: 0,
				playoffRoundsWon: ss.playoffRoundsWon,
				region: school.region,
				name: school.name,
				tid,
				abbrev: school.abbrev,
				colors: school.colors ?? DEFAULT_TEAM_COLORS,
				imgURL: schoolLogo(school),
				gp: ss.won + ss.lost,
			} as unknown as TeamSeason);
		}
		return rows;
	};

	const teamSeasonsByRun = runs.map(runTeamSeasons);
	const teamHistories = runs
		.map((run, i) =>
			getHistoryTeam(teamSeasonsByRun[i]!, new Map(), {
				numPlayoffRounds: SCHOOL_TOURNEY_ROUNDS,
				roundsWonText: roundsWonText(run.sid),
			}),
		)
		.filter((group) => group.history.length > 0)
		.reverse();

	// (One season can't be at two schools, so the seasons say which.)
	const sidBySeason = new Map(
		runs.flatMap((run) => run.seasons.map((season) => [season, run.sid])),
	);
	const teamHistory = getHistoryTeam(teamSeasonsByRun.flat(), new Map(), {
		numPlayoffRounds: SCHOOL_TOURNEY_ROUNDS,
		roundsWonText: (season) => roundsWonText(sidBySeason.get(season)!)(season),
	});

	const titleSeasons = new Set(
		teamSeasonsByRun
			.flat()
			.filter((ts) => ts.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS)
			.map((ts) => ts.season),
	);
	const currentSid = g.get("userSid");
	const players = await schoolSeasonPlayers(
		runs.flatMap((run) =>
			run.seasons.map((season) => ({ sid: run.sid, season })),
		),
		titleSeasons,
		currentSid,
	);

	return {
		...teamHistory,
		college: true,
		players,
		stats: HISTORY_STATS,
		teamHistories,
		tid: currentSid === undefined ? undefined : schoolTid(currentSid),
	};
};
