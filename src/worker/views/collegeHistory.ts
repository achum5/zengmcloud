import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { COLLEGE_ROUNDS_FROM_END } from "../util/helpers.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getSchools,
	getSchoolSeasonsOf,
	getSchoolStats,
} from "../core/collegeLevel/read.ts";
import { getHistoryTeam } from "./teamHistory.ts";
import { collegePerOf } from "./collegeShared.ts";

// A school on the Team History page: its seasons, overall record, national
// titles and every player who played for it, in the shape the page takes for
// a team. The national tournament stands in for the playoffs.

// Rounds of the 64-team bracket: 6 won is the national title (the opening
// round in bigger fields doesn't count, see SchoolSeason).
export const SCHOOL_TOURNEY_ROUNDS = 6;

export const HISTORY_STATS = ["gp", "min", "pts", "trb", "ast", "per"] as const;

// "made regional finals", "national champions", "won the Invitational", as
// the page shows a pro team's playoff run.
export const schoolRoundsWonText = (ss: SchoolSeason) => {
	const won = ss.tourneyRoundsWon;
	if (won >= SCHOOL_TOURNEY_ROUNDS) {
		return "national champions";
	}
	if (won === SCHOOL_TOURNEY_ROUNDS - 1) {
		return "made title game";
	}
	if (won >= 1) {
		return `made ${COLLEGE_ROUNDS_FROM_END[SCHOOL_TOURNEY_ROUNDS - 1 - won]}`;
	}
	if (won === 0) {
		return "made national tournament";
	}
	if (ss.secondSeed !== undefined) {
		const name = g.get("collegeSecondTourneyName") || "Invitational";
		// 32 teams: 5 rounds.
		const rounds = Math.log2(g.get("collegeSecondTourneyTeams") || 32);
		return (ss.secondRoundsWon ?? 0) >= rounds ? `won ${name}` : `made ${name}`;
	}
	return "";
};

// Every player who played in these school seasons, with his lines in them
// summed, in the shape the Team History page's Players table takes. Marked
// as on the team (his "tid" the school's) if he's still at markSid.
export const schoolSeasonPlayers = async (
	schoolSeasons: { sid: number; season: number }[],
	titleSeasons: Set<number>,
	markSid: number | undefined,
) => {
	type Line = ReturnType<typeof decodeStatsRow> & { per: number };
	const linesByPid = new Map<number, Line[]>();
	for (const { sid, season } of schoolSeasons) {
		const rows = await getSchoolStats(sid, season);
		if (rows.length === 0) {
			continue;
		}
		const perOf = await collegePerOf(season);
		for (const row of rows) {
			const line = decodeStatsRow(row);
			if (line.gp <= 0) {
				continue;
			}
			const lines = linesByPid.get(row.pid) ?? [];
			lines.push({ ...line, per: perOf(line) });
			linesByPid.set(row.pid, lines);
		}
	}

	const playersRaw = await idb.merged.players.getAll({
		pids: [...linesByPid.keys()],
	});

	const players = [];
	for (const p of playersRaw) {
		const lines = linesByPid.get(p.pid);
		if (!lines) {
			continue;
		}
		lines.sort((a, b) => a.season - b.season);
		let gp = 0;
		let min = 0;
		let pts = 0;
		let trb = 0;
		let ast = 0;
		let perMin = 0;
		for (const line of lines) {
			gp += line.gp;
			min += line.min;
			pts += line.pts;
			trb += line.orb + line.drb;
			ast += line.ast;
			perMin += line.per * line.min;
		}
		const last = lines.at(-1)!;
		const ratings =
			p.ratings.findLast((r) => r.season <= last.season) ?? p.ratings.at(-1);
		players.push({
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			injury: p.injury,
			// Still at the marked school: its "tid", so the page marks him.
			tid:
				markSid !== undefined &&
				p.school?.sid === markSid &&
				p.school.exit === undefined
					? schoolTid(markSid)
					: p.tid,
			hof: p.hof,
			watch: p.watch,
			jerseyNumber: undefined,
			pos: ratings?.pos ?? "",
			careerStats: {
				gp,
				min: gp > 0 ? min / gp : 0,
				pts: gp > 0 ? pts / gp : 0,
				trb: gp > 0 ? trb / gp : 0,
				ast: gp > 0 ? ast / gp : 0,
				per: min > 0 ? perMin / min : 0,
			},
			lastYr: String(last.season),
			numRings: lines.filter((line) => titleSeasons.has(line.season)).length,
			// (No retired jerseys at the college level.)
			retirableJerseyNumbers: {},
		});
	}
	return addFirstNameShort(players);
};

export const schoolHistory = async (tid: number) => {
	const sid = sidOfTid(tid);
	const schools = await getSchools();
	const school = schools.get(sid);
	if (!school) {
		return { errorMessage: "Invalid team ID." };
	}

	const schoolSeasons = await getSchoolSeasonsOf(sid);

	// Team seasons as getHistoryTeam takes them: the national tournament
	// for the playoffs.
	const teamSeasons = schoolSeasons.map((ss) => ({
		season: ss.season,
		won: ss.won,
		lost: ss.lost,
		tied: 0,
		otl: 0,
		playoffRoundsWon: ss.tourneyRoundsWon,
		region: school.region,
		name: school.name,
		tid,
		abbrev: school.abbrev,
		colors: school.colors ?? DEFAULT_TEAM_COLORS,
		imgURL: schoolLogo(school),
		gp: ss.gp,
	}));
	const teamHistory = getHistoryTeam(teamSeasons as any, new Map(), {
		numPlayoffRounds: SCHOOL_TOURNEY_ROUNDS,
		roundsWonText: (season) => {
			const ss = schoolSeasons.find((row) => row.season === season);
			return ss ? schoolRoundsWonText(ss) : "";
		},
	});

	const titleSeasons = new Set(
		schoolSeasons
			.filter((ss) => ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS)
			.map((ss) => ss.season),
	);

	const players = await schoolSeasonPlayers(
		schoolSeasons.map((ss) => ({ sid, season: ss.season })),
		titleSeasons,
		sid,
	);

	return {
		...teamHistory,
		players,
		stats: HISTORY_STATS,
		tid,
		retiredJerseyNumbers: [],
		userPlayers: undefined,
		userSeasons: [],
		userTotals: undefined,
		school: {
			confTourneyTitles: schoolSeasons.filter((ss) => ss.confTourneyWon).length,
			secondTitles: schoolSeasons.filter(
				(ss) =>
					ss.secondSeed !== undefined &&
					schoolRoundsWonText(ss).startsWith("won "),
			).length,
			secondName: g.get("collegeSecondTourneyName") || "Invitational",
		},
	};
};
