import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGameKind,
} from "../../../common/collegeTypes.ts";
import type { CollegePlayoffSeries } from "../../../common/collegePlayoffSeries.ts";
import type { SportsbookMarket } from "../../../common/types.ts";
import { NATIONAL_AWARDS } from "../collegeLevel/awardNames.ts";
import { getSchoolSeasons } from "../collegeLevel/read.ts";
import { COLLEGE_AWARD_KEYS, semifinalists } from "./collegeLines.ts";

// GRADING A COLLEGE BET (a school's wallet, collegeLines.ts): a game's
// markets from its box score as the pros' are (bets.ts); the futures and
// awards from the college season - the national tournament's row, each
// conference's tournament row and regular season (its top seed), the
// regular season's wins, and the college awards. undefined: not decided
// yet. "void": it can't be decided any more (refunded).

type Result = "won" | "lost" | "push" | "void" | undefined;

const isTournament = (row: CollegePlayoffSeries, kind: string, cid?: number) =>
	row.college.kind === kind && (cid === undefined || row.college.cid === cid);

// A school's regular season is over: no game of it left on the schedule
// and no early-season event of its still going.
const regularSeasonOver = async (
	tid: number,
	season: number,
	tourneys: CollegePlayoffSeries[],
) => {
	if (season < g.get("season")) {
		return true;
	}
	for (const game of await idb.cache.collegeSchedule()) {
		if (
			!COLLEGE_POSTSEASON_KINDS.has(game.kind) &&
			(game.homeTid === tid || game.awayTid === tid)
		) {
			return false;
		}
	}
	return !tourneys.some(
		(row) =>
			row.college.kind === "event" &&
			row.college.champion === undefined &&
			(row.series[0] ?? []).some(
				(m) => m.home.tid === tid || m.away?.tid === tid,
			),
	);
};

const regularSeasonWins = async (tid: number, season: number) => {
	const games = await idb.merged.games.getAll(
		{ collegeSeason: season },
		{
			map: (game) => ({
				kind: (game as { kind?: CollegeGameKind }).kind,
				tids: [game.teams[0].tid, game.teams[1].tid],
				winner: game.won?.tid,
			}),
		},
	);
	let wins = 0;
	for (const game of games) {
		if (
			game.winner === tid &&
			game.tids.includes(tid) &&
			(game.kind === undefined || !COLLEGE_POSTSEASON_KINDS.has(game.kind))
		) {
			wins += 1;
		}
	}
	return wins;
};

export const resolveCollegeMarket = async (
	m: SportsbookMarket,
	season: number,
): Promise<Result> => {
	const over = season < g.get("season");
	const tourneys = (await idb.merged.playoffSeries.getCollege(
		season,
	)) as CollegePlayoffSeries[];

	if (m.type === "winTotal") {
		if (!(await regularSeasonOver(m.pickTid, season, tourneys))) {
			return undefined;
		}
		const wins = await regularSeasonWins(m.pickTid, season);
		if (wins === m.line) {
			return "push";
		}
		return wins > m.line === (m.side === "over") ? "won" : "lost";
	}

	if (m.type === "div") {
		// The conference's regular season champion: its tournament's top
		// seed, once the tournament is made.
		const made = tourneys.some((row) =>
			isTournament(row, "confTourney", m.did),
		);
		if (!made && !over) {
			return undefined;
		}
		const top = (await getSchoolSeasons(season)).find(
			(ss) => ss.cid === m.did && ss.confSeed === 1,
		);
		if (!top) {
			return "void";
		}
		return top.tid === m.pickTid ? "won" : "lost";
	}

	if (m.type === "conf") {
		const row = tourneys.find((r) => isTournament(r, "confTourney", m.cid));
		if (row?.college.champion === undefined) {
			return over ? "void" : undefined;
		}
		return row.college.champion === m.pickTid ? "won" : "lost";
	}

	if (m.type === "champion" || m.type === "finalFour") {
		const row = tourneys.find((r) => isTournament(r, "ncaa"));
		if (m.type === "champion") {
			if (row?.college.champion === undefined) {
				return over ? "void" : undefined;
			}
			return row.college.champion === m.pickTid ? "won" : "lost";
		}
		const four = row ? semifinalists(row) : undefined;
		if (!four) {
			return over ? "void" : undefined;
		}
		return four.includes(m.pickTid) ? "won" : "lost";
	}

	if (
		m.type === "award" ||
		m.type === "allLeagueTeam" ||
		m.type === "allDefensiveTeam" ||
		m.type === "allRookieTeam"
	) {
		const row = await idb.merged.awards.getCollege(season);
		if (!row) {
			return over ? "void" : undefined;
		}
		const find = (shortName: string) =>
			row.awards.find(
				(award) => award.shortName === shortName && award.group === undefined,
			);
		if (m.type === "award") {
			const award = find(COLLEGE_AWARD_KEYS[m.award].shortName);
			if (!award || award.numTeams !== undefined) {
				return "lost";
			}
			return award.winner[0]?.pid === m.pid ? "won" : "lost";
		}
		const award = find(
			m.type === "allLeagueTeam"
				? NATIONAL_AWARDS.aa.shortName
				: m.type === "allDefensiveTeam"
					? NATIONAL_AWARDS.def.shortName
					: NATIONAL_AWARDS.af.shortName,
		);
		if (!award || award.numTeams === undefined) {
			return "void";
		}
		const teams =
			m.type === "allRookieTeam"
				? award.winner
				: [award.winner[m.tier - 1] ?? []];
		return teams.some((team) => team.some((p) => p.pid === m.pid))
			? "won"
			: "lost";
	}

	// (No All-Star game at the college level.)
	if (m.type === "allStarTeam") {
		return "void";
	}
	return undefined;
};
