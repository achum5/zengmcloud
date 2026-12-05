import { collegeStatsRows } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player, PlayerAward } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../../util/schoolRoundsWon.ts";
import { collegeAwardsByPid } from "./awards.ts";
import { getAllSchoolSeasons } from "./read.ts";

// A player's COLLEGE CAREER in the shape the pro pages read a pro career
// (Hall of Fame, Player Rankings, Countries): his school rows as his stats,
// his college seasons' ratings rows, his college awards as BBGM's players
// carry the awards store's (collegeAwardsByPid) plus "Won Championship" for
// a national title, the College Hall of Fame as his hof, and his last
// college season as the year he retired (none while he's still in school).
export const collegeCareers = async () => {
	const schoolSeasons = await getAllSchoolSeasons();
	const key = (season: number, tid: number) => `${season}:${tid}`;
	const titles = new Set<string>();
	// Seasons a school made the national tournament.
	const tourneys = new Set<string>();
	for (const ss of schoolSeasons) {
		if (ss.playoffRoundsWon >= 0) {
			tourneys.add(key(ss.season, ss.tid));
		}
		if (ss.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS) {
			titles.add(key(ss.season, ss.tid));
		}
	}
	const awardsByPid = collegeAwardsByPid(
		await idb.merged.awards.getAllCollege(),
	);
	const hof = new Set(g.get("collegeHof") ?? []);

	const careerOf = (p: Player): Player => {
		const stats = collegeStatsRows(p.stats);
		const seasons = new Set(stats.map((row) => row.season));
		const ratings = p.ratings.filter((row) => seasons.has(row.season));

		const awards: PlayerAward[] = [...(awardsByPid.get(p.pid) ?? [])];
		const titleSeasons = new Set<number>();
		for (const row of stats) {
			if (titles.has(key(row.season, row.tid))) {
				titleSeasons.add(row.season);
			}
		}
		for (const season of titleSeasons) {
			awards.push({ season, type: "Won Championship" });
		}
		awards.sort((a, b) => a.season - b.season);

		return {
			...p,
			stats,
			ratings: (ratings.length > 0
				? ratings
				: p.ratings.slice(-1)) as Player["ratings"],
			awards,
			hof: hof.has(p.pid) ? 1 : undefined,
			// (Over once he has left school, or is in the College Hall of Fame,
			// which takes leavers.)
			retiredYear:
				stats.length > 0 &&
				(p.tid !== PLAYER.COLLEGE ||
					p.school?.exit !== undefined ||
					hof.has(p.pid))
					? stats.at(-1)!.season
					: Infinity,
			statsTids: [...new Set(stats.map((row) => row.tid))],
		};
	};

	return {
		careerOf,
		schoolSeasons,
		// He played for a school the season it made the national tournament.
		madeTourney: (row: { season: number; tid: number }) =>
			tourneys.has(key(row.season, row.tid)),
	};
};
