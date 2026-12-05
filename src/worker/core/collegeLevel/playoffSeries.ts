import {
	collegePlayoffKeyRange,
	isCollegePlayoffRow,
	legacyCollegePlayoffRows,
	liveLegacyCollegePlayoffRows,
	orphanCollegePostseasonGids,
} from "../../../common/collegePlayoffSeries.ts";
import type { CollegeGame } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league } from "../index.ts";
import { getAllSchoolSeasons, getCollegeSeasonGames } from "./read.ts";

// The college level's tournaments are rows of the pros' playoffSeries store
// (common/collegePlayoffSeries.ts), played from those rows
// (postseason.ts). This moves an older league file's onto them.

// A league file from before version 98 (or with college seasons older than
// that): its tournaments as rows, from the schools' season rows. One from
// before version 99 that was playing a season: that season's rows again
// from the working copy it kept (collegePostseason), which then goes.
export const moveLegacyCollegeTournaments = async () => {
	const postseason = g.get("collegePostseason");
	const keys = new Set(
		(await idb.merged.playoffSeries.getAllCollege()).map(
			(row) => row.college.season,
		),
	);
	if (postseason) {
		keys.add(postseason.season);
	}
	const schoolSeasons = await getAllSchoolSeasons();
	const games: CollegeGame[] = [];
	for (const season of new Set(schoolSeasons.map((row) => row.season))) {
		if (!keys.has(season)) {
			for (const game of await getCollegeSeasonGames(season)) {
				if (game.kind === "confTourney") {
					games.push(game);
				}
			}
		}
	}
	const rows = legacyCollegePlayoffRows({
		schoolSeasons,
		games,
		confs: g.get("collegeConfs") ?? [],
		nationalName: g.get("collegeTourneyName") || "National Tournament",
		secondName: g.get("collegeSecondTourneyName") || "Invitational",
		postseason: undefined,
		hasRows: (season) => keys.has(season),
	});
	for (const row of rows) {
		if (isCollegePlayoffRow(row)) {
			await idb.cache.playoffSeries.put(row);
		}
	}

	if (postseason?.brackets) {
		const cids = new Map(
			(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
		);
		const [lo, hi] = collegePlayoffKeyRange(postseason.season);
		for (const row of await idb.merged.playoffSeries.getCollege(
			postseason.season,
		)) {
			if (row.season >= lo && row.season <= hi) {
				await idb.cache.playoffSeries.delete(row.season);
			}
		}
		const live = liveLegacyCollegePlayoffRows(
			postseason,
			(sid) => cids.get(sid) ?? 0,
		);
		for (const row of live) {
			await idb.cache.playoffSeries.put(row);
		}
		for (const gid of orphanCollegePostseasonGids(
			live,
			postseason.season,
			(await idb.cache.collegeSchedule()).map((game) => game.gid),
		)) {
			await idb.cache.schedule.delete(gid);
		}
	}
	if (postseason !== undefined) {
		await league.setGameAttributes({ collegePostseason: undefined });
	}
	return rows.length;
};
