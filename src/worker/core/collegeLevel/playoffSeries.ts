import {
	collegePlayoffRows,
	isCollegePlayoffRow,
	legacyCollegePlayoffRows,
} from "../../../common/collegePlayoffSeries.ts";
import type {
	CollegeGame,
	CollegePostseason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getAllSchoolSeasons, getCollegeSeasonGames } from "./read.ts";

// The college level's tournaments in the pros' playoffSeries store
// (common/collegePlayoffSeries.ts): each bracket the postseason plays
// (postseason.ts) is written as its row whenever it moves on, as the pros'
// series are.

const cidOfSchool = async () => {
	const cids = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
	);
	return (sid: number) => cids.get(sid) ?? 0;
};

export const writeCollegePlayoffSeries = async (state: CollegePostseason) => {
	const cidOf = await cidOfSchool();
	for (const row of collegePlayoffRows(state, cidOf)) {
		const before = await idb.cache.playoffSeries.get(row.season);
		// (Unchanged rows aren't written again, so a league mate isn't sent
		// all of them every day.)
		if (!before || JSON.stringify(before) !== JSON.stringify(row)) {
			await idb.cache.playoffSeries.put(row);
		}
	}
};

// A league file from before version 98 (or with college seasons older than
// that): its tournaments as rows, from the schools' season rows and this
// season's live brackets.
export const moveLegacyCollegeTournaments = async () => {
	const keys = new Set(
		(await idb.merged.playoffSeries.getAllCollege()).map(
			(row) => row.college.season,
		),
	);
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
		postseason: g.get("collegePostseason"),
		hasRows: (season) => keys.has(season),
	});
	for (const row of rows) {
		if (isCollegePlayoffRow(row)) {
			await idb.cache.playoffSeries.put(row);
		}
	}
	return rows.length;
};
