import {
	COLLEGE_OTHER_ROUND,
	addLegacySchoolHeadToHeads,
	hasLegacySchoolHeadToHead,
	type LegacySchoolHeadToHead,
} from "../../../common/collegeHeadToHead.ts";
import { schoolTid } from "../../../common/college.ts";
import type { CollegeGame } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getAllSchoolSeasons, getCollegeSeasonTournaments } from "./read.ts";

// Schools' head-to-head in the pros' headToHeads store
// (common/collegeHeadToHead.ts): a played college game goes in as a pro
// game does (writeGameStats, headToHead.addGame), a postseason game as a
// series of one.

// A postseason game's round: its round in the national tournament's
// bracket, or COLLEGE_OTHER_ROUND.
const postseasonRound = async (game: CollegeGame) => {
	if (game.kind === "ncaa") {
		const row = (await getCollegeSeasonTournaments(game.season)).find(
			(row) => row.college.kind === "ncaa",
		);
		const round = row?.series.findIndex((matchups) =>
			matchups.some((m) => m.gids?.includes(game.gid)),
		);
		if (round !== undefined && round >= 0) {
			return round;
		}
	}
	return COLLEGE_OTHER_ROUND;
};

// A postseason game's matchup, for its head-to-head (game/writeGameStats.ts
// bracketMatchup): its round, and its winner, as a series of one.
export const collegeBracketMatchup = async (game: CollegeGame) => ({
	round: await postseasonRound(game),
	seriesWinner: game.won.tid,
});

// (Each school's postseason games won and lost in a season.)
export { schoolPostseasonRecords } from "../../util/schoolPostseasonRecords.ts";

// A league file from before version 97 (or with schools' seasons older than
// that): its school rows' own records into the headToHeads store.
export const moveLegacySchoolHeadToHeads = async () => {
	const rows = (await getAllSchoolSeasons()).filter((row) =>
		hasLegacySchoolHeadToHead(row),
	);
	const currentSeason = g.get("season");
	for (const [season, seasonRows] of Map.groupBy(rows, (row) => row.season)) {
		const before =
			season === currentSeason
				? await idb.cache.headToHeads.get(season)
				: await idb.league.get("headToHeads", season);
		const after = addLegacySchoolHeadToHeads(
			before,
			season,
			seasonRows as LegacySchoolHeadToHead[],
			schoolTid,
		);
		if (season === currentSeason) {
			await idb.cache.headToHeads.put(after);
		} else {
			await idb.league.put("headToHeads", after);
		}
		for (const row of seasonRows) {
			const copy: any = { ...row };
			delete copy.h2h;
			delete copy.h2hPost;
			if (await idb.cache.teamSeasons.get(copy.rid)) {
				await idb.cache.teamSeasons.put(copy);
			} else {
				await idb.league.put("teamSeasons", copy);
			}
		}
	}
};
