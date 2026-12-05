import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { validateSeason } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import type { Player } from "../../common/types.ts";
import { getCollegeSeasonPlayers } from "../db/merged/players.ts";
import { firstCollegeSeason } from "../core/collegeLevel/read.ts";

const formatRows = async (
	playersAll: Player[],
	season: number,
	level: "pro" | "college",
) =>
	addFirstNameShort(
		await player.formatAll(playersAll, {
			attrs: [
				"pid",
				"firstName",
				"lastName",
				"age",
				"injury",
				"watch",
				"tid",
				"abbrev",
				"jerseyNumber",
			],
			ratings: ["ovr", "pot", "skills", "pos"],
			season,
			fuzz: true,
			level,
		}),
	);

export default defineView({
	id: "exportPlayers",
	// export_players/:season/college: the season's college players, as
	// Player Ratings lists them, their school as the team.
	processInputs: (params: RouteParams<"exportPlayers">) => {
		const college = params.level === "college" && !!g.get("collegeLevel");
		const season = validateSeason(params.season);
		return {
			college,
			season: college ? Math.max(season, firstCollegeSeason()) : season,
		};
	},
	load: async ({ inputs: { college, season }, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.PRESEASON) ||
			season !== prevInputs?.season ||
			college !== prevInputs?.college
		) {
			const playersAll = college
				? // The season's college players, their school as the team.
					await getCollegeSeasonPlayers(season)
				: (
						await idb.merged.players.getAll(
							g.get("season") === season
								? { nonRetired: true }
								: { activeSeason: season },
						)
					).filter(
						// (The college level's players, high school recruits too, are on
						// the college side until they leave for the draft.)
						(p) =>
							p.tid !== PLAYER.COLLEGE &&
							(!p.school || p.school.exit === "draft"),
					);
			const players = await formatRows(
				playersAll,
				season,
				college ? "college" : "pro",
			);

			return {
				college,
				players,
				season,
			};
		}
	},
});
