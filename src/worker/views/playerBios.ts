import { PHASE, PLAYER } from "../../common/constants.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { getPlayers, validatePlayersTeam } from "./playerRatings.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { isCollegeTeam } from "./playerRatings.ts";
import { collegeSchoolLink } from "../util/proCollege.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";

const processInputs = (params: RouteParams<"playerBios">) => {
	return {
		season: validateSeason(params.season),
		team: validatePlayersTeam(params.team),
	};
};

export default defineView({
	id: "playerBios",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.PRESEASON) ||
			inputs.season !== prevInputs?.season ||
			inputs.team !== prevInputs?.team
		) {
			const stats = bySport({
				baseball: ["keyStats"],
				basketball: ["pts", "trb", "ast"],
				football: ["keyStats"],
				hockey: ["keyStats"],
			} as const);

			const playersWithoutMood = addFirstNameShort(
				await getPlayers(
					inputs.season,
					inputs.team,
					// name is for the mood popover
					[
						"born",
						"college",
						"hgt",
						"weight",
						"draft",
						"experience",
						"name",
						// (His school, on a league with the college level.)
						"school",
					],
					["ovr", "pot"],
					[...stats, "jerseyNumber"],
				),
			);

			// A season's college players: their school, class
			// and NIL where a pro's team, contract and mood are.
			const college = isCollegeTeam(inputs.team);

			// No mood for retired players
			const players = [];
			for (const p0 of playersWithoutMood) {
				// (The school he left for the draft, or his college's school: its
				// History.)
				const p = { ...p0, collegeSchool: collegeSchoolLink(p0) };
				const p2 =
					p.tid !== PLAYER.RETIRED && !college
						? await idb.cache.players.get(p.pid)
						: undefined;
				if (p2) {
					players.push({ ...p, mood: await player.moodInfos(p2) });
				} else {
					players.push(p);
				}
			}

			return {
				college,
				team: inputs.team,
				season: inputs.season,
				players,
				stats,
			};
		}
	},
});
