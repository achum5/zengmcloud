import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { validateSeason } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import type { Player } from "../../common/types.ts";
import { getCollegePlayers } from "./collegePlayers.ts";
import { firstCollegeSeason } from "./collegeStats.ts";

const formatRows = async (playersAll: Player[], season: number) =>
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
		}),
	);

// (A college row's teamTid is the school his line is for, which the page's
// link opens: one who has left has his own tid elsewhere.)
type Row = Awaited<ReturnType<typeof formatRows>>[number] & {
	teamTid?: number;
};

export default defineView({
	id: "exportPlayers",
	// export_players/:season/college: the season's college players, as
	// Player Ratings lists them (collegePlayers.ts), their school as the team.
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
			let players: Row[];
			if (college) {
				const rows = await getCollegePlayers(
					season,
					undefined,
					["jerseyNumber"],
					[],
					[],
				);
				players = addFirstNameShort(
					(rows as Record<string, any>[]).map((p) => ({
						pid: p.pid,
						firstName: p.firstName,
						lastName: p.lastName,
						age: p.age,
						injury: p.injury,
						watch: p.watch,
						tid: p.tid,
						abbrev: p.abbrev,
						teamTid: p.stats.tid as number,
						jerseyNumber: p.jerseyNumber,
						ratings: p.ratings,
					})),
				) as unknown as Row[];
			} else {
				const playersAll = (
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
				players = await formatRows(playersAll, season);
			}

			return {
				college,
				players,
				season,
			};
		}
	},
});
