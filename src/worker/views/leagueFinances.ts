import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeLeagueFinances } from "./collegeFinances.ts";

const processInputs = (params: RouteParams<"leagueFinances">) => ({
	season: validateSeason(params.season),
	// The college level (collegeFinances.ts).
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "leagueFinances",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("newPhase"))) ||
			prevInputs?.season !== inputs.season ||
			prevInputs.college !== inputs.college
		) {
			if (inputs.college) {
				return (await collegeLeagueFinances(inputs.season)) as never;
			}
			const players = await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			]);

			const teams = (
				await team.getFormattedAll({
					attrs: ["tid", "budget"],
					seasonAttrs: [
						"att",
						"revenue",
						"profit",
						"cash",
						"payrollOrSalaryPaid",
						"pop",
						"abbrev",
						"tid",
						"region",
						"name",
						"imgURL",
						"imgURLSmall",
						"expenseLevels",
					],
					season: inputs.season,
				})
			).map((t) => {
				const rosterSpots =
					g.get("maxRosterSize") -
					players.filter((p) => p.tid === t.tid).length;

				return {
					...t,
					rosterSpots,
				};
			});
			return {
				college: false,
				season: inputs.season,
				teams,
			};
		}
	},
});
