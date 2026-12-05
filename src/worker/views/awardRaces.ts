import { getLiveShown } from "../util/liveGameShown.ts";
import { g } from "../util/index.ts";
import { getAwardCandidates } from "../core/awards/getAwardCandidates.ts";
import { groupByUnique } from "../../common/utils.ts";
import getAwardRaceOdds, { raceKey } from "../core/season/getAwardRaceOdds.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeAwardRaces } from "./collegeAwardRaces.ts";

const processInputs = (params: RouteParams<"awardRaces">) => ({
	...validateSeasonOnly(params),
	// The college level (collegeAwardRaces.ts).
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "awardRaces",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			inputs.season !== prevInputs?.season ||
			inputs.college !== prevInputs.college
		) {
			if (inputs.college) {
				return (await collegeAwardRaces(inputs.season)) as never;
			}
			// (A game still being played live on somebody's screen isn't in the
			// numbers yet.)
			const liveShown = await getLiveShown();
			const awardCandidates = (
				await getAwardCandidates(inputs.season, undefined, {
					breakdown: true,
					liveShown,
				})
			).awardCandidates.flat();

			// Live odds come from the shared award-race model (getAwardRaceOdds), the
			// exact same source the Sportsbook prices its award futures from, so the
			// two pages always agree. Past seasons have no race to price.
			if (inputs.season === g.get("season")) {
				try {
					const odds = new Map<string, Map<number, number>>();
					for (const race of await getAwardRaceOdds(inputs.season)) {
						odds.set(
							raceKey(race),
							new Map(race.players.map((p) => [p.pid, p.odds])),
						);
					}
					for (const award of awardCandidates) {
						if (award.numTeams !== undefined) {
							continue;
						}
						const byPid = odds.get(raceKey(award));
						for (const p of award.players) {
							p.odds = byPid?.get(p.pid);
						}
					}
				} catch (error) {
					console.error("Award race odds unavailable", error);
				}
			}

			const teams = await team.getFormattedAll({
				liveShown,
				attrs: ["tid"],
				seasonAttrs: ["won", "lost", "tied", "otl"],
				season: inputs.season,
			});

			return {
				awardCandidates,
				confs: g.get("confs", inputs.season),
				divs: g.get("divs", inputs.season),
				season: inputs.season,
				teams: groupByUnique(teams, "tid"),
				college: false,
			};
		}
	},
});
