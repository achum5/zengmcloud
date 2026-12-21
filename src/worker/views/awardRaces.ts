import { getLiveShown } from "../util/liveGameShown.ts";
import { g } from "../util/index.ts";
import { getAwardCandidates } from "../core/awards/getAwardCandidates.ts";
import { groupByUnique } from "../../common/utils.ts";
import getAwardRaceOdds, { raceKey } from "../core/season/getAwardRaceOdds.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeAwardSettings } from "../core/collegeLevel/awards.ts";

const processInputs = (params: RouteParams<"awardRaces">) => ({
	...validateSeasonOnly(params),
	// The college level: the college season's awards
	// (collegeLevel/awards.ts), on the schools.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

// Indexed by cid, as the page reads them.
const collegeConfs = () => {
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}
	return confs;
};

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
			const { college } = inputs;
			// (A game still being played live on somebody's screen isn't in the
			// numbers yet.)
			const liveShown = await getLiveShown();
			// (The college level's races are its awards' (collegeLevel/awards.ts)
			// over the schools; no college game is shown live on the pros' bar.)
			const awardCandidates = (
				await getAwardCandidates(inputs.season, undefined, {
					breakdown: true,
					...(college
						? { college: { settings: collegeAwardSettings() } }
						: { liveShown }),
				})
			).awardCandidates.flat();

			// Live odds come from the shared award-race model (getAwardRaceOdds), the
			// exact same source the Sportsbook prices its award futures from, so the
			// two pages always agree. Past seasons have no race to price.
			if (!college && inputs.season === g.get("season")) {
				try {
					const odds = new Map<string, Map<number, number>>();
					for (const race of await getAwardRaceOdds(inputs.season, liveShown)) {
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
				college,
			});

			return {
				awardCandidates,
				confs: college ? collegeConfs() : g.get("confs", inputs.season),
				divs: college ? [] : g.get("divs", inputs.season),
				season: inputs.season,
				teams: groupByUnique(teams, "tid"),
				college,
			};
		}
	},
});
