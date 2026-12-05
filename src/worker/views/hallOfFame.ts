import { PHASE } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	extraStats,
	processPlayersHallOfFame,
} from "../util/processPlayersHallOfFame.ts";
import { defineView } from "../util/defineView.ts";
import { player } from "../core/index.ts";
import { getPhaseShown } from "../util/liveGameGate.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeCareers } from "../core/collegeLevel/career.ts";

export default defineView({
	id: "hallOfFame",
	// ("college": the College Hall of Fame - its inductees' college careers,
	// collegeLevel/career.ts.)
	processInputs: (params: RouteParams<"hallOfFame">) => ({
		college: params.type === "college" && g.get("collegeLevel"),
	}),
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			prevInputs?.college !== inputs.college ||
			updateEvents.has("liveGames") ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.DRAFT_LOTTERY)
		) {
			// (Nobody inducted at the season's end while the game whose tip-off
			// ended it is still being played live - see util/liveGameGate.ts.)
			const season = g.get("season");
			const seasonEndHeld = (await getPhaseShown()) === PHASE.PLAYOFFS;
			const stats = bySport({
				baseball: ["keyStats", "war"],
				basketball: [
					"gp",
					"min",
					"pts",
					"trb",
					"ast",
					"per",
					"ewa",
					"ws",
					"ws48",
				],
				football: ["keyStats", "av"],
				hockey: ["keyStats", "ops", "dps", "ps"],
			} as const);
			const formatOptions = {
				attrs: [
					"pid",
					"firstName",
					"lastName",
					"draft",
					"retiredYear",
					"statsTids",
					"awards",
				],
				ratings: ["season", "ovr", "pos"],
				stats: ["season", "abbrev", "tid", ...stats, ...extraStats],
				fuzz: true,
				level: inputs.college ? "college" : "pro",
			} as const;
			const college = inputs.college ? await collegeCareers() : undefined;
			const abbrevs = college
				? player.abbrevsFromTeamSeasons(college.schoolSeasons)
				: await player.loadAbbrevs(formatOptions);
			const formatPlayer = player.createFormatter(formatOptions, abbrevs);

			const players = (
				await idb.merged.players.getAll(
					college ? { pids: g.get("collegeHof") ?? [] } : { hof: true },
					{
						map: (pStored) => {
							const pRaw = college ? college.careerOf(pStored) : pStored;
							if (
								!college &&
								seasonEndHeld &&
								pRaw.awards.some(
									(award) =>
										award.season === season &&
										award.type === "Inducted into the Hall of Fame",
								)
							) {
								return;
							}
							const pFormatted = formatPlayer(pRaw);
							if (!pFormatted) {
								return;
							}

							const { awards, ...p } = pFormatted;
							let countMvp = 0;
							let countTitles = 0;
							for (const award of awards) {
								if (
									award.type === undefined &&
									award.numTeams === undefined &&
									award.actAs === "mvp" &&
									award.rank === 1
								) {
									countMvp += 1;
								} else if (award.type === "Won Championship") {
									countTitles += 1;
								}
							}
							return {
								...p,
								countMvp,
								countTitles,
							};
						},
					},
				)
			).filter((p) => p !== undefined);

			return {
				college: inputs.college,
				players: addFirstNameShort(processPlayersHallOfFame(players)),
				stats: stats as readonly string[],
			};
		}
	},
});
