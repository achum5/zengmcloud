import { getLiveShown } from "../util/liveGameShown.ts";
import { PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { getDraftLotteryProbs } from "../core/draft/draftLottery.ts";
import { getNumToPick } from "../core/draft/genOrder.ts";
import { last } from "../../common/utils.ts";
import { peakShownRow } from "../../common/coarsenRating.ts";
import getNumPlayoffTeams from "../core/season/getNumPlayoffTeams.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import { DRAFT_HISTORY_STATS } from "./draftHistory.ts";
import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import { userSidIn } from "../core/collegeLevel/userSidHistory.ts";

const processInputs = (params: RouteParams<"draftTeamHistory">) => {
	return {
		// A school too: the pros it produced (players who left it for the
		// draft).
		team: validateTeam(
			params.team,
			g.get("collegeLevel")
				? ["your_teams", "college_your_teams"]
				: ["your_teams"],
			!!g.get("collegeLevel"),
		),
	};
};

export default defineView({
	id: "draftTeamHistory",
	processInputs,
	load: async ({ inputs }) => {
		const { team } = inputs;

		const school = typeof team === "number" && isSchoolTid(team);
		const yourSchools = team === "college_your_teams";

		let filter;
		if (yourSchools) {
			// Pros from the schools this device's user coached, who left for
			// the draft while he coached them, as Your Teams is the picks
			// made while he ran the team.
			filter = (p: Player) =>
				p.school?.exit === "draft" &&
				p.tid !== PLAYER.UNDRAFTED &&
				userSidIn(p.draft.year) === p.school.sid;
		} else if (school) {
			const sid = sidOfTid(team);
			filter = (p: Player) =>
				p.school?.sid === sid &&
				p.school.exit === "draft" &&
				p.tid !== PLAYER.UNDRAFTED;
		} else if (typeof team === "number") {
			filter = (p: Player) => p.draft.tid === team;
		} else {
			filter = (p: Player) =>
				p.draft.tid === g.get("userTid", p.draft.year + 1);
		}

		const stats = DRAFT_HISTORY_STATS;
		const formatOptions = {
			// (A game still being played live isn't in his numbers yet.)
			liveShown: await getLiveShown(),
			attrs: [
				"tid",
				"abbrev",
				"draft",
				"pid",
				"firstName",
				"lastName",
				"age",
				"ageAtDeath",
				"hof",
				"watch",
				"jerseyNumber",
				"awards",
				"born",
			],
			ratings: ["ovr", "pot", "skills", "pos", "season", "coarse"],
			stats,
			showNoStats: true,
			fuzz: true,
		} as const;
		const abbrevs = await player.loadAbbrevs(formatOptions);
		const formatPlayer = player.createFormatter(formatOptions, abbrevs);

		const playersAll = (
			await idb.merged.players.getAll(undefined, {
				filter,
				map: formatPlayer,
			})
		).filter((p) => p !== undefined);

		const players = [];
		for (const p of playersAll) {
			const currentPr = last(p.ratings);
			// (As shown: seasons this device was shown exact sit beside tens
			// digits.)
			const peakPr = peakShownRow(p.ratings)!;

			let preLotteryRank: number | undefined;
			let lotteryChange: number | undefined;
			let lotteryProb: number | undefined;
			if (p.draft.round === 1) {
				const draftLottery = await idb.merged.draftLotteryResults.get(
					p.draft.year,
				);
				if (draftLottery) {
					const lotteryRowIndex = draftLottery.result.findIndex(
						(row) => row.pick === p.draft.pick,
					);
					if (lotteryRowIndex >= 0) {
						preLotteryRank = lotteryRowIndex + 1;
						lotteryChange = preLotteryRank - p.draft.pick;

						const { numPlayInTeams } = await getNumPlayoffTeams(p.draft.year);
						const numToPick = getNumToPick(
							draftLottery.draftType ?? "nba1994",
							draftLottery.result.length,
							numPlayInTeams,
						);
						const { probs } = getDraftLotteryProbs(
							draftLottery,
							draftLottery.draftType,
							numToPick,
						);
						if (probs) {
							lotteryProb = probs[lotteryRowIndex]?.[p.draft.pick - 1];
						}
					}
				}
			}

			players.push({
				// Attributes
				pid: p.pid,
				firstName: p.firstName,
				lastName: p.lastName,
				draft: p.draft,
				currentAge: p.age,
				ageAtDeath: p.ageAtDeath,
				currentAbbrev: p.abbrev,
				currentTid: p.tid,
				hof: p.hof,
				watch: p.watch,
				jerseyNumber: p.jerseyNumber,
				awards: p.awards,

				// Ratings
				currentOvr: p.tid !== PLAYER.RETIRED ? currentPr.ovr : null,
				currentPot: p.tid !== PLAYER.RETIRED ? currentPr.pot : null,
				currentSkills: p.tid !== PLAYER.RETIRED ? currentPr.skills : [],
				pos: currentPr.pos,

				peakAge: peakPr.season - p.born.year,
				peakOvr: peakPr.ovr,
				peakPot: peakPr.pot,
				peakSkills: peakPr.skills,

				// Stats
				careerStats: p.careerStats,

				// Draft lottery
				preLotteryRank,
				lotteryChange,
				lotteryProb,
			});
		}

		return {
			players: addFirstNameShort(players),
			stats,
			team,
			// (A school's page: the switch to the pro side goes back to a team.)
			college: school || yourSchools,
			// (Your Teams on the college side: the school he coaches now.)
			tid: school
				? team
				: yourSchools && g.get("userSid") !== undefined
					? schoolTid(g.get("userSid")!)
					: undefined,
		};
	},
});
