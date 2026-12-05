import { getLiveShown } from "../util/liveGameShown.ts";
import { PLAYER } from "../../common/constants.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import {
	collegeWatchList,
	type CollegeWatchInfo,
} from "./collegeWatchList.ts";
import { defineView, type ViewInput } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	validateSeasonType,
	validateStatType,
	type SeasonType,
} from "../util/processInputs.ts";

const processInputs = (params: RouteParams<"watchList">) => {
	return {
		// ("college": college stat lines, collegeWatchList.ts.)
		playoffs:
			params.playoffs === "college" && g.get("collegeLevel")
				? ("college" as const)
				: validateSeasonType(params.playoffs),
		statType: validateStatType(params.statType),
	};
};

export const formatPlayersWatchList = async (
	playersAll: Player[],
	{
		playoffs,
		statType,
	}: {
		playoffs: SeasonType;
		statType: ViewInput<typeof processInputs>["statType"];
	},
) => {
	const stats = bySport({
		baseball: ["gp", "keyStats", "war"],
		basketball: [
			"gp",
			"min",
			"fgp",
			"tpp",
			"ftp",
			"trb",
			"ast",
			"tov",
			"stl",
			"blk",
			"pts",
			"per",
			"ewa",
		],
		football: ["gp", "keyStats", "av"],
		hockey: ["gp", "keyStats", "ops", "dps", "ps"],
	} as const);

	const players = addFirstNameShort(
		await player.formatAll(playersAll, {
			liveShown: await getLiveShown(),
			attrs: [
				"pid",
				"firstName",
				"lastName",
				"age",
				"ageAtDeath",
				"injury",
				"tid",
				"abbrev",
				"watch",
				"contract",
				"draft",
				"jerseyNumber",
				"note",
			],
			ratings: ["ovr", "pot", "skills", "pos"],
			stats,
			season: g.get("season"),
			statType,
			seasonType: playoffs,
			fuzz: true,
			showNoStats: true,
			showRookies: true,
			showRetired: true,
			showDraftProspectRookieRatings: true,
			oldStats: true,
		}),
	);

	// Add mood to free agent contracts
	for (const p of players) {
		if (p.tid === PLAYER.FREE_AGENT) {
			const p2 = await idb.cache.players.get(p.pid);
			if (p2) {
				const mood = await player.moodInfo(p2, g.get("userTid"));
				p.contract.amount = mood.contractAmount / 1000;
			}
		}
	}

	return { players, stats };
};

export default defineView({
	id: "watchList",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("watchList") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase") ||
			inputs.statType !== prevInputs?.statType ||
			inputs.playoffs !== prevInputs?.playoffs
		) {
			const playersAll = await idb.merged.players.getAll({ watch: true });

			const college = inputs.playoffs === "college";
			const { players: proPlayers, stats } = await formatPlayersWatchList(
				playersAll,
				{
					playoffs:
						inputs.playoffs === "college" ? "regularSeason" : inputs.playoffs,
					statType: inputs.statType,
				},
			);
			const players: (Omit<(typeof proPlayers)[number], "stats"> & {
				stats: (typeof proPlayers)[number]["stats"];
				college?: CollegeWatchInfo;
			})[] = college
				? ((await collegeWatchList(
						playersAll,
						proPlayers,
						stats,
						inputs.statType,
					)) as any)
				: proPlayers;

			return {
				college,
				players,
				playoffs: inputs.playoffs,
				statType: inputs.statType,
				stats,
			};
		}
	},
});
