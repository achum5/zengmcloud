import { getLiveShown } from "../util/liveGameShown.ts";
import { PLAYER } from "../../common/constants.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import {
	collegeClassLabel,
	isSchoolTid,
	isCollegeTid,
} from "../../common/college.ts";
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
		// ("college": their college stat lines, schools as teams.)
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
	// The college level: college lines (this season's, else his last), his
	// school as his team.
	level: "pro" | "college" = "pro",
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
			level,
		}),
	);

	// Add mood to free agent contracts
	for (const p of players) {
		if (level === "pro" && p.tid === PLAYER.FREE_AGENT) {
			const p2 = await idb.cache.players.get(p.pid);
			if (p2) {
				const mood = await player.moodInfo(p2, g.get("userTid"));
				p.contract.amount = mood.contractAmount / 1000;
			}
		}
	}

	// The college side: his School, NIL and Class (collegeWatchInfo).
	const out: ((typeof players)[number] & { college?: CollegeWatchInfo })[] =
		level === "college"
			? players.map((p) => ({
					...p,
					college: collegeWatchInfo(
						playersAll.find((raw) => raw.pid === p.pid)!,
						p,
					),
				}))
			: players;

	return { players: out, stats };
};

// The college side's School, NIL and Class, where a pro has his Team,
// Contract and Exp.
export type CollegeWatchInfo = {
	// The school he's at, or the last one he played for.
	tid?: number;
	abbrev: string;
	// NIL this season (thousands), while he's in school.
	nil?: number;
	// "Fr"..."Sr", "HS", or where he is now if he's left college.
	classLabel: string;
};

const collegeWatchInfo = (
	raw: Player,
	p: { tid: number; abbrev: string },
): CollegeWatchInfo => {
	const season = g.get("season");
	const inSchool =
		isCollegeTid(raw.tid) &&
		raw.school !== undefined &&
		raw.school.year0 <= season;
	let classLabel;
	if (inSchool) {
		classLabel = collegeClassLabel({ collegeYear0: raw.school!.year0 }, season);
	} else if (isCollegeTid(raw.tid)) {
		// A high school senior, signed or still being recruited.
		classLabel = "HS";
	} else if (raw.tid === PLAYER.RETIRED) {
		classLabel = "Left";
	} else if (raw.tid === PLAYER.UNDRAFTED) {
		classLabel = raw.school?.exit === undefined ? "HS" : "Draft";
	} else {
		classLabel = "Pro";
	}
	const school = isSchoolTid(p.tid);
	return {
		tid: school ? p.tid : undefined,
		abbrev: school ? p.abbrev : "",
		nil: inSchool ? raw.school!.nil : undefined,
		classLabel,
	};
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
			const { players, stats } = await formatPlayersWatchList(
				playersAll,
				{
					playoffs:
						inputs.playoffs === "college" ? "regularSeason" : inputs.playoffs,
					statType: inputs.statType,
				},
				college ? "college" : "pro",
			);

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
