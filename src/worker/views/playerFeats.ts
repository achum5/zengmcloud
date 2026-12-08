import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import type { PlayerFeat } from "../../common/types.ts";
import { g, helpers } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { getWatchPids } from "./news.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	ALL_STAR_GAME_ABBREV,
	isAllStarTid,
} from "../../common/specialGames.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { withCollegeRules } from "../core/collegeLevel/sim.ts";

const processInputs = (params: RouteParams<"playerFeats">) => {
	let season: number | "all";

	if (params.season && params.season !== "all") {
		season = validateSeason(params.season);
	} else {
		season = "all";
	}

	return {
		season,
		// Every school ("college") or one too, on a league with the college
		// level (collegeLevel/feats.ts).
		team: g.get("collegeLevel")
			? validateTeam(
					params.team,
					["all", "watch", "college", "college_watch"],
					true,
				)
			: validateTeam(params.team, ["all", "watch"]),
	};
};

export default defineView({
	id: "playerFeats",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			inputs.team !== prevInputs?.team ||
			inputs.season !== prevInputs?.season
		) {
			const watchPids =
				inputs.team === "watch" || inputs.team === "college_watch"
					? await getWatchPids()
					: undefined;

			// (None from a game still being played live on somebody's screen.)
			const liveShown = await getLiveShown();

			const college =
				inputs.team === "college" ||
				inputs.team === "college_watch" ||
				(typeof inputs.team === "number" && isSchoolTid(inputs.team));

			// Applied while reading feats, so feats that won't be shown are not all held in memory
			// (A school's feats are the college level's: its tid a school's.)
			const filter = (feat: PlayerFeat) =>
				isSchoolTid(feat.tid) === college &&
				!liveShown?.hides(feat.gid) &&
				(typeof inputs.team !== "number" || feat.tid === inputs.team) &&
				(watchPids === undefined || watchPids.has(feat.pid)) &&
				(inputs.season === "all" || feat.season === inputs.season);

			const feats = await idb.merged.playerFeats.getAll(undefined, {
				filter,
			});
			const schoolInfoCache = g.get("schoolInfoCache") ?? [];
			const abbrevOf = (tid: number) =>
				isSchoolTid(tid)
					? schoolInfoCache[sidOfTid(tid)]?.abbrev
					: g.get("teamInfoCache")[tid]?.abbrev;

			const featsProcessed = feats.map((feat) => {
				const featStats = { ...feat.stats };
				let score = feat.score;

				if (__SPORT === "basketball") {
					featStats.trb = featStats.orb + featStats.drb;
					featStats.fgp =
						featStats.fga > 0 ? (100 * featStats.fg) / featStats.fga : 0;
					featStats.tpp =
						featStats.tpa > 0 ? (100 * featStats.tp) / featStats.tpa : 0;
					featStats.ftp =
						featStats.fta > 0 ? (100 * featStats.ft) / featStats.fta : 0;

					featStats.gmsc = helpers.gameScore(featStats);
				} else if (__SPORT === "hockey") {
					const toAdd = ["g", "a", "pts", "sPct", "foPct"];
					const processed = processPlayerStats(featStats, toAdd);
					for (const stat of toAdd) {
						featStats[stat] = processed[stat];
					}
				} else if (__SPORT === "baseball") {
					const toAdd = ["ab", "ip", "gmsc"];
					const processed = processPlayerStats(featStats, toAdd);
					for (const stat of toAdd) {
						featStats[stat] = processed[stat];
					}
				}

				const overtimeText = helpers.overtimeText(
					feat.overtimes,
					feat.numPeriods,
				);
				if (overtimeText !== "") {
					score += ` (${overtimeText})`;
				}

				let type: "regularSeason" | "playoffs" | "allStar";
				if (feat.playoffs) {
					type = "playoffs";
				} else if (isAllStarTid(feat.tid)) {
					type = "allStar";
				} else {
					type = "regularSeason";
				}

				return {
					...feat,
					stats: featStats,
					score,
					abbrev:
						type === "allStar" ? ALL_STAR_GAME_ABBREV : abbrevOf(feat.tid),
					oppAbbrev:
						type === "allStar" ? ALL_STAR_GAME_ABBREV : abbrevOf(feat.oppTid),
					type,
				};
			});

			const stats = bySport({
				baseball: [
					"ab",
					"r",
					"h",
					"rbi",
					"hr",
					"sb",
					"bb",
					"so",
					"pa",
					"ip",
					"hPit",
					"rPit",
					"er",
					"bbPit",
					"soPit",
					"hrPit",
					"pc",
					"gmsc",
				],
				basketball: [
					"gs",
					"min",
					"fg",
					"fga",
					"fgp",
					"tp",
					"tpa",
					"tpp",
					"ft",
					"fta",
					"ftp",
					"orb",
					"drb",
					"trb",
					"ast",
					"tov",
					"stl",
					"blk",
					"pf",
					"pts",
					"gmsc",
				],
				football: [
					"pssCmp",
					"pss",
					"pssYds",
					"pssTD",
					"rus",
					"rusYds",
					"rusTD",
					"rec",
					"recYds",
					"recTD",
					"defInt",
					"defIntTD",
					"defFmbFrc",
					"defFmbRec",
					"defFmbTD",
					"defSk",
					"defSft",
					"prTD",
					"krTD",
				],
				hockey: [
					"g",
					"a",
					"pts",
					"pm",
					"pim",
					"evG",
					"ppG",
					"shG",
					"gwG",
					"evA",
					"ppA",
					"shA",
					"gwA",
					"s",
					"sPct",
					"tsa",
					"min",
					"fow",
					"fol",
					"foPct",
					"blk",
					"hit",
					"tk",
					"gv",
					"sv",
				],
			});
			return {
				college,
				team: inputs.team,
				feats: featsProcessed,
				// (BBGM's, under the college game's rules for the college level.)
				quarterLengthFactor: college
					? withCollegeRules(() => helpers.quarterLengthFactor())
					: helpers.quarterLengthFactor(),
				season: inputs.season,
				stats,
			};
		}
	},
});
