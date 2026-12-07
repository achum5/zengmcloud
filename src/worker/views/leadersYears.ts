import { firstCollegeSeason } from "../core/collegeLevel/read.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { groupByUnique, range } from "../../common/utils.ts";
import {
	CollegeGamesPlayedCache,
	collegeRequirementFactors,
	GamesPlayedCache,
	getCategoriesAndStats,
	iterateAllPlayersWithStats,
	type Leader,
	leadersAddFirstNameShort,
	getCategoryRequirementFactors,
	playerMeetsCategoryRequirements,
} from "./leaders.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { validateSeasonType } from "../util/processInputs.ts";
import { validateStatType } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import { userSidIn } from "../core/collegeLevel/userSidHistory.ts";
import { schoolTid } from "../../common/college.ts";

export const processInputs = (
	params: RouteParams<"leadersProgressive"> | RouteParams<"leadersYears">,
) => {
	const defaultStat = bySport({
		baseball: "ba",
		basketball: "pts",
		football: "pssYds",
		hockey: "g",
	});

	return {
		// The college level (its players' college lines), in place of the
		// season type.
		college: params.playoffs === "college" && !!g.get("collegeLevel"),
		stat: params.stat ?? defaultStat,
		playoffs: validateSeasonType(params.playoffs),
		statType: validateStatType(params.statType),
	};
};

const NUM_LEADERS = 10;

type MyLeader = Omit<
	Leader,
	| "abbrev"
	| "jerseyNumber"
	| "pos"
	| "injury"
	| "retiredYear"
	| "skills"
	| "tid"
	| "season"
>;

export default defineView({
	id: "leadersYears",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			inputs.stat !== prevInputs?.stat ||
			inputs.playoffs !== prevInputs?.playoffs ||
			inputs.college !== prevInputs?.college ||
			inputs.statType !== prevInputs?.statType
		) {
			// The college level: the same boards on the players' college lines
			// (the rows in their stats with a school's tid).
			const level = inputs.college ? ("college" as const) : ("pro" as const);
			const { categories: allCategories } = getCategoriesAndStats();
			const allStats = allCategories.map((cat) => cat.stat);

			const { categories, stats } = getCategoriesAndStats(inputs.stat);

			const cat = categories[0]!;

			// (The college's from the schools' first season.)
			const seasons = range(
				inputs.college ? firstCollegeSeason() : g.get("startingSeason"),
				g.get("season") + 1,
			);

			let allLeaders = seasons
				.map((season) => ({
					season,
					linkSeason: false,
					leaders: [] as MyLeader[],
				}))
				.reverse();

			const awardsSeasons = new Set(
				inputs.college
					? (await idb.merged.awards.getAllCollege()).map((row) => row.season)
					: await idb.merged.awards.getAll(undefined, {
							map: (row) => row.season,
						}),
			);
			for (const row of allLeaders) {
				row.linkSeason = awardsSeasons.has(row.season);
			}

			const leadersBySeason = groupByUnique(allLeaders, "season");

			const gamesPlayedCache = inputs.college
				? new CollegeGamesPlayedCache()
				: new GamesPlayedCache();
			const requirementFactors = inputs.college
				? collegeRequirementFactors()
				: getCategoryRequirementFactors();
			if (inputs.playoffs === "combined") {
				await gamesPlayedCache.loadSeasons(seasons, false);
				await gamesPlayedCache.loadSeasons(seasons, true);
			} else {
				await gamesPlayedCache.loadSeasons(
					seasons,
					inputs.playoffs === "playoffs",
				);
			}

			const formatOptions = {
				attrs: ["pid", "firstName", "lastName", "watch", "hof"],
				ratings: ["pos"],
				stats: ["tid", ...stats],
				seasonType: inputs.playoffs,
				mergeStats: "totOnly",
				statType: inputs.statType,
				// (A game still being played live on somebody's screen isn't in
				// these yet.)
				liveShown: await getLiveShown(),
				level,
			} as const;
			const abbrevs = await player.loadAbbrevs(formatOptions);
			const createSeasonFormatter = (season: number) =>
				player.createFormatter({ ...formatOptions, season }, abbrevs);
			const seasonFormatters = new Map<
				number,
				ReturnType<typeof createSeasonFormatter>
			>();

			// The user's team that season: on the college level, his school.
			const userTidIn = (season: number) =>
				inputs.college
					? schoolTid(userSidIn(season) ?? -1)
					: g.get("userTid", season);

			await iterateAllPlayersWithStats(
				"all",
				(pRaw, season) => {
					if (typeof season !== "number") {
						throw new Error("Invalid season");
					}

					const current = leadersBySeason[season];
					if (!current) {
						return;
					}

					const formatSeason = seasonFormatters.getOrInsertComputed(
						season,
						createSeasonFormatter,
					);
					const p = formatSeason(pRaw);
					if (!p) {
						return;
					}

					const value = p.stats[cat.stat];
					if (typeof value !== "number") {
						// value should only be undefined in historical data before certain stats were tracked. Leader categories are all numeric stats
						return;
					}

					const lastValue = current.leaders.at(-1)?.stat;
					if (
						lastValue !== undefined &&
						current.leaders.length >= NUM_LEADERS &&
						((cat.sortAscending && value > lastValue) ||
							(!cat.sortAscending && value < lastValue))
					) {
						// Value is not good enough for the top 10
						return;
					}

					const pass = playerMeetsCategoryRequirements({
						career: false,
						cat,
						gamesPlayedCache,
						requirementFactors,
						p,
						playerStats: p.stats,
						seasonType: inputs.playoffs,
						season,
						statType: inputs.statType,
					});

					if (pass) {
						const leader = {
							hof: p.hof,
							key: p.pid,
							firstName: p.firstName,
							lastName: p.lastName,
							pid: p.pid,
							stat: value,
							userTeam: userTidIn(season) === p.stats.tid,
							watch: p.watch,
						};

						current.leaders = current.leaders.slice(0, NUM_LEADERS - 1);
						current.leaders.push(leader);
						if (cat.sortAscending) {
							current.leaders.sort((a, b) => a.stat - b.stat);
						} else {
							current.leaders.sort((a, b) => b.stat - a.stat);
						}
					}
				},
				level,
			);

			allLeaders = allLeaders.filter((row) => row.leaders.length > 0);

			return {
				allLeaders: leadersAddFirstNameShort(allLeaders),
				playoffs: inputs.playoffs,
				stat: inputs.stat,
				statType: inputs.statType,
				stats: allStats,
				college: inputs.college,
			};
		}
	},
});
