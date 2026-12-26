import { getLiveShown } from "../util/liveGameShown.ts";
import {
	PLAYER_STATS_TABLES,
	getPlayerStatsTableStats,
} from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import {
	getActiveSeasonSelector,
	type PlayersSelector,
} from "../db/merged/players.ts";
import { g, helpers } from "../util/index.ts";
import type { Player, PlayerStatType } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { getBestPos } from "../core/player/checkJerseyNumberRetirement.ts";
import { loadSeasonContractValues } from "../util/contractValues.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { getActivePlayoffTids } from "./playerRatings.ts";
import { last } from "../../common/utils.ts";
import { hasNonZeroStat } from "../../common/statValue.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	validateOption,
	validateSeason,
	validateSeasonType,
	validateTeam,
} from "../util/processInputs.ts";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import { player } from "../core/index.ts";
import { isSchoolTid, statsRowsAt } from "../../common/college.ts";
import { withoutMissingImpactStats } from "../../common/impactStats.ts";
import {
	roundFromSeriesKey,
	seriesDropdownOptions,
	seriesStatsRows,
	teamPlayoffSeries,
} from "./playoffSeriesStats.ts";

export const validatePlayerStatType = (
	statType: string | undefined,
	statTypes: readonly string[],
) => {
	// Handle upgrade without breaking URLs
	const upgradedStatType =
		__SPORT === "football" && statType === "rushing"
			? "rushingReceiving"
			: statType;

	return validateOption(
		upgradedStatType,
		statTypes,
		bySport({
			baseball: "batting",
			basketball: "perGame",
			football: "passing",
			hockey: "skater",
		}),
	);
};

// In basketball, perGame/per36/totals are different ways of showing the regular stats table, and other stat types are their own tables. In other sports, every stat type is its own table of totals.
export const getPlayerStatsTable = (statType: string) => {
	let playerStatType: PlayerStatType;
	let statsTable;
	if (
		__SPORT === "basketball" &&
		(statType === "perGame" || statType === "per36" || statType === "totals")
	) {
		playerStatType = statType;
		statsTable = PLAYER_STATS_TABLES.regular;
	} else {
		playerStatType = bySport({ basketball: "perGame", default: "totals" });
		statsTable = PLAYER_STATS_TABLES[statType];
	}

	if (statsTable === undefined) {
		throw new Error(`Invalid statType: "${statType}"`);
	}

	return { playerStatType, statsTable };
};

const processInputs = (params: RouteParams<"playerStats">) => {
	let season: "career" | "all" | number;
	if (params.season === "career" || params.season === "all") {
		season = params.season;
	} else {
		season = validateSeason(params.season);
	}

	// The college level: "college" for every school, or one school's tid.
	if (g.get("collegeLevel")) {
		// "college_watch": the watched players' college lines.
		const team =
			params.team === "college" || params.team === "college_watch"
				? undefined
				: validateTeam(params.team, [], true);
		if (team === undefined || isSchoolTid(team)) {
			return {
				college: true,
				team:
					team ??
					(params.team === "college_watch"
						? ("watch" as const)
						: ("all" as const)),
				season,
				statType: validatePlayerStatType(
					params.statType,
					dropdownKeys.statTypesAdv,
				),
				playoffs: validateSeasonType(params.playoffs),
				seriesRound: undefined,
			};
		}
	}

	return {
		college: false,
		team: validateTeam(params.team, ["all", "playoffs", "watch"]),
		season,
		statType: validatePlayerStatType(
			params.statType,
			dropdownKeys.statTypesAdv,
		),
		playoffs: validateSeasonType(params.playoffs),
		// One playoff series (basketball, one team, one season) - see
		// playoffSeriesStats.ts. Checked against the team's series in load.
		seriesRound:
			__SPORT === "basketball" && typeof season === "number"
				? roundFromSeriesKey(params.playoffs)
				: undefined,
	};
};

const playerStatsView = defineView({
	id: "playerStats",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") && updateEvents.has("gameSim")) ||
			updateEvents.has("playerMovement") ||
			inputs.college !== prevInputs?.college ||
			inputs.team !== prevInputs?.team ||
			inputs.season !== prevInputs?.season ||
			inputs.statType !== prevInputs?.statType ||
			inputs.playoffs !== prevInputs?.playoffs ||
			inputs.seriesRound !== prevInputs?.seriesRound
		) {
			// The college level: the same page on the players' college lines
			// (the rows in their stats with a school's tid).
			const level = inputs.college ? ("college" as const) : ("pro" as const);

			const { playerStatType, statsTable } = getPlayerStatsTable(
				inputs.statType,
			);

			const stats = statsTable.stats;

			// Contract value is a single-season question: this season's production
			// against this season's salary. "career" and "all" have no one salary to
			// price against, so the column is left off there entirely.
			const showContractValue =
				__SPORT === "basketball" &&
				typeof inputs.season === "number" &&
				!inputs.college;

			let actualStats;
			if (inputs.season === "career") {
				actualStats = [
					...getPlayerStatsTableStats(stats),

					// Used in processPlayersHallOfFame
					bySport({
						baseball: "war",
						basketball: "ewa",
						football: "av",
						hockey: "ps",
					} as const),
				];
			} else {
				actualStats = getPlayerStatsTableStats(stats);
			}

			const tid = typeof inputs.team === "number" ? inputs.team : undefined;

			// The team's playoff series, for the menu - and the one asked for.
			const teamSeries =
				__SPORT === "basketball" &&
				!inputs.college &&
				tid !== undefined &&
				typeof inputs.season === "number"
					? await teamPlayoffSeries(tid, inputs.season)
					: [];
			const series =
				inputs.seriesRound === undefined
					? undefined
					: teamSeries.find((x) => x.round === inputs.seriesRound);
			const seriesRows =
				series && tid !== undefined && typeof inputs.season === "number"
					? await seriesStatsRows({
							tid,
							series,
							seasonNum: inputs.season,
						})
					: undefined;
			const seriesOptions =
				typeof inputs.season === "number"
					? await seriesDropdownOptions(teamSeries, inputs.season)
					: [];

			// Applied while reading players, so players who won't be shown are not all held in memory. For a team, this keeps anyone with any stats for that team, and formatting does the exact filtering.
			let filter: ((p: Player) => boolean) | undefined;
			if (seriesRows) {
				filter = (p) => seriesRows.has(p.pid);
			} else if (tid !== undefined) {
				const season = inputs.season;
				filter = (p) =>
					p.stats.some(
						(ps) =>
							ps.tid === tid &&
							(typeof season !== "number" || ps.season === season),
					);
			} else if (inputs.team === "watch") {
				filter = (p) => p.watch !== undefined;
			} else if (inputs.college) {
				// Anyone with a college line (that season).
				const season = inputs.season;
				filter = (p) =>
					p.stats.some(
						(ps) =>
							isSchoolTid(ps.tid) &&
							(typeof season !== "number" || ps.season === season),
					);
			} else if (inputs.team === "playoffs") {
				const playoffTids = await getActivePlayoffTids();
				filter = (p) => playoffTids.has(p.tid);
			}

			// Seasons each player actually stepped on the floor (min > 0), so we can
			// show years of experience per row - as of that row's season for a single
			// season or "all", or career total for the career view. Mirrors the
			// "experience" attr's min>0 definition so it matches the rest of the game.
			// Filled in while reading players, since they are not all kept in memory.
			const playedSeasonsByPid = new Map<number, number[]>();
			const recordPlayedSeasons = (p: Player) => {
				const seasons = new Set<number>();
				for (const row of statsRowsAt(p.stats ?? [], level) as any[]) {
					if (row.min > 0) {
						seasons.add(row.season);
					}
				}
				playedSeasonsByPid.set(p.pid, [...seasons]);
			};
			const experienceAsOf = (
				pid: number,
				season: number | undefined,
			): number => {
				const list = playedSeasonsByPid.get(pid) ?? [];
				return season === undefined
					? list.length
					: list.filter((s) => s <= season).length;
			};

			// (A game still being played live on somebody's screen isn't in
			// these yet.)
			const liveShown = await getLiveShown();
			const formatOptions = {
				attrs: [
					"pid",
					"firstName",
					"lastName",
					"age",
					"born",
					"ageAtDeath",
					"experience",
					"injury",
					"tid",
					"abbrev",
					"hof",
					"watch",
					"awards",
				],
				ratings: ["skills", "pos", "season"],
				stats: ["abbrev", "tid", "jerseyNumber", "season", ...actualStats],
				tid,
				statType: playerStatType,
				seasonType: seriesRows ? "playoffs" : inputs.playoffs,
				mergeStats: "totOnly",
				liveShown,
				level,
			} as const;

			// Reads players and turns each one into rows, using getRows to format the player. This runs while reading players, so the full player objects are not all held in memory at once.
			const readRows = async <Row>(getRows: (p: Player) => Row[]) => {
				let selector: PlayersSelector | undefined;
				if (inputs.college) {
					// College players, by school or by freshman season.
					selector =
						inputs.team === "watch"
							? { watch: true }
							: tid !== undefined
								? { statsTid: tid }
								: typeof inputs.season === "number"
									? { collegeSeason: inputs.season }
									: { collegePlayers: true };
				} else if (typeof inputs.season === "number") {
					selector = getActiveSeasonSelector(inputs.season);
				} else if (inputs.team === "watch") {
					// Only read players on the watch list, rather than all players
					selector = { watch: true };
				}

				const rowsByPlayer = await idb.merged.players.getAll(selector, {
					filter,
					map: (p) => {
						recordPlayedSeasons(p);
						return getRows(p);
					},
				});
				const rows: Row[] = [];
				for (const playerRows of rowsByPlayer) {
					rows.push(...playerRows);
				}
				return rows;
			};

			// Normalize to one row per player (or per player season, for "all") with a single stats row, regardless of inputs.season
			let rows;
			if (typeof inputs.season === "number") {
				const seasonFormatOptions = {
					...formatOptions,
					season: inputs.season,
				};
				const abbrevs = await player.loadAbbrevs(seasonFormatOptions);
				const formatPlayer = player.createFormatter(
					seasonFormatOptions,
					abbrevs,
				);
				rows = await readRows((pRaw) => {
					// For a series, the series is the only stats row he has.
					const seriesRow = seriesRows?.get(pRaw.pid);
					const p = formatPlayer(
						seriesRow ? { ...pRaw, stats: [seriesRow] } : pRaw,
					);
					if (!p) {
						return [];
					}

					const { ratings, ...pRest } = p;
					return [
						{
							...pRest,
							pos: ratings.pos,
							skills: ratings.skills,
						},
					];
				});
			} else {
				const abbrevs = await player.loadAbbrevs(formatOptions);
				const formatPlayer = player.createFormatter(formatOptions, abbrevs);

				if (inputs.season === "all") {
					rows = await readRows((pRaw) => {
						const p = formatPlayer(pRaw);
						if (!p) {
							return [];
						}

						const {
							careerStats,
							careerStatsPlayoffs,
							careerStatsCombined,
							ratings: allRatings,
							stats: allStats,
							...pRest
						} = p;
						return allStats.map((stats) => {
							const ratings =
								allRatings.find((pr) => pr.season === stats.season) ??
								last(allRatings);

							return {
								...pRest,
								pos: ratings.pos,
								skills: ratings.skills,
								stats,
							};
						});
					});
				} else {
					rows = await readRows((pRaw) => {
						const p = formatPlayer(pRaw);
						if (!p) {
							return [];
						}

						const {
							careerStats,
							careerStatsPlayoffs,
							careerStatsCombined,
							ratings,
							stats: allStats,
							...pRest
						} = p;
						const stats =
							inputs.playoffs === "playoffs"
								? careerStatsPlayoffs
								: inputs.playoffs === "combined"
									? careerStatsCombined
									: careerStats;
						if (!stats) {
							return [];
						}

						return [
							{
								...pRest,
								pos: getBestPos({ ratings, stats: allStats }, tid),
								skills: undefined,
								stats,
							},
						];
					});
				}
			}

			// Only keep players who actually played
			if (inputs.team !== "watch" && __SPORT === "basketball") {
				rows = rows.filter((p) => (p.stats.gp ?? 0) > 0);
			} else if (
				inputs.team !== "watch" &&
				statsTable.onlyShowIf &&
				__SPORT !== "basketball"
			) {
				// Ensure some non-zero stat for this position
				const onlyShowIf = statsTable.onlyShowIf;

				rows = rows.filter((p) => {
					for (const stat of onlyShowIf) {
						if (hasNonZeroStat(p.stats[stat])) {
							return true;
						}
					}

					return false;
				});
			}

			// Priced against the whole league, not the rows above - those may have
			// been filtered to one team, and calibrating off a single payroll
			// would make a cheap roster look like a roster full of bargains. And
			// the season's contract, whichever games are shown - the playoffs, one
			// series of them: the column is there, the same, every time.
			const contractValues =
				showContractValue && typeof inputs.season === "number"
					? await loadSeasonContractValues(inputs.season)
					: undefined;

			const players = addFirstNameShort(rows).map((p) => ({
				...p,
				// Years of experience for this row: as of the row's season (single
				// season or "all"), or career total for the career view.
				experience: experienceAsOf(
					p.pid,
					inputs.season === "career" ? undefined : p.stats.season,
				),
				contractValue: contractValues?.get(p.pid),
			}));

			const superCols = helpers.deepCopy(statsTable.superCols);
			if (superCols && superCols[0]) {
				if (inputs.season === "all") {
					if (statsTable.superCols) {
						// Account for extra "Season" column
						superCols[0].colspan += 1;
					}
				}

				// The Contract Value column, among the leading ones.
				if (showContractValue) {
					superCols[0].colspan += 1;
				}

				// # columns
				superCols[0].colspan += 1;
			}

			return {
				players,
				team: inputs.team,
				season: inputs.season,
				statType: inputs.statType,
				playoffs: series ? series.key : inputs.playoffs,
				seriesOptions,
				showContractValue,
				college: inputs.college,
				stats: withoutMissingImpactStats(
					stats,
					players.map((p) => p.stats),
				),
				superCols,
			};
		}
	},
});

export default playerStatsView;

// A season's college lines on this page (every school, regular season), for
// other college pages that plot them (Player Graphs, Distributions).
export const collegeSeasonPlayerStats = async (
	season: number,
	statType: PlayerStatType,
) => {
	const data = await playerStatsView.load({
		inputs: {
			college: true,
			team: "all",
			season,
			statType,
			playoffs: "regularSeason",
			seriesRound: undefined,
		},
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	return data ? data.players : [];
};
