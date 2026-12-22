import { getLiveShown } from "../util/liveGameShown.ts";
import { PHASE, TEAM_STATS_TABLES } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { TeamStatAttr, TeamSeasonAttr } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { player, season, team } from "../core/index.ts";
import { lowerIsBetter } from "../../common/lowerIsBetter.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	validateOption,
	validatePlayoffs,
	validateSeason,
} from "../util/processInputs.ts";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import { isSchoolTid } from "../../common/college.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../../common/collegeTypes.ts";
import { range } from "../../common/utils.ts";
import { firstCollegeSeason } from "../core/collegeLevel/read.ts";

export const defaultTeamOpponent = bySport({
	baseball: "batting",
	basketball: "team",
	football: "summary",
	hockey: "team",
});

const processInputs = (params: RouteParams<"teamStats">) => {
	return {
		// The college level, in place of the season type (regular season;
		// the postseason as "collegePlayoffs").
		college:
			(params.playoffs === "college" ||
				params.playoffs === "collegePlayoffs") &&
			!!g.get("collegeLevel"),
		season:
			params.season === "all"
				? ("all" as const)
				: validateSeason(params.season),
		teamOpponent: validateOption(
			params.teamOpponent,
			dropdownKeys.teamOpponentAdvanced,
			defaultTeamOpponent,
		),
		playoffs:
			params.playoffs === "collegePlayoffs"
				? ("playoffs" as const)
				: validatePlayoffs(params.playoffs),
	};
};

// Every season with games of this type, for views showing all seasons. Before games start this season, it's not included.
// (College: from the first college season, and the college postseason is
// played during the pro regular season.)
export const getSeasonsWithGames = (playoffs: boolean, college?: boolean) => {
	let maxSeason = g.get("season");
	const phase = g.get("phase");
	if (
		phase >= 0 &&
		phase < (playoffs && !college ? PHASE.PLAYOFFS : PHASE.REGULAR_SEASON)
	) {
		maxSeason -= 1;
	}

	return range(
		college ? firstCollegeSeason() : g.get("startingSeason"),
		maxSeason + 1,
	);
};

export const getSeasonAttrs = (usePts: boolean) => {
	const seasonAttrs: TeamSeasonAttr[] = [
		"abbrev",
		"region",
		"name",
		"imgURL",
		"imgURLSmall",
		"won",
		"lost",
		"tied",
		"otl",
		"avgAge",
	];
	if (usePts) {
		seasonAttrs.push("pts", "ptsPct");
	} else {
		seasonAttrs.push("winp");
	}
	return seasonAttrs;
};

export const getStats = async ({
	season,
	playoffs,
	statsTable,
	usePts,
	tid,
	noDynamicAvgAge,
	college = tid !== undefined && isSchoolTid(tid),
}: {
	season: number;
	playoffs: boolean;
	statsTable: {
		stats: string[];
	};
	usePts: boolean;
	tid?: number;
	noDynamicAvgAge?: boolean;
	// Every school instead of every team (schools are read as teams).
	college?: boolean;
}) => {
	const stats = statsTable.stats;
	// (A game still being played live on somebody's screen isn't in these yet.)
	const liveShown = await getLiveShown();
	const seasonAttrs = getSeasonAttrs(usePts);
	const teams = (
		await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs,
			stats: ["gp", ...stats] as TeamStatAttr[],
			season,
			tid,
			playoffs,
			regularSeason: !playoffs,
			liveShown,
			college,
		})
	).filter((t) => {
		// For playoffs, only show teams who actually made playoffs (gp > 0).
		// (Schools: only those that played, as most of the 365 never meet a
		// given school.)
		return (!playoffs && !college) || t.stats.gp > 0;
	});

	// For playoffs, fix W/L to be playoff W/L not regular season
	if (playoffs) {
		// (Schools: every postseason tournament's row - conference
		// tournaments, the national and second tournaments, each a playoffs
		// row of its own: common/collegePlayoffSeries.ts.)
		const playoffSeriesRows = college
			? (await idb.merged.playoffSeries.getCollege(season)).filter((row) =>
					COLLEGE_POSTSEASON_KINDS.has(row.college.kind),
				)
			: [await idb.merged.playoffSeries.get(season)].filter(
					(row) => row !== undefined,
				);

		if (playoffSeriesRows.length > 0) {
			// Reset W/L
			for (const t of teams) {
				t.seasonAttrs.won = 0;
				t.seasonAttrs.lost = 0;
				t.seasonAttrs.tied = 0;
				t.seasonAttrs.otl = 0;
			}
		}

		for (const playoffSeries of playoffSeriesRows) {
			const shown =
				liveShown && season === g.get("season")
					? liveShown.playoffSeries(playoffSeries)
					: playoffSeries;
			for (const round of shown?.series ?? []) {
				for (const series of round) {
					for (const ah of ["away", "home"] as const) {
						const ha = ah === "away" ? "home" : "away";
						const t = teams.find(
							(t2) => series[ah] && t2.tid === series[ah].tid,
						);

						if (t && series[ah] && series[ha]) {
							t.seasonAttrs.won += series[ah].won;
							t.seasonAttrs.lost += series[ha].won;
						}
					}
				}
			}
		}

		for (const t of teams) {
			if (usePts) {
				t.seasonAttrs.pts = team.evaluatePointsFormula(t.seasonAttrs, {
					season,
				});
				t.seasonAttrs.ptsPct = team.ptsPct(t.seasonAttrs);
			} else {
				t.seasonAttrs.winp = helpers.calcWinp(t.seasonAttrs);
			}
		}
	}

	for (const t of teams) {
		if (t.seasonAttrs.avgAge === undefined) {
			const currentSeason = g.get("season") === season;
			if (!currentSeason && noDynamicAvgAge) {
				continue;
			}

			// (A school's players are on its tid, as a team's.)
			const playersRaw = await idb.merged.players.getAll(
				currentSeason
					? { tid: t.tid }
					: { activeSeason: season, statsTid: t.tid },
			);

			const players = await player.formatAll(playersRaw, {
				attrs: ["age"],
				stats: ["gp", "min"],
				season,
				showNoStats: g.get("season") === season,
				showRookies: g.get("season") === season,
				tid: t.tid,
				liveShown,
				level: college ? "college" : "pro",
			});

			t.seasonAttrs.avgAge = team.avgAge(players);
		}
	}

	return {
		seasonAttrs,
		stats,
		teams,
	};
};

export const ignoreStats = ["mov", "pw", "pl"];

export const averageTeamStats = (
	{ seasonAttrs, stats, teams }: Awaited<ReturnType<typeof getStats>>,
	{ otl, ties, tid }: { otl: boolean; ties: boolean; tid?: number | undefined },
) => {
	if (!ties || !otl) {
		for (const t of teams) {
			if (t.seasonAttrs.tied > 0) {
				ties = true;
			}
			if (t.seasonAttrs.otl > 0) {
				otl = true;
			}
			if (ties && otl) {
				break;
			}
		}
	}

	const row: Record<string, number | number[]> = {};

	let foundSomething = false;

	// Average together stats
	for (const stat of [...stats, "gp", "avgAge"]) {
		if (ignoreStats.includes(stat)) {
			continue;
		}

		const byPos =
			teams.length > 0 && Array.isArray((teams[0]!.stats as any)[stat]);

		let sum = byPos ? ([] as number[]) : 0;
		for (const t of teams) {
			if (tid !== undefined && t.tid !== tid) {
				continue;
			}

			if (stat === "avgAge") {
				// @ts-expect-error
				sum += t.seasonAttrs.avgAge ?? 0;
			} else if (byPos) {
				// @ts-expect-error
				const byPosStat: (number | undefined)[] = t.stats[stat];
				for (let i = 0; i < byPosStat.length; i++) {
					const value = byPosStat[i];
					if (value !== undefined) {
						if ((sum as number[])[i] === undefined) {
							(sum as number[])[i] = 0;
						}
						(sum as number[])[i]! += value;
					}
				}
			} else {
				// @ts-expect-error
				sum += t.stats[stat];
			}
			foundSomething = true;
		}

		if (tid === undefined && teams.length !== 0) {
			if (byPos) {
				row[stat] = (sum as number[]).map((value) => value / teams.length);
			} else {
				row[stat] = (sum as number) / teams.length;
			}
		} else {
			row[stat] = sum;
		}
	}
	for (const attr of seasonAttrs) {
		if (attr === "abbrev") {
			continue;
		}
		let sum = 0;
		for (const t of teams) {
			if (tid !== undefined && t.tid !== tid) {
				continue;
			}
			// @ts-expect-error
			sum += t.seasonAttrs[attr];
			foundSomething = true;
		}

		// Don't overwrite pts
		const statsKey = attr === "pts" ? "ptsPts" : attr;
		row[statsKey] =
			tid === undefined && teams.length !== 0 ? sum / teams.length : sum;
	}

	return {
		row: foundSomething ? row : undefined,
		otl,
		ties,
	};
};

export default defineView({
	id: "teamStats",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			((inputs.season === "all" || inputs.season === g.get("season")) &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			inputs.playoffs !== prevInputs?.playoffs ||
			inputs.season !== prevInputs?.season ||
			inputs.college !== prevInputs?.college ||
			inputs.teamOpponent !== prevInputs?.teamOpponent
		) {
			const statsTable = TEAM_STATS_TABLES[inputs.teamOpponent];

			if (!statsTable) {
				throw new Error(`Invalid statType: "${inputs.teamOpponent}"`);
			}

			// For all seasons, settings that determine columns come from the current season
			const settingsSeason =
				inputs.season === "all" ? ("current" as const) : inputs.season;
			const playoffs = inputs.playoffs === "playoffs";

			const pointsFormula = g.get("pointsFormula", settingsSeason);
			const usePts = pointsFormula !== "";

			const stats = statsTable.stats;
			const seasonAttrs = getSeasonAttrs(usePts);

			// One row per team per season
			const seasons =
				inputs.season === "all"
					? getSeasonsWithGames(playoffs, inputs.college)
					: [inputs.season];
			const teams = [];
			for (const s of seasons) {
				const output = await getStats({
					season: s,
					playoffs,
					statsTable,
					usePts,
					noDynamicAvgAge: inputs.season === "all",
					college: inputs.college,
				});
				for (const t of output.teams) {
					teams.push({ ...t, season: s });
				}
			}

			let ties = season.hasTies(settingsSeason);
			let otl = g.get("otl", settingsSeason);
			for (const t of teams) {
				if (t.seasonAttrs.tied > 0) {
					ties = true;
				}
				if (t.seasonAttrs.otl > 0) {
					otl = true;
				}
				if (ties && otl) {
					break;
				}
			}

			// Sort stats so we can determine what percentile our team is in.
			const allStats: Record<string, number[]> = {};
			let statTypes: string[] = seasonAttrs.slice();

			for (const table of Object.values(TEAM_STATS_TABLES)) {
				statTypes = statTypes.concat(table.stats);
			}
			statTypes = Array.from(new Set(statTypes));

			for (const t of teams) {
				for (const statType of statTypes) {
					const value = Object.hasOwn(t.stats, statType)
						? (t.stats as any)[statType]
						: (t.seasonAttrs as any)[statType];

					if (value === undefined) {
						continue;
					}

					// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
					if (!allStats[statType]) {
						allStats[statType] = [value];
					} else {
						allStats[statType].push(value);
					}
				}
			}

			// Sort stat types. "Better" values are at the start of the arrays.
			for (const [statType, allStatsOfType] of Object.entries(allStats)) {
				allStatsOfType.sort((a, b) => {
					// Sort lowest first.
					if (lowerIsBetter.has(statType)) {
						if (a < b) {
							return -1;
						}

						if (a > b) {
							return 1;
						}

						return 0;
					}

					// Sort highest first.
					if (a < b) {
						return 1;
					}

					if (a > b) {
						return -1;
					}

					return 0;
				});
			}

			const { row: averages } = averageTeamStats(
				{ seasonAttrs, stats, teams },
				{
					otl,
					ties,
				},
			);

			return {
				allStats,
				averages,
				college: inputs.college,
				playoffs: inputs.playoffs,
				season: inputs.season,
				stats,
				superCols: statsTable.superCols,
				teamOpponent: inputs.teamOpponent,
				teams,
				ties,
				otl,
				usePts,
			};
		}
	},
});
