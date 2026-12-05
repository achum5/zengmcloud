import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import {
	NOT_REAL_POSITIONS,
	POSITIONS,
	RATINGS,
	TEAM_STATS_TABLES,
} from "../../common/constants.ts";
import { g, helpers, toUI } from "../util/index.ts";
import type { TeamFiltered, TeamSeasonAttr } from "../../common/types.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { TeamStatAttr } from "../../common/types.baseball.ts";
import { season, team } from "../core/index.ts";
import { addPowerRankingsStuffToTeams } from "./powerRankings.ts";
import { choice } from "../../common/random.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validatePlayoffs, validateSeason } from "../util/processInputs.ts";
// An axis's season type: "college" plots the college level's schools (read
// as teams, their regular season), on a league that has it.
type AxisType = "playoffs" | "regularSeason" | "college";
const validateAxisType = (value: string | undefined): AxisType =>
	value === "college" && g.get("collegeLevel")
		? "college"
		: validatePlayoffs(value);

const processInputs = (params: RouteParams<"teamGraphs">) => {
	const seasonX = validateSeason(params.seasonX);
	const seasonY = validateSeason(params.seasonY);

	return {
		seasonX,
		seasonY,
		playoffsX: validateAxisType(params.playoffsX),
		playoffsY: validateAxisType(params.playoffsY),

		// True if opened with no parameters in the URL, in which case the remembered parameters are used, if there are any
		isBareUrl: params.statTypeX === undefined,

		// Defaults to random stat if undefined
		statTypeX: params.statTypeX,
		statTypeY: params.statTypeY,
		statX: params.statX,
		statY: params.statY,
	};
};

// If the page was opened with no parameters in the URL, use the ones remembered by the UI, except for the season
const withRememberedInputs = async (
	inputs: ReturnType<typeof processInputs>,
) => {
	if (!inputs.isBareUrl) {
		return inputs;
	}

	const remembered = await toUI("getRememberedGraphParams", ["teamGraphs"]);
	if (!remembered) {
		return inputs;
	}

	return {
		...inputs,
		statTypeX: remembered.statTypeX,
		statTypeY: remembered.statTypeY,
		statX: remembered.statX,
		statY: remembered.statY,
		playoffsX: validateAxisType(remembered.playoffsX),
		playoffsY: validateAxisType(remembered.playoffsY),
	};
};

export const statTypes = [
	"standings",
	"powerRankings",
	"finances",
	...Object.keys(TEAM_STATS_TABLES),
];

const getStatsTableByType = (statTypePlus: string) => {
	// Will be undefined for standings/powerRankings/finances
	return TEAM_STATS_TABLES[statTypePlus];
};

export const getStats = (
	statTypePlus: string,
	seasons: [number, number],
	college = false,
) => {
	if (statTypePlus === "standings" && college) {
		// (No ties, points or divisions in college.)
		return [
			"won",
			"lost",
			"winp",
			"wonHome",
			"lostHome",
			"wonAway",
			"lostAway",
			"wonConf",
			"lostConf",
		];
	}
	if (statTypePlus === "standings") {
		const stats = [
			"won",
			"lost",
			"tied",
			"otl",
			"winp",
			"pts",
			"ptsPct",
			"wonHome",
			"lostHome",
			"tiedHome",
			"otlHome",
			"wonAway",
			"lostAway",
			"tiedAway",
			"otlAway",
			"wonDiv",
			"lostDiv",
			"tiedDiv",
			"otlDiv",
			"wonConf",
			"lostConf",
			"tiedConf",
			"otlConf",
		];

		// Show ties/otl if they are enabled in one of the seasons in question
		const useTies = seasons.some((x) => season.hasTies(x));
		const useOtl = seasons.some((x) => g.get("otl", x));

		// Check pts/winp together since they are based on the same thing
		let usePts = false;
		let useWinp = false;
		for (const season of seasons) {
			const pointsFormula = g.get("pointsFormula", season);
			if (pointsFormula !== "") {
				usePts = true;
			} else {
				useWinp = true;
			}
		}

		const toRemove: string[] = [];
		if (!useTies) {
			toRemove.push("tied");
		}
		if (!useOtl) {
			toRemove.push("otl");
		}
		if (!useWinp) {
			toRemove.push("winp");
		}
		if (!usePts) {
			toRemove.push("ptsPct", "pts");
		}

		return stats.filter((stat) => {
			for (const part of toRemove) {
				if (stat.startsWith(part)) {
					return false;
				}
			}

			return true;
		});
	} else if (statTypePlus === "powerRankings") {
		const stats = ["avgAge", "rank"];

		// rank_* below are RANKS, not ratings, so they stay - only the raw team
		// rating is hidden.
		if (!g.get("challengeNoRatings") && !g.get("hideTeamRatings")) {
			stats.push("ovr", "ovrCurrent");
		}

		if (__SPORT === "basketball") {
			for (const rating of RATINGS) {
				stats.push(`rank_${rating}`, `rankCurrent_${rating}`);
			}
		} else {
			for (const pos of POSITIONS) {
				if (NOT_REAL_POSITIONS.has(pos)) {
					continue;
				}
				stats.push(`rank_${pos}`, `rankCurrent_${pos}`);
			}
		}

		return stats;
	} else if (statTypePlus === "finances") {
		return [
			"pop",
			"att",
			"revenue",
			"profit",
			"cash",
			"payrollOrSalaryPaid",
			"scoutingLevel",
			"coachingLevel",
			"healthLevel",
			"facilitiesLevel",
		];
	} else {
		const statsTable = getStatsTableByType(statTypePlus);
		if (!statsTable) {
			throw new Error(`Invalid statType: "${statTypePlus}"`);
		}

		// Remove pos for fielding stats
		if (__SPORT === "baseball") {
			return statsTable.stats.filter((stat) => stat !== "pos");
		}

		return [...statsTable.stats];
	}
};

const getTeamStats = async (
	statTypeInput: string | undefined,
	season: number,
	playoffs: "playoffs" | "regularSeason",
	seasons: [number, number],
	college = false,
) => {
	// This is the value form the form/URL (or a random one), which confusingly is not the same as statType passed to player.formatAll
	const statTypePlus =
		statTypeInput !== undefined && statTypes.includes(statTypeInput)
			? statTypeInput
			: choice(statTypes);

	const statsTable = getStatsTableByType(statTypePlus);

	const statKeys = statsTable?.stats ?? ["gp"];

	const seasonAttrs: TeamSeasonAttr[] = [
		"season",
		"abbrev",
		"region",
		"name",
		"imgURL",
		"imgURLSmall",
	];

	const stats = getStats(statTypePlus, seasons, college);

	if (statTypePlus === "standings") {
		seasonAttrs.push(...(stats as any[]));
	} else if (statTypePlus === "finances") {
		seasonAttrs.push(
			...(stats as any[]).filter((stat) => !stat.endsWith("Level")),
			"expenseLevels",
		);
	} else if (statTypePlus === "powerRankings") {
		statKeys.push("mov");
		seasonAttrs.push("lastTen");
	}

	// To match power rankings behavior, playoff stats are not used, but playoffs status is passed to addPowerRankingsStuffToTeams below
	const teamsPlayoffs =
		playoffs === "playoffs" && statTypePlus !== "powerRankings";

	// (A game still being played live on somebody's screen isn't in these yet.)
	const liveShown = college ? undefined : await getLiveShown();
	let teams = await team.getFormattedAll({
		attrs: ["tid", "playThroughInjuries", "playThroughPlan", "abbrev"],
		seasonAttrs,
		stats: statKeys as TeamStatAttr[],
		season,
		playoffs: teamsPlayoffs,
		regularSeason: !teamsPlayoffs,
		liveShown,
		college,
	});
	if (college) {
		// (Only the schools that played that season.)
		const played = new Set(
			(await idb.merged.teamSeasons.getAll({ collegeSeason: season }))
				.filter((ts) => ts.won + ts.lost > 0)
				.map((ts) => ts.tid),
		);
		teams = teams.filter((t) => played.has(t.tid));
	}

	if (statTypePlus === "powerRankings") {
		teams = await addPowerRankingsStuffToTeams(
			teams as any[],
			season,
			playoffs,
			liveShown,
			college,
		);
	}

	// HACKY! Sum up fielding stats, rather than by position
	if (
		__SPORT === "baseball" &&
		(statTypePlus === "fielding" || statTypePlus === "oppFielding")
	) {
		for (const t of teams) {
			const statsAny = t.stats as any;

			// Sum up stats
			for (const stat of statKeys) {
				if (Array.isArray(statsAny[stat])) {
					let sum = 0;
					for (const value of statsAny[stat]) {
						if (value !== undefined) {
							sum += value;
						}
					}
					statsAny[stat] = sum;
				}
			}

			// Fix Fld%
			statsAny.fldp = helpers.ratio(
				(statsAny.po ?? 0) + (statsAny.a ?? 0),
				(statsAny.po ?? 0) + (statsAny.a ?? 0) + (statsAny.e ?? 0),
			);
		}
	}

	return { teams, stats, statType: statTypePlus };
};

const updateTeams = async (
	axis: "X" | "Y",
	{ inputs, updateEvents, prevInputs }: ViewArgs<typeof processInputs>,
) => {
	const season = `season${axis}` as const;
	const statType = `statType${axis}` as const;
	const playoffs = `playoffs${axis}` as const;
	if (
		updateEvents.has("firstRun") ||
		(inputs[season] === g.get("season") &&
			(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
		// Purposely skip checking statX, statY - those are only used client side, they in the URL for usability
		inputs[season] !== prevInputs?.[season] ||
		inputs[statType] !== prevInputs?.[statType] ||
		inputs[playoffs] !== prevInputs?.[playoffs]
	) {
		const axisType = inputs[playoffs];
		const statForAxis = await getTeamStats(
			inputs[statType],
			inputs[season],
			axisType === "college" ? "regularSeason" : axisType,
			[inputs.seasonX, inputs.seasonY],
			axisType === "college",
		);

		const statKey = `stat${axis}` as const;
		const inputStat = inputs[statKey];

		const stat =
			inputStat !== undefined && statForAxis.stats.includes(inputStat)
				? inputStat
				: choice(statForAxis.stats);

		return {
			[season]: inputs[season],
			[statType]: statForAxis.statType,
			[playoffs]: inputs[playoffs],
			[`teams${axis}`]: statForAxis.teams,
			[`stats${axis}`]: statForAxis.stats,
			[statKey]: stat,
		};
	}
};

type Team = TeamFiltered<
	["tid", "abbrev"],
	["season", "abbrev", "region", "name", "imgURL", "imgURLSmall"],
	["gp"],
	number
>;

const updateClientSide = (
	{ inputs, prevInputs }: ViewArgs<typeof processInputs>,
	x: Awaited<ReturnType<typeof updateTeams>>,
	y: Awaited<ReturnType<typeof updateTeams>>,
) => {
	if (
		inputs.statX !== prevInputs?.statX ||
		inputs.statY !== prevInputs?.statY
	) {
		// Check x and y for statX and statY in case they were already specified there, such as randomly selecting from statForAxis
		return {
			statX: x?.statX ?? inputs.statX,
			statY: y?.statY ?? inputs.statY,
		} as {
			// We can assert this because we know the above block runs on first render, so this is just updating an existing state, so we don't want TypeScript to get confused
			seasonX: number;
			seasonY: number;
			statTypeX: string;
			statTypeY: string;
			playoffsX: AxisType;
			playoffsY: AxisType;
			teamsX: Team[];
			teamsY: Team[];
			statsX: string[];
			statsY: string[];
			statX: string;
			statY: string;
		};
	}
};

export default defineView({
	id: "teamGraphs",
	processInputs,
	load: async (args) => {
		const args2 = { ...args, inputs: await withRememberedInputs(args.inputs) };
		const x = await updateTeams("X", args2);
		const y = await updateTeams("Y", args2);

		return Object.assign(
			// (Both axes on schools: the college side of the Pro/College
			// switch.)
			{
				college:
					args2.inputs.playoffsX === "college" &&
					args2.inputs.playoffsY === "college",
			},
			x,
			y,
			updateClientSide(args2, x, y),
		);
	},
});
