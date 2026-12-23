import { orderBy } from "../../common/utils.ts";
import helpers from "./helpers.ts";
import {
	COLLEGE_TIEBREAKERS,
	type TIEBREAKER_NAMES,
} from "../../common/constants.ts";
import type { HeadToHead, LiveShown } from "../../common/types.ts";
import { team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { uniformSeed } from "../../common/random.ts";
import { efficiencyMargins } from "../core/collegeLevel/efficiency.ts";

// (The college level's: COLLEGE_TIEBREAKERS, not a setting.)
export const getTiebreakers = (season: number, college?: boolean) => {
	if (college) {
		return helpers.keys(COLLEGE_TIEBREAKERS);
	}
	const tiebreakers: Tiebreaker[] = [...g.get("tiebreakers", season)];
	if (!tiebreakers.includes("coinFlip")) {
		tiebreakers.push("coinFlip");
	}

	return tiebreakers;
};

const wonMinusLost = (obj?: { won?: number; lost?: number; otl?: number }) => {
	if (!obj) {
		return 0;
	}

	return (obj.won ?? 0) - (obj.lost ?? 0) - (obj.otl ?? 0);
};

type Tiebreaker = keyof typeof TIEBREAKER_NAMES;

// A team's conference games as a record: what the college level's
// conference standings go by (orderTeams with `college`), and their games
// back.
export const confRecord = (seasonAttrs: {
	wonConf: number;
	lostConf: number;
	otlConf?: number;
	tiedConf?: number;
}) => ({
	won: seasonAttrs.wonConf,
	lost: seasonAttrs.lostConf,
	otl: seasonAttrs.otlConf ?? 0,
	tied: seasonAttrs.tiedConf ?? 0,
});

// What to request from team.getFormattedAll to get everything needed by orderTeams
export const ORDER_TEAMS_SEASON_ATTRS = [
	"cid",
	"did",
	"won",
	"lost",
	"tied",
	"otl",
	"winp",
	"pts",
	"wonDiv",
	"lostDiv",
	"tiedDiv",
	"otlDiv",
	"wonConf",
	"lostConf",
	"tiedConf",
	"otlConf",
] as const;
export const ORDER_TEAMS_STATS = ["pts", "oppPts", "gp"] as const;

export type BaseTeam = {
	seasonAttrs: {
		winp: number;
		pts: number;
		won: number;
		lost: number;
		otl: number;
		tied: number;
		did: number;

		// Needed for some tiebreakers
		cid: number;
		wonDiv: number;
		lostDiv: number;
		otlDiv: number;
		tiedDiv: number;
		wonConf: number;
		lostConf: number;
		otlConf: number;
		tiedConf: number;

		// A school's seed in its conference tournament, once it's made (the
		// college level): its place from then on.
		confSeed?: number;
	};

	// Needed for some tiebreakers
	stats: {
		gp: number;
		pts: number;
		oppPts: number;
	};

	tid: number;
	tiebreaker?: Tiebreaker;
};

type BaseAllTeams = {
	seasonAttrs: {
		won: number;
		lost: number;
		otl: number;
		tied: number;
	};
	tid: number;
};

const arraysEqual = (x: number[], y: number[]) => {
	for (let i = 0; i < x.length; i++) {
		if (x[i] !== y[i]) {
			return false;
		}
	}
	return true;
};

type BreakTiesOptions = {
	addTiebreakersField?: boolean;
	divisionWinners: Set<number>;
	headToHead?: HeadToHead;
	season: number;
	tiebreakers: Tiebreaker[];
	usePts: boolean;

	// recordVsAbove: the teams placed above the tied ones, best first, and
	// the runs of equal records below them, each taken together.
	above?: { tid: number }[];
	below?: { tid: number }[][];

	// efficiencyMargin: each school's (by tid).
	efficiencyMargins?: Map<number, number>;
};

export const breakTies = <T extends BaseTeam>(
	teams: T[],
	allTeams: BaseAllTeams[],
	options: BreakTiesOptions,
): T[] => {
	if (teams.length <= 1) {
		return teams;
	}

	const headToHead = options.headToHead;

	// A team's record in its games against some others, from headToHead.
	const recordVs = (tid: number, opponents: { tid: number }[]) => {
		let won = 0;
		let lost = 0;
		let tied = 0;
		let otl = 0;

		for (const t2 of opponents) {
			if (tid === t2.tid) {
				continue;
			}

			let matchup = headToHead!.regularSeason[tid]?.[t2.tid];
			let reverse = false;
			if (!matchup) {
				matchup = headToHead!.regularSeason[t2.tid]?.[tid];
				reverse = true;
			}

			if (matchup) {
				if (reverse) {
					won += matchup.lost + matchup.otl;
					lost += matchup.won;
					otl += matchup.otw;
				} else {
					won += matchup.won + matchup.otw;
					lost += matchup.lost;
					otl += matchup.otl;
				}
				tied += matchup.tied;
			}
		}

		const row = {
			won,
			lost,
			tied,
			otl,
			score: 0,
		};
		row.score = options.usePts
			? team.evaluatePointsFormula(row)
			: helpers.calcWinp(row);
		return row;
	};

	let headToHeadInfo:
		| Record<
				number,
				{
					won: number;
					lost: number;
					tied: number;
					otl: number;
					score: number;
				}
		  >
		| undefined;
	if (options.tiebreakers.includes("headToHeadRecord") && headToHead) {
		headToHeadInfo = {};

		for (const t of teams) {
			headToHeadInfo[t.tid] = recordVs(t.tid, teams);
		}
	}

	// recordVsAbove: against each team above in turn, from the top, then
	// each run of equal records below. A step counts once every team still
	// tied has played those teams.
	const recordVsAboveSteps: [(t: T) => number, "asc" | "desc"][] = [];
	if (options.tiebreakers.includes("recordVsAbove") && headToHead) {
		for (const opponents of [
			...(options.above ?? []).map((t2) => [t2]),
			...(options.below ?? []),
		]) {
			let records: Map<number, ReturnType<typeof recordVs>> | undefined;
			const recordOf = (t: T) => {
				if (!records) {
					const stillTied = teams.filter((t2, i) => !alreadyLost.has(i));
					records = new Map(
						stillTied.map((t2) => [t2.tid, recordVs(t2.tid, opponents)]),
					);
					for (const row of records.values()) {
						if (row.won + row.lost + row.tied + row.otl === 0) {
							records.clear();
							break;
						}
					}
				}
				return records.get(t.tid);
			};
			recordVsAboveSteps.push(
				[(t: T) => recordOf(t)?.score ?? 0, "desc"],
				[(t: T) => wonMinusLost(recordOf(t)), "desc"],
			);
		}
	}

	const strengthOfScheduleOrVictory = (
		type: "strengthOfSchedule" | "strengthOfVictory",
	) => {
		if (options.tiebreakers.includes(type) && headToHead) {
			const info: Record<
				number,
				{
					won: number;
					lost: number;
					tied: number;
					otl: number;
					score: number;
				}
			> = {};

			for (const t of teams) {
				let won = 0;
				let lost = 0;
				let tied = 0;
				let otl = 0;

				for (const t2 of allTeams) {
					if (t.tid === t2.tid) {
						continue;
					}

					let matchup = headToHead.regularSeason[t.tid]?.[t2.tid];
					let reverse = false;
					if (!matchup) {
						matchup = headToHead.regularSeason[t2.tid]?.[t.tid];
						reverse = true;
					}

					if (matchup) {
						let factor;
						if (type === "strengthOfSchedule") {
							factor = matchup.won + matchup.lost + matchup.otl + matchup.tied;
						} else {
							factor = reverse ? matchup.lost + matchup.otl : matchup.won;
						}

						if (factor > 0) {
							won += factor * t2.seasonAttrs.won;
							lost += factor * t2.seasonAttrs.lost;
							tied += factor * t2.seasonAttrs.tied;
							otl += factor * t2.seasonAttrs.otl;
						}
					}
				}

				const row = {
					won,
					lost,
					tied,
					otl,
					score: 0,
				};
				row.score = options.usePts
					? team.evaluatePointsFormula(row)
					: helpers.calcWinp(row);
				info[t.tid] = row;
			}

			return info;
		}
	};

	const strengthOfScheduleInfo =
		strengthOfScheduleOrVictory("strengthOfSchedule");
	const strengthOfVictoryInfo =
		strengthOfScheduleOrVictory("strengthOfVictory");

	let commonOpponentsInfo:
		| Record<
				number,
				{
					won: number;
					lost: number;
					tied: number;
					otl: number;
					score: number;
				}
		  >
		| undefined;
	if (options.tiebreakers.includes("commonOpponentsRecord") && headToHead) {
		commonOpponentsInfo = {};

		const addOpponentTids = (tid: number, set: Set<number>) => {
			for (const [string, firstLevel] of Object.entries(
				headToHead.regularSeason,
			)) {
				const tid2 = Number.parseInt(string);
				if (tid2 === tid) {
					for (const string2 of Object.keys(firstLevel)) {
						set.add(Number.parseInt(string2));
					}
				} else if (firstLevel[tid]) {
					set.add(tid2);
				}
			}
		};

		// First, identify the common opponents shared by all of the teams
		const commonOpponents = new Set<number>();
		let firstTeam = true;
		for (const t of teams) {
			if (firstTeam) {
				firstTeam = false;

				// Initialize with first team
				addOpponentTids(t.tid, commonOpponents);
			} else {
				// Check all other teams against the first team
				const opponents = new Set<number>();
				addOpponentTids(t.tid, opponents);
				for (const opponent of commonOpponents) {
					if (!opponents.has(opponent)) {
						commonOpponents.delete(opponent);
					}
				}
			}

			// Remove self from list
			commonOpponents.delete(t.tid);
		}

		if (commonOpponents.size > 0) {
			for (const t of teams) {
				let won = 0;
				let lost = 0;
				let tied = 0;
				let otl = 0;
				for (const tid of commonOpponents) {
					let matchup = headToHead.regularSeason[t.tid]?.[tid];
					let reverse = false;
					if (!matchup) {
						matchup = headToHead.regularSeason[tid]?.[t.tid];
						reverse = true;
					}

					if (matchup) {
						if (reverse) {
							won += matchup.lost + matchup.otl;
							lost += matchup.won;
							otl += matchup.otw;
						} else {
							won += matchup.won + matchup.otw;
							lost += matchup.lost;
							otl += matchup.otl;
						}
						tied += matchup.tied;
					} else {
						throw new Error("Should never happen");
					}
				}

				const row = {
					won,
					lost,
					tied,
					otl,
					score: 0,
				};
				row.score = options.usePts
					? team.evaluatePointsFormula(row)
					: helpers.calcWinp(row);
				commonOpponentsInfo[t.tid] = row;
			}
		}
	}

	let allSameDiv = false;
	if (options.tiebreakers.includes("divRecordIfSame")) {
		allSameDiv = true;
		const did = teams[0]!.seasonAttrs.did;
		for (const t of teams) {
			if (t.seasonAttrs.did !== did) {
				allSameDiv = false;
				break;
			}
		}
	}

	let allSameConf = false;
	if (options.tiebreakers.includes("confRecordIfSame")) {
		allSameConf = true;
		if (!allSameDiv) {
			const cid = teams[0]!.seasonAttrs.cid;
			for (const t of teams) {
				if (t.seasonAttrs.cid !== cid) {
					allSameConf = false;
					break;
				}
			}
		}
	}

	const TIEBREAKER_FUNCTIONS: Record<
		Tiebreaker,
		[(t: T) => number, "asc" | "desc"][]
	> = {
		commonOpponentsRecord: [
			[(t: T) => commonOpponentsInfo?.[t.tid]?.score ?? 0, "desc"],
			[(t: T) => wonMinusLost(commonOpponentsInfo?.[t.tid]), "desc"],
		],

		confRecordIfSame: [
			[
				(t: T) => {
					if (!allSameConf) {
						return -Infinity;
					}

					const data = {
						won: t.seasonAttrs.wonConf,
						lost: t.seasonAttrs.lostConf,
						otl: t.seasonAttrs.otlConf,
						tied: t.seasonAttrs.tiedConf,
					};
					return options.usePts
						? team.evaluatePointsFormula(data)
						: helpers.calcWinp(data);
				},
				"desc",
			],
			[
				(t: T) => {
					if (!allSameConf) {
						return -Infinity;
					}

					return wonMinusLost({
						won: t.seasonAttrs.wonConf,
						lost: t.seasonAttrs.lostConf,
						otl: t.seasonAttrs.otlConf,
					});
				},
				"desc",
			],
		],

		divRecordIfSame: [
			[
				(t: T) => {
					if (!allSameDiv) {
						return -Infinity;
					}

					const data = {
						won: t.seasonAttrs.wonDiv,
						lost: t.seasonAttrs.lostDiv,
						otl: t.seasonAttrs.otlDiv,
						tied: t.seasonAttrs.tiedDiv,
					};
					return options.usePts
						? team.evaluatePointsFormula(data)
						: helpers.calcWinp(data);
				},
				"desc",
			],
			[
				(t: T) => {
					if (!allSameDiv) {
						return -Infinity;
					}

					return wonMinusLost({
						won: t.seasonAttrs.wonDiv,
						lost: t.seasonAttrs.lostDiv,
						otl: t.seasonAttrs.otlDiv,
					});
				},
				"desc",
			],
		],

		divWinner: [
			[(t: T) => (options.divisionWinners.has(t.tid) ? 1 : 0), "desc"],
		],

		headToHeadRecord: [
			[(t: T) => headToHeadInfo?.[t.tid]?.score ?? 0, "desc"],
			[(t: T) => wonMinusLost(headToHeadInfo?.[t.tid]), "desc"],
		],

		recordVsAbove: recordVsAboveSteps,

		overallRecord: [
			[
				(t: T) =>
					options.usePts ? t.seasonAttrs.pts : helpers.calcWinp(t.seasonAttrs),
				"desc",
			],
			[(t: T) => wonMinusLost(t.seasonAttrs), "desc"],
		],

		efficiencyMargin: [
			[(t: T) => options.efficiencyMargins?.get(t.tid) ?? -Infinity, "desc"],
		],

		marginOfVictory: [
			[
				(t: T) =>
					t.stats.gp > 0
						? (t.stats.pts - t.stats.oppPts) / t.stats.gp
						: -Infinity,
				"desc",
			],
		],

		strengthOfSchedule: [
			[(t: T) => strengthOfScheduleInfo?.[t.tid]?.score ?? 0, "desc"],
			[(t: T) => wonMinusLost(strengthOfScheduleInfo?.[t.tid]), "desc"],
		],

		strengthOfVictory: [
			[(t: T) => strengthOfVictoryInfo?.[t.tid]?.score ?? 0, "desc"],
			[(t: T) => wonMinusLost(strengthOfVictoryInfo?.[t.tid]), "desc"],
		],

		// We want ties to be randomly decided, but consistently so orderTeams can be called multiple times with a deterministic result
		coinFlip: [
			[
				(t: T) =>
					uniformSeed(
						t.tid + options.season + (t.seasonAttrs.won + t.seasonAttrs.winp),
					),
				"asc",
			],
		],
	};

	// Values are index on "teams" array for teams that already lost a tiebreaker round
	const alreadyLost = new Set();

	const formatOutput = (t: T, tiebreaker: Tiebreaker) => {
		return [
			!options.addTiebreakersField
				? t
				: {
						...t,

						// Overwrite any existing tiebreaker. The last one is the relevant one.
						tiebreaker,
					},
			...breakTies(
				teams.filter((t2) => t2 !== t),
				allTeams,
				options.above ? { ...options, above: [...options.above, t] } : options,
			),
		];
	};

	// Find top team among teams and pass through. The rest, evaluate in an individual tiebreaker
	let maxIndexes: number[];
	for (const tiebreaker of options.tiebreakers) {
		for (const [iteree, order] of TIEBREAKER_FUNCTIONS[tiebreaker]) {
			const values = teams.map((t, i) => {
				if (alreadyLost.has(i)) {
					return -Infinity;
				}

				return (order === "asc" ? -1 : 1) * iteree(t);
			});

			let maxValue;
			maxIndexes = [];
			for (const [i, value] of values.entries()) {
				if (maxValue === undefined || value > maxValue) {
					maxValue = value;
					maxIndexes = [i];
				} else if (values[i] === maxValue) {
					maxIndexes.push(i);
				}
			}

			if (maxIndexes.length === 1) {
				// If there's only one team at max, that's our team! On to the next iteration
				const t = teams[maxIndexes[0]!]!;
				return formatOutput(t, tiebreaker);
			} else {
				// If there's a tie at this level, mark the teams which are not part of the tie, and continue to the next tiebreaker
				for (let i = 0; i < values.length; i++) {
					if (values[i] !== maxValue) {
						alreadyLost.add(i);
					}
				}
			}
		}
	}

	// We could reach here if the seed for the deterministic RNG in coinFlip is the same for two teams, which does happen unfortunately. In that case, just return the teams and pretend it was a coin flip result. Would be better to make the seed more unique, but that would break backwards compatibility.
	return formatOutput(teams[0]!, "coinFlip");
};

// What ties are broken by besides the teams' own rows, as it stood on an
// earlier day (standingsThrough.ts), in place of the season's as it is now.
export type AsOf = {
	headToHead: HeadToHead;
	efficiencyMargins: () => Promise<Map<number, number>>;
};

export const getDivisionRanks = async <T extends BaseTeam>(
	teams: T[],
	allTeams: T[],
	{
		asOf,
		liveShown,
		skipDivisionLeaders,
		skipTiebreakers,
		season = g.get("season"),
	}: {
		asOf?: AsOf;
		// (The head-to-head records orderTeams breaks the ties by: see
		// orderTeams.)
		liveShown?: LiveShown;
		skipDivisionLeaders?: boolean;
		skipTiebreakers?: boolean;
		season?: number;
	} = {},
) => {
	// Figure out who the division leaders are, if necessary by applying tiebreakers
	const divisionRanks = new Map<number, number>();

	// This is useful for a finals matchup, where we want home court determined based on team records without regard for division leaders, like the NHL
	if (skipDivisionLeaders) {
		return divisionRanks;
	}

	// Only look at divisions repeseted in teams
	const dids = new Set();
	for (const t of teams) {
		dids.add(t.seasonAttrs.did);
	}

	// If there are only teams from one division here, then this is useless, division leaders don't matter in tiebreaker
	if (dids.size <= 1) {
		return divisionRanks;
	}

	const groupedByDivision = Map.groupBy(allTeams, (t) => t.seasonAttrs.did);
	for (const [did, teamsDiv] of groupedByDivision) {
		if (dids.has(did)) {
			const teamsDivSorted = await orderTeams(teamsDiv, allTeams, {
				asOf,
				liveShown,
				season,
				skipTiebreakers,
			});

			for (const [i, t] of teamsDivSorted.entries()) {
				const rank = i + 1;
				divisionRanks.set(t.tid, rank);
			}
		}
	}

	return divisionRanks;
};

// This should be called only with whatever group of teams you are sorting. So if you are displaying division standings, call this once for each division, passing in all the teams. Because tiebreakers could mean two tied teams swap order depending on the teams in the group.
export const orderTeams = async <T extends BaseTeam>(
	teams: T[],
	allTeams: T[],
	{
		addTiebreakersField,
		asOf,
		college,
		divisionRanks: divisionRanksInput,
		skipDivisionLeaders,
		skipTiebreakers,
		season = g.get("season"),
		tiebreakersOverride,
		liveShown,
	}: {
		addTiebreakersField?: boolean;

		// Pages only: the standings as of an earlier day.
		asOf?: AsOf;

		// Schools (the college level), each conference its own division: one
		// conference's go by their conference games (once its tournament is
		// seeded, by their seeds), schools from several by their overall
		// records; ties broken by COLLEGE_TIEBREAKERS; no pro settings
		// (points, division leaders).
		college?: boolean;
		// Pages only: games still being played live left out of the
		// head-to-head records (liveGameShown.ts).
		liveShown?: LiveShown;

		// If you already called getDivisionRanks for all teams in allTeams with the same settings, pass the result here so it doesn't need to be computed again. This is for when orderTeams is called many times on the same standings.
		divisionRanks?: Map<number, number>;
		skipDivisionLeaders?: boolean;
		skipTiebreakers?: boolean;
		season?: number;
		tiebreakersOverride?: Tiebreaker[];
	} = {},
): Promise<
	(T & {
		tiebreaker?: Tiebreaker;
	})[]
> => {
	if (teams.length <= 1) {
		return teams;
	}

	const usePts = !college && g.get("pointsFormula", season) !== "";
	const numTeamsDiv = college ? 0 : g.get("playoffsNumTeamsDiv", season);
	const byConf =
		college &&
		teams.every((t) => t.seasonAttrs.cid === teams[0]!.seasonAttrs.cid);

	// Division ranks are used for the division leader boost and for tiebreakers. If neither of those apply, skip it, because it's slow when this is called many times
	const skipDivisionRanks =
		college || skipDivisionLeaders || (skipTiebreakers && numTeamsDiv <= 0);

	const divisionRanks =
		divisionRanksInput && !skipDivisionRanks
			? divisionRanksInput
			: await getDivisionRanks(teams, allTeams, {
					asOf,
					liveShown,
					skipDivisionLeaders: skipDivisionRanks,
					skipTiebreakers,
					season,
				});

	// First pass - order by winp and won
	const iterees = byConf
		? [
				(t: T) => helpers.calcWinp(confRecord(t.seasonAttrs)),
				(t: T) => wonMinusLost(confRecord(t.seasonAttrs)),
			]
		: [
				(t: T) => (usePts ? t.seasonAttrs.pts : t.seasonAttrs.winp),
				(t: T) => wonMinusLost(t.seasonAttrs),
			];
	const orders: ("asc" | "desc")[] = ["desc", "desc"];
	if (byConf) {
		iterees.unshift((t) => t.seasonAttrs.confSeed ?? Infinity);
		orders.unshift("asc");
	}
	if (numTeamsDiv > 0 && divisionRanks.size > 0) {
		// ...and apply division leader boost, if necessary
		iterees.unshift((t) => {
			const rank = divisionRanks.get(t.tid);
			if (rank === undefined || rank > numTeamsDiv) {
				return Infinity;
			}

			return rank;
		});
		orders.unshift("asc");
	}

	const teamsSorted = orderBy(teams, iterees, orders);

	if (skipTiebreakers) {
		return teamsSorted;
	}

	// Identify any ties
	type TiedGroup = {
		index: number;
		length: number;
	};
	let prevValues: number[] | undefined;
	let currentTiedGroup: TiedGroup | undefined;
	const tiedGroups: TiedGroup[] = [];

	for (const [i, t] of teamsSorted.entries()) {
		const currentValues = iterees.map((func) => func(t));

		if (prevValues && arraysEqual(prevValues, currentValues)) {
			if (!currentTiedGroup) {
				// Tie between this team and the previous one
				currentTiedGroup = {
					index: i - 1,
					length: 2,
				};
			} else {
				// Tie between this team and the previous N
				currentTiedGroup.length += 1;
			}
		} else if (currentTiedGroup) {
			// This team isn't tied, but the N previous teams were
			tiedGroups.push(currentTiedGroup);
			currentTiedGroup = undefined;
		}

		prevValues = currentValues;
	}
	if (currentTiedGroup) {
		tiedGroups.push(currentTiedGroup);
	}

	const tiebreakers = tiebreakersOverride ?? getTiebreakers(season, college);

	const divisionWinners = new Set<number>();
	for (const [tid, rank] of divisionRanks) {
		if (rank === 1) {
			divisionWinners.add(tid);
		}
	}

	const breakTiesOptions: BreakTiesOptions = {
		addTiebreakersField,
		divisionWinners,
		season,
		tiebreakers,
		usePts,
	};
	if (
		tiedGroups.length > 0 &&
		(tiebreakers.includes("commonOpponentsRecord") ||
			tiebreakers.includes("headToHeadRecord") ||
			tiebreakers.includes("recordVsAbove") ||
			tiebreakers.includes("strengthOfSchedule") ||
			tiebreakers.includes("strengthOfVictory"))
	) {
		const headToHead = asOf
			? asOf.headToHead
			: await idb.merged.headToHeads.get(season);
		breakTiesOptions.headToHead =
			headToHead && liveShown && !asOf
				? liveShown.headToHead(headToHead)
				: headToHead;
	}
	if (tiedGroups.length > 0 && tiebreakers.includes("efficiencyMargin")) {
		breakTiesOptions.efficiencyMargins = await (asOf
			? asOf.efficiencyMargins()
			: efficiencyMargins(season, liveShown));
	}

	// recordVsAbove: where each run of equal records starts, and its teams.
	const runs: { index: number; teams: T[] }[] = [];
	if (tiedGroups.length > 0 && tiebreakers.includes("recordVsAbove")) {
		let prevRunValues: number[] | undefined;
		for (const [i, t] of teamsSorted.entries()) {
			const currentValues = iterees.map((func) => func(t));
			if (prevRunValues && arraysEqual(prevRunValues, currentValues)) {
				runs.at(-1)!.teams.push(t);
			} else {
				runs.push({ index: i, teams: [t] });
			}
			prevRunValues = currentValues;
		}
	}

	// Break ties
	for (const tiedGroup of tiedGroups) {
		const end = tiedGroup.index + tiedGroup.length;
		const teamsTied = breakTies(
			teamsSorted.slice(tiedGroup.index, end),
			allTeams,
			{
				...breakTiesOptions,
				...(runs.length > 0
					? {
							above: teamsSorted.slice(0, tiedGroup.index),
							below: runs
								.filter((run) => run.index >= end)
								.map((run) => run.teams),
						}
					: {}),
			},
		);

		teamsSorted.splice(tiedGroup.index, tiedGroup.length, ...teamsTied);
	}

	return teamsSorted;
};

// Every school (the college level) in its conference's standings order, by
// conference (cid), as the standings page has them. `seeds: false`: as the
// records stand, ignoring the conference tournaments' seeds (seeding them).
export const orderSchoolsByConf = async (
	season: number,
	{
		seeds = true,
		liveShown,
	}: {
		seeds?: boolean;
		// Pages only: a game still being played live isn't in it yet.
		liveShown?: LiveShown;
	} = {},
) => {
	const teams = (
		await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs: [...ORDER_TEAMS_SEASON_ATTRS, "confSeed"],
			stats: ORDER_TEAMS_STATS,
			season,
			showNoStats: true,
			college: true,
			liveShown,
		})
	).map((t) =>
		seeds
			? t
			: { ...t, seasonAttrs: { ...t.seasonAttrs, confSeed: undefined } },
	);
	const ordered = new Map<number, typeof teams>();
	for (const [cid, confTeams] of Map.groupBy(teams, (t) => t.seasonAttrs.cid)) {
		ordered.set(
			cid,
			await orderTeams(confTeams, teams, { college: true, season, liveShown }),
		);
	}
	return ordered;
};
