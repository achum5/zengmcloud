import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import {
	last,
	omit,
	orderBy,
	type OrderBySortParams,
} from "../../common/utils.ts";
import { player } from "../core/index.ts";
import { PLAYER } from "../../common/constants.ts";
import { getValueStatsRow } from "../core/player/checkJerseyNumberRetirement.ts";
import goatFormula from "../util/goatFormula.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	CAREER_SUMMARY_STATS,
	extraStats,
	processPlayersHallOfFame,
} from "../util/processPlayersHallOfFame.ts";
import {
	atAnyLevel,
	coarsenRating,
	coarsenRatingChange,
	coarsenRatingDrop,
	exemptFromCoarseRatings,
	revealedSeason,
} from "../../common/coarsenRating.ts";
import { formatPlayerAwardName } from "../../common/awards.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	coarseRatingsAt,
	coarseRules,
	proCollege,
	onProSide,
	proRatingsOnly,
} from "../util/proCollege.ts";
import {
	atLevel,
	collegeLineName,
	isSchoolTid,
	schoolTid,
	isCollegeTid,
} from "../../common/college.ts";
import { collegeCareers } from "../core/collegeLevel/career.ts";
import { NUM_GAMES as COLLEGE_SEASON_GAMES } from "../core/collegeLevel/schedule.ts";

// The lists the college level has (frivolities/most/<type>/college), on
// college careers (collegeLevel/career.ts), worded for college; recruiting's
// busts and steals in place of the draft's.
const COLLEGE_WORDS: Record<string, { title: string; description: string }> = {
	recruit_busts: {
		title: "Biggest Recruiting Busts",
		description:
			"These are the five-star recruits who had the worst college careers.",
	},
	recruit_steals: {
		title: "Biggest Recruiting Steals",
		description:
			"These are the one- and two-star or unranked recruits who had the best college careers.",
	},
	no_ring: {
		title: "Best Players Without a Title",
		description:
			"These are the best college players who never won a national title.",
	},
	no_mvp: {
		title: "Best Players Without a Player of the Year",
		description:
			"These are the best college players who never won a Player of the Year award.",
	},
	progs: {
		title: "Best Progs",
		description:
			"These are the players who had the biggest single season increases in ovr rating in college.",
	},
	rookies: {
		title: "Best Freshmen",
		description: "These are the players who had the best freshman seasons.",
	},
	progs_career: {
		title: "Career Progs",
		description:
			"These are the players who had the biggest improvements from their first college season to their college peak, by ovr rating.",
	},
	hall_of_good: {
		title: "Hall of Good",
		description:
			"These are the best players whose college careers are over who did not make the College Hall of Fame.",
	},
	hall_of_shame: {
		title: "Hall of Shame",
		description:
			"These are the worst college players who actually got enough playing time to show it.",
	},
	games_no_playoffs: {
		title: "Most Games, No Tournament",
		description:
			"These are the players who played the most college games while never making the national tournament.",
	},
	teams: {
		title: "Most Schools",
		description: "These are the players who played for the most schools.",
	},
	one_team: {
		title: "Most Years at One School",
		description:
			"These are the players who played the most seasons for a single school.",
	},
	oldest: {
		title: "Oldest to Play in a Game",
		description:
			"These are the oldest players who ever played in a college game.",
	},
	oldest_mvp: {
		title: "Oldest Players of the Year",
		description:
			"These are the oldest players who won a college Player of the Year award.",
	},
	youngest_mvp: {
		title: "Youngest Players of the Year",
		description:
			"These are the youngest players who won a college Player of the Year award.",
	},
};
const COLLEGE_MOST_TYPES = Object.keys(COLLEGE_WORDS);

const processInputs = (params: RouteParams<"most">) => {
	return {
		arg: params.arg,
		type: params.type,
		// The college level's lists: frivolities/most/<type>/college
		// (COLLEGE_WORDS).
		college:
			!!g.get("collegeLevel") &&
			((params.arg === "college" && COLLEGE_MOST_TYPES.includes(params.type)) ||
				// frivolities/most/country/<country>/college
				(params.level === "college" && params.type === "country")),
	};
};

type Most = {
	value: number;
	extra?: {
		// If this is set, it will specify the season to use for the "Best Season" section
		bestSeasonOverride?: number;

		season?: number;
		tid?: number;
	} & Record<string, unknown>;
};

// What reaches the page: a coarsened drop can read "-".
type MostShown = Omit<Most, "value"> & {
	value: number | "-";
};

// The rating-scale numbers each list carries on `most`.
//
// `most` is an ATTR, so player.formatAll copies it through untouched - it never goes
// near the coarsening that the Ovr column right beside it gets. In a league
// that hides the ones digit these were the last place on the site printing
// exact 0-100 ratings, and the differences leak more than a rating does: a
// "Prog" of +14 is only possible between two precise numbers.
//
//   extraOvrs     - plain ovrs sitting on most.extra
//   valueDiffFrom - most.value is (ovr - extra[key]); shown as the difference
//                   of the two DISPLAYED ovrs, so 56 -> 58 reads as 0 and
//                   58 -> 62 reads as +1, matching coarsenRatingChange
//   valueDropFrom - most.value is an injury's ovr DROP from extra[key]; shown as
//                   how far the tens digit fell, or "-" for a loss inside the
//                   decade (coarsenRatingDrop). extra[key] is exact, so it's
//                   removed once used.
const MOST_RATING_FIELDS: Record<
	string,
	{
		extraOvrs?: string[];
		valueDiffFrom?: string;
		valueDropFrom?: string;
	}
> = {
	progs: { valueDiffFrom: "progFrom" },
	progs_career: { valueDiffFrom: "progFrom" },
	oldest: { extraOvrs: ["ovr"] },
	oldest_peaks: { extraOvrs: ["ovr"] },
	youngest_peaks: { extraOvrs: ["ovr"] },
	oldest_mvp: { extraOvrs: ["ovr"] },
	youngest_mvp: { extraOvrs: ["ovr"] },
	rookies: { extraOvrs: ["rookieOvr"] },
	worst_injuries: { valueDropFrom: "ovrBefore" },
};

// Display only, and deliberately AFTER the list has been chosen and ordered.
// Which players make a top-25 is a calculation, and picking it from 0-10 inputs
// would be a coin flip among everyone who happened to cross a decade boundary.
export const coarsenMostForDisplay = (most: Most, type: string): MostShown => {
	const fields = MOST_RATING_FIELDS[type];
	if (!fields) {
		return most;
	}

	const out: MostShown = { ...most };
	const extra = most.extra;

	if (fields.valueDropFrom !== undefined) {
		const from = extra?.[fields.valueDropFrom];
		if (typeof from === "number") {
			out.value = coarsenRatingDrop(from, from - most.value);
		} else if (most.value > 0) {
			// No ratings to measure against, so no tens digit to report.
			out.value = "-";
		}
		out.extra = omit(extra ?? {}, [fields.valueDropFrom]);
	}

	if (fields.valueDiffFrom !== undefined) {
		const from = extra?.[fields.valueDiffFrom];
		if (typeof from === "number" && typeof most.value === "number") {
			out.value = coarsenRatingChange(from + most.value, most.value);
		}
	}

	if (fields.extraOvrs && extra) {
		const newExtra = { ...extra };
		for (const key of fields.extraOvrs) {
			if (typeof newExtra[key] === "number") {
				newExtra[key] = coarsenRating(newExtra[key]);
			}
		}
		out.extra = newExtra;
	}

	return out;
};

type PlayersAll = (Player & {
	most: Most;
})[];

const getMostXPlayers = async ({
	filter,
	getValue,
	after,
	sortParams,
	type,
	college,
}: {
	filter?: (p: Player) => boolean;
	getValue: (p: Player) => Most | Most[] | undefined;
	after?: (most: Most) => Promise<Most> | Most;
	sortParams?: OrderBySortParams;
	// Which list this is, so the rating-scale fields it carries on `most` can be
	// coarsened for display. See MOST_RATING_FIELDS.
	type: string;
	// The college level: college careers (collegeLevel/career.ts).
	college?: Awaited<ReturnType<typeof collegeCareers>>;
}) => {
	const LIMIT = 100;
	let playersAll: PlayersAll = [];

	const consider = (p: Player) => {
		if (filter !== undefined && !filter(p)) {
			return;
		}

		const most = getValue(p);
		if (most === undefined) {
			return;
		}

		const mosts = Array.isArray(most) ? most : [most];
		if (mosts.length === 0) {
			return;
		}

		for (const row of mosts) {
			const lastValue = playersAll.at(-1)?.most.value;
			if (
				playersAll.length >= LIMIT &&
				lastValue !== undefined &&
				row.value <= lastValue
			) {
				// Not good enough for the top LIMIT. Ties go to whoever was already in the list, like they would with a stable sort.
				continue;
			}

			playersAll.push({
				...p,
				most: row,
			});
			playersAll.sort((a, b) => b.most.value - a.most.value);
			playersAll = playersAll.slice(0, LIMIT);
		}
	};

	if (college) {
		await idb.merged.players.forEach({ collegePlayers: true }, (raw) => {
			const p = college.careerOf(raw);
			if (p.stats.length > 0) {
				consider(p);
			}
		});
	} else {
		for await (const { value: raw } of idb.league
			.transaction("players")
			.store.index("draft.year, retiredYear")
			.iterate(
				IDBKeyRange.bound([-Infinity], [g.get("season") - 1, Infinity]),
			)) {
			// The pro league's players only, with their pro rows: not one still
			// at a school or done there without the pros (onProSide), and not
			// a pro's college seasons.
			if (onProSide(raw)) {
				consider(atLevel(proRatingsOnly(raw), "pro"));
			}
		}
	}

	const stats = CAREER_SUMMARY_STATS;

	const playersFiltered = await player.formatAll(playersAll, {
		attrs: [
			"pid",
			"tid",
			"firstName",
			"lastName",
			"draft",
			"retiredYear",
			"statsTids",
			"hof",
			"born",
			"diedYear",
			"jerseyNumber",
			"awards",
			"revealedThrough",
		],
		ratings: ["season", "ovr", "pos"],
		stats: ["season", "abbrev", "tid", ...stats, ...extraStats],
		fuzz: true,
		mergeStats: "totOnly",
		level: college ? "college" : "pro",
	});

	// Match up most by index rather than pid, since a player can appear multiple times with different most values. This is safe because with no season or seasonRange, player.formatAll returns every player
	if (playersFiltered.length !== playersAll.length) {
		throw new Error("player.formatAll filtered out some players");
	}
	const players = playersFiltered.map((p, i) => ({
		...p,
		most: playersAll[i]!.most,
	}));

	const ordered = sortParams ? orderBy(players, ...sortParams) : players;
	// Every sortParams tiebreak reads most.extra.ovr, so this has to come after
	// the ordering - coarsening first would tie a whole decade together and make
	// the tiebreak meaningless.
	const coarsenMost = coarseRatingsAt(college ? "college" : "pro");
	const rules = atAnyLevel(coarseRules());
	const ranked = [];
	for (const [i, p] of ordered.entries()) {
		const most = after ? await after(p.most) : p.most;
		ranked.push({
			...p,
			rank: i + 1,
			// (A retired player's career is a record, and this device's own man
			// is its own: exact here too - and so is a season of his it was shown
			// while he was.)
			most:
				coarsenMost &&
				!exemptFromCoarseRatings(p.tid, rules) &&
				!revealedSeason(
					most.extra?.season ?? most.extra?.bestSeasonOverride,
					p.revealedThrough,
				)
					? coarsenMostForDisplay(most, type)
					: (most as MostShown),
		});
	}

	const processedPlayers = addFirstNameShort(processPlayersHallOfFame(ranked));

	for (const p of processedPlayers) {
		const bestSeasonOverride = p.most?.extra?.bestSeasonOverride;
		if (bestSeasonOverride !== undefined) {
			p.awards = (p.awards as any[]).filter(
				(row) => row.season === bestSeasonOverride,
			);
		}
	}

	return {
		players: processedPlayers,
		stats,
	};
};

const playerValue = (p: Player) => {
	let sum = 0;
	for (const ps of p.stats) {
		sum += getValueStatsRow(ps);
	}

	return {
		value: sum,
	};
};

// Should actually be using getTeamInfoBySeason
const tidAndSeasonToAbbrev = async (most: Most) => {
	let abbrev;

	const extra = most.extra as any;
	const tid = extra.tid;
	const season = extra.bestSeasonOverride ?? extra.season;
	const teamSeason = await idb.merged.teamSeasons.getByTidSeason(tid, season);
	if (teamSeason) {
		abbrev = teamSeason.abbrev;
	}

	if (abbrev === undefined) {
		if (season < g.get("startingSeason")) {
			const teamSeason = await idb.merged.teamSeasons.getByTidSeason(
				tid,
				g.get("startingSeason"),
			);
			if (teamSeason) {
				abbrev = teamSeason.abbrev;
			}
		}

		if (abbrev === undefined) {
			abbrev = isSchoolTid(tid)
				? helpers.getAbbrev(tid)
				: g.get("teamInfoCache")[tid]?.abbrev;
		}
	}

	return {
		...most,
		extra: {
			...most.extra,
			tid,
			abbrev,
		},
	};
};

const getOldAndCustomAwards = () => {
	const oldAwards: Record<string, string> = {};
	for (const [key, value] of Object.entries(goatFormula.OLD_AWARD_VARIABLES)) {
		oldAwards[key] = value.name;
	}

	const awards = g.get("awards");
	const customAwards: Record<string, string> = {};
	for (const award of awards) {
		if (award.numTeams === undefined) {
			// Individual award
			customAwards[award.shortName] = award.name;
		} else {
			// Team award - any team
			customAwards[award.shortName] = award.name;

			// Team award - specific team
			for (let rank = 1; rank <= award.numTeams; rank++) {
				customAwards[`${award.shortName}${rank}`] = formatPlayerAwardName({
					...award,
					rank,
				});
			}
		}
	}

	return { customAwards, oldAwards };
};

export default defineView({
	id: "most",
	processInputs,
	load: async ({
		inputs: { arg, type, college },
		updateEvents,
		prevInputs,
	}) => {
		// In theory should update more frequently, but the list is potentially expensive to update and rarely changes
		if (
			updateEvents.has("firstRun") ||
			type !== prevInputs?.type ||
			arg !== prevInputs?.arg ||
			college !== prevInputs?.college ||
			(type === "goat" && updateEvents.has("g.goatFormula")) ||
			(type === "goat_season" && updateEvents.has("g.goatSeasonFormula"))
		) {
			// The college level: college careers (collegeLevel/career.ts).
			const careers = college ? await collegeCareers() : undefined;
			let filter: Parameters<typeof getMostXPlayers>[0]["filter"];
			let getValue: Parameters<typeof getMostXPlayers>[0]["getValue"];
			let after: Parameters<typeof getMostXPlayers>[0]["after"];
			let sortParams: OrderBySortParams | undefined;
			let title: string;
			let description: string | undefined;
			const extraCols: {
				key: string | [string, string] | [string, string, string];
				colName: string;
			}[] = [];
			let extraProps: any;

			const challengeNoRatingsText =
				' Because you\'re using the "no visible ratings" challenge mode, only retired players are shown here.';

			if (type === "at_pick") {
				if (arg === undefined) {
					throw new Error("Pick must be specified in the URL");
				}

				if (arg === "undrafted") {
					title = "Best Undrafted Players";
				} else {
					title = `Best Players Drafted at Pick ${arg}`;
				}
				description = `<a href="${helpers.leagueUrl([
					"frivolities",
					"draft_position",
				])}">Other picks</a>`;

				let round: number;
				let pick: number;
				if (arg === "undrafted") {
					round = 0;
					pick = 0;
				} else {
					const parts = arg.split("-");
					round =
						parts[0] !== undefined ? Number.parseInt(parts[0]) : Number.NaN;
					pick =
						parts[1] !== undefined ? Number.parseInt(parts[1]) : Number.NaN;

					if (Number.isNaN(round) || Number.isNaN(pick)) {
						throw new Error("Invalid pick");
					}
				}

				filter = (p) =>
					p.tid !== PLAYER.UNDRAFTED &&
					p.draft.round === round &&
					p.draft.pick === pick;
				getValue = playerValue;
			} else if (type === "games_injured") {
				title = "Most Games Injured";
				description = "Players with the most total games missed due to injury.";
				extraCols.push({
					key: ["most", "value"],
					colName: "Games",
				});

				filter = (p) => p.injuries.length > 0;
				getValue = (p) => {
					let sum = 0;
					for (const ps of p.injuries) {
						sum += ps.games;
					}
					return { value: sum };
				};
			} else if (type === "games_no_playoffs") {
				title = "Most Games, No Playoffs";
				description =
					"These are the players who played the most career games while never making the playoffs.";

				// (College: never on a school in the national tournament.)
				filter = (p) =>
					p.stats.length > 0 &&
					!p.stats.some((ps) =>
						careers ? careers.madeTourney(ps) : ps.playoffs,
					);
				getValue = (p) => {
					let sum = 0;
					for (const ps of p.stats) {
						const numRounds = g.get("numGamesPlayoffSeries", ps.season).length;
						if (numRounds > 0) {
							sum += ps.gp ?? 0;
						}
					}
					return { value: sum };
				};
			} else if (type === "goat") {
				title = "GOAT Lab";
				description =
					"Define your own formula to rank the greatest players of all time.";
				extraCols.push({
					key: ["most", "value"],
					colName: "GOAT",
				});
				extraProps = {
					...getOldAndCustomAwards(),
					formula: g.get("goatFormula") ?? goatFormula.DEFAULT_FORMULA,
					simpleAwards: goatFormula.SIMPLE_AWARD_VARIABLES,
					stats: goatFormula.STAT_VARIABLES,
				};

				getValue = (p: Player) => {
					let value = 0;
					try {
						value = goatFormula.evaluate(p, undefined, {
							type: "career",
						});
					} catch {}

					return {
						value,
					};
				};
			} else if (type === "goat_season") {
				title = "GOAT Season";
				description =
					"Define your own formula to rank the greatest seasons of all time.";
				extraCols.push(
					{
						key: ["most", "value"],
						colName: "GOAT",
					},
					{
						key: ["most", "extra", "bestSeasonOverride"],
						colName: "Season",
					},
				);
				extraProps = {
					...getOldAndCustomAwards(),
					formula:
						g.get("goatSeasonFormula") ?? goatFormula.DEFAULT_FORMULA_SEASON,
					simpleAwards: omit(goatFormula.SIMPLE_AWARD_VARIABLES, [
						"numSeasons",
					]),
					stats: goatFormula.STAT_VARIABLES,
				};

				getValue = (p: Player) => {
					const seasons = Array.from(
						new Set(
							p.stats.filter((row) => !row.playoffs).map((row) => row.season),
						),
					);

					return seasons.flatMap((season) => {
						try {
							const value = goatFormula.evaluate(p, undefined, {
								type: "season",
								season,
							});
							return {
								value,
								extra: {
									// If this is set, it will specify the season to use for the "Best Season" section, rather than picking the best season by the normal metric. Useful if you want to display a list of seasons (like goat_season)
									bestSeasonOverride: season,
								},
							};
						} catch {}

						return [];
					});
				};
			} else if (type === "teams") {
				title = "Most Teams";
				description = "These are the players who played for the most teams";
				extraCols.push({
					key: ["most", "value"],
					colName: "# Teams",
				});

				getValue = (p) => {
					const tids = p.stats.filter((s) => (s.gp ?? 0) > 0).map((s) => s.tid);
					return { value: new Set(tids).size };
				};
			} else if (type === "oldest_former_players") {
				title = "Oldest Former Players";
				description = "These are the players who lived the longest.";
				extraCols.push(
					{
						key: ["most", "value"],
						colName: "Age",
					},
					{
						key: ["born", "year"],
						colName: "Born",
					},
					{
						key: "diedYear",
						colName: "Died",
					},
				);

				getValue = (p) => {
					const age =
						typeof p.diedYear === "number"
							? p.diedYear - p.born.year
							: g.get("season") - p.born.year;
					return { value: age };
				};
			} else if (type === "no_ring") {
				title = "Best Players Without a Ring";
				description =
					"These are the best players who never won a league championship.";

				filter = (p) =>
					p.awards.every((award) => award.type !== "Won Championship");
				getValue = playerValue;
			} else if (type === "no_mvp") {
				title = "Best Players Without an MVP";
				description = "These are the best players who never won an MVP award.";

				filter = (p) =>
					p.awards.every(
						(award) =>
							award.type !== undefined ||
							award.numTeams !== undefined ||
							award.actAs !== "mvp",
					);
				getValue = playerValue;
			} else if (type === "progs") {
				title = "Best Progs";
				description =
					"These are the players who had the biggest single season increases in ovr rating.";
				if (g.get("challengeNoRatings")) {
					description += challengeNoRatingsText;
				}
				extraCols.push(
					{
						key: ["most", "extra", "bestSeasonOverride"],
						colName: "Season",
					},
					{
						key: ["most", "extra", "age"],
						colName: "Age",
					},
					{
						key: ["most", "value"],
						colName: "Prog",
					},
				);

				filter = (p) =>
					p.ratings.length > 1 &&
					(!g.get("challengeNoRatings") || p.tid === PLAYER.RETIRED);
				getValue = (p) => {
					// A season's prog runs from the end of the season before to the
					// end of this one, with what injuries took during it given back:
					// its last row (injuries open rows of their own, and with daily
					// progs the season's ratings move to the end of the playoffs)
					// plus each of its injuries' ovr drops - which, for progs all at
					// preseason, is the season's first row exactly.
					const lastOfSeason = new Map<number, (typeof p.ratings)[number]>();
					const injuryDrops = new Map<number, number>();
					for (const row of p.ratings) {
						lastOfSeason.set(row.season, row);
						if (row.injuryIndex !== undefined) {
							injuryDrops.set(
								row.season,
								(injuryDrops.get(row.season) ?? 0) +
									(p.injuries[row.injuryIndex]?.ovrDrop ?? 0),
							);
						}
					}
					const seasonsSeen = new Set<number>();

					return p.ratings.flatMap((first, i) => {
						if (i === 0) {
							return [];
						}

						if (seasonsSeen.has(first.season)) {
							return [];
						}
						seasonsSeen.add(first.season);

						const row = lastOfSeason.get(first.season)!;
						const ovr = player.fuzzRating(
							row.ovr + (injuryDrops.get(row.season) ?? 0),
							row.fuzz,
						);
						const prevOvr = player.fuzzRating(
							p.ratings[i - 1]!.ovr,
							p.ratings[i - 1]!.fuzz,
						);
						const prog = ovr - prevOvr;

						return {
							value: prog,
							extra: {
								bestSeasonOverride: row.season,
								age: row.season - p.born.year,
								// Not displayed - the lower endpoint, so the Prog shown in a
								// hide-ones-digit league can be the difference of the two
								// DISPLAYED ovrs rather than of the exact ones.
								progFrom: prevOvr,
							},
						};
					});
				};
			} else if (type === "progs_career") {
				title = "Career Progs";
				description =
					"These are the players who had the biggest improvements from draft prospect to peak, by ovr rating.";
				if (g.get("challengeNoRatings")) {
					description += challengeNoRatingsText;
				}
				extraCols.push(
					{
						key: ["most", "extra", "season"],
						colName: "Season",
					},
					{
						key: ["most", "extra", "age"],
						colName: "Age",
					},
					{
						key: ["most", "value"],
						colName: "Prog",
					},
				);

				filter = (p) =>
					p.ratings.length > 1 &&
					(!g.get("challengeNoRatings") || p.tid === PLAYER.RETIRED);
				getValue = (p) => {
					let maxProg = -Infinity;
					let maxSeason = p.ratings[0].season;
					const ovr0 = player.fuzzRating(p.ratings[0].ovr, p.ratings[0].fuzz);
					for (let i = 1; i < p.ratings.length; i++) {
						const ovr = player.fuzzRating(
							p.ratings[i]!.ovr,
							p.ratings[i]!.fuzz,
						);
						const prog = ovr - ovr0;
						if (prog > maxProg) {
							maxProg = prog;
							maxSeason = p.ratings[i]!.season;
						}
					}
					return {
						value: maxProg,
						extra: {
							season: maxSeason,
							age: maxSeason - p.born.year,
							progFrom: ovr0,
						},
					};
				};
			} else if (type === "busts") {
				title = "Biggest Busts";
				description =
					"These are the players drafted with a top 5 pick who had the worst careers.";
				extraCols.push({
					key: ["most", "extra"],
					colName: "Team",
				});

				filter = (p) =>
					p.draft.round === 1 &&
					p.draft.pick <= 5 &&
					g.get("season") - p.draft.year >= 5 &&
					p.draft.year >= g.get("startingSeason") - 3;
				getValue = (p) => {
					const value = playerValue(p).value;

					return {
						value: -value,
						extra: { tid: p.draft.tid, season: p.draft.year },
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "steals") {
				title = "Biggest Steals";
				description = bySport({
					baseball:
						"These are the undrafted players or 5th+ round picks who had the best careers.",
					basketball:
						"These are the undrafted players or second round picks who had the best careers.",
					football:
						"These are the undrafted players or 5th+ round picks who had the best careers.",
					hockey:
						"These are the undrafted players or 3rd+ round picks who had the best careers.",
				});
				extraCols.push({
					key: ["most", "extra"],
					colName: "Team",
				});

				filter = (p) =>
					p.draft.round === 0 ||
					bySport({
						baseball: p.draft.round >= 5,
						basketball: p.draft.round >= 2,
						football: p.draft.round >= 5,
						hockey: p.draft.round >= 3,
					});
				getValue = (p) => {
					const value = playerValue(p).value;

					return {
						value,
						extra: { tid: p.draft.tid, season: p.draft.year },
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "earnings") {
				title = "Career Earnings";
				description =
					"These are the players who made the most money in their careers.";
				extraCols.push({
					key: ["most", "value"],
					colName: "Amount",
				});

				getValue = (p) => {
					return {
						value: player.getSalariesTotal(p),
					};
				};
			} else if (type === "hall_of_good") {
				title = "Hall of Good";
				description =
					"These are the best retired players who did not make the Hall of Fame.";

				filter = (p) => p.retiredYear < Infinity && !p.hof;
				getValue = playerValue;
			} else if (type === "hall_of_shame") {
				title = "Hall of Shame";
				description =
					"These are the worst players who actually got enough playing time to show it.";

				getValue = (p) => {
					let min = 0;
					let valueTimesMin = 0;
					for (const ps of p.stats) {
						// Missing in real player data before these were tracked
						const psMin = ps.min ?? 0;
						min += psMin;
						valueTimesMin += psMin * (ps.per ?? 0);
					}

					// (A college season's games, 40 minutes each.)
					const games = careers ? COLLEGE_SEASON_GAMES : g.get("numGames");
					const gameLength = careers ? 40 : helpers.effectiveGameLength();
					if (
						min > games * gameLength &&
						(p.retiredYear === Infinity || p.ratings.length > 3)
					) {
						return { value: -valueTimesMin / min };
					}
				};
			} else if (type === "traded") {
				title = "Most Times Traded";
				description =
					"These are the players who were traded the most number of times in their careers.";
				extraCols.push({
					key: ["most", "value"],
					colName: "# Trades",
				});

				getValue = (p) => {
					if (!p.transactions) {
						return;
					}
					const value = p.transactions.filter((t) => t.type === "trade").length;
					if (value === 0) {
						return;
					}

					return { value };
				};
			} else if (type === "one_team") {
				title = "Most Years on One Team";
				description =
					"These are the players who played the most seasons for a single team.";
				extraCols.push(
					{
						key: ["most", "value"],
						colName: "# Seasons",
					},
					{
						key: ["most", "extra", "gp"],
						colName: "stat:gp",
					},
					{
						key: ["most", "extra"],
						colName: "Team",
					},
				);

				getValue = (p) => {
					let maxNumSeasons = 0;
					let maxTid;
					let maxGP;
					let maxSeason; // Last season, for historical abbrev computation
					const statsByTid = Map.groupBy(
						p.stats.filter((ps) => !ps.playoffs),
						(ps) => ps.tid,
					);
					for (const [tid, stats] of statsByTid) {
						const numSeasons = new Set(stats.map((row) => row.season)).size;
						if (numSeasons > maxNumSeasons) {
							maxNumSeasons = numSeasons;

							// Somehow propagate these through
							maxTid = tid;

							maxGP = 0;
							for (const ps of stats) {
								maxGP += ps.gp ?? 0;
								maxSeason = ps.season;
							}
						}
					}

					if (maxNumSeasons === 0) {
						return;
					}

					return {
						value: maxNumSeasons,
						extra: { gp: maxGP, tid: maxTid, season: maxSeason },
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "oldest") {
				title = "Oldest to Play in a Game";
				description = "These are the oldest players who ever played in a game.";
				extraCols.push(
					{
						key: ["most", "value"],
						colName: "Age",
					},
					{
						key: ["most", "extra", "season"],
						colName: "Season",
					},
					{
						key: ["most", "extra"],
						colName: "Team",
					},
					{
						key: ["most", "extra", "ovr"],
						colName: "Ovr",
					},
				);

				getValue = (p) => {
					let maxAge = 0;
					let season: number | undefined;
					let tid: number | undefined;
					for (const ps of p.stats) {
						if ((ps.gp ?? 0) > 0) {
							const age = ps.season - p.born.year;
							if (age > maxAge) {
								maxAge = age;
								season = ps.season;
								tid = ps.tid;
							}
						}
					}

					if (season === undefined) {
						return;
					}

					let ovr: number | undefined;
					const ratings = p.ratings.find((pr) => pr.season === season);
					if (ratings) {
						ovr = player.fuzzRating(ratings.ovr, ratings.fuzz);
					}

					return {
						value: maxAge,
						extra: {
							season,
							ovr,
							tid,
						},
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "oldest_peaks" || type === "youngest_peaks") {
				const oldest = type === "oldest_peaks";

				title = `${oldest ? "Oldest" : "Youngest"} Peaks`;
				description = `These are the players who peaked in ovr at the ${
					oldest ? "oldest" : "youngest"
				} age (min 5 seasons in career${oldest ? "" : " and 30+ years old"}).`;
				extraCols.push(
					{
						key: ["most", "extra", "age"],
						colName: "Age",
					},
					{
						key: ["most", "extra", "bestSeasonOverride"],
						colName: "Season",
					},
					{
						key: ["most", "extra"],
						colName: "Team",
					},
					{
						key: ["most", "extra", "ovr"],
						colName: "Ovr",
					},
				);

				sortParams = [
					[(x: any) => x.most.value, (x: any) => x.most.extra.ovr],
					["desc", "desc"],
				];

				getValue = (p) => {
					if (p.ratings.length < 5) {
						return;
					}

					if (!oldest) {
						// Skip players who are not yet 30 years old
						const ratings = last(p.ratings);
						const age = ratings.season - p.born.year;
						if (age < 30) {
							return;
						}
					}

					// Skip players who were older than 25 when league started
					const ratings = p.ratings[0];
					if (!ratings) {
						return;
					}
					const age = ratings.season - p.born.year;
					if (age > 25 && ratings.season === g.get("startingSeason")) {
						return;
					}

					let maxOvr = -Infinity;
					let season: number | undefined;
					for (const ratings of p.ratings) {
						const ovr = player.fuzzRating(ratings.ovr, ratings.fuzz);
						// gt vs gte makes sense if you think about oldest vs youngest, we're searching in order here
						if ((oldest && ovr >= maxOvr) || (!oldest && ovr > maxOvr)) {
							maxOvr = ovr;
							season = ratings.season;
						}
					}

					if (season === undefined) {
						return;
					}

					const maxAge = season - p.born.year;

					const tid = p.stats.findLast((row) => row.season === season)?.tid;
					if (tid === undefined) {
						return;
					}

					return {
						value: oldest ? maxAge : -maxAge,
						extra: {
							age: maxAge,
							bestSeasonOverride: season,
							ovr: maxOvr,
							tid,
						},
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "oldest_mvp" || type === "youngest_mvp") {
				const oldest = type === "oldest_mvp";
				title = `${oldest ? "Oldest" : "Youngest"} MVPs`;
				description = `These are the ${
					oldest ? "oldest" : "youngest"
				} players who won an MVP award.`;
				extraCols.push(
					{
						key: ["most", "extra", "age"],
						colName: "Age",
					},
					{
						key: ["most", "extra"],
						colName: "Team",
					},
					{
						key: ["most", "extra", "ovr"],
						colName: "Ovr",
					},
				);

				sortParams = [
					[(x: any) => x.most.value, (x: any) => x.most.extra.ovr],
					["desc", "desc"],
				];

				filter = (p) =>
					p.awards.length > 0 &&
					p.awards.some(
						(award) =>
							award.type === undefined &&
							award.numTeams === undefined &&
							award.actAs === "mvp" &&
							award.rank === 1,
					);

				getValue = (p) => {
					const mvpSeasons = p.awards.filter(
						(award) =>
							award.type === undefined &&
							award.numTeams === undefined &&
							award.actAs === "mvp" &&
							award.rank === 1,
					);
					const entries = [];
					for (const mvp of mvpSeasons) {
						const ratings = p.ratings.findLast((r) => r.season === mvp.season);
						const season = mvp.season;
						const tid = p.stats.findLast((row) => row.season === season)?.tid;

						if (tid !== undefined && ratings !== undefined) {
							const ovr = player.fuzzRating(ratings.ovr, ratings.fuzz);
							const age = mvp.season - p.born.year;
							entries.push({
								value: oldest ? age : -age,
								extra: {
									age,
									bestSeasonOverride: mvp.season,
									ovr,
									tid,
								},
							});
						}
					}

					return entries;
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "worst_injuries") {
				title = "Worst Injuries";
				description =
					"These are the players who experienced the largest ovr drops after injuries.";
				if (g.get("challengeNoRatings")) {
					description += challengeNoRatingsText;
				}
				extraCols.push(
					{
						key: ["most", "extra", "type"],
						colName: "Injury",
					},
					{
						key: ["most", "extra", "season"],
						colName: "Season",
					},
					{
						key: ["most", "value"],
						colName: "Ovr Drop",
					},
				);

				filter = (p) =>
					p.injuries.length > 0 &&
					(!g.get("challengeNoRatings") || p.tid === PLAYER.RETIRED);
				getValue = (p) => {
					let maxOvrDrop = 0;
					let injuryType;
					let injurySeason;
					let injuryIndex = -1;
					for (const [i, injury] of p.injuries.entries()) {
						if (injury.ovrDrop !== undefined && injury.ovrDrop > maxOvrDrop) {
							maxOvrDrop = injury.ovrDrop;

							// Somehow propagate these through
							injuryType = injury.type;
							injurySeason = injury.season;
							injuryIndex = i;
						}
					}

					if (maxOvrDrop === 0) {
						return;
					}

					// The ovr going into the injury, for the coarse display. The injury
					// opened a ratings row tagged with its index; the row before it
					// holds the ratings he had.
					const rowIndex = p.ratings.findIndex(
						(row) => row.injuryIndex === injuryIndex,
					);
					const ovrBefore =
						rowIndex > 0 ? p.ratings[rowIndex - 1]!.ovr : undefined;

					return {
						value: maxOvrDrop,
						extra: { type: injuryType, season: injurySeason, ovrBefore },
					};
				};
			} else if (type === "jersey_number") {
				if (arg === undefined) {
					throw new Error("Jersey number must be specified in the URL");
				}

				title = `Best Players With Jersey Number ${arg}`;
				description = `These are the best players who spent the majority of their career wearing #${arg}. <a href="${helpers.leagueUrl(
					["frivolities", "jersey_numbers"],
				)}">Other jersey numbers.</a>`;

				filter = (p) => helpers.getJerseyNumber(p, "mostCommon") === arg;
				getValue = playerValue;
			} else if (type === "country") {
				if (arg === undefined) {
					throw new Error("Country must be specified in the URL");
				}

				title = `Best Players From ${arg}`;
				description = `These are the best players from the country ${arg}. <a href="${helpers.leagueUrl(
					["frivolities", "countries"],
				)}">Other countries.</a>`;

				filter = (p) => helpers.getCountry(p.born.loc) === arg;
				getValue = playerValue;
			} else if (type === "college") {
				if (arg === undefined) {
					throw new Error("College must be specified in the URL");
				}

				// With college on, a school by its College line name (proCollege).
				const schools = g.get("collegeLevel") ? g.get("schoolInfoCache") : [];
				const sid = schools.findIndex(
					(s, i) => s !== undefined && collegeLineName(schools, i) === arg,
				);
				const school = sid >= 0 ? schools[sid] : undefined;

				title = `Best Players From ${arg}`;
				description = `These are the best players from the college ${
					school
						? `<a href="${helpers.leagueUrl([
								"team_history",
								`${school.abbrev}_${schoolTid(sid)}`,
							])}">${arg}</a>`
						: arg
				}. <a href="${helpers.leagueUrl([
					"frivolities",
					"colleges",
				])}">Other colleges.</a>`;

				filter = (p) => proCollege(p)?.name === arg;
				getValue = playerValue;
			} else if (type === "rookies") {
				title = "Best Rookies";
				description = "These are the players who had the best rookie seasons.";
				extraCols.push(
					{
						key: ["most", "extra", "bestSeasonOverride"],
						colName: "Season",
					},
					{
						key: ["most", "extra", "age"],
						colName: "Age",
					},
					{
						key: ["most", "extra", "rookieOvr"],
						colName: "Rookie Ovr",
					},
				);

				// (College: his freshman season, the one he started school.)
				filter = (p) =>
					p.stats.length > 1 &&
					p.stats[0]?.season === (careers ? p.school?.year0 : p.draft.year + 1);
				getValue = (p) => {
					// Always exists, because of the filter
					const row = p.stats[0]!;
					const value = getValueStatsRow(row);

					const rookieRatings = p.ratings.find(
						(row2) => row2.season === row?.season,
					);
					const rookieOvr = rookieRatings
						? player.fuzzRating(rookieRatings.ovr, rookieRatings.fuzz)
						: undefined;

					return {
						value,
						extra: {
							tid: row.tid,
							bestSeasonOverride: row.season,
							age: row.season - p.born.year,
							rookieOvr,
						},
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (
				careers &&
				(type === "recruit_busts" || type === "recruit_steals")
			) {
				// Recruiting's busts and steals, as the draft's: five-star recruits'
				// careers, and one- and two-star or unranked recruits'.
				const busts = type === "recruit_busts";
				title = "";
				extraCols.push(
					{
						key: ["most", "extra", "stars"],
						colName: "Stars",
					},
					{
						key: ["most", "extra"],
						colName: "Team",
					},
				);

				filter = busts
					? (p) => !isCollegeTid(p.tid) && p.school?.stars === 5
					: (p) => (p.school?.stars ?? 0) <= 2;
				getValue = (p) => {
					const value = playerValue(p).value;
					const first = p.stats[0]!;
					return {
						value: busts ? -value : value,
						extra: {
							stars: p.school?.stars ?? "-",
							tid: first.tid,
							season: first.season,
						},
					};
				};
				after = tidAndSeasonToAbbrev;
			} else if (type === "retired_jersey_numbers") {
				title = "Most Retired Jersey Numbers";
				description =
					"These are the players who have the most jersey numbers retired (minimum 2). Two numbers retired by the same team counts, as does the same number retired by different teams.";
				extraCols.push({
					key: ["most", "value"],
					colName: "# Jerseys",
				});

				const teams = await idb.cache.teams.getAll();
				const retiredJerseyNumbersByPid: Record<number, number> = {};
				for (const t of teams) {
					if (t.retiredJerseyNumbers) {
						for (const { pid } of t.retiredJerseyNumbers) {
							if (pid !== undefined) {
								if (retiredJerseyNumbersByPid[pid] === undefined) {
									retiredJerseyNumbersByPid[pid] = 0;
								}
								retiredJerseyNumbersByPid[pid] += 1;
							}
						}
					}
				}

				getValue = (p) => {
					const value = retiredJerseyNumbersByPid[p.pid];
					if (value === undefined || value <= 1) {
						return;
					}
					return { value };
				};
			} else {
				throw new Error(`Unknown type "${type}"`);
			}

			if (careers) {
				if (type === "country") {
					description = `These are the best college players from the country ${arg}. <a href="${helpers.leagueUrl(
						["frivolities", "countries", "college"],
					)}">Other countries.</a>`;
				} else {
					({ title, description } = COLLEGE_WORDS[type]!);
					if (
						g.get("challengeNoRatings") &&
						(type === "progs" || type === "progs_career")
					) {
						description += challengeNoRatingsText;
					}
				}
			}

			const { players, stats } = await getMostXPlayers({
				filter,
				getValue,
				after,
				sortParams,
				type,
				college: careers,
			});

			return {
				// (The Pro/College switch keeps a country's list.)
				arg,
				college,
				description,
				extraCols,
				extraProps,
				players,
				stats,
				title,
				type,
			};
		}
	},
});
