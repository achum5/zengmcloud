import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type {
	LiveShown,
	PlayThroughPlan,
	TeamFiltered,
} from "../../common/types.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { defineView } from "../util/defineView.ts";
import { player, team } from "../core/index.ts";
import {
	NOT_REAL_POSITIONS,
	POSITIONS,
	RATINGS,
} from "../../common/constants.ts";
import hasTies from "../core/season/hasTies.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "../core/game/loadTeams.ts";
import {
	formatAtsRecord,
	getTeamAtsRecords,
} from "../util/getTeamAtsRecords.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import { PHASE } from "../../common/constants.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validatePlayoffs, validateSeason } from "../util/processInputs.ts";
import { phaseShownNow } from "../util/liveGameGate.ts";
import { schoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";

// How the ranking splits between what a team has DONE and what its roster
// looks like. Performance reaches its full share after this many games, and
// the rating keeps the remaining sliver for good.
//
// The rating used to keep 15% forever and carry most of the first twenty
// games, which meant a team on a 12-2 start still ranked under a stacked
// roster playing .500 ball - the rankings read as a prettier team-ratings
// page. Results now take over faster and more completely: the rating's
// permanent share is halved, and its early-season say fades within a dozen
// games instead of a month.
const MAX_PERF_WEIGHT = 0.92;
const PERF_RAMP_GAMES = 12;

const processInputs = (params: RouteParams<"powerRankings">) => {
	return {
		// The college level (schools read as teams), in place of the season
		// type.
		college: params.playoffs === "college" && !!g.get("collegeLevel"),
		playoffs: validatePlayoffs(
			params.playoffs,
			// (The phase as shown - see util/liveGameGate.ts.)
			phaseShownNow() === PHASE.PLAYOFFS ? "playoffs" : "regularSeason",
		),
		season: validateSeason(params.season),
	};
};

const otherToRanks = (
	teams: {
		powerRankings: {
			other: Record<string, number>;
			otherCurrent: Record<string, number>;
		};
	}[],
) => {
	if (!teams[0]) {
		return;
	}

	for (const field of ["other", "otherCurrent"] as const) {
		for (const key of Object.keys(teams[0].powerRankings[field])) {
			const values = teams.map((t) => t.powerRankings[field][key]!);
			const sorted = values.toSorted((a, b) => b - a);
			const ranks = values.map((value) => sorted.indexOf(value) + 1);
			for (const [t, rank] of Iterator.zip([teams, ranks], {
				mode: "strict",
			})) {
				t.powerRankings[field][key] = rank;
			}
		}
	}
};

export const addPowerRankingsStuffToTeams = async <
	T extends TeamFiltered<
		["playThroughInjuries", "tid"],
		["lastTen"],
		["gp", "mov"],
		number
	> & { playThroughPlan?: PlayThroughPlan },
>(
	teams: T[],
	season: number,
	playoffs: "regularSeason" | "playoffs",
	// Games still being played live left out (liveGameShown.ts).
	liveShown?: LiveShown,
	// Schools (the college level): their players at the college level, and
	// their ratings put on a scale of their own, the middle team 50.
	college = false,
) => {
	const rowsByTid = await loadRowsByTid(teams, season, liveShown, college);
	return rankTeams(teams, rowsByTid, playoffs, college);
};

// Each school's players that season, formatted for the team ratings (as
// the power rankings read them).
export const schoolPlayersByTid = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const rowsByTid = await loadRowsByTid(
		schools.map((s) => ({ tid: schoolTid(s.sid) })),
		season,
		undefined,
		true,
	);
	return new Map(
		[...rowsByTid].map(([tid, rows]) => [
			tid,
			rows.map((row) => row.p).sort((a, b) => a.pid - b.pid),
		]),
	);
};

const loadRowsByTid = async (
	teams: { tid: number }[],
	season: number,
	liveShown?: LiveShown,
	college = false,
) => {
	const currentSeason = g.get("season") === season;

	const formatOptions = {
		attrs: ["tid", "injury", "value", "age", "pid"],
		ratings: [
			"ovr",
			"pos",
			"ovrs",
			...(__SPORT === "basketball" ? RATINGS : []),
		],
		stats: ["season", "tid", "gp", "min"],
		season,
		showNoStats: currentSeason,
		showRookies: currentSeason,
		fuzz: true,
		// Everything below is arithmetic on these ratings - team overall, and
		// the per-category league ranks. Handing it the display-rounded 0-10
		// values would put the whole league in a handful of ties. The UI floors
		// what it shows.
		coarsenRatings: false,
		liveShown,
		level: college ? "college" : "pro",
	} as const;
	const abbrevs = await player.loadAbbrevs(formatOptions);
	const formattersByTid = new Map(
		teams.map((t) => [
			t.tid,
			player.createFormatter({ ...formatOptions, tid: t.tid }, abbrevs),
		]),
	);

	// Read each player once and format them for every team they were on, rather than reading players separately for each team. In the current season, that's their current team. In past seasons, it's every team they have stats for that season.
	const rows = (
		await idb.merged.players.getAll(
			college
				? currentSeason
					? { tid: PLAYER.COLLEGE }
					: { collegeSeason: season }
				: currentSeason
					? { tid: [0, Infinity] }
					: { activeSeason: season },
			{
				map: (pRaw) => {
					// (A school's players now: those enrolled, not its recruits.)
					const tids = currentSeason
						? college
							? pRaw.school && pRaw.school.year0 <= season
								? [schoolTid(pRaw.school.sid)]
								: []
							: [pRaw.tid]
						: new Set(
								pRaw.stats
									.filter((row) => row.season === season)
									.map((row) => row.tid),
							);

					const playerRows = [];
					for (const tid of tids) {
						const p = formattersByTid.get(tid)?.(pRaw);
						if (p) {
							playerRows.push({ tid, p });
						}
					}
					return playerRows;
				},
			},
		)
	).flat();
	return Map.groupBy(rows, (row) => row.tid);
};

const rankTeams = <
	T extends TeamFiltered<
		["playThroughInjuries", "tid"],
		["lastTen"],
		["gp", "mov"],
		number
	> & { playThroughPlan?: PlayThroughPlan },
>(
	teams: T[],
	rowsByTid: Map<number, { tid: number; p: any }[]>,
	playoffs: "regularSeason" | "playoffs",
	centered: boolean,
) => {
	const playersOf = (t: T) =>
		(rowsByTid.get(t.tid) ?? [])
			.map((row) => row.p)
			.sort((a, b) => a.pid - b.pid);

	// The college level's players are far below the pros' and far apart, so
	// its team ratings go on a scale of their own: the middle team 50, a
	// standard deviation 10 (the best programs in the 80s). Same order.
	let scale = (ovr: number) => ovr;
	if (centered && teams.length > 1) {
		const ovrs = teams
			.map((t) => team.ovr(playersOf(t), { playoffs: playoffs === "playoffs" }))
			.sort((a, b) => a - b);
		const median = ovrs[Math.floor(ovrs.length / 2)]!;
		const mean = ovrs.reduce((a, b) => a + b, 0) / ovrs.length;
		const sd =
			Math.sqrt(ovrs.reduce((a, b) => a + (b - mean) ** 2, 0) / ovrs.length) ||
			1;
		scale = (ovr) => Math.round(50 + (10 * (ovr - median)) / sd);
	}

	// Calculate team ovr ratings
	const teamsWithRankings = teams.map((t) => {
		// Sorted by pid so ties in team.ovr are broken the same way regardless of which index the players were read from
		const teamPlayers = playersOf(t);

		const playThroughInjuries = getActualPlayThroughInjuries(t);
		const limits = getPlayThroughLimits(t, playoffs === "playoffs");

		const ovr = scale(
			team.ovr(teamPlayers, {
				playoffs: playoffs === "playoffs",
			}),
		);
		const ovrCurrent = scale(
			team.ovr(teamPlayers, {
				accountForInjuredPlayers: {
					numDaysInFuture: 0,
					playThroughInjuries,
					limits,
				},
				playoffs: playoffs === "playoffs",
			}),
		);

		// Calculate score

		// Point differential IS the ranking. The roster's estimated strength
		// only stands in for it until enough games have been played to judge,
		// and keeps a small say after that so a good team on a cold run doesn't
		// crater. Previously performance was scaled by gp/82 while the rating
		// counted at FULL weight all year, so the rating outvoted half a season
		// of actual results.
		const estimatedMOV = ovr * 0.6 - 30;
		const perfWeight =
			MAX_PERF_WEIGHT * Math.min(1, t.stats.gp / PERF_RAMP_GAMES);
		let score = t.stats.mov * perfWeight + estimatedMOV * (1 - perfWeight);
		let winsLastTen = Number.parseInt(t.seasonAttrs.lastTen.split("-")[0]!);

		if (Number.isNaN(winsLastTen)) {
			winsLastTen = 0;
		}

		// Modulate point differential by recent record: +10 for 10-0 in last 10 and -10 for 0-10
		score += -10 + 2 * winsLastTen;

		const other: Record<string, number> = {};
		const otherCurrent: Record<string, number> = {};
		if (__SPORT === "basketball") {
			for (const rating of RATINGS) {
				other[rating] = team.ovr(teamPlayers, {
					playoffs: playoffs === "playoffs",
					rating,
				});
				otherCurrent[rating] = team.ovr(teamPlayers, {
					accountForInjuredPlayers: {
						numDaysInFuture: 0,
						playThroughInjuries,
						limits,
					},
					playoffs: playoffs === "playoffs",
					rating,
				});
			}
		} else {
			for (const pos of POSITIONS) {
				if (NOT_REAL_POSITIONS.has(pos)) {
					continue;
				}
				other[pos] = team.ovr(teamPlayers, {
					playoffs: playoffs === "playoffs",
					onlyPos: pos,
				});
				otherCurrent[pos] = team.ovr(teamPlayers, {
					accountForInjuredPlayers: {
						numDaysInFuture: 0,
						playThroughInjuries,
						limits,
					},
					playoffs: playoffs === "playoffs",
					onlyPos: pos,
				});
			}
		}

		return {
			...t,
			powerRankings: {
				score,
				ovr,
				ovrCurrent,
				other,
				otherCurrent,
				avgAge: team.avgAge(teamPlayers),

				// Placeholder
				rank: -1,
			},
		};
	});

	otherToRanks(teamsWithRankings);

	teamsWithRankings.sort(
		(a, b) => b.powerRankings.score - a.powerRankings.score,
	);

	for (const [i, t] of teamsWithRankings.entries()) {
		t.powerRankings.rank = i + 1;
	}

	return teamsWithRankings;
};

export default defineView({
	id: "powerRankings",
	processInputs,
	load: async ({
		inputs: { college, playoffs, season },
		updateEvents,
		prevInputs,
	}) => {
		if (
			(season === g.get("season") && updateEvents.has("gameSim")) ||
			season !== prevInputs?.season ||
			playoffs !== prevInputs?.playoffs ||
			college !== prevInputs?.college
		) {
			// A game still being played live on somebody's screen isn't in the
			// records, margins or injuries yet.
			const liveShown = college ? undefined : await getLiveShown();

			const teams = await team.getFormattedAll({
				attrs: ["tid", "depth", "playThroughInjuries", "playThroughPlan"],
				seasonAttrs: [
					"won",
					"lost",
					"tied",
					"otl",
					"lastTen",
					"abbrev",
					"region",
					"name",
					"cid",
					"did",
					"imgURL",
					"imgURLSmall",
				],
				stats: ["gp", "mov", "pts", "oppPts"],
				season,
				showNoStats: true,
				liveShown,
				college,
			});

			const teamsWithRankings = await addPowerRankingsStuffToTeams(
				teams,
				season,
				// (A school's season: its regular season's games.)
				college ? "regularSeason" : playoffs,
				liveShown,
				college,
			);

			// (No point spreads in college.)
			const atsRecords = college
				? new Map()
				: await getTeamAtsRecords(
						season,
						liveShown
							? (await idb.merged.games.getAll({ season })).filter(
									(game) => !liveShown.hides(game.gid),
								)
							: undefined,
					);

			// "Team Ratings Delay": when this page may not show its own season's
			// ratings, it shows the newest ones it is allowed to instead. The rankings
			// themselves are untouched - they are still computed from the real current
			// roster, because the delay is about what you can SEE, not about how good
			// the teams actually are.
			const { display: teamOvrPro, ovrs: delayedOvrs } =
				await getTeamOvrOverride(season);
			// Hidden for schools as the pro teams' are; there are no old school
			// ratings to show in their place.
			const teamOvr =
				college && teamOvrPro.type === "delayed"
					? ({ type: "hidden" } as const)
					: teamOvrPro;

			const teamsWithAts = teamsWithRankings.map((t) => ({
				...t,
				ats: formatAtsRecord(atsRecords.get(t.tid)),
				powerRankings: {
					...t.powerRankings,
					ovrDelayed: college ? undefined : delayedOvrs.get(t.tid),
				},
			}));

			let ties = false;
			let otl = false;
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

			// A school's conference where a team has its conference and
			// division; a conference deleted since shows only in the seasons
			// it was played.
			const confs = college
				? (g.get("collegeConfs") ?? [])
						.filter(
							(conf) =>
								!conf.retired ||
								teams.some((t) => t.seasonAttrs.cid === conf.cid),
						)
						.map((conf) => ({ cid: conf.cid, name: conf.name }))
				: g.get("confs", season);

			return {
				college,
				confs,
				divs: college ? [] : g.get("divs", season),
				playoffs: college ? ("college" as never) : playoffs,
				season,
				teams: teamsWithAts,
				teamOvr,
				ties: hasTies(season) || ties,
				otl: g.get("otl", season) || otl,
			};
		}
	},
});
