import {
	augmentPlayIns,
	augmentSeries,
	getAugmentTeam,
} from "../util/augmentSeries.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { confByCid } from "../../common/confs.ts";
import { collegeSeat as getCollegeSeat } from "../core/college/coach.ts";
import {
	collegeNilBudget as nilBudgetFor,
	isSchoolTid,
	schoolTid,
	schoolUrlPart,
	sidOfTid,
} from "../../common/college.ts";
import { validateTeam } from "../util/processInputs.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { player, season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { feedAbout } from "../util/socialFeed.ts";
import { g, helpers } from "../util/index.ts";
import type {
	LiveShown,
	Player,
	PlayoffSeries,
	PlayoffSeriesTeamAugmented,
} from "../../common/types.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { latestHeadlines, processEvents, schoolTeams } from "./news.ts";
import type { School } from "../../common/collegeTypes.ts";
import { nilBudgetOf } from "../core/collegeLevel/stay.ts";
import { adGoals, jobSecurity } from "../core/collegeLevel/athleticDirector.ts";
import { carouselSid } from "../core/collegeLevel/carousel.ts";
import {
	collegeTourneyPageOfRow,
	isCollegePlayoffRow,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import { collegeRoundInProse } from "../util/helpers.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";
import { recapNights } from "../util/nightlyRecap.ts";
import { updateHub } from "./leagueDashboardHub.ts";
import { getCalendarIfDated } from "./calendar.ts";
import { getMaxPlayoffSeed } from "../util/standingsTable.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	confRecord,
	orderTeams,
} from "../util/orderTeams.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { getClinchedPlayoffsBeforeLive } from "../core/team/updateClinchedPlayoffs.ts";
import { getNumericStat } from "../../common/statValue.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";

const updateInbox = async ({ updateEvents }: ViewArgs, { own }: Dash) => {
	if (updateEvents.has("firstRun") || updateEvents.has("newPhase")) {
		// The inbox belongs to the user, so it's only shown on the user's team's dashboard
		if (!own) {
			return {
				messages: undefined,
			};
		}

		const messages = await idb.merged.messages.getAll({ limit: 2 });
		messages.reverse();
		return {
			messages: messages.map((message) => ({
				mid: message.mid,
				read: message.read,
				year: message.year,
				from: message.from,
			})),
		};
	}
};

// Whose dashboard: the user's team, or (/dashboard/college) the school this
// device's user coaches. A school's rows are pro rows (its tid the school
// tid, schools read as teams), so the same code reads them; only what a
// school doesn't have (playoff seeds, a payroll's contracts, the league
// feed) is left out, and its conference standings go by conference record,
// as college standings do.
// own: the user's team or school (any other team's or school's dashboard
// can be viewed too, /dashboard/<team>).
type Dash = { tid: number; school?: School; own: boolean };

// The schools' conferences, as the pro confs.
const collegeConfs = () => g.get("collegeConfs") ?? [];

const updateTeam = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase")
	) {
		const t = await idb.cache.teams.get(tid);
		const latestSeasonStored = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsBySeasonTid",
			[g.get("season"), tid],
		);
		// (A game still being played live on somebody's screen isn't in the
		// record yet - see liveGameShown.ts.)
		const liveShown = await getLiveShown();
		const latestSeason =
			latestSeasonStored && liveShown
				? liveShown.teamSeason(latestSeasonStored)
				: latestSeasonStored;

		let playoffRoundsWon = latestSeason?.playoffRoundsWon ?? -1;
		if (
			school &&
			latestSeason &&
			playoffRoundsWon < 0 &&
			schoolRoundsWonText(latestSeason as any) !== ""
		) {
			// (A run in the second tournament shows as one too.)
			playoffRoundsWon = 0;
		}
		const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
		const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;
		// (A school's: its national tournament run, or the second
		// tournament's.)
		const roundsWonText = helpers.upperCaseFirstLetter(
			school
				? latestSeason
					? schoolRoundsWonText(latestSeason as any)
					: ""
				: helpers.roundsWonText({
						playoffRoundsWon,
						numPlayoffRounds,
						playoffsByConf,
					}),
		);

		return {
			tid,
			abbrev: t?.abbrev ?? "",
			region: t?.region ?? "",
			name: t?.name ?? "",
			// The conference the team is in this season, by cid.
			conf: confByCid(
				school ? collegeConfs() : g.get("confs"),
				latestSeason?.cid ?? t?.cid,
			),
			won: latestSeason?.won ?? 0,
			lost: latestSeason?.lost ?? 0,
			tied: latestSeason?.tied ?? 0,
			otl: latestSeason?.otl ?? 0,
			cash: latestSeason ? latestSeason.cash : 0,
			playoffRoundsWon,
			roundsWonText,
		};
	}
};

const updatePayroll = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (updateEvents.has("firstRun") || updateEvents.has("playerMovement")) {
		// (A school's: its roster's NIL.)
		const payroll = await team.getPayroll(tid);

		// College: the NIL budget instead of finances.
		let collegeNilBudget: number | undefined;
		let collegePrestige: number | undefined;
		let collegeCoachExp: number | undefined;
		let collegeSeat: Awaited<ReturnType<typeof getCollegeSeat>> | undefined;
		if (g.get("college") && !school && tid === g.get("userTid")) {
			const coach = g.get("collegeCoach");
			if (coach?.tid === g.get("userTid")) {
				collegeCoachExp = coach.exp;
			}
			collegeSeat = await getCollegeSeat(g.get("userTid"));
			const t = await idb.cache.teams.get(g.get("userTid"));
			collegePrestige = Math.round(t?.prestige ?? 0);
			collegeNilBudget = nilBudgetFor(
				t?.prestige ?? 30,
				g.get("collegeNilScale"),
			);
		}

		return {
			collegeCoachExp,
			collegeNilBudget,
			collegePrestige,
			collegeSeat,
			payroll, // [millions of dollars]
		};
	}
};

const updateTeams = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase")
	) {
		const stats = bySport({
			baseball: ["pts", "oppPts", "ops", "era"] as const,
			basketball: ["pts", "oppPts", "trb", "ast"] as const,
			football: [
				"ptsPerGame",
				"oppPtsPerGame",
				"pssYdsPerGame",
				"rusYdsPerGame",
			] as const,
			hockey: ["g", "oppG"] as const,
		});
		const statNames = bySport({
			baseball: ["Runs", "Allowed", "OPS", "ERA"],
			basketball: ["Points", "Allowed", "Rebounds", "Assists"],
			football: ["Points", "Allowed", "PssYds", "RusYds"],
			hockey: ["Goals", "Allowed"],
		});
		const liveShown = await getLiveShown();
		const teams = await team.getFormattedAll({
			attrs: ["tid", "region"],
			seasonAttrs: [
				...ORDER_TEAMS_SEASON_ATTRS,
				...(school ? (["confSeed"] as const) : []),
				"wonConf",
				"lostConf",
				"att",
				"revenue",
				"profit",
			],
			stats: ["pts", "oppPts", "gp", ...stats] as const,
			season: g.get("season"),
			showNoStats: true,
			liveShown,
			college: !!school,
		});
		const t = teams.find((t2) => t2.tid === tid);
		const cid = t !== undefined ? t.seasonAttrs.cid : undefined;
		let att = 0;
		let rank = 1;
		let revenue = 0;
		let profit = 0;
		let teamStats: {
			name: string;
			rank: number;
			stat: string;
			value: number;
		}[] = [];

		// (Schools: always by conference.)
		const playoffsByConf = school
			? collegeConfs().length
			: await season.getPlayoffsByConf(g.get("season"));
		const teamsRank = await orderTeams(
			teams.filter(
				(t) => playoffsByConf === false || t.seasonAttrs.cid === cid,
			),
			teams,
			{ liveShown, college: !!school },
		);

		for (const t2 of teamsRank) {
			if (playoffsByConf === false || t2.seasonAttrs.cid === cid) {
				if (t2.tid === tid) {
					teamStats = stats.map((stat, i) => {
						return {
							name: statNames[i]!,
							rank: 0,
							stat,
							value: (t2.stats as any)[stat],
						};
					});
					att = t2.seasonAttrs.att;
					revenue = t2.seasonAttrs.revenue;
					profit = t2.seasonAttrs.profit;
					break;
				} else {
					rank += 1;
				}
			}
		}

		for (const stat of stats) {
			teams.sort((a, b) => (b.stats as any)[stat] - (a.stats as any)[stat]);

			for (const [j, t] of teams.entries()) {
				if (t.tid === tid) {
					const entry = teamStats.find((teamStat) => teamStat.stat === stat);

					if (entry) {
						entry.rank = j + 1;

						if (
							stat.startsWith("opp") ||
							(__SPORT === "baseball" && stat === "era")
						) {
							entry.rank = teams.length + 1 - entry.rank;
						}
					}

					break;
				}
			}
		}

		return {
			att,
			rank,
			revenue,
			profit,
			teamStats,
		};
	}
};

const updatePlayers = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase")
	) {
		const startersStats = bySport({
			baseball: ["war", "hr", "ba", "ops", "era", "ip"],
			basketball: ["gp", "min", "pts", "trb", "ast", "per"],
			football: ["gp", "keyStats", "av"],
			hockey: ["gp", "keyStats", "ops", "dps", "ps"],
		} as const);
		const leaderStats = bySport({
			baseball: ["hr", "h", "w"],
			basketball: ["pts", "trb", "ast"],
			football: ["pssYds", "rusYds", "recYds"],
			hockey: ["g", "a", "pts"],
		} as const);
		// (A school's dashboard: the college level's, its schools' players
		// and its free agents (PLAYER.COLLEGE), their college rows; a
		// player's team his school, player.format's level.)
		const playersAll = school
			? await collegeLevelPlayers()
			: await idb.cache.players.indexGetAll("playersByTid", [
					PLAYER.FREE_AGENT,
					Infinity,
				]);
		const liveShown = await getLiveShown();
		const level = school ? "college" : "pro";

		// League leaders
		const leaderPlayers = await player.formatAll(playersAll, {
			attrs: ["pid", "firstName", "lastName", "abbrev", "tid"],
			stats: leaderStats,
			season: g.get("season"),
			showNoStats: true,
			showRookies: true,
			mergeStats: "totOnly",
			liveShown,
			level,
		});

		const leagueLeaders: {
			abbrev: string;
			firstName: string;
			lastName: string;
			pid: number;
			stat: string;
			tid: number;
			value: number;
		}[] = [];

		for (const stat of leaderStats) {
			if (leaderPlayers[0]) {
				leaderPlayers.sort(
					(a, b) =>
						(getNumericStat(b.stats[stat]) ?? 0) -
						(getNumericStat(a.stats[stat]) ?? 0),
				);
				leagueLeaders.push({
					abbrev: leaderPlayers[0].abbrev,
					firstName: leaderPlayers[0].firstName,
					lastName: leaderPlayers[0].lastName,
					pid: leaderPlayers[0].pid,
					stat,
					tid: leaderPlayers[0].tid,
					value: getNumericStat(leaderPlayers[0].stats[stat]) ?? 0,
				});
			} else {
				leagueLeaders.push({
					abbrev: helpers.getAbbrev(tid),
					firstName: "",
					lastName: "",
					pid: 0,
					stat,
					tid,
					value: 0,
				});
			}
		}

		const rosterAll = playersAll.filter((p) => p.tid === tid);
		const userPlayers = addFirstNameShort(
			await player.formatAll(rosterAll, {
				attrs: [
					"pid",
					"firstName",
					"lastName",
					"age",
					"contract",
					"draft",
					"rosterOrder",
					"injury",
					"watch",
					"jerseyNumber",
					"collegeYear0",
					"awards",
				],
				ratings: ["ovr", "pot", "dovr", "dpot", "skills", "pos"],
				stats: [...startersStats, ...leaderStats, "yearsWithTeam"],
				season: g.get("season"),
				showNoStats: true,
				showRookies: true,
				fuzz: true,
				tid,
				liveShown,
				level,
			}),
		);
		const rawByPid = new Map(rosterAll.map((p) => [p.pid, p]));
		for (const p of userPlayers) {
			p.awards = p.awards.filter(
				(award: Player["awards"][number]) => award.season === g.get("season"),
			);
			if (school) {
				// His class and his NIL (thousands), where a pro's years with
				// the team and contract go.
				const raw = rawByPid.get(p.pid);
				p.collegeYear0 = raw?.school?.year0;
				(p as typeof p & { nil?: number }).nil = raw?.school?.nil;
			}
		}

		// Team leaders
		const teamLeaders: {
			firstName: string;
			firstNameShort: string;
			lastName: string;
			pid: number;
			stat: string;
			value: number;
		}[] = [];

		for (const stat of leaderStats) {
			if (userPlayers[0]) {
				userPlayers.sort(
					(a, b) =>
						(getNumericStat(b.stats[stat]) ?? 0) -
						(getNumericStat(a.stats[stat]) ?? 0),
				);
				teamLeaders.push({
					firstName: userPlayers[0].firstName,
					firstNameShort: userPlayers[0].firstNameShort,
					lastName: userPlayers[0].lastName,
					pid: userPlayers[0].pid,
					stat,
					value: getNumericStat(userPlayers[0].stats[stat]) ?? 0,
				});
			} else {
				teamLeaders.push({
					firstName: "",
					firstNameShort: "",
					lastName: "",
					pid: 0,
					stat,
					value: 0,
				});
			}
		}

		// Roster
		// Find starters or top 5 players
		let starters;
		const numPlayersOnCourt = g.get("numPlayersOnCourt");
		if (__SPORT === "basketball") {
			userPlayers.sort((a, b) => a.rosterOrder - b.rosterOrder);
			starters = userPlayers.slice(0, Math.max(5, numPlayersOnCourt));
		} else if (__SPORT === "hockey") {
			const t = await idb.cache.teams.get(tid);
			if (t) {
				const depth = t.depth as any;
				const pids = [
					depth.F[0],
					depth.F[1],
					depth.F[2],
					depth.D[0],
					depth.D[1],
					depth.G[0],
				];
				starters = pids
					.map((pid) => userPlayers.find((p) => p.pid === pid))
					.filter((pid) => pid !== undefined);
			}
		}

		if (!starters) {
			// Football - too many starters, just show top 5. Also fallback for hockey depth chart missing
			userPlayers.sort((a, b) => b.ratings.ovr - a.ratings.ovr);
			starters = userPlayers.slice(0, 5);
		}

		return {
			leagueLeaders: addFirstNameShort(leagueLeaders),
			numPlayersOnCourt,
			teamLeaders,
			starters,
			startersStats,
		};
	}
};

// A school's tournaments this season, rows of the playoff series store as a
// pro season is (common/collegePlayoffSeries.ts), in the order its box looks
// for its latest game: the national one, the second one, its conference's.
// (Not one only projected yet: those aren't rows.)
const schoolPlayoffSeries = async (cid: number | undefined) => {
	const rows = await idb.merged.playoffSeries.getCollege(g.get("season"));
	return [
		rows.find((row) => row.college.kind === "ncaa"),
		rows.find((row) => row.college.kind === "nit"),
		rows.find(
			(row) => row.college.kind === "confTourney" && row.college.cid === cid,
		),
	];
};

// A school's round: the national tournament's by name (round 0 its opening
// round, the School Info file's names first), the others' by their
// tournament's.
const schoolSeriesTitle = (row: CollegePlayoffSeries, rnd: number) =>
	row.college.kind !== "ncaa"
		? row.college.name
		: rnd === 0
			? `${row.college.name} ${collegeRoundInProse(SCHOOL_TOURNEY_ROUNDS) ?? "opening round"}`
			: helpers.upperCaseFirstLetter(
					collegeRoundInProse(SCHOOL_TOURNEY_ROUNDS - rnd)!,
				);

// A conference tournament's matchup with its schools' conference records,
// as its page draws them (views/playoffs.ts).
const withConfRecords = async <
	S extends {
		home: PlayoffSeriesTeamAugmented;
		away?: PlayoffSeriesTeamAugmented;
	},
>(
	series: S,
	liveShown: LiveShown | undefined,
): Promise<S> => {
	const withRecord = async (team: PlayoffSeriesTeamAugmented) => {
		const stored = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsBySeasonTid",
			[g.get("season"), team.tid],
		);
		const ts = stored && liveShown ? liveShown.teamSeason(stored) : stored;
		return ts
			? { ...team, confRecord: { won: ts.wonConf, lost: ts.lostConf } }
			: team;
	};
	return {
		...series,
		home: await withRecord(series.home),
		away: series.away ? await withRecord(series.away) : undefined,
	};
};

const updatePlayoffs = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		// (College tournaments run all through the pros' phases.)
		((school || g.get("phase") >= PHASE.PLAYOFFS) &&
			updateEvents.has("gameSim")) ||
		(updateEvents.has("newPhase") &&
			(school ||
				g.get("phase") === PHASE.PLAYOFFS ||
				g.get("phase") === PHASE.PRESEASON))
	) {
		// (A school's: each of its tournaments in turn, till one has it.)
		const rowsStored: (PlayoffSeries | CollegePlayoffSeries | undefined)[] =
			school
				? await schoolPlayoffSeries(
						(
							await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
								g.get("season"),
								tid,
							])
						)?.cid ?? school.cid,
					)
				: [await idb.merged.playoffSeries.get(g.get("season"))];
		// (As it stood before a game still being played live.)
		const liveShown = await getLiveShown();
		// (A school's brackets: the schools' rows read once for them all.)
		const augmentTeam =
			school && rowsStored.some((row) => row !== undefined)
				? await getAugmentTeam(g.get("season"), true)
				: undefined;
		let foundSeries;
		let seriesTitle = "";
		let seriesPage: string | undefined;
		let showPlayoffSeries = false;
		let numGamesToWinSeries = 4;

		for (const playoffSeriesStored of rowsStored) {
			const playoffSeries =
				playoffSeriesStored && liveShown
					? liveShown.playoffSeries(playoffSeriesStored)
					: playoffSeriesStored;

			if (playoffSeries !== undefined && playoffSeries.series.length > 0) {
				const series = await augmentSeries(
					playoffSeries.series,
					g.get("season"),
					augmentTeam,
				);

				// Find the latest playoff series with the user's team in it

				let found = false;

				const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
				const numPlayoffRounds = g.get(
					"numGamesPlayoffSeries",
					"current",
				).length;

				// This is needed since currentRound is -1 for a play-in
				const lastRound =
					playoffSeries.currentRound >= 0 ? playoffSeries.currentRound : 0;

				for (let rnd = lastRound; rnd >= 0; rnd--) {
					const roundSeries = series[rnd];
					if (roundSeries) {
						for (const [i, { away, home }] of roundSeries.entries()) {
							if (
								home.tid === tid ||
								(away && away.tid === tid && !away.pendingPlayIn)
							) {
								foundSeries = roundSeries[i];
								found = true;
								showPlayoffSeries = true;

								if (isCollegePlayoffRow(playoffSeries)) {
									// (A college tournament's games are one each.)
									const row = playoffSeries as CollegePlayoffSeries;
									seriesTitle = schoolSeriesTitle(row, rnd);
									seriesPage = collegeTourneyPageOfRow(row);
									numGamesToWinSeries = 1;
									if (row.college.kind === "confTourney") {
										foundSeries = await withConfRecords(
											roundSeries[i]!,
											liveShown,
										);
									}
								} else {
									seriesTitle = helpers.upperCaseFirstLetter(
										helpers.playoffRoundName(
											rnd,
											numPlayoffRounds,
											playoffsByConf,
										),
									);
									numGamesToWinSeries = helpers.numGamesToWinRound(rnd);
								}
								break;
							}
						}

						if (found) {
							break;
						}
					}
				}

				if (!found && playoffSeries.playIns) {
					const playIns = await augmentPlayIns(playoffSeries.playIns);
					for (const playIn of playIns) {
						for (let i = playIn.length - 1; i >= 0; i--) {
							const { away, home } = playIn[i]!;
							if (home.tid === tid || away.tid === tid) {
								foundSeries = playIn[i];
								found = true;
								showPlayoffSeries = true;

								seriesTitle = "Play-in tournament";

								numGamesToWinSeries = helpers.numGamesToWinRound(-1);
								break;
							}
						}

						if (found) {
							break;
						}
					}
				}
			}

			if (showPlayoffSeries) {
				break;
			}
		}

		return {
			numGamesToWinSeries,
			series: foundSeries,
			seriesTitle,
			seriesPage,
			showPlayoffSeries,
		};
	}
};

const updateStandings = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (updateEvents.has("firstRun") || updateEvents.has("gameSim")) {
		const liveShown = await getLiveShown();
		const teams = await team.getFormattedAll({
			attrs: ["tid", "region"],
			seasonAttrs: [
				...ORDER_TEAMS_SEASON_ATTRS,
				...(school ? (["confSeed"] as const) : []),
				"wonConf",
				"lostConf",
				"abbrev",
				"region",
				"clinchedPlayoffs",
				"imgURL",
				"imgURLSmall",
			],
			stats: ORDER_TEAMS_STATS,
			season: g.get("season"),
			showNoStats: true,
			liveShown,
			college: !!school,
		});

		// The clinch marks as they stood going in too.
		const marks = school
			? undefined
			: await getClinchedPlayoffsBeforeLive(
					teams,
					(await getLiveGate()).games.values(),
				);
		if (marks) {
			for (const [i, t] of teams.entries()) {
				t.seasonAttrs.clinchedPlayoffs = marks[i];
			}
		}

		// Find user's conference
		const userTid = tid;
		const cid = teams.find((t) => t.tid === userTid)?.seasonAttrs.cid;

		// (Schools: their conference, always.)
		const playoffsByConf = school
			? collegeConfs().length
			: await season.getPlayoffsByConf(g.get("season"));

		const pointsFormula = school ? "" : g.get("pointsFormula", "current");
		const usePts = pointsFormula !== "";

		let confOrAllTeams = (
			await orderTeams(
				teams.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid),
				teams,
				{ liveShown, college: !!school },
			)
		).map((t) => ({
			...t,
			rank: 0,
			gb: 0,
		}));

		// (Schools: games back in conference play.)
		const record = (t: (typeof teams)[number]) =>
			school ? confRecord(t.seasonAttrs) : t.seasonAttrs;
		const gb = helpers.gbFromBest(
			confOrAllTeams
				.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid)
				.map(record),
		);
		let rank = 1;
		for (const t of confOrAllTeams) {
			if (!playoffsByConf || t.seasonAttrs.cid === cid) {
				t.rank = rank;
				if (!usePts) {
					t.gb = gb(record(t));
				}

				rank += 1;
			}
		}

		// Keep only up to 16 teams or else it looks ugly, and always keep the selected team
		const NUM_TEAMS_TO_SHOW = 16;
		let seenUserTid = false;
		confOrAllTeams = confOrAllTeams.filter((t) => {
			if (t.tid === userTid) {
				seenUserTid = true;
				return true;
			}

			if (seenUserTid) {
				return t.rank <= NUM_TEAMS_TO_SHOW;
			} else {
				return t.rank < NUM_TEAMS_TO_SHOW;
			}
		});

		// (No playoff seeds in a school's conference.)
		const { maxPlayoffSeed, maxPlayoffSeedNoPlayIn } = school
			? { maxPlayoffSeed: 0, maxPlayoffSeedNoPlayIn: 0 }
			: await getMaxPlayoffSeed(g.get("season"), playoffsByConf);

		return {
			confOrAllTeams,
			maxPlayoffSeed,
			maxPlayoffSeedNoPlayIn,
			playoffsByConf,
			pointsFormula,
			usePts,
		};
	}
};

const updateNewsFeed = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase")
	) {
		const NUM_EVENTS = 8;

		// Load all events from this season, and last season too if more are needed
		// (none giving away a game still being played live).
		// (A school's: the college headlines.)
		const college = !!school;
		const liveShown = await getLiveShown();
		const eventsStored = await idb.merged.events.getAll({
			season: g.get("season"),
		});
		const eventsAll = liveShown ? liveShown.events(eventsStored) : eventsStored;
		eventsAll.reverse();

		const events = await processEvents(eventsAll, {
			college,
			limit: NUM_EVENTS,
			userTid: tid,
		});
		if (events.length < NUM_EVENTS) {
			const eventsAll2 = await idb.merged.events.getAll({
				season: g.get("season") - 1,
			});
			eventsAll2.reverse();
			const events2 = await processEvents(eventsAll2, {
				college,
				limit: NUM_EVENTS - events.length,
				userTid: tid,
			});
			events.push(...events2);
		}

		const proTeams = async () =>
			(
				await team.getFormattedAll({
					seasonAttrs: [
						"abbrev",
						"colors",
						"jersey",
						"imgURL",
						"imgURLSmall",
						"name",
						"region",
					],
					season: g.get("season"),
					addDummySeason: true,
				})
			).map((t) => t.seasonAttrs);
		// (The schools by tid, as the teams' array.)
		const teams = college
			? ((await schoolTeams()) as unknown as Awaited<
					ReturnType<typeof proTeams>
				>)
			: await proTeams();

		// The newest night this season with a Nightly Recap: it leads the
		// headlines.
		const recapNight =
			__SPORT === "basketball" && !college
				? (await recapNights()).find(
						(night) => night.season === g.get("season"),
					)
				: undefined;

		const gate = await getLiveGate();
		const games = (await idb.cache.games.getAll()).filter(
			(game) => !gate.hidden.has(game.gid),
		);

		return {
			events,
			// (After that the page asks for them itself, every couple of
			// seconds at most: a long sim waits on this view each day.)
			...(updateEvents.has("firstRun")
				? { headlines: await latestHeadlines({ college, userTid: tid }) }
				: {}),
			// (Something of the league's, new each day and at every move.)
			newsAt: [
				g.get("season"),
				g.get("phase"),
				games.length,
				...events.map((event) => event.eid),
			].join("|"),
			teams,
			recapNight,
		};
	}
};

// The league feed, when the league has it on: the latest posts about the
// user's team, so the dashboard reads like the morning after rather than a
// spreadsheet. Best-effort - a feed that cannot be built is left off the page.
const updateSocial = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("gameAttributes")
	) {
		if (!g.get("socialFeed") || school) {
			return { social: undefined };
		}
		try {
			const social = await feedAbout({
				season: g.get("season"),
				tid,
				limit: 5,
				daysBack: 3,
			});
			return { social };
		} catch (error) {
			console.error("leagueDashboard: feed failed", error);
			return { social: undefined };
		}
	}
};

// What the athletic director asks of this school's coach this season, and how
// safe his job is (athleticDirector.ts): his own school only, while an
// athletic director judges him (carousel.ts).
const updateCoachJob = async (
	{ updateEvents }: ViewArgs,
	{ own, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("gameAttributes")
	) {
		if (!own || !school || school.sid !== carouselSid()) {
			return { coachJob: undefined };
		}
		return {
			coachJob: {
				goals: await adGoals(school.sid),
				security: await jobSecurity(school.sid),
			},
		};
	}
};

// The college level's dashboard (/dashboard/college, collegeDashboard.ts):
// the school this device's user coaches, or coaching none, follows. A
// college-only league (New League's college page: no pro team, spectator
// mode) opens on it.
const processInputs = (params: RouteParams<"leagueDashboard">) => {
	const team = params.team;
	const sid = shownSchoolSid();
	const collegeOnly = g.get("collegeLevel") && g.getRaw("spectator");
	// (/dashboard/pro: the pro side's, a college-only league's too.)
	if (team === "college" || (collegeOnly && team === undefined)) {
		if (!g.get("collegeLevel")) {
			return { redirectUrl: helpers.leagueUrl([]) };
		}
		if (sid === undefined) {
			// No school yet: pick one to follow (Alex 12-06).
			return { redirectUrl: helpers.leagueUrl(["new_team", "college"]) };
		}
		return { collegeSid: sid, tid: schoolTid(sid) };
	}
	if (team === undefined || team === "pro") {
		return {
			collegeSid: undefined as number | undefined,
			tid: g.get("userTid"),
		};
	}

	// Any team's dashboard (/dashboard/<team>), or any school's.
	const tid = validateTeam(team, [], !!g.get("collegeLevel"));
	if (isSchoolTid(tid)) {
		return { collegeSid: sidOfTid(tid), tid };
	}
	return { collegeSid: undefined as number | undefined, tid };
};

const load = async (args: ViewArgs, dash: Dash) => {
	// Woo TypeScript, gotta break this up into 3 parts or it just says fuck it and calls it any
	const part1 = Object.assign(
		{},
		await updateInbox(args, dash),
		await updateTeam(args, dash),
		await updatePayroll(args, dash),
	);
	const part2 = Object.assign(
		{},
		await updateTeams(args, dash),
		await updateNewsFeed(args, dash),
	);
	const part3 = Object.assign(
		{},
		await updatePlayers(args, dash),
		await updatePlayoffs(args, dash),
		await updateStandings(args, dash),
	);
	// A fourth source is where Object.assign's typed overloads run out and
	// the whole view becomes any, which is why it is its own part.
	const part4 = Object.assign(
		{},
		await updateSocial(args, dash),
		await updateCoachJob(args, dash),
	);
	// The new interface's home, on top of the dashboard (not a school's:
	// the classic dashboard draws it).
	const part5 = Object.assign(
		{},
		dash.school || !dash.own
			? Object.assign(
					{},
					schoolHub(args),
					await updateSchoolCalendar(args, dash),
				)
			: await updateHub(args),
	);

	return Object.assign(
		Object.assign({}, part1, part2, part3),
		Object.assign({}, part4, part5),
		{
			college: !!dash.school,
			own: dash.own,
			collegeDash: dash.school
				? {
						tid: dash.tid,
						urlPart: schoolUrlPart(dash.school),
						// (Its conference: the standings link opens it.)
						cid: dash.school.cid,
						nilBudget: nilBudgetOf(dash.school),
					}
				: undefined,
		},
	);
};

// A school's month calendar, where the team's is (leagueDashboardHub.ts):
// on a league with dates, while its level's season has games to play. (Another
// team's dashboard, not the user's: its month too.)
const updateSchoolCalendar = async (
	{ updateEvents }: ViewArgs,
	{ tid, school }: Dash,
) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("liveGames")
	) {
		const gamesToPlay =
			(school
				? await idb.cache.collegeSchedule()
				: await idb.cache.schedule.getAll()
			).length > 0;
		return {
			calendar: gamesToPlay
				? await getCalendarIfDated(g.get("season"), tid)
				: undefined,
		};
	}
};

// The new interface's home's fields, which a school's dashboard doesn't
// show.
const schoolHub = ({ updateEvents }: ViewArgs) =>
	updateEvents.has("firstRun")
		? ({
				numRoster: 0,
				maxRosterSize: 0,
				minRosterSize: 0,
				hubMessages: [],
				teamNews: [],
				upcoming: [],
				played: [],
				keyDates: [],
				nextDay: undefined,
				nextDate: undefined,
				latestScores: [],
			} as unknown as NonNullable<Awaited<ReturnType<typeof updateHub>>>)
		: undefined;

export default defineView({
	id: "leagueDashboard",
	processInputs,
	load: async (args) => {
		const { inputs, prevInputs } = args;
		// Pro and college share the page: switching between them is a first
		// run of the other.
		const switched =
			prevInputs !== undefined &&
			(prevInputs.collegeSid !== inputs.collegeSid ||
				prevInputs.tid !== inputs.tid);
		const updateEvents = switched
			? new Set([...args.updateEvents, "firstRun" as const])
			: args.updateEvents;
		const viewArgs = { ...args, updateEvents } as unknown as ViewArgs;
		if (inputs.collegeSid !== undefined) {
			const school = await idb.cache.schools.get(inputs.collegeSid);
			if (school) {
				return load(viewArgs, {
					tid: schoolTid(school.sid),
					school,
					own: school.sid === shownSchoolSid(),
				});
			}
		}
		const tid = isSchoolTid(inputs.tid) ? g.get("userTid") : inputs.tid;
		return load(viewArgs, { tid, own: tid === g.get("userTid") });
	},
});
