import { confByCid } from "../../common/confs.ts";
import { collegeSeat as getCollegeSeat } from "../core/college/coach.ts";
import { collegeNilBudget as nilBudgetFor } from "../../common/college.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { player, season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { feedAbout } from "../util/socialFeed.ts";
import { g, helpers } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeDashboard } from "./collegeDashboard.ts";
import { processEvents } from "./news.ts";
import { recapNights } from "../util/nightlyRecap.ts";
import { updateHub } from "./leagueDashboardHub.ts";
import { getMaxPlayoffSeed } from "./standings.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../util/orderTeams.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { getClinchedPlayoffsBeforeLive } from "../core/team/updateClinchedPlayoffs.ts";
import { getNumericStat } from "../../common/statValue.ts";

const updateInbox = async ({ updateEvents }: ViewArgs) => {
	if (updateEvents.has("firstRun") || updateEvents.has("newPhase")) {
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

const updateTeam = async ({ updateEvents }: ViewArgs) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase")
	) {
		const t = await idb.cache.teams.get(g.get("userTid"));
		const latestSeasonStored = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsBySeasonTid",
			[g.get("season"), g.get("userTid")],
		);
		// (A game still being played live on somebody's screen isn't in the
		// record yet - see liveGameShown.ts.)
		const liveShown = await getLiveShown();
		const latestSeason =
			latestSeasonStored && liveShown
				? liveShown.teamSeason(latestSeasonStored)
				: latestSeasonStored;

		const playoffRoundsWon = latestSeason?.playoffRoundsWon ?? -1;
		const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
		const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;
		const roundsWonText = helpers.upperCaseFirstLetter(
			helpers.roundsWonText({
				playoffRoundsWon,
				numPlayoffRounds,
				playoffsByConf,
			}),
		);

		return {
			region: t?.region ?? "",
			name: t?.name ?? "",
			// The conference the team is in this season, by cid.
			conf: confByCid(g.get("confs"), latestSeason?.cid ?? t?.cid),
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

const updatePayroll = async ({ updateEvents }: ViewArgs) => {
	if (updateEvents.has("firstRun") || updateEvents.has("playerMovement")) {
		const payroll = await team.getPayroll(g.get("userTid"));

		// College: the NIL budget instead of finances.
		let collegeNilBudget: number | undefined;
		let collegePrestige: number | undefined;
		let collegeCoachExp: number | undefined;
		let collegeSeat: Awaited<ReturnType<typeof getCollegeSeat>> | undefined;
		if (g.get("college")) {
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

const updateTeams = async ({ updateEvents }: ViewArgs) => {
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
			attrs: ["tid"],
			seasonAttrs: [...ORDER_TEAMS_SEASON_ATTRS, "att", "revenue", "profit"],
			stats: ["pts", "oppPts", "gp", ...stats] as const,
			season: g.get("season"),
			showNoStats: true,
			liveShown,
		});
		const t = teams.find((t2) => t2.tid === g.get("userTid"));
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

		const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
		const teamsRank = await orderTeams(
			teams.filter(
				(t) => playoffsByConf === false || t.seasonAttrs.cid === cid,
			),
			teams,
			{ liveShown },
		);

		for (const t2 of teamsRank) {
			if (playoffsByConf === false || t2.seasonAttrs.cid === cid) {
				if (t2.tid === g.get("userTid")) {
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
				if (t.tid === g.get("userTid")) {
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

const updatePlayers = async ({ updateEvents }: ViewArgs) => {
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
		const playersAll = await idb.cache.players.indexGetAll("playersByTid", [
			PLAYER.FREE_AGENT,
			Infinity,
		]);
		const liveShown = await getLiveShown();

		// League leaders
		const leaderPlayers = await player.formatAll(playersAll, {
			attrs: ["pid", "firstName", "lastName", "abbrev", "tid"],
			stats: leaderStats,
			season: g.get("season"),
			showNoStats: true,
			showRookies: true,
			mergeStats: "totOnly",
			liveShown,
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
					abbrev: g.get("teamInfoCache")[g.get("userTid")]!.abbrev,
					firstName: "",
					lastName: "",
					pid: 0,
					stat,
					tid: g.get("userTid"),
					value: 0,
				});
			}
		}

		const userPlayers = addFirstNameShort(
			await player.formatAll(
				playersAll.filter((p) => p.tid === g.get("userTid")),
				{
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
					tid: g.get("userTid"),
					liveShown,
				},
			),
		);
		for (const p of userPlayers) {
			p.awards = p.awards.filter(
				(award: Player["awards"][number]) => award.season === g.get("season"),
			);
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
			const t = await idb.cache.teams.get(g.get("userTid"));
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

const updatePlayoffs = async ({ updateEvents }: ViewArgs) => {
	if (
		updateEvents.has("firstRun") ||
		(g.get("phase") >= PHASE.PLAYOFFS && updateEvents.has("gameSim")) ||
		(updateEvents.has("newPhase") &&
			(g.get("phase") === PHASE.PLAYOFFS || g.get("phase") === PHASE.PRESEASON))
	) {
		const playoffSeriesStored = await idb.merged.playoffSeries.get(
			g.get("season"),
		);
		// (As it stood before a game still being played live.)
		const liveShown = await getLiveShown();
		const playoffSeries =
			playoffSeriesStored && liveShown
				? {
						...playoffSeriesStored,
						series: liveShown.series(playoffSeriesStored.series),
					}
				: playoffSeriesStored;
		let foundSeries;
		let seriesTitle = "";
		let showPlayoffSeries = false;
		let numGamesToWinSeries = 4;

		if (playoffSeries !== undefined && playoffSeries.series.length > 0) {
			const series = await helpers.augmentSeries(playoffSeries.series);

			// Find the latest playoff series with the user's team in it

			let found = false;

			const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
			const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;

			// This is needed since currentRound is -1 for a play-in
			const lastRound =
				playoffSeries.currentRound >= 0 ? playoffSeries.currentRound : 0;

			for (let rnd = lastRound; rnd >= 0; rnd--) {
				const roundSeries = series[rnd];
				if (roundSeries) {
					for (const [i, { away, home }] of roundSeries.entries()) {
						if (
							home.tid === g.get("userTid") ||
							(away && away.tid === g.get("userTid") && !away.pendingPlayIn)
						) {
							foundSeries = roundSeries[i];
							found = true;
							showPlayoffSeries = true;

							seriesTitle = helpers.upperCaseFirstLetter(
								helpers.playoffRoundName(rnd, numPlayoffRounds, playoffsByConf),
							);
							numGamesToWinSeries = helpers.numGamesToWinRound(rnd);
							break;
						}
					}

					if (found) {
						break;
					}
				}
			}

			if (!found && playoffSeries.playIns) {
				const playIns = await helpers.augmentPlayIns(playoffSeries.playIns);
				for (const playIn of playIns) {
					for (let i = playIn.length - 1; i >= 0; i--) {
						const { away, home } = playIn[i]!;
						if (
							home.tid === g.get("userTid") ||
							away.tid === g.get("userTid")
						) {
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

		return {
			numGamesToWinSeries,
			series: foundSeries,
			seriesTitle,
			showPlayoffSeries,
		};
	}
};

const updateStandings = async ({ updateEvents }: ViewArgs) => {
	if (updateEvents.has("firstRun") || updateEvents.has("gameSim")) {
		const liveShown = await getLiveShown();
		const teams = await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs: [
				...ORDER_TEAMS_SEASON_ATTRS,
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
		});

		// The clinch marks as they stood going in too.
		const marks = await getClinchedPlayoffsBeforeLive(
			teams,
			(await getLiveGate()).games.values(),
		);
		if (marks) {
			for (const [i, t] of teams.entries()) {
				t.seasonAttrs.clinchedPlayoffs = marks[i];
			}
		}

		// Find user's conference
		const userTid = g.get("userTid");
		const cid = teams.find((t) => t.tid === userTid)?.seasonAttrs.cid;

		const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));

		let confOrAllTeams = (
			await orderTeams(
				teams.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid),
				teams,
				{ liveShown },
			)
		).map((t) => ({
			...t,
			rank: 0,
			gb: 0,
		}));

		const pointsFormula = g.get("pointsFormula", "current");
		const usePts = pointsFormula !== "";

		const gb = helpers.gbFromBest(
			confOrAllTeams
				.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid)
				.map((t) => t.seasonAttrs),
		);
		let rank = 1;
		for (const t of confOrAllTeams) {
			if (!playoffsByConf || t.seasonAttrs.cid === cid) {
				t.rank = rank;
				if (!usePts) {
					t.gb = gb(t.seasonAttrs);
				}

				rank += 1;
			}
		}

		// Keep only up to 16 teams or else it looks ugly, and always keep userTid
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

		const { maxPlayoffSeed, maxPlayoffSeedNoPlayIn } = await getMaxPlayoffSeed(
			g.get("season"),
			playoffsByConf,
		);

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

const updateNewsFeed = async ({ updateEvents }: ViewArgs) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase")
	) {
		const NUM_EVENTS = 8;

		// Load all events from this season, and last season too if more are needed
		// (none giving away a game still being played live).
		const liveShown = await getLiveShown();
		const eventsStored = await idb.merged.events.getAll({
			season: g.get("season"),
		});
		const eventsAll = liveShown ? liveShown.events(eventsStored) : eventsStored;
		eventsAll.reverse();

		const events = await processEvents(eventsAll, {
			limit: NUM_EVENTS,
		});
		if (events.length < NUM_EVENTS) {
			const eventsAll2 = await idb.merged.events.getAll({
				season: g.get("season") - 1,
			});
			eventsAll2.reverse();
			const events2 = await processEvents(eventsAll2, {
				limit: NUM_EVENTS - events.length,
			});
			events.push(...events2);
		}

		const teams = (
			await team.getFormattedAll({
				seasonAttrs: [
					"abbrev",
					"colors",
					"jersey",
					"imgURL",
					"imgURLSmall",
					"region",
				],
				season: g.get("season"),
				addDummySeason: true,
			})
		).map((t) => t.seasonAttrs);

		// The newest night this season with a Nightly Recap: it leads the
		// headlines.
		const recapNight =
			__SPORT === "basketball"
				? (await recapNights()).find(
						(night) => night.season === g.get("season"),
					)
				: undefined;

		return {
			events,
			teams,
			recapNight,
		};
	}
};

// The league feed, when the league has it on: the latest posts about the
// user's team, so the dashboard reads like the morning after rather than a
// spreadsheet. Best-effort - a feed that cannot be built is left off the page.
const updateSocial = async ({ updateEvents }: ViewArgs) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("gameAttributes")
	) {
		if (!g.get("socialFeed")) {
			return { social: undefined };
		}
		try {
			const social = await feedAbout({
				season: g.get("season"),
				tid: g.get("userTid"),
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

// The college level's dashboard (/dashboard/college, collegeDashboard.ts):
// the school this device's user coaches. A college-only league (New League's
// college page: no pro team, spectator mode) opens on it.
const processInputs = (params: RouteParams<"leagueDashboard">) => {
	const sid = g.get("userSid");
	const collegeOnly =
		g.get("collegeLevel") && g.get("spectator") && sid !== undefined;
	if (params.type === "college" || collegeOnly) {
		if (!g.get("collegeLevel")) {
			return { redirectUrl: helpers.leagueUrl([]) };
		}
		if (sid === undefined || !g.get("schoolInfoCache")[sid]) {
			// No school of his own: the college standings.
			return {
				redirectUrl: helpers.leagueUrl([
					"standings",
					g.get("season"),
					"college",
				]),
			};
		}
		return { collegeSid: sid };
	}
	return { collegeSid: undefined as number | undefined };
};

const loadPro = async (args: ViewArgs) => {
	// Woo TypeScript, gotta break this up into 3 parts or it just says fuck it and calls it any
	const part1 = Object.assign(
		{},
		await updateInbox(args),
		await updateTeam(args),
		await updatePayroll(args),
	);
	const part2 = Object.assign(
		{},
		await updateTeams(args),
		await updateNewsFeed(args),
	);
	const part3 = Object.assign(
		{},
		await updatePlayers(args),
		await updatePlayoffs(args),
		await updateStandings(args),
	);
	// A fourth source is where Object.assign's typed overloads run out and
	// the whole view becomes any, which is why it is its own part.
	const part4 = Object.assign({}, await updateSocial(args));
	// The new interface's home, on top of the dashboard.
	const part5 = Object.assign({}, await updateHub(args));

	return Object.assign(
		Object.assign({}, part1, part2, part3),
		Object.assign({}, part4, part5),
		// (Shown on the pro side, after the college one.)
		{ college: false as boolean, collegeDash: undefined },
	);
};

type CollegeDash = Awaited<ReturnType<typeof collegeDashboard>>["collegeDash"];

export default defineView({
	id: "leagueDashboard",
	processInputs,
	load: async (
		args,
	): Promise<
		Omit<Awaited<ReturnType<typeof loadPro>>, "collegeDash"> & {
			collegeDash: CollegeDash | undefined;
		}
	> => {
		const { inputs, prevInputs } = args;
		// Pro and college share the page: switching between them is a first
		// run of the other.
		const switched =
			prevInputs !== undefined && prevInputs.collegeSid !== inputs.collegeSid;
		const updateEvents = switched
			? new Set([...args.updateEvents, "firstRun" as const])
			: args.updateEvents;
		const viewArgs = { ...args, updateEvents } as unknown as ViewArgs;
		if (inputs.collegeSid !== undefined) {
			if (
				updateEvents.has("firstRun") ||
				updateEvents.has("gameSim") ||
				updateEvents.has("playerMovement") ||
				updateEvents.has("newPhase")
			) {
				const college = await collegeDashboard(inputs.collegeSid);
				return {
					...college,
					// (Only what the dashboard's standings box shows of each.)
					confOrAllTeams: college.confOrAllTeams as unknown as Awaited<
						ReturnType<typeof loadPro>
					>["confOrAllTeams"],
					// The new interface's home's, which it doesn't show.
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
				};
			}
			return {} as any;
		}
		return loadPro(viewArgs);
	},
});
