import { coarseRatingsAt, coarseRules } from "../util/proCollege.ts";
import { confByCid } from "../../common/confs.ts";
import { PHASE, PLAYER, POSITIONS } from "../../common/constants.ts";
import { finances, player, season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import {
	playThroughCalendar,
	playThroughDaysTonight,
} from "../core/game/classicDays.ts";
import { g, helpers } from "../util/index.ts";
import type { Player, TeamSeasonAttr } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { canReleasePlayers } from "../../common/transactionPhases.ts";
import { addMood } from "./freeAgents.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "../core/game/loadTeams.ts";
import { nextGameCalls } from "../core/game/nextGamePlayThrough.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	confRecord,
	orderTeams,
} from "../util/orderTeams.ts";
import {
	atAnyLevel,
	coarsenPlayerForDisplay,
} from "../../common/coarsenRating.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import { feedAbout } from "../util/socialFeed.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import { validateSeasonType } from "../util/processInputs.ts";
import { posValue } from "../core/player/pos.basketball.ts";
import { getMoreTeamInfo } from "./rosterMoreInfo.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { getPhaseShown } from "../util/liveGameGate.ts";
import type { LiveShown } from "../../common/types.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import type { School } from "../../common/collegeTypes.ts";
import { getSchoolSeason } from "../core/collegeLevel/read.ts";
import { rankedEfficiency } from "../core/collegeLevel/efficiency.ts";
import { ROSTER_MAX } from "../core/collegeLevel/recruiting.ts";
import { rosterStayOdds } from "../core/collegeLevel/stay.ts";
import { rosterOf, userSchool } from "../util/rosterOf.ts";
import {
	schoolRoundsWonPage,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";

const processInputs = (params: RouteParams<"roster">) => {
	// Fix broken links
	if (params.team === "FA" || params.team === "FA_-1") {
		// https://stackoverflow.com/a/59923262/786644
		const returnValue = {
			redirectUrl: helpers.leagueUrl(["free_agents"]),
		};
		return returnValue;
	}

	const season = validateSeason(params.season);

	if (params.team === "DP" || params.team === "DP_-2") {
		let redirectUrl;
		const draftAlreadyHappened =
			season < g.get("season") ||
			(season === g.get("season") && g.get("phase") > PHASE.DRAFT);
		if (draftAlreadyHappened) {
			redirectUrl = helpers.leagueUrl(["draft_history", season]);
		} else {
			redirectUrl = helpers.leagueUrl(["draft_scouting"]);
		}

		// https://stackoverflow.com/a/59923262/786644
		const returnValue = {
			redirectUrl,
		};
		return returnValue;
	}

	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	return { playoffs: validateSeasonType(params.playoffs), season, tid };
};

const sortByPos = (p: {
	ratings: {
		ovr: number;
		pos: string;
	};
}) => {
	const ind = POSITIONS.indexOf(p.ratings.pos);
	return (POSITIONS.length - ind) * 1000 + p.ratings.ovr;
};

// For the depth chart: where each player's ratings that season put him,
// point guard to center.
const addPosValues = (
	players: any[],
	playersAll: Player[],
	season: number,
	liveShown: LiveShown | undefined,
) => {
	const byPid = new Map(playersAll.map((p) => [p.pid, p]));
	for (const p of players) {
		// (Without what an injury in a game still being played live took.)
		const stored = byPid.get(p.pid);
		const ratings = (stored && liveShown ? liveShown.player(stored) : stored)
			?.ratings;
		const row =
			ratings?.findLast((r) => r.season === season) ?? ratings?.at(-1);
		p.posValue = row ? posValue(row as any) : 2;
	}
};

// How a college player got to his school, the page's Acquired column (the
// college level keeps no transactions).
const schoolAcquiredText = (p: Player, schools: Map<number, School>) => {
	const ps = p.school!;
	const from = ps.from?.at(-1);
	if (from !== undefined) {
		const s = schools.get(from);
		return `Transferred from ${s ? `${s.region} ${s.name}` : "another school"} in ${ps.joined ?? ps.year0}`;
	}
	if (ps.recruited) {
		return `Signed out of high school in ${ps.year0}${ps.stars ? ` (${ps.stars}★)` : ""}`;
	}
	return `Joined in ${ps.year0}`;
};

// (A school, the college level: its place in its conference, by conference
// record as the standings page has it, which is its tournament seed.)
const getStandingsInfo = async (
	info: { season: number; tid: number },
	liveShown: LiveShown | undefined,
	college: boolean,
) => {
	const teams = await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: [
			...ORDER_TEAMS_SEASON_ATTRS,
			...(college ? (["confSeed"] as const) : []),
		],
		stats: ORDER_TEAMS_STATS,
		season: info.season,
		showNoStats: true,
		liveShown,
		college,
	});

	const cid = teams.find((t) => t.tid === info.tid)?.seasonAttrs.cid;

	const playoffsByConf = college
		? true
		: await season.getPlayoffsByConf(info.season);

	const confOrAllTeams = await orderTeams(
		teams.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid),
		teams,
		college ? { college, season: info.season, liveShown } : { liveShown },
	);

	const pointsFormula = college ? "" : g.get("pointsFormula", info.season);
	const usePts = pointsFormula !== "";
	// (Schools: games back in conference play.)
	const record = (t: (typeof teams)[number]) =>
		college ? confRecord(t.seasonAttrs) : t.seasonAttrs;

	const firstPlaceTeam = confOrAllTeams[0];

	if (firstPlaceTeam) {
		let rank = 1;
		for (const t of confOrAllTeams) {
			if (!playoffsByConf || t.seasonAttrs.cid === cid) {
				if (t.tid === info.tid) {
					let gb;
					if (usePts) {
						// This team is in first place, so show how far ahead they are;
						// otherwise points back from first place
						const other =
							t.tid === firstPlaceTeam.tid ? confOrAllTeams[1] : firstPlaceTeam;
						gb = other ? other.seasonAttrs.pts - t.seasonAttrs.pts : 0;
					} else {
						// Games back as the standings show them: from the best won-lost
						// difference among the other teams, which is not always first
						// place. Negative when this team has the best difference: then
						// it's how far ahead of the next best it is.
						let best: { won: number; lost: number } | undefined;
						for (const t2 of confOrAllTeams) {
							if (
								t2.tid !== t.tid &&
								(!playoffsByConf || t2.seasonAttrs.cid === cid) &&
								(!best ||
									record(t2).won - record(t2).lost > best.won - best.lost)
							) {
								best = record(t2);
							}
						}
						gb = best ? helpers.gb(best, record(t)) : 0;
					}

					return {
						gb,
						playoffsByConf,
						rank,
						usePts,
					};
				}

				rank += 1;
			}
		}
	}

	return {
		gb: 0,
		playoffsByConf,
		rank: undefined,
		usePts,
	};
};

export default defineView({
	id: "roster",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameAttributes") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("team") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("newPhase"))) ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.PRESEASON) ||
			inputs.tid !== prevInputs?.tid ||
			inputs.playoffs !== prevInputs?.playoffs ||
			inputs.season !== prevInputs?.season
		) {
			// A school (the college level): the same page, its players those at
			// the school, its payroll their NIL, its coach (when it's this
			// user's school) setting the lineup. No trades, releases or moods.
			const school = isSchoolTid(inputs.tid);
			const schools = school
				? new Map((await idb.cache.schools.getAll()).map((s) => [s.sid, s]))
				: undefined;
			const schoolRow = schools?.get(sidOfTid(inputs.tid));
			if (school && !schoolRow) {
				return { errorMessage: "Invalid team ID." } as never;
			}
			const current = inputs.season === g.get("season");
			const coachedSchool = school ? await userSchool(inputs.tid) : undefined;

			// A game still being played live on somebody's screen isn't in the
			// record, stats or injuries shown yet.
			const liveShown = await getLiveShown();
			// (The phase as shown - see util/liveGameGate.ts.)
			const phaseShown = await getPhaseShown();

			const stats = bySport({
				baseball: ["gp", "keyStats", "war"],
				basketball: ["gp", "min", "pts", "trb", "ast", "per"],
				football: ["gp", "keyStats", "av"],
				hockey: ["gp", "amin", "keyStats", "ops", "dps", "ps"],
			} as const);

			const editable = school
				? current && coachedSchool !== undefined
				: inputs.season === g.get("season") &&
					inputs.tid === g.get("userTid") &&
					!g.get("spectator") &&
					__SPORT === "basketball";

			const showRelease =
				!school &&
				inputs.season === g.get("season") &&
				inputs.tid === g.get("userTid") &&
				!g.get("spectator");

			const seasonAttrs: TeamSeasonAttr[] = [
				"cid",
				"profit",
				"won",
				"lost",
				"tied",
				"otl",
				"playoffRoundsWon",
				"imgURL",
				"region",
				"name",
				"avgAge",
				"note",
				// (A school's conference record, beside its record.)
				...(school ? (["wonConf", "lostConf"] as const) : []),
			];
			const t = await team.getFormatted({
				season: inputs.season,
				tid: inputs.tid,
				attrs: [
					"tid",
					"region",
					"name",
					"keepRosterSorted",
					"playThroughInjuries",
					"playThroughInjuryDays",
					"restInGarbageTime",
					"playThroughPlan",
				],
				seasonAttrs,
				stats: ["pts", "oppPts", "gp"],
				addDummySeason: true,
				liveShown,
			});

			if (!t) {
				const returnValue = {
					errorMessage: "Invalid team ID.",
				};
				return returnValue;
			}

			// tid and draft are used for checking if a player can be released without paying his salary
			const attrs = [
				"pid",
				"name",
				"tid",
				"draft",
				"firstName",
				"lastName",
				"age",
				"born",
				"contract",
				"rosterOrder",
				"injury",
				"ptModifier",
				"watch",
				"untradable",
				"untouchableTid",
				"hof",
				"latestTransaction",
				"value",
				"awards",
				"collegeYear0",
				// For the writeup bubble beside each name: the section of his note for
				// the season this roster is showing.
				"note",
				// Which of his seasons are shown exact (seasons this device saw him
				// on its own team, his prospect seasons), coarsenPlayerForDisplay.
				"coarseFacts",
			] as const;

			const ratings = [
				"ovr",
				"pot",
				"dovr",
				"dpot",
				"skills",
				"pos",
				"ovrs",
			] as const;
			const stats2 = [
				...stats,
				"yearsWithTeam",
				"jerseyNumber",
				"min",
				"gp",
			] as const;

			let players: any[];
			// CBA-lite: the user's players who may be extended now.
			let payroll: number | undefined;
			let luxuryTaxAmount: number | undefined;
			let minPayrollAmount: number | undefined;

			if (inputs.season === g.get("season")) {
				// Show players currently on the roster
				let playersAll = await rosterOf(inputs.tid);
				// (And one who retired at the season's end, while the game whose
				// tip-off ended it is still being played live: still here - see
				// liveGameShown.ts.)
				if (liveShown?.seasonEnd && !school) {
					const retired = (
						await idb.merged.players.getAll({
							activeSeason: inputs.season,
							statsTid: inputs.tid,
						})
					)
						.filter((p) => p.tid === PLAYER.RETIRED)
						.map((p) => liveShown.player(p))
						.filter((p) => p.tid === inputs.tid);
					playersAll = [...playersAll, ...retired];
				}
				payroll = await team.getPayroll(inputs.tid);
				if (!school) {
					luxuryTaxAmount = finances.getLuxuryTaxAmount(payroll);
					minPayrollAmount = finances.getMinPayrollAmount(payroll);
				}

				players = await player.formatAll(playersAll, {
					attrs,
					ratings,
					seasonType: inputs.playoffs,
					stats: stats2,
					season: inputs.season,
					tid: inputs.tid,
					showNoStats: true,
					showRookies: true,
					fuzz: true,
					// The team overall below is built from these, so they have to be the
					// real numbers. Coarsened for display on the way out.
					coarsenRatings: false,
					liveShown,
					level: school ? "college" : "pro",
				});
				if (!school) {
					players = await addMood(players, playersAll);

					// The hurt players who play through their next game under the
					// team's setting: their badges in yellow. (Back by then is still
					// out now: red.)
					const { playingThrough } = await nextGameCalls(t, playersAll);
					for (const p of players) {
						if (playingThrough.has(p.pid) && p.injury.gamesRemaining > 0) {
							p.injury = { ...p.injury, playsThroughNextGame: true };
						}
					}
				}

				if (__SPORT === "basketball") {
					players.sort((a, b) => a.rosterOrder - b.rosterOrder);
					addPosValues(players, playersAll, inputs.season, liveShown);
				} else {
					players.sort((a, b) => sortByPos(b) - sortByPos(a));
				}

				const canRelease =
					!school &&
					inputs.tid === g.get("userTid") &&
					canReleasePlayers({
						gameOver: g.get("gameOver"),
						minRosterSize: g.get("minRosterSize"),
						numPlayersOnRoster: players.length,
						numPlayersToRelease: 1,
						otherTeamsWantToHire: g.get("otherTeamsWantToHire"),
						phase: phaseShown,
					});
				for (const p of players) {
					p.canRelease = canRelease;

					// Convert ptModifier to string so it doesn't cause unneeded knockout re-rendering
					p.ptModifier = String(p.ptModifier);
				}
			} else {
				// Show all players with stats for the given team and year
				const playersAll = await idb.merged.players.getAll({
					activeSeason: inputs.season,
					statsTid: inputs.tid,
				});
				players = await player.formatAll(playersAll, {
					attrs,
					ratings,
					seasonType: inputs.playoffs,
					stats: stats2,
					season: inputs.season,
					tid: inputs.tid,
					fuzz: true,
					coarsenRatings: false,
					liveShown,
					level: school ? "college" : "pro",
				});

				if (__SPORT === "basketball") {
					players.sort(
						(a, b) => b.stats.gp * b.stats.min - a.stats.gp * a.stats.min,
					);
					addPosValues(players, playersAll, inputs.season, liveShown);
				} else {
					players.sort((a, b) => sortByPos(b) - sortByPos(a));
				}

				for (const p of players) {
					p.canRelease = false;
				}

				const teamSeason = await idb.merged.teamSeasons.getByTidSeason(
					inputs.tid,
					inputs.season,
				);

				// >0 check handles old leagues that might have it undefined, and real players leagues that have a dummy negative value
				if (teamSeason && teamSeason.payrollEndOfSeason > 0) {
					payroll = teamSeason.payrollEndOfSeason;
					luxuryTaxAmount = teamSeason.expenses.luxuryTax;
					minPayrollAmount = teamSeason.expenses.minTax;
				}
			}

			const playoffsOvr =
				(phaseShown === PHASE.PLAYOFFS && g.get("season") === inputs.season) ||
				inputs.playoffs === "playoffs";

			const { gb, playoffsByConf, rank, usePts } = await getStandingsInfo(
				inputs,
				liveShown,
				school,
			);

			// The conference this team played the season in, looked up by cid in
			// that season's conference list - which is the one place its name and
			// logo live. See common/confs.ts. (A school's: the college level's.)
			const conf = school
				? (g.get("collegeConfs") ?? [])
						.filter((c) => c.cid === t.seasonAttrs.cid)
						.map((c) => ({ cid: c.cid, name: c.name, abbrev: c.abbrev }))[0]
				: confByCid(g.get("confs", inputs.season), t.seasonAttrs.cid);

			// "Team Ratings Delay": which season's rating this page may show, and that
			// season's rating for this team if it isn't the one being viewed. (Pro
			// team ratings mean nothing for schools.)
			const { display: teamOvr, ovrs: delayedOvrs } = school
				? { display: { type: "hidden" as const }, ovrs: new Map() }
				: await getTeamOvrOverride(inputs.season);

			const schoolSeasonStored = school
				? await getSchoolSeason(sidOfTid(inputs.tid), inputs.season)
				: undefined;
			const schoolSeason =
				schoolSeasonStored && liveShown
					? liveShown.teamSeason(schoolSeasonStored)
					: schoolSeasonStored;

			const t2 = {
				...t,
				restInGarbageTime: t.restInGarbageTime !== false,
				ovr: team.ovr(players, {
					playoffs: playoffsOvr,
				}),
				ovrCurrent: school
					? team.ovr(players)
					: team.ovr(players, {
							accountForInjuredPlayers: {
								numDaysInFuture: 0,
								playThroughInjuries: getActualPlayThroughInjuries(t),
								byDays: await playThroughDaysTonight(t, playoffsOvr),
								limits: getPlayThroughLimits(t, playoffsOvr),
							},
							playoffs: playoffsOvr,
						}),
				ovrDelayed: delayedOvrs.get(inputs.tid),
				playThroughCalendar: await playThroughCalendar(t, school),
				// (A school's Invitational run opens the Invitational's page.)
				roundsWonPage:
					school && schoolSeason
						? schoolRoundsWonPage(schoolSeason)
						: undefined,
				roundsWonText: school
					? schoolSeason
						? schoolRoundsWonText(schoolSeason)
						: ""
					: helpers.roundsWonText({
							playoffRoundsWon: t.seasonAttrs.playoffRoundsWon,
							numPlayoffRounds: g.get("numGamesPlayoffSeries", inputs.season)
								.length,
							playoffsByConf: await season.getPlayoffsByConf(inputs.season),
						}),
				gb,
				rank,
			};
			t2.seasonAttrs.avgAge = t2.seasonAttrs.avgAge ?? team.avgAge(players);

			for (const p of players) {
				p.awards = p.awards.filter(
					(award: Player["awards"][number]) => award.season === inputs.season,
				);
			}

			// The feed about this club, when the league has it on and we are looking
			// at the present - a roster page from 2027 should not be captioned with
			// what people are saying tonight. Failures are swallowed for the same
			// reason they are on a player page: the feed is a garnish, and a page
			// that will not load because of one is worse than a page without it.
			let social;
			if (!school && g.get("socialFeed") && inputs.season === g.get("season")) {
				try {
					social = await feedAbout({
						season: g.get("season"),
						tid: inputs.tid,
						limit: 6,
						daysBack: 10,
					});
				} catch (error) {
					console.error("roster: feed failed", error);
				}
			}

			// College: program prestige, and your contract if it's your school.
			let collegeInfo:
				| {
						prestige: number;
						coachExp?: number;
						top25Rank?: number;
						// Its ranks on the Efficiency Ratings page: margin,
						// offense, defense.
						effRanks?: { em: number; o: number; d: number };
						// The college level's own school: its coach sets the lineup.
						lineup?: boolean;
						// (Its abbrev, for its players' mood.)
						abbrev?: string;
				  }
				| undefined;
			if (schoolRow) {
				// Each player's class, NIL and how he got here (the page's
				// Contract and Acquired columns), still at the school marked as on
				// the team.
				const rawByPid = new Map(
					(current
						? await rosterOf(inputs.tid)
						: await idb.merged.players.getAll({
								pids: players.map((p) => p.pid),
							})
					).map((p) => [p.pid, p]),
				);
				// This season: his chance to go pro and to be back next season
				// (stay.ts), till the portal opens.
				const odds = current
					? await rosterStayOdds(
							players
								.map((p) => rawByPid.get(p.pid))
								.filter((p) => p !== undefined),
						)
					: undefined;
				for (const p of players) {
					const raw = rawByPid.get(p.pid);
					const o = odds?.get(p.pid);
					p.draftOdds = o?.draft;
					p.returnOdds = o?.back;
					// His mood about coming back, BBGM's (its percent is Return).
					p.mood = o?.mood ? { user: o.mood } : undefined;
					p.collegeYear0 = raw?.school?.year0;
					p.nil = current ? raw?.school?.nil : undefined;
					p.latestTransaction = raw?.school
						? schoolAcquiredText(raw, schools!)
						: "";
					p.untradable = true;
				}
				// (This season's as of tonight; a past one's as saved when it
				// ended, not worked out again from its games.)
				const eff =
					current || schoolSeason?.eff
						? (
								await rankedEfficiency(inputs.season, await getLiveShown())
							).teams.find((row) => row.ss.tid === inputs.tid)
						: undefined;
				collegeInfo = {
					prestige: Math.round(schoolRow.prestige),
					top25Rank: schoolSeason?.rank,
					effRanks: eff
						? { em: eff.ranks.em, o: eff.ranks.o, d: eff.ranks.d }
						: undefined,
					lineup: editable,
					abbrev: schoolRow.abbrev,
				};
			} else if (g.get("college")) {
				const coach = g.get("collegeCoach");
				const teamRow = await idb.cache.teams.get(inputs.tid);
				collegeInfo = {
					prestige: Math.round(teamRow?.prestige ?? 0),
					coachExp: coach?.tid === inputs.tid ? coach.exp : undefined,
				};
			}

			const moreInfo = school
				? undefined
				: await getMoreTeamInfo(inputs.season, inputs.tid, liveShown);

			return {
				collegeInfo,
				conf,
				editable,
				moreInfo,
				maxRosterSize: school
					? current
						? ROSTER_MAX
						: players.length
					: g.get("maxRosterSize"),
				numPlayersOnCourt: g.get("numPlayersOnCourt"),
				luxuryTaxAmount,
				minPayrollAmount,
				payroll,
				playoffs: inputs.playoffs,
				playoffsByConf,
				players: addFirstNameShort(
					// (By the page's level: a school's old roster has pros on it now.)
					coarseRatingsAt(school ? "college" : "pro")
						? players.map((p) =>
								coarsenPlayerForDisplay(
									p,
									ratings,
									atAnyLevel(coarseRules()),
									inputs.season,
								),
							)
						: players,
				),
				season: inputs.season,
				showSpectatorWarning:
					!school &&
					inputs.season === g.get("season") &&
					inputs.tid === g.get("userTid") &&
					g.getRaw("spectator"),
				showRelease,
				social,
				showTradeFor:
					!school &&
					inputs.season === g.get("season") &&
					inputs.tid !== g.get("userTid") &&
					!g.get("spectator"),
				showTradingBlock:
					!school &&
					inputs.season === g.get("season") &&
					inputs.tid === g.get("userTid") &&
					!g.get("spectator"),
				stats,
				t: t2,
				teamOvr,
				tid: inputs.tid,
				usePts,
			};
		}
	},
});
