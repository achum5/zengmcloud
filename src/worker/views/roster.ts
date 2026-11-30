import { teamCapStatus } from "../core/realisticFrontOffice/capSheet.ts";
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
import { addMood } from "./freeAgents.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "../core/game/loadTeams.ts";
import { playsNextGame } from "../core/game/nextGamePlayThrough.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../util/orderTeams.ts";
import { coarsenPlayerForDisplay } from "../../common/coarsenRating.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import { feedAbout } from "../util/socialFeed.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import { validateSeasonType } from "../util/processInputs.ts";
import { posValue } from "../core/player/pos.basketball.ts";
import { getMoreTeamInfo } from "./rosterMoreInfo.ts";
import { canExtend } from "../core/realisticFrontOffice/extensions.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { getPhaseShown } from "../util/liveGameGate.ts";
import type { LiveShown } from "../../common/types.ts";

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

	const tid = validateTeam(params.team);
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
const addPosValues = (players: any[], playersAll: Player[], season: number) => {
	const byPid = new Map(playersAll.map((p) => [p.pid, p]));
	for (const p of players) {
		const ratings = byPid.get(p.pid)?.ratings;
		const row =
			ratings?.findLast((r) => r.season === season) ?? ratings?.at(-1);
		p.posValue = row ? posValue(row as any) : 2;
	}
};

const getStandingsInfo = async (
	info: { season: number; tid: number },
	liveShown: LiveShown | undefined,
) => {
	const teams = await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: ORDER_TEAMS_SEASON_ATTRS,
		stats: ORDER_TEAMS_STATS,
		season: info.season,
		showNoStats: true,
		liveShown,
	});

	const cid = teams.find((t) => t.tid === info.tid)?.seasonAttrs.cid;

	const playoffsByConf = await season.getPlayoffsByConf(info.season);

	const confOrAllTeams = await orderTeams(
		teams.filter((t) => !playoffsByConf || t.seasonAttrs.cid === cid),
		teams,
		{ liveShown },
	);

	const pointsFormula = g.get("pointsFormula", info.season);
	const usePts = pointsFormula !== "";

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
						let best: (typeof t)["seasonAttrs"] | undefined;
						for (const t2 of confOrAllTeams) {
							if (
								t2.tid !== t.tid &&
								(!playoffsByConf || t2.seasonAttrs.cid === cid) &&
								(!best ||
									t2.seasonAttrs.won - t2.seasonAttrs.lost >
										best.won - best.lost)
							) {
								best = t2.seasonAttrs;
							}
						}
						gb = best ? helpers.gb(best, t.seasonAttrs) : 0;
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

			const editable =
				inputs.season === g.get("season") &&
				inputs.tid === g.get("userTid") &&
				!g.get("spectator") &&
				__SPORT === "basketball";

			const showRelease =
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
			let extendable: number[] = [];
			let payroll: number | undefined;
			let luxuryTaxAmount: number | undefined;
			let minPayrollAmount: number | undefined;

			if (inputs.season === g.get("season")) {
				// Show players currently on the roster
				let playersAll = await idb.cache.players.indexGetAll(
					"playersByTid",
					inputs.tid,
				);
				// (And one who retired at the season's end, while the game whose
				// tip-off ended it is still being played live: still here - see
				// liveGameShown.ts.)
				if (liveShown?.seasonEnd) {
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
				if (showRelease) {
					extendable = playersAll.filter((p) => canExtend(p)).map((p) => p.pid);
				}
				payroll = await team.getPayroll(inputs.tid);
				luxuryTaxAmount = finances.getLuxuryTaxAmount(payroll);
				minPayrollAmount = finances.getMinPayrollAmount(payroll);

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
				});
				players = await addMood(players, playersAll);

				// The hurt players who play their next game (back by then, or
				// playing through under the team's setting): their badges in yellow.
				const plays = await playsNextGame(t, playersAll);
				for (const p of players) {
					if (plays.has(p.pid) && p.injury.gamesRemaining > 0) {
						p.injury = { ...p.injury, playsNextGame: true };
					}
				}

				if (__SPORT === "basketball") {
					players.sort((a, b) => a.rosterOrder - b.rosterOrder);
					addPosValues(players, playersAll, inputs.season);
				} else {
					players.sort((a, b) => sortByPos(b) - sortByPos(a));
				}

				for (const p of players) {
					// Can always release player, even if below the minimum roster limit, cause why not. Except in the playoffs.
					if (
						inputs.tid === g.get("userTid") &&
						(phaseShown !== PHASE.PLAYOFFS ||
							(phaseShown === PHASE.PLAYOFFS &&
								players.length > g.get("minRosterSize"))) &&
						!g.get("gameOver") &&
						!g.get("otherTeamsWantToHire") &&
						phaseShown !== PHASE.FANTASY_DRAFT &&
						phaseShown !== PHASE.EXPANSION_DRAFT
					) {
						p.canRelease = true;
					} else {
						p.canRelease = false;
					}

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
				});

				if (__SPORT === "basketball") {
					players.sort(
						(a, b) => b.stats.gp * b.stats.min - a.stats.gp * a.stats.min,
					);
					addPosValues(players, playersAll, inputs.season);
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
			);

			// The conference this team played the season in, looked up by cid in
			// that season's conference list - which is the one place its name and
			// logo live. See common/confs.ts.
			const conf = confByCid(g.get("confs", inputs.season), t.seasonAttrs.cid);

			// "Team Ratings Delay": which season's rating this page may show, and that
			// season's rating for this team if it isn't the one being viewed.
			const { display: teamOvr, ovrs: delayedOvrs } = await getTeamOvrOverride(
				inputs.season,
			);

			const t2 = {
				...t,
				ovr: team.ovr(players, {
					playoffs: playoffsOvr,
				}),
				ovrCurrent: team.ovr(players, {
					accountForInjuredPlayers: {
						numDaysInFuture: 0,
						playThroughInjuries: getActualPlayThroughInjuries(t),
						byDays: await playThroughDaysTonight(t, playoffsOvr),
						limits: getPlayThroughLimits(t, playoffsOvr),
					},
					playoffs: playoffsOvr,
				}),
				ovrDelayed: delayedOvrs.get(inputs.tid),
				playThroughCalendar: await playThroughCalendar(t),
				roundsWonText: helpers.roundsWonText({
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
			if (g.get("socialFeed") && inputs.season === g.get("season")) {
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
			let collegeInfo: { prestige: number; coachExp?: number } | undefined;
			if (g.get("college")) {
				const coach = g.get("collegeCoach");
				const teamRow = await idb.cache.teams.get(inputs.tid);
				collegeInfo = {
					prestige: Math.round(teamRow?.prestige ?? 0),
					coachExp: coach?.tid === inputs.tid ? coach.exp : undefined,
				};
			}

			const moreInfo = await getMoreTeamInfo(
				inputs.season,
				inputs.tid,
				liveShown,
			);

			// Realistic front offices' contract rules: where the payroll stands.
			const capStatus =
				inputs.season === g.get("season")
					? (await teamCapStatus(inputs.tid))?.status
					: undefined;

			return {
				capStatus,
				collegeInfo,
				conf,
				editable,
				extendable,
				moreInfo,
				maxRosterSize: g.get("maxRosterSize"),
				numPlayersOnCourt: g.get("numPlayersOnCourt"),
				luxuryTaxAmount,
				minPayrollAmount,
				payroll,
				playoffs: inputs.playoffs,
				playoffsByConf,
				players: addFirstNameShort(
					g.get("hideRatingsOnesDigit")
						? players.map((p) =>
								coarsenPlayerForDisplay(
									p,
									ratings,
									g.get("hideRatingsOnesDigitExceptProspects"),
								),
							)
						: players,
				),
				season: inputs.season,
				showSpectatorWarning:
					inputs.season === g.get("season") &&
					inputs.tid === g.get("userTid") &&
					g.get("spectator"),
				showRelease,
				social,
				showTradeFor:
					inputs.season === g.get("season") &&
					inputs.tid !== g.get("userTid") &&
					!g.get("spectator"),
				showTradingBlock:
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
