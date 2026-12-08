import { pollWeekRanks } from "../../common/collegeTypes.ts";
import { player, season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { Game, NationalTag, PlayerInjury } from "../../common/types.ts";
import { PHASE } from "../../common/constants.ts";
import { groupByUnique, last, orderBy } from "../../common/utils.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
	getNumConsecutiveGamesGFactor,
	isGame6EliminationGameOrGame7,
} from "../core/game/loadTeams.ts";
import { getStartingPitcher } from "../core/GameSim.baseball/getStartingPitcher.ts";
import { P_FATIGUE_DAILY_REDUCTION } from "../core/game/writePlayerStats.ts";
import playThroughInjuriesFactor from "../../common/playThroughInjuriesFactor.ts";
import { COMPOSITE_WEIGHTS } from "../../common/constants.hockey.ts";
import { getStartingAndBackupGoalies } from "../core/GameSim.hockey/getStartingAndBackupGoalies.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { getProcessedGames } from "../util/getProcessedGames.ts";
import {
	BASKETBALL_PLAYOFF_TOTAL_FACTOR,
	getGameSpread,
	roundHalf,
} from "../../common/getGameSpread.ts";
import {
	expectedTotalFromRates,
	leagueAvgGameTotal,
	toHalfPointLine,
} from "../../common/sportsbookOdds.ts";
import { getTotalsPrior } from "../core/sportsbook/gameLines.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { rosterAtTipoff } from "../core/team/rosterAtTipoff.ts";
import { rosterOf } from "../util/rosterOf.ts";
import {
	getTeamSpreadBias,
	spreadBiasAdjustment,
} from "../util/getTeamSpreadBias.ts";
import { pregameLineupSynergyFromPlayers } from "../core/GameSim.basketball/synergy.ts";
import { defineView, keepType, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason, validateTeam } from "../util/processInputs.ts";
import {
	collegeDayDate,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { collegeTonightThrough } from "../core/collegeLevel/season.ts";
import { eventNightsToCome } from "../core/collegeLevel/postseason.ts";
import {
	collegeEfficiency,
	predictCollegeGame,
	collegeLineOf,
} from "../core/collegeLevel/efficiency.ts";
import {
	collegeNightsDated,
	shownCollegeDay,
} from "../core/collegeLevel/proDays.ts";
import {
	isAllStarGame,
	isOffDay,
	isTradeDeadline,
} from "../../common/specialGames.ts";
import { injuryTicksUntil } from "../core/game/calendarTicks.ts";
import { getInjuryClock } from "../core/game/classicDays.ts";
import { calendarPlayThrough } from "../core/game/calendarPlayThrough.ts";
import {
	getCalendarIfDated,
	type CalendarData,
	type CalendarGame,
	type CalendarTeam,
} from "./calendar.ts";
import { getCollegeGameDays } from "../core/collegeLevel/read.ts";
import {
	collegeTourneyGames,
	withTourney,
} from "../core/collegeLevel/tourneyGames.ts";
import { nationalTag, nationalTags } from "./nationalBroadcast.ts";
import { collegeBroadcastOf } from "../core/collegeLevel/networks.ts";
import {
	getLiveGate,
	liveScheduleRow,
	recordDeltas,
	unplaySeries,
} from "../util/liveGameGate.ts";

const processInputs = (params: RouteParams<"schedule">) => {
	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	// A past season: its finished games, from the box scores still saved.
	const season = validateSeason(params.season);
	return { season, tid };
};

export const getUpcoming = async ({
	cid,
	day,
	onlyOneGame,
	tid,
	withTotals,
}: {
	cid?: number;
	day?: number;
	onlyOneGame?: boolean;
	tid?: number;
	// The over/under on each game too (the Daily Schedule's cards).
	withTotals?: boolean;
}) => {
	const schedule = await season.getSchedule();

	const firstGame = schedule[0];
	if (!firstGame) {
		return [];
	}

	// Injury healing from today until each game: days, or on a calendar the
	// calendar's days at the classic rate.
	const injuryClock = await getInjuryClock();
	const gamesInFuture = injuryTicksUntil(schedule, injuryClock);
	// And the user's hurt players by the days they'll have left that night.
	const calendar = calendarPlayThrough(schedule, injuryClock);

	let cidFilter:
		| ((game: { awayTid: number; homeTid: number }) => boolean)
		| undefined;
	if (cid !== undefined) {
		const tids = new Set(
			(await idb.cache.teams.getAll())
				.filter((t) => t.cid === cid)
				.map((t) => t.tid),
		);

		cidFilter = ({ awayTid, homeTid }) => {
			return (
				isAllStarGame(homeTid, awayTid) ||
				isTradeDeadline(homeTid, awayTid) ||
				tids.has(awayTid) ||
				tids.has(homeTid)
			);
		};
	}

	let keptOneGame = false;
	const filteredSchedule = schedule.filter((game) => {
		const keep =
			// (A day with no games has nothing to show.)
			!isOffDay(game.homeTid, game.awayTid) &&
			(tid === undefined ||
				tid === game.homeTid ||
				tid === game.awayTid ||
				isAllStarGame(game.homeTid, game.awayTid) ||
				isTradeDeadline(game.homeTid, game.awayTid)) &&
			(day === undefined || game.day === day) &&
			(!onlyOneGame || !keptOneGame) &&
			(!cidFilter || cidFilter(game));

		if (keep) {
			keptOneGame = true;
		}

		return keep;
	});

	if (filteredSchedule.length === 0) {
		return [];
	}

	const teams = await team.getFormattedAll({
		attrs: [
			"playThroughInjuries",
			"playThroughInjuryDays",
			"playThroughPlan",
			"tid",
		],
		seasonAttrs: ["won", "lost", "tied", "otl"],
		season: g.get("season"),
		active: true,
	});
	const teamsByTid = groupByUnique(teams, "tid");

	// (Records as they stand on screen: a game still being played live isn't
	// in them yet - see liveGameGate.ts.)
	const liveGate = await getLiveGate();
	const liveDeltas =
		liveGate.games.size === 0
			? undefined
			: recordDeltas(liveGate.games.values(), {
					otlSetting: !!g.get("otl", "current"),
					divByTid: new Map(),
					confByTid: new Map(),
				});

	// Only load players on teams that are actually needed, since often this is just for one game (such as updating the user's next game after every day of the regular season). Active players have tid >= 0
	const tidsNeeded = new Set<number>();
	for (const game of filteredSchedule) {
		if (game.homeTid >= 0) {
			tidsNeeded.add(game.homeTid);
		}
		if (game.awayTid >= 0) {
			tidsNeeded.add(game.awayTid);
		}
	}
	const playersRaw = [];
	for (const tid of tidsNeeded) {
		// (In the order the game will be played in - see rosterAtTipoff - so the
		// lineup the spread reads is the one the sim will read.)
		playersRaw.push(
			...(await rosterAtTipoff(
				tid,
				await idb.cache.players.indexGetAll("playersByTid", tid),
			)),
		);
	}
	const players = await player.formatAll(playersRaw, {
		attrs: ["pid", "injury", "value", "tid"],
		ratings: ["ovr", "pos", "ovrs"],
		season: g.get("season"),
		fuzz: true,
		// Only ever fed to team.ovr below.
		coarsenRatings: false,
	});
	const playersByTid = Map.groupBy(players, (t) => t.tid);
	// The RAW rows too: the player.formatAll rows above carry only the three ratings
	// team.ovr reads, and the synergy composites need the full ratings row.
	const playersRawByTid = Map.groupBy(playersRaw, (p) => p.tid);

	const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
	// (Each series as it stands on screen: a game still being played live
	// hasn't been won yet.)
	const roundSeries = playoffSeries
		? playoffSeries.currentRound === -1 && playoffSeries.playIns
			? playoffSeries.playIns.flat()
			: unplaySeries(playoffSeries.series, liveGate.games.values())[
					playoffSeries.currentRound
				]
		: undefined;
	// The wins a series in this round takes (a play-in game is one).
	const numGamesToWinSeries = playoffSeries
		? helpers.numGamesToWinRound(playoffSeries.currentRound)
		: undefined;

	// How a team's hurt players stand for a game (see injuryAtGame).
	const injuredFor = (tid: number, gid: number, day: number) => {
		const t = teamsByTid[tid];
		const byDays = t && calendar?.byDays(t, !!roundSeries);
		return {
			numDaysInFuture: gamesInFuture(tid, gid, day),
			playThroughInjuries: getActualPlayThroughInjuries(t ?? "default"),
			limits: getPlayThroughLimits(t ?? "default", !!roundSeries),
			...(byDays
				? { byDays, calendarDaysAhead: calendar!.daysUntil(gid) }
				: {}),
		};
	};

	const getTeam = (tid: number, gid: number, day: number) => {
		// All-Star Game or trade deadline
		if (tid < 0) {
			return { tid };
		}

		const t = teamsByTid[tid];

		// For basketball this is fast, but for other sports it's a bit slow. Could cache sometimes, depending on which players are injured (if nobody is in playThroughInjuries window). This would apply by default in the regular season, which is what matters, since the default is 0
		const ovr = team.ovr(playersByTid.get(tid) ?? [], {
			accountForInjuredPlayers: injuredFor(tid, gid, day),

			// This is better than checking g.get("phase"), because g.get("phase") will still show up as regular season when this is called (via setSchedule) from newDayPlayoffSeries
			playoffs: !!roundSeries,
		});

		if (!t) {
			throw new Error(`No team found for tid ${tid}`);
		}

		let playoffs:
			| {
					seed: number;
					won: number;
					lost: number;
			  }
			| undefined;
		if (roundSeries) {
			for (const series of roundSeries) {
				if (series.home.tid === tid) {
					playoffs = {
						seed: series.home.seed,
						won: series.home.won,
						lost: series.away ? series.away.won : 0,
					};
				} else if (series.away?.tid === tid) {
					playoffs = {
						seed: series.away.seed,
						won: series.away.won,
						lost: series.home.won,
					};
				}
			}
		}

		const d = liveDeltas?.get(tid);
		return {
			ovr,
			tid,
			won: t.seasonAttrs.won - (d?.won ?? 0),
			lost: t.seasonAttrs.lost - (d?.lost ?? 0),
			tied: t.seasonAttrs.tied - (d?.tied ?? 0),
			otl: t.seasonAttrs.otl - (d?.otl ?? 0),
			playoffs,
		};
	};

	// The spread to SHOW next to this game, decided once, here, for every page
	// that shows one. ScoreBox used to work it out itself from the team overalls
	// it happened to be holding, which meant the league top bar and the Daily
	// Schedule could quote the same game differently. This is the same number the
	// sportsbook prices off - the closed-form line plus the per-team form
	// correction the sportsbook applies (getTeamSpreadBias.ts), so the two can
	// never disagree.
	//
	// It used to be corrected by a background simulation of the matchup, which is
	// why this function once needed a roster fingerprint and a cache probe. See
	// core/sportsbook/gameLines.ts for what that bought (about a quarter of a
	// point, on a number rounded to the nearest half) and what it cost.
	const homeCourtAdvantage = g.get("homeCourtAdvantage");
	const numPeriods = g.get("numPeriods");
	const quarterLength = g.get("quarterLength");
	const neutralSiteSetting = g.get("neutralSite");
	// (The phase as shown - see util/liveGameGate.ts.)
	const phase = (await getLiveGate()).phase ?? g.get("phase");
	const spreadBiases = await getTeamSpreadBias(g.get("season"));

	// Same availability window as the ovr above, so the two inputs describe the
	// same roster. Undefined (non-basketball, or a roster too thin to field a
	// five) falls back to the ovr-only model inside getGameSpread.
	const getSynergy = (tid: number, gid: number, day: number) =>
		pregameLineupSynergyFromPlayers(playersRawByTid.get(tid) ?? [], {
			...injuredFor(tid, gid, day),
			playoffs: !!roundSeries,
		});

	const getSpread = ({
		finals,
		ovr0,
		ovr1,
		synergy0,
		synergy1,
		homeTid,
		awayTid,
	}: {
		finals?: boolean;
		ovr0: number | undefined;
		ovr1: number | undefined;
		synergy0: number | undefined;
		synergy1: number | undefined;
		homeTid?: number;
		awayTid?: number;
	}) => {
		const neutralSite =
			(neutralSiteSetting === "finals" && !!finals) ||
			(neutralSiteSetting === "playoffs" && phase === PHASE.PLAYOFFS);

		const margin = getGameSpread({
			ovr0,
			ovr1,
			homeCourtAdvantage,
			neutralSite,
			numPeriods,
			quarterLength,
			synergyDiff:
				synergy0 !== undefined && synergy1 !== undefined
					? synergy0 - synergy1
					: undefined,
			playoffs: phase === PHASE.PLAYOFFS,
		});
		if (margin === undefined) {
			return undefined;
		}
		const corrected =
			homeTid === undefined || awayTid === undefined
				? margin
				: margin + spreadBiasAdjustment(spreadBiases, homeTid, awayTid);
		return roundHalf(corrected);
	};

	// The over/under, as the sportsbook sets it (see gameLines.ts): from each
	// team's scoring this season, per game - as it stands on screen, a game
	// still being played live left out (see liveGameShown.ts).
	const scoring = withTotals
		? groupByUnique(
				await team.getFormattedAll({
					attrs: ["tid"],
					stats: ["pts", "oppPts", "gp"],
					season: g.get("season"),
					active: true,
					// (A team yet to play still has a game to show.)
					showNoStats: true,
					liveShown: await getLiveShown(),
				}),
				"tid",
			)
		: {};
	const scoringOf = (tid: number) => {
		const s = scoring[tid]?.stats as
			| { gp?: number; pts?: number; oppPts?: number }
			| undefined;
		return { gp: s?.gp ?? 0, pts: s?.pts ?? 0, oppPts: s?.oppPts ?? 0 };
	};
	const leagueAvgTotal = withTotals
		? leagueAvgGameTotal(
				Object.values(scoring).map((t) => scoringOf(t.tid)),
				await getTotalsPrior(g.get("season")),
			)
		: 0;
	const getTotal = (homeTid: number, awayTid: number) =>
		toHalfPointLine(
			expectedTotalFromRates({
				home: scoringOf(homeTid),
				away: scoringOf(awayTid),
				leagueAvgTotal,
				factor:
					roundSeries && __SPORT === "basketball"
						? BASKETBALL_PLAYOFF_TOTAL_FACTOR
						: 1,
			}),
		);

	// The national games' networks, for their previews.
	const national = await nationalTags(schedule);

	const upcoming: {
		date?: string;
		day: number;
		finals?: boolean;
		forceWin?: number | "tie";
		gid: number;
		national?: NationalTag;
		// A playoff game's: the wins its series takes.
		numGamesToWinSeries?: number;
		season: number;
		spread?: number;
		// A college game's: the favorite's chance to win (efficiency ratings).
		winProb?: number;
		total?: number;
		teams: [ReturnType<typeof getTeam>, ReturnType<typeof getTeam>];
	}[] = filteredSchedule.map(
		({ awayTid, date, day, finals, forceWin, gid, homeTid }) => {
			const teams: [ReturnType<typeof getTeam>, ReturnType<typeof getTeam>] = [
				getTeam(homeTid, gid, day),
				getTeam(awayTid, gid, day),
			];
			const tag = national.get(gid);
			return {
				date,
				day,
				finals,
				forceWin,
				gid,
				...(tag ? { national: tag } : {}),
				...(numGamesToWinSeries !== undefined &&
				teams[0].playoffs &&
				teams[1].playoffs
					? { numGamesToWinSeries }
					: {}),
				season: g.get("season"),
				spread:
					homeTid >= 0 && awayTid >= 0
						? getSpread({
								finals,
								ovr0: teams[0].ovr,
								ovr1: teams[1].ovr,
								synergy0: getSynergy(homeTid, gid, day),
								synergy1: getSynergy(awayTid, gid, day),
								homeTid,
								awayTid,
							})
						: undefined,
				...(withTotals && homeTid >= 0 && awayTid >= 0
					? { total: getTotal(homeTid, awayTid) }
					: {}),
				teams,
			};
		},
	);

	return upcoming;
};

export const getTopPlayers = async <T extends any[]>(
	skipTid: number | undefined,
	numPerTeam: number,

	// On daily schedule, for baseball SP calculation, we don't need to look at any games beyond the requested day
	targetDay?: number,
	// Just these teams' (one game's, on a series' page).
	onlyTids?: number[],
) => {
	// (Averages as they stood before any league mate's live game.)
	const liveShown = await getLiveShown();
	const formatOptions = (tid: number) => {
		return {
			attrs: ["pid", "name", "injury", "abbrev", "tid"],
			ratings: ["ovr", "pos"],
			season: g.get("season"),
			stats: bySport({
				baseball: ["keyStatsShort"],
				basketball: ["pts", "trb", "ast"],
				football: undefined, // football keyStats is too long
				hockey: ["keyStats"],
			} as const),
			showNoStats: true,
			showRookies: true,
			tid,
			fuzz: true,
			liveShown,
			// (A school's players: their college lines.)
			level: isSchoolTid(tid) ? "college" : "pro",
		} as const;
	};

	if (
		bySport({
			baseball: true,
			basketball: false,
			football: false,
			hockey: true,
		})
	) {
		// Show SP/G rather than best player
		const playersByGid: Record<number, [any, any]> = {};

		const players = await idb.cache.players.getAll();
		const playersByTid = Map.groupBy(players, (t) => t.tid);
		const playersByPid = groupByUnique(players, "pid");
		const teams = await idb.cache.teams.getAll();
		const processedPlayersByTid: Record<number, any[]> = {};
		const processedPlayersByPid: Record<number, unknown> = {};

		// Need to keep track of injury without mutating player objects (since injuries are shown in UI), to predict future day starters. Might as well track pFatigue here too, for clarity.
		const extraInfo: Record<
			number,
			{
				injury: PlayerInjury;

				// Baseball
				pFatigue: number;

				// Hockey
				numConsecutiveGamesG: number;
				compositeRating: {
					goalkeeping: number;
				};
				pos: string;
			}
		> = {};

		for (const t of teams) {
			const depth = bySport({
				baseball: (t.depth as { P: number[] }).P,
				basketball: [],
				football: [],
				hockey: (t.depth as { G: number[] }).G,
			});
			const depthPidsSet = new Set(depth);

			// Keep in sync with getDepthPlayers.ts
			const depthPlayers = depth
				.map((pid) => playersByPid[pid])
				.filter((p) => p?.tid === t.tid) // Before season, AI teams may not have updated depth
				.concat(
					(playersByTid.get(t.tid) ?? []).map((p) =>
						depthPidsSet.has(p.pid) ? undefined : p,
					),
				)
				.filter((p) => p !== undefined);

			for (const p of depthPlayers) {
				const ratings = last(p.ratings);

				extraInfo[p.pid] = {
					injury: { ...p.injury },
					pFatigue: p.pFatigue ?? 0,
					numConsecutiveGamesG: p.numConsecutiveGamesG ?? 0,
					compositeRating: {
						goalkeeping:
							__SPORT === "hockey"
								? player.compositeRating(
										ratings,
										COMPOSITE_WEIGHTS.goalkeeping!.ratings,
										COMPOSITE_WEIGHTS.goalkeeping!.weights,
										false,
									)
								: 0,
					},
					pos: ratings.pos,
				};
			}

			const depthPlayersProcessed = await player.formatAll(
				depthPlayers,
				formatOptions(t.tid),
			);
			for (const p of depthPlayersProcessed) {
				processedPlayersByPid[p.pid] = p;
			}

			processedPlayersByTid[t.tid] = depthPlayersProcessed;
		}

		const playoffs =
			((await getLiveGate()).phase ?? g.get("phase")) === PHASE.PLAYOFFS;

		// We need the whole schedule even if just displaying a single game on daily_schedule so we know how many games a team has played before a given game, so we can estimate fatigue
		let upcoming = await season.getSchedule();
		if (targetDay !== undefined) {
			upcoming = upcoming.filter((game) => game.day <= targetDay);
		}

		let currentDay = upcoming[0]?.day;
		if (currentDay !== undefined) {
			const addExtraInfo = async (players: any[]) => {
				let game6EliminationGameOrGame7: boolean | undefined;
				if (playoffs && players[0]) {
					const tid = players[0].tid;
					game6EliminationGameOrGame7 = await isGame6EliminationGameOrGame7(
						playoffs,
						tid,
					);
				}

				return players.map((p) => {
					const info = extraInfo[p.pid]!;
					const injuryFactor = playThroughInjuriesFactor(
						info.injury.gamesRemaining,
					);
					if (__SPORT === "baseball") {
						return {
							...p,
							injured: info.injury.gamesRemaining > 0,
							pFatigue: info.pFatigue,
						};
					} else if (__SPORT === "hockey") {
						return {
							...p,
							injured: info.injury.gamesRemaining > 0,
							numConsecutiveGamesG: info.numConsecutiveGamesG,
							compositeRating: {
								goalkeeping:
									info.compositeRating.goalkeeping *
									injuryFactor *
									getNumConsecutiveGamesGFactor(
										info.numConsecutiveGamesG,
										playoffs,
										game6EliminationGameOrGame7,
									),
							},
							pos: info.pos,
						};
					}
				});
			};

			const getStarter = async (players: unknown[]) => {
				const augmentedPlayers = await addExtraInfo(players);
				if (__SPORT === "baseball") {
					return getStartingPitcher(augmentedPlayers, false);
				} else if (__SPORT === "hockey") {
					return getStartingAndBackupGoalies(augmentedPlayers)[0];
				}

				throw new Error("Should never happen");
			};

			for (const game of upcoming) {
				if (game.day !== currentDay) {
					// Rest/heal 1 day
					for (const p of Object.values(processedPlayersByTid).flat()) {
						const info = extraInfo[p.pid]!;
						info.pFatigue = helpers.bound(
							info.pFatigue - P_FATIGUE_DAILY_REDUCTION,
							0,
							80,
						);

						if (info.injury.gamesRemaining > 0) {
							info.injury.gamesRemaining -= 1;
							if (info.injury.gamesRemaining === 0) {
								info.injury = { type: "Healthy", gamesRemaining: 0 };
							}
						}
					}

					currentDay = game.day;
				}

				const players0 = processedPlayersByTid[game.homeTid];
				const players1 = processedPlayersByTid[game.awayTid];
				if (players0 && players1) {
					const p0 = await getStarter(players0);
					const p1 = await getStarter(players1);

					playersByGid[game.gid] = [
						// Get original injury values in pitchersByPid, whereas p0/p1 have them from simulatedInfo
						processedPlayersByPid[p0.pid],
						processedPlayersByPid[p1.pid],
					];

					for (const starter of [p0, p1]) {
						const info = extraInfo[starter.pid]!;
						if (__SPORT === "baseball") {
							info.pFatigue = P_FATIGUE_DAILY_REDUCTION * 5;
						} else if (__SPORT === "hockey") {
							info.numConsecutiveGamesG += 1;

							for (const p of processedPlayersByTid[starter.tid]!) {
								if (p.pid !== starter.pid) {
									extraInfo[p.pid]!.numConsecutiveGamesG = 0;
								}
							}
						}
					}
				}
			}
		}

		return {
			type: "byGid" as const,
			playersByGid,
		};
	} else {
		const topPlayers: Record<number, T> = {};

		const teamInfoCache = g.get("teamInfoCache");

		const tids: number[] = [];
		for (const [tid, t] of teamInfoCache.entries()) {
			if (
				!t.disabled &&
				tid !== skipTid &&
				(onlyTids === undefined || onlyTids.includes(tid))
			) {
				tids.push(tid);
			}
		}
		// (Schools, the college level's, only when asked for by name.)
		for (const tid of onlyTids ?? []) {
			if (isSchoolTid(tid) && tid !== skipTid) {
				tids.push(tid);
			}
		}

		for (const tid of tids) {
			const playersRaw = orderBy(
				await rosterOf(tid),
				(p) => {
					const ratings = last(p.ratings);
					const ovr = player.fuzzRating(ratings.ovr, ratings.fuzz);
					return ovr;
				},
				"desc",
			)
				.slice(0, numPerTeam)
				.reverse();

			const players = await player.formatAll(playersRaw, formatOptions(tid));

			topPlayers[tid] = players as T;
		}

		return {
			type: "byTid" as const,
			playersByTid: topPlayers,
		};
	}
};

// (A game still being played live is one of these too.)
type UpcomingRow = Awaited<ReturnType<typeof getUpcoming>>[number] & {
	live?: true;
};

// A school's rank as of now: the last Top 25 poll this season, else the
// rank its season row kept.
export const schoolRanks = (
	season: number,
	rows: { tid: number; rank?: number }[],
) => {
	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [sid, rank] of pollWeekRanks(polls.weeks.at(-1)!)) {
			ranks.set(schoolTid(sid), rank);
		}
	} else {
		for (const row of rows) {
			if (row.rank !== undefined) {
				ranks.set(row.tid, row.rank);
			}
		}
	}
	return ranks;
};

// Schools' games to come (the college rows of the schedule store), each side
// with its record and Top 25 rank: one school's, a night's, a conference's.
// (`nights`: the college nights of a shown day - collegeLevel/proDays.ts.
// Each row's day is the one it shows as.)
export const schoolUpcoming = async ({
	cid,
	nights,
	tid,
}: {
	cid?: number;
	nights?: number[];
	tid?: number;
}) => {
	const season = g.get("season");
	const records = new Map(
		(await idb.merged.teamSeasons.getAll({ collegeSeason: season })).map(
			(ts) => [ts.tid, ts],
		),
	);
	const ranks = schoolRanks(season, [...records.values()] as {
		tid: number;
		rank?: number;
	}[]);
	const brandings = await schoolBrandings(season);
	const scheduled = (await idb.cache.collegeSchedule())
		.filter(
			(game) =>
				(tid === undefined || game.homeTid === tid || game.awayTid === tid) &&
				(nights === undefined || nights.includes(game.day)) &&
				(cid === undefined ||
					records.get(game.homeTid)?.cid === cid ||
					records.get(game.awayTid)?.cid === cid),
		)
		.sort((a, b) => a.day - b.day || a.gid - b.gid);
	// Each game's line from the efficiency ratings (collegeLevel/
	// efficiency.ts): the predicted margin as a spread from the home side,
	// the predicted points as the total, the favorite's chance to win.
	const eff =
		scheduled.length > 0 ? await collegeEfficiency(season) : undefined;
	const line = (game: (typeof scheduled)[number]) => {
		const p = eff
			? predictCollegeGame(eff, game.homeTid, game.awayTid, !!game.neutralSite)
			: undefined;
		return p ? collegeLineOf(p) : {};
	};
	const rows = scheduled.map((game) => ({
		...line(game),
		gid: game.gid,
		day: shownCollegeDay(season, game.day),
		...(collegeNightsDated(season)
			? { date: collegeDayDate(season, game.day) }
			: {}),
		season,
		teams: [game.homeTid, game.awayTid].map((tid2) => ({
			tid: tid2,
			won: records.get(tid2)?.won ?? 0,
			lost: records.get(tid2)?.lost ?? 0,
			wonConf: records.get(tid2)?.wonConf ?? 0,
			lostConf: records.get(tid2)?.lostConf ?? 0,
			rank: ranks.get(tid2),
			branding: brandings.get(tid2),
		})),
		collegeDay: game.day,
	}));
	// One school's: its early-season event's later rounds too, against an
	// opponent still to be decided (no gid of its own, a negative one).
	if (tid !== undefined) {
		const tbd = (await eventNightsToCome(season)).get(tid) ?? [];
		for (const [i, { day, name }] of tbd.entries()) {
			rows.push({
				gid: -1 - i,
				day: shownCollegeDay(season, day),
				...(collegeNightsDated(season)
					? { date: collegeDayDate(season, day) }
					: {}),
				season,
				teams: [tid, -1].map((tid2) => ({
					tid: tid2,
					won: records.get(tid2)?.won ?? 0,
					lost: records.get(tid2)?.lost ?? 0,
					wonConf: records.get(tid2)?.wonConf ?? 0,
					lostConf: records.get(tid2)?.lostConf ?? 0,
					rank: ranks.get(tid2),
					branding: tid2 === -1 ? tbdBranding(name) : brandings.get(tid2),
				})),
				collegeDay: day,
			} as (typeof rows)[number]);
		}
		rows.sort((a, b) => a.collegeDay - b.collegeDay);
	}
	return rows.map(
		({ collegeDay: _, ...row }) => row,
	) as unknown as UpcomingRow[];
};

// An event game's opponent still to be decided.
const tbdBranding = (eventName: string) => ({
	region: "TBD",
	name: `(${eventName})`,
	abbrev: "TBD",
	imgURL: undefined,
	imgURLSmall: undefined,
	colors: ["#888888", "#cccccc", "#ffffff"] as [string, string, string],
});

// A SCHOOL'S MONTH CALENDAR, as a pro team's on a league with dates: its
// games played and to come on their nights, its nights off opening that
// night's college Daily Schedule. Undefined when its nights have no dates
// (Real Calendar off), as a pro team's.
export const getSchoolCalendar = async (
	calendarSeason: number,
	tid: number,
): Promise<CalendarData | undefined> => {
	const current = calendarSeason === g.get("season");
	const brandings = await schoolBrandings(calendarSeason);
	const teams: Record<number, CalendarTeam> = {};
	const games: CalendarGame[] = [];
	const add = (game: Omit<CalendarGame, "playoffs">) => {
		games.push({ ...game, playoffs: false });
		for (const t of [game.homeTid, game.awayTid]) {
			const branding = brandings.get(t);
			if (branding && !teams[t]) {
				teams[t] = {
					abbrev: branding.abbrev,
					region: branding.region,
					name: branding.name,
					imgURL: branding.imgURL,
					imgURLSmall: branding.imgURLSmall,
				};
			}
		}
	};
	// The network each game is on, as a pro team's national games show on
	// its calendar (one tag object a network, so its logo crosses once):
	// the league's college networks' pick, the same as the game's own score
	// bug (collegeLevel/networks.ts).
	const networkTags = new Map<string, NationalTag>();
	const logos = new Map<string, string | undefined>();
	const networkOf = async (game: Parameters<typeof collegeBroadcastOf>[0]) => {
		const network = await collegeBroadcastOf(game);
		if (!network) {
			return {};
		}
		if (!networkTags.has(network.network)) {
			networkTags.set(network.network, await nationalTag(network, logos));
		}
		return { national: networkTags.get(network.network)! };
	};
	for (const game of await idb.merged.games.getAll({
		schoolTid: tid,
		season: calendarSeason,
	})) {
		// (Played on a league with dates.)
		if (game.date === undefined) {
			continue;
		}
		const [home, away] = game.teams;
		add({
			gid: game.gid,
			date: game.date,
			day: shownCollegeDay(calendarSeason, game.day),
			homeTid: home.tid,
			awayTid: away.tid,
			homePts: home.pts,
			awayPts: away.pts,
			overtimes: game.overtimes,
			...(await networkOf(
				game as Parameters<typeof collegeBroadcastOf>[0] & typeof game,
			)),
		});
	}
	const dated = collegeNightsDated(calendarSeason);
	const schedule = current ? await idb.cache.collegeSchedule() : [];
	if (dated) {
		const listed = new Set(games.map((game) => game.gid));
		for (const game of schedule) {
			if (
				(game.homeTid === tid || game.awayTid === tid) &&
				!listed.has(game.gid)
			) {
				add({
					gid: game.gid,
					date: collegeDayDate(calendarSeason, game.day),
					day: shownCollegeDay(calendarSeason, game.day),
					homeTid: game.homeTid,
					awayTid: game.awayTid,
					...(await networkOf({
						gid: game.gid,
						season: calendarSeason,
						day: game.day,
						kind: game.kind,
						teams: [{ tid: game.homeTid }, { tid: game.awayTid }],
					})),
				});
			}
		}
	}
	// Its early-season event's later rounds, opponent to be decided.
	if (dated && current) {
		const tbd = (await eventNightsToCome(calendarSeason)).get(tid) ?? [];
		for (const [i, { day, name }] of tbd.entries()) {
			games.push({
				gid: -1 - i,
				date: collegeDayDate(calendarSeason, day),
				day: shownCollegeDay(calendarSeason, day),
				homeTid: tid,
				awayTid: -1,
				playoffs: false,
				event: name,
			});
		}
		if (tbd.length > 0) {
			teams[-1] = {
				abbrev: "TBD",
				region: "TBD",
				name: "",
				imgURL: undefined,
				imgURLSmall: undefined,
			};
		}
	}
	if (games.length === 0) {
		return;
	}
	games.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));

	// Every college night, played or to come.
	const nightDays: Record<string, number> = {};
	const nights = new Set([
		...(await getCollegeGameDays(calendarSeason)).keys(),
		...(dated ? schedule.map((game) => game.day) : []),
	]);
	for (const night of nights) {
		nightDays[collegeDayDate(calendarSeason, night)] = shownCollegeDay(
			calendarSeason,
			night,
		);
	}

	return {
		college: true,
		games,
		keyDates: [],
		nightDays,
		teams,
		today: current ? await season.getCalendarDate() : undefined,
		undated: false,
	};
};

// Each school's branding that season (its season row's, its letter mark if
// it has no logo), for the score boxes: the page looks pro teams up by tid.
export const schoolBrandings = async (season: number) => {
	const brandings = new Map<number, Game["teams"][number]["branding"]>();
	for (const ts of await idb.merged.teamSeasons.getAll({
		collegeSeason: season,
	})) {
		brandings.set(ts.tid, {
			region: ts.region,
			name: ts.name,
			abbrev: ts.abbrev,
			imgURL: schoolLogo({
				sid: sidOfTid(ts.tid),
				abbrev: ts.abbrev,
				imgURL: ts.imgURL,
			}),
			imgURLSmall: ts.imgURLSmall,
			colors: ts.colors,
		});
	}
	return brandings;
};

const updateUpcoming = async ({
	inputs,
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	// A school (the college level): no point spreads or top players; its
	// games to come and its calendar.
	if (isSchoolTid(inputs.tid)) {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			inputs.tid !== prevInputs?.tid ||
			inputs.season !== prevInputs?.season
		) {
			let upcoming =
				inputs.season === g.get("season")
					? await schoolUpcoming({ tid: inputs.tid })
					: ([] as UpcomingRow[]);
			if (upcoming.length > 0) {
				const tourneys = await collegeTourneyGames(inputs.season);
				upcoming = upcoming.map((game) => withTourney(game, tourneys));
			}
			// Its next game, when it's one of tonight's (the college nights that
			// go with the next pro day): watched live (or simmed) as a pro team's
			// game today is.
			const tonightThrough = await collegeTonightThrough();
			return {
				calendar: await getSchoolCalendar(inputs.season, inputs.tid),
				canLiveSimFirstGame:
					upcoming[0] !== undefined &&
					tonightThrough !== undefined &&
					(await idb.cache.collegeSchedule()).some(
						(game) =>
							game.gid === upcoming[0]!.gid && game.day <= tonightThrough,
					),
				elam: false,
				elamASG: false,
				season: inputs.season,
				tid: inputs.tid,
				ties: false,
				topPlayers: {
					type: "byTid" as const,
					playersByTid: {} as Record<number, [any, any]>,
				},
				upcoming,
			};
		}
		return;
	}

	// A past season: nothing to come, only its calendar.
	if (inputs.season !== g.get("season")) {
		if (
			updateEvents.has("firstRun") ||
			inputs.tid !== prevInputs?.tid ||
			inputs.season !== prevInputs?.season
		) {
			return {
				calendar: await getCalendarIfDated(inputs.season, inputs.tid),
				canLiveSimFirstGame: false,
				elam: g.get("elam"),
				elamASG: g.get("elamASG"),
				season: inputs.season,
				tid: inputs.tid,
				ties: season.hasTies("current"),
				topPlayers: {
					type: "byTid" as const,
					playersByTid: {} as Record<number, [any, any]>,
				},
				upcoming: [] as UpcomingRow[],
			};
		}
		return;
	}

	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameAttributes") ||
		updateEvents.has("gameSim") ||
		// A background sim refined the point spreads, so the numbers next to
		// each game changed.
		updateEvents.has("newPhase") ||
		updateEvents.has("liveGames") ||
		inputs.tid !== prevInputs?.tid ||
		inputs.season !== prevInputs?.season
	) {
		// A game of theirs still being played live reads as in progress, first;
		// in the playoffs nothing its tip-off worked out is there yet (see
		// liveGameGate.ts).
		const gate = await getLiveGate();
		const dayCutoff = gate.dayCutoff;
		const scheduled = (
			await getUpcoming({
				tid: inputs.tid,
			})
		).filter((game) => dayCutoff === undefined || game.day <= dayCutoff);
		const live = [...gate.games.values()]
			.filter(
				(game) =>
					game.teams[0].tid === inputs.tid || game.teams[1].tid === inputs.tid,
			)
			.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid)
			.map(liveScheduleRow);
		const upcoming: UpcomingRow[] = [...live, ...scheduled];

		let canLiveSimFirstGame = false;
		const upcoming0 = scheduled[0];
		if (upcoming0) {
			const scheduleToday = await season.getSchedule(true);
			canLiveSimFirstGame = scheduleToday.some(
				(game) => game.gid === upcoming0.gid,
			);
		}

		const topPlayers = await getTopPlayers<[any, any]>(inputs.tid, 2);

		return {
			calendar: await getCalendarIfDated(g.get("season"), inputs.tid),
			canLiveSimFirstGame,
			elam: g.get("elam"),
			elamASG: g.get("elamASG"),
			season: inputs.season,
			tid: inputs.tid,
			ties: season.hasTies("current"),
			topPlayers,
			upcoming,
		};
	}
};

const keepPrevOutput = {
	completed: keepType<Game[]>(),
};

// Based on views.gameLog.updateGamesList
const updateCompleted = async ({
	inputs,
	updateEvents,
	prevInputs,
	prevOutput,
}: ViewArgs<typeof processInputs, typeof keepPrevOutput>) => {
	// A past season's games, each team as it was branded that season (or
	// ScoreBox shows today's names and logos). A school's always (the page
	// looks pro teams up by tid).
	const school = isSchoolTid(inputs.tid);
	if (inputs.season !== g.get("season") || school) {
		if (
			updateEvents.has("firstRun") ||
			inputs.tid !== prevInputs?.tid ||
			inputs.season !== prevInputs?.season ||
			(school && updateEvents.has("gameSim"))
		) {
			const brandings = school
				? await schoolBrandings(inputs.season)
				: undefined;
			const teamSeasons = new Map<
				number,
				Awaited<ReturnType<typeof idb.merged.teamSeasons.getByTidSeason>>
			>();
			const completed: Game[] = [];
			for (const game of await getProcessedGames({
				tid: inputs.tid,
				season: inputs.season,
				includeAllStarGame: true,
			})) {
				const teams = [];
				for (const t of game.teams) {
					if (brandings) {
						teams.push({ ...t, branding: brandings.get(t.tid) });
						continue;
					}
					if (!teamSeasons.has(t.tid)) {
						teamSeasons.set(
							t.tid,
							await idb.merged.teamSeasons.getByTidSeason(t.tid, inputs.season),
						);
					}
					const teamSeason = teamSeasons.get(t.tid);
					teams.push(
						teamSeason
							? {
									...t,
									branding: {
										region: teamSeason.region,
										name: teamSeason.name,
										abbrev: teamSeason.abbrev,
										imgURL: teamSeason.imgURL,
										imgURLSmall: teamSeason.imgURLSmall,
										colors: teamSeason.colors,
									},
								}
							: t,
					);
				}
				completed.push({ ...game, teams: teams as Game["teams"] });
			}
			// A school's tournament games: the tournament, region and round,
			// each side's seed.
			if (school) {
				const tourneys = await collegeTourneyGames(inputs.season);
				if (tourneys.size > 0) {
					for (const [i, game] of completed.entries()) {
						completed[i] = withTourney(game, tourneys);
					}
				}
			}
			return { completed };
		}
		return;
	}

	// (Games still being played live are upcoming - see liveGameGate.ts. A
	// partial update below can't put one back once it's over, so with any
	// about, or one just over, the whole list is loaded again.)
	const gate = await getLiveGate();
	if (
		updateEvents.has("firstRun") ||
		inputs.tid !== prevInputs?.tid ||
		inputs.season !== prevInputs?.season ||
		updateEvents.has("liveGames") ||
		(updateEvents.has("gameSim") && gate.hidden.size > 0)
	) {
		// Load all games in list
		const completed = (
			await getProcessedGames({
				tid: inputs.tid,
				season: g.get("season"),
				includeAllStarGame: true,
			})
		).filter((game) => !gate.hidden.has(game.gid));

		return {
			completed,
		};
	}

	if (updateEvents.has("gameSim")) {
		// Partial update of only new games
		const completed = prevOutput.completed ?? [];

		const games = await getProcessedGames({
			tid: inputs.tid,
			season: g.get("season"),
			loadedGames: prevOutput.completed,
			includeAllStarGame: true,
		});

		for (let i = games.length - 1; i >= 0; i--) {
			completed.unshift(games[i]!);
		}

		return {
			completed,
		};
	}
};

export default defineView({
	id: "schedule",
	processInputs,
	keepPrevOutput,
	load: async (args) => {
		return Object.assign(
			{},
			await updateUpcoming(args),
			await updateCompleted(args),
		);
	},
});
