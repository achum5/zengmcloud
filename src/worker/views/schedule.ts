import type { LiveShown } from "../../common/types.ts";
import { pollWeekRanks } from "../../common/collegeTypes.ts";
import { schoolAsTeam } from "../core/team/schoolAsTeam.ts";
import {
	schoolPollsShown,
	schoolRanksNow,
} from "../core/collegeLevel/ranks.ts";
import { player, season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type {
	Game,
	NationalTag,
	PlayerInjury,
	ScheduleGame,
} from "../../common/types.ts";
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
	gameLengthFactor,
	getGameSpread,
} from "../../common/getGameSpread.ts";
import {
	BASKETBALL_MARGIN_KEY_SIGMA,
	expectedTotalFromRates,
	leagueAvgGameTotal,
	postedSpread,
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
	isCollegeGid,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { collegeGidsTonight } from "../core/collegeLevel/season.ts";
import { eventNightsToCome } from "../core/collegeLevel/postseason.ts";
import {
	collegeEfficiency,
	predictCollegeGame,
	collegeLineOf,
} from "../core/collegeLevel/efficiency.ts";
import {
	collegeNightsDated,
	collegeScheduleShown,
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
import { getCalendarIfDated } from "./calendar.ts";
import {
	collegeTourneyGames,
	withTourney,
} from "../core/collegeLevel/tourneyGames.ts";
import { nationalTags } from "./nationalBroadcast.ts";
import { scheduleTips } from "../core/season/setTips.ts";
import {
	getLiveGate,
	getPlayoffSeriesShown,
	liveScheduleRow,
	recordDeltas,
} from "../util/liveGameGate.ts";

// A school's name and logo, which the page doesn't have by tid.
const SCHOOL_BRANDING = [
	"abbrev",
	"colors",
	"imgURL",
	"imgURLSmall",
	"name",
	"region",
] as const;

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
	withLive,
	withTotals,
	college = tid !== undefined && isSchoolTid(tid),
}: {
	cid?: number;
	day?: number;
	onlyOneGame?: boolean;
	tid?: number;
	// The over/under on each game too (the Daily Schedule's cards).
	withTotals?: boolean;
	// The college level's games (a school's tid says so too): its schools'
	// records, Top 25 ranks, names and logos, and each game's line from the
	// efficiency ratings in place of the spread from team ovrs.
	college?: boolean;
	// A college game still being played live too, marked live, as it stood
	// going into it. (The pros' are liveScheduleRow's.)
	withLive?: boolean;
}) => {
	const collegeLive = [];
	if (college && withLive) {
		const thisSeason = g.get("season");
		const dated = collegeNightsDated(thisSeason);
		for (const game of (await getLiveGate()).games.values()) {
			if (isCollegeGid(game.gid) && game.day !== undefined) {
				collegeLive.push({
					gid: game.gid,
					homeTid: game.teams[0].tid,
					awayTid: game.teams[1].tid,
					neutralSite: game.neutralSite,
					day: shownCollegeDay(thisSeason, game.day),
					...(dated ? { date: collegeDayDate(thisSeason, game.day) } : {}),
					night: game.day,
				});
			}
		}
	}
	const liveGids = new Set(collegeLive.map((game) => game.gid));
	const schedule: (ScheduleGame & {
		neutralSite?: boolean;
		night?: number;
	})[] = college
		? [...collegeLive, ...(await collegeScheduleShown())].sort(
				(a, b) => a.night - b.night || a.gid - b.gid,
			)
		: await season.getSchedule();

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
			(college
				? (await idb.cache.schools.getAll()).map(schoolAsTeam)
				: await idb.cache.teams.getAll()
			)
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

	const liveShown = college ? await getLiveShown() : undefined;
	const teams = await team.getFormattedAll({
		attrs: [
			"playThroughInjuries",
			"playThroughInjuryDays",
			"playThroughPlan",
			"tid",
			...(college ? SCHOOL_BRANDING : []),
		],
		seasonAttrs: [
			"won",
			"lost",
			"tied",
			"otl",
			...(college ? (["wonConf", "lostConf"] as const) : []),
		],
		season: g.get("season"),
		active: true,
		college,
		// (A school's season row yet to be made reads 0-0.)
		addDummySeason: college,
		// (Its conference record too, for a game still being played live.)
		liveShown,
	});
	const teamsByTid = groupByUnique(teams, "tid");
	// (Schools' Top 25 ranks, by sid.)
	const ranks = college ? schoolRanksNow(liveShown) : undefined;

	// (Records as they stand on screen: a game still being played live isn't
	// in them yet - see liveGameGate.ts.)
	const liveGate = await getLiveGate();
	const liveDeltas =
		liveGate.games.size === 0 || college
			? undefined
			: recordDeltas(liveGate.games.values(), {
					otlSetting: !!g.get("otl", "current"),
					divByTid: new Map(),
					confByTid: new Map(),
				});

	// Only load players on teams that are actually needed, since often this is just for one game (such as updating the user's next game after every day of the regular season). Active players have tid >= 0
	// (Not a school's: its line isn't from team ovrs.)
	const tidsNeeded = new Set<number>();
	for (const game of college ? [] : filteredSchedule) {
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

	const playoffSeries = await getPlayoffSeriesShown(g.get("season"));
	// (Each series as it stands on screen: a game still being played live
	// hasn't been won yet.)
	const roundSeries = playoffSeries
		? playoffSeries.currentRound === -1 && playoffSeries.playIns
			? playoffSeries.playIns.flat()
			: playoffSeries.series[playoffSeries.currentRound]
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

		if (!t) {
			throw new Error(`No team found for tid ${tid}`);
		}

		// A school's: its conference record, Top 25 rank, name and logo (the
		// page has pro teams' by tid), and no ovr.
		if (college) {
			const { abbrev, colors, imgURL, imgURLSmall, name, region } =
				t as typeof t & Record<(typeof SCHOOL_BRANDING)[number], any>;
			const { wonConf, lostConf } = t.seasonAttrs as typeof t.seasonAttrs & {
				wonConf: number;
				lostConf: number;
			};
			return {
				ovr: undefined,
				tid,
				won: t.seasonAttrs.won,
				lost: t.seasonAttrs.lost,
				tied: t.seasonAttrs.tied,
				otl: t.seasonAttrs.otl,
				playoffs: undefined,
				wonConf,
				lostConf,
				rank: ranks!.get(sidOfTid(tid)),
				branding: { abbrev, colors, imgURL, imgURLSmall, name, region },
			};
		}

		// For basketball this is fast, but for other sports it's a bit slow. Could cache sometimes, depending on which players are injured (if nobody is in playThroughInjuries window). This would apply by default in the regular season, which is what matters, since the default is 0
		const ovr = team.ovr(playersByTid.get(tid) ?? [], {
			accountForInjuredPlayers: injuredFor(tid, gid, day),

			// This is better than checking g.get("phase"), because g.get("phase") will still show up as regular season when this is called (via setSchedule) from newDayPlayoffSeries
			playoffs: !!roundSeries,
		});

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

	const onNeutralSite = (finals: boolean | undefined) =>
		(neutralSiteSetting === "finals" && !!finals) ||
		(neutralSiteSetting === "playoffs" && phase === PHASE.PLAYOFFS);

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
		const margin = getGameSpread({
			ovr0,
			ovr1,
			homeCourtAdvantage,
			neutralSite: onNeutralSite(finals),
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
		return postedSpread(
			corrected,
			BASKETBALL_MARGIN_KEY_SIGMA *
				Math.sqrt(gameLengthFactor(numPeriods, quarterLength)),
		);
	};

	// The over/under, as the sportsbook sets it (see gameLines.ts): from each
	// team's scoring this season, per game - as it stands on screen, a game
	// still being played live left out (see liveGameShown.ts).
	const scoring =
		withTotals && !college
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
	const leagueAvgTotal =
		withTotals && !college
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

	// The national games' networks, for their previews. (None for a college
	// game: its score bug and presentation carry its network.)
	const national = college
		? new Map<number, NationalTag>()
		: await nationalTags(schedule);

	// A college game's line, from the efficiency ratings (collegeLevel/
	// efficiency.ts): the predicted margin as a spread from the home side,
	// the predicted points as the total, the favorite's chance to win.
	const efficiency =
		college && filteredSchedule.length > 0
			? await collegeEfficiency(g.get("season"), Infinity, await getLiveShown())
			: undefined;
	const collegeLine = (game: {
		homeTid: number;
		awayTid: number;
		neutralSite?: boolean;
	}) => {
		const p = efficiency
			? predictCollegeGame(
					efficiency,
					game.homeTid,
					game.awayTid,
					!!game.neutralSite,
				)
			: undefined;
		if (!p) {
			return {};
		}
		const { spread, total, winProb } = collegeLineOf(p);
		return { spread, winProb, ...(withTotals ? { total } : {}) };
	};

	// Each game's tip (season/setTips.ts).
	// (Of the nights shown, each whole.)
	const nightsShown = new Set(filteredSchedule.map((game) => game.day));
	const tips = college
		? new Map<number, number>()
		: await scheduleTips(schedule.filter((game) => nightsShown.has(game.day)));

	const upcoming: {
		date?: string;
		day: number;
		tip?: number;
		finals?: boolean;
		forceWin?: number | "tie";
		gid: number;
		national?: NationalTag;
		// A playoff game's: the wins its series takes.
		numGamesToWinSeries?: number;
		// On nobody's own floor.
		neutralSite?: true;
		season: number;
		spread?: number;
		live?: true;
		// A college game's: the favorite's chance to win (efficiency ratings).
		winProb?: number;
		total?: number;
		teams: [ReturnType<typeof getTeam>, ReturnType<typeof getTeam>];
	}[] = filteredSchedule.map((game) => {
		const { awayTid, date, day, finals, forceWin, gid, homeTid } = game;
		const teams: [ReturnType<typeof getTeam>, ReturnType<typeof getTeam>] = [
			getTeam(homeTid, gid, day),
			getTeam(awayTid, gid, day),
		];
		const tag = national.get(gid);
		if (college) {
			return {
				date,
				day,
				gid,
				...(liveGids.has(gid) ? { live: true as const } : {}),
				season: g.get("season"),
				...collegeLine(game),
				...(game.neutralSite ? { neutralSite: true as const } : {}),
				teams,
			};
		}
		const tip = tips.get(gid);
		return {
			date,
			day,
			finals,
			forceWin,
			gid,
			...(tip !== undefined ? { tip } : {}),
			...(tag ? { national: tag } : {}),
			...(numGamesToWinSeries !== undefined &&
			teams[0].playoffs &&
			teams[1].playoffs
				? { numGamesToWinSeries }
				: {}),
			...(onNeutralSite(finals) ? { neutralSite: true as const } : {}),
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
	});

	// A school's early-season event: its later rounds too, on their nights,
	// against an opponent still to be decided (no gid of its own, a negative
	// one).
	if (college && tid !== undefined && day === undefined && !onlyOneGame) {
		const thisSeason = g.get("season");
		const dated = collegeNightsDated(thisSeason);
		const tbd = (await eventNightsToCome(thisSeason)).get(tid) ?? [];
		for (const [i, event] of tbd.entries()) {
			upcoming.push({
				gid: -1 - i,
				day: shownCollegeDay(thisSeason, event.day),
				...(dated ? { date: collegeDayDate(thisSeason, event.day) } : {}),
				season: thisSeason,
				teams: [
					getTeam(tid, -1, event.day),
					{
						tid: -1,
						won: 0,
						lost: 0,
						branding: tbdBranding(event.name),
					} as ReturnType<typeof getTeam>,
				],
				// (Its night, for the order below.)
				night: event.day,
			} as (typeof upcoming)[number]);
		}
		if (tbd.length > 0) {
			const nightOf = new Map(
				filteredSchedule.map((game) => [game.gid, game.night]),
			);
			upcoming.sort(
				(a, b) =>
					(nightOf.get(a.gid) ?? (a as { night?: number }).night ?? 0) -
					(nightOf.get(b.gid) ?? (b as { night?: number }).night ?? 0),
			);
			for (const game of upcoming) {
				delete (game as { night?: number }).night;
			}
		}
	}

	return upcoming;
};

export const getTopPlayers = async <T extends any[]>(
	skipTid: number | undefined,
	numPerTeam: number,

	// On daily schedule, for baseball SP calculation, we don't need to look at any games beyond the requested day
	targetDay?: number,
	// Just these teams' (one game's, on a series' page).
	onlyTids?: number[],
	// Just these players (Watch List only, collegeLevel/watchScope.ts): a team
	// without one of them has none.
	onlyPids?: Set<number>,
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
				(await rosterOf(tid)).filter((p) => !onlyPids || onlyPids.has(p.pid)),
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
	liveShown?: LiveShown,
) => {
	const ranks = new Map<number, number>();
	const polls = schoolPollsShown(liveShown);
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

// An event game's opponent still to be decided.
const tbdBranding = (eventName: string) => ({
	region: "TBD",
	name: `(${eventName})`,
	abbrev: "TBD",
	imgURL: undefined,
	imgURLSmall: undefined,
	colors: ["#888888", "#cccccc", "#ffffff"] as [string, string, string],
});

const updateUpcoming = async ({
	inputs,
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	// A school's games are played by college rules: no Elam Ending, no ties.
	const school = isSchoolTid(inputs.tid);
	const elam = !school && g.get("elam");
	const elamASG = !school && g.get("elamASG");
	const ties = !school && season.hasTies("current");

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
				elam,
				elamASG,
				season: inputs.season,
				tid: inputs.tid,
				ties,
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
		// liveGameGate.ts). (The pros' days: a school's show as its nights.)
		const gate = await getLiveGate();
		const dayCutoff = school ? undefined : gate.dayCutoff;
		let scheduled = (
			await getUpcoming({
				tid: inputs.tid,
				withLive: true,
			})
		).filter((game) => dayCutoff === undefined || game.day <= dayCutoff);
		// A school's tournament games: the tournament, region and round, each
		// side's seed.
		if (school && scheduled.length > 0) {
			const tourneys = await collegeTourneyGames(inputs.season);
			scheduled = scheduled.map((game) => withTourney(game, tourneys));
		}
		// (A school's live game is one of those, marked.)
		const live = school
			? scheduled.filter((game) => game.live)
			: [...gate.games.values()]
					.filter(
						(game) =>
							game.teams[0].tid === inputs.tid ||
							game.teams[1].tid === inputs.tid,
					)
					.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid)
					.map(liveScheduleRow);
		scheduled = scheduled.filter((game) => !game.live);
		const upcoming: UpcomingRow[] = [...live, ...scheduled];

		// Its next game, when it's one of today's: watched live (or simmed).
		// (A school's today: the college nights that go with the next pro day.)
		let canLiveSimFirstGame = false;
		const upcoming0 = scheduled[0];
		if (upcoming0) {
			const todayGids = school
				? await collegeGidsTonight()
				: (await season.getSchedule(true)).map((game) => game.gid);
			canLiveSimFirstGame = todayGids.includes(upcoming0.gid);
		}

		// (A school's opponents', by name: schools are only listed when asked
		// for.)
		const topPlayers = await getTopPlayers<[any, any]>(
			inputs.tid,
			2,
			undefined,
			school
				? [
						...new Set(
							upcoming.flatMap((game) =>
								game.teams
									.map((t) => t.tid)
									.filter((tid) => tid >= 0 && tid !== inputs.tid),
							),
						),
					]
				: undefined,
		);

		return {
			// (Its games to come with the lines just worked out above.)
			calendar: await getCalendarIfDated(
				g.get("season"),
				inputs.tid,
				scheduled,
			),
			canLiveSimFirstGame,
			elam,
			elamASG,
			season: inputs.season,
			tid: inputs.tid,
			ties,
			topPlayers,
			upcoming,
		};
	}
};

const keepPrevOutput = {
	completed: keepType<Game[]>(),
};

// Games as their page shows them: a past season's each team as it was
// branded that season (or ScoreBox shows today's names and logos), a
// school's always (the page has pro teams' by tid), with its tournament
// games' line and seeds.
const shownGames = async (games: Game[], season: number, school: boolean) => {
	if (season === g.get("season") && !school) {
		return games;
	}
	const teamSeasons = new Map<
		number,
		Awaited<ReturnType<typeof idb.merged.teamSeasons.getByTidSeason>>
	>();
	const tourneys = school ? await collegeTourneyGames(season) : undefined;
	const out: Game[] = [];
	for (const game of games) {
		const teams = [];
		for (const t of game.teams) {
			if (!teamSeasons.has(t.tid)) {
				teamSeasons.set(
					t.tid,
					await idb.merged.teamSeasons.getByTidSeason(t.tid, season),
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
								// (A school with no logo: its letter mark.)
								imgURL: isSchoolTid(t.tid)
									? schoolLogo({
											sid: sidOfTid(t.tid),
											abbrev: teamSeason.abbrev,
											imgURL: teamSeason.imgURL,
										})
									: teamSeason.imgURL,
								imgURLSmall: teamSeason.imgURLSmall,
								colors: teamSeason.colors,
							},
						}
					: t,
			);
		}
		const shown = { ...game, teams: teams as Game["teams"] };
		out.push(tourneys ? withTourney(shown, tourneys) : shown);
	}
	return out;
};

// Based on views.gameLog.updateGamesList
const updateCompleted = async ({
	inputs,
	updateEvents,
	prevInputs,
	prevOutput,
}: ViewArgs<typeof processInputs, typeof keepPrevOutput>) => {
	const school = isSchoolTid(inputs.tid);
	if (inputs.season !== g.get("season")) {
		if (
			updateEvents.has("firstRun") ||
			inputs.tid !== prevInputs?.tid ||
			inputs.season !== prevInputs?.season
		) {
			return {
				completed: await shownGames(
					await getProcessedGames({
						tid: inputs.tid,
						season: inputs.season,
						includeAllStarGame: true,
					}),
					inputs.season,
					school,
				),
			};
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
			completed: await shownGames(completed, inputs.season, school),
		};
	}

	if (updateEvents.has("gameSim")) {
		// Partial update of only new games
		const completed = prevOutput.completed ?? [];

		const games = await shownGames(
			await getProcessedGames({
				tid: inputs.tid,
				season: g.get("season"),
				loadedGames: prevOutput.completed,
				includeAllStarGame: true,
			}),
			inputs.season,
			school,
		);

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
