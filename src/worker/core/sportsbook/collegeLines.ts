import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { line as speedLogLine } from "../collegeLevel/speedLog.ts";
import {
	SCHOOL_TID_OFFSET,
	schoolTid,
	sidOfTid,
	collegeDayDate,
	isCollegeGid,
} from "../../../common/college.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
	type CollegeScheduleGame,
	type School,
	type SchoolSeason,
} from "../../../common/collegeTypes.ts";
import type { LiveShown } from "../../../common/types.ts";
import {
	bracketOrder,
	REGION_ORDER,
	REGIONS_DOWN,
	type CollegePlayoffSeries,
} from "../../../common/collegePlayoffSeries.ts";
import { confTourneyName } from "../../../common/collegeTourneyNames.ts";
import { collegeAwardBrandName } from "../../../common/collegeBrands.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import {
	capTopProb,
	coverProbs,
	overProb,
	postedSpread,
	probIgnoringPush,
	strengthProbs,
	toHalfPointLine,
} from "../../../common/sportsbookOdds.ts";
import {
	longshotVig,
	probToAmerican,
	probToAmericanOnOdds,
	SPORTSBOOK_FUTURES_VIG,
	SPORTSBOOK_MAX_AMERICAN,
} from "../../../common/sportsbook.ts";
import {
	awardSharpness,
	awardWinProbs,
	sharpenProbs,
	talentScores,
	talentWeight,
} from "../../../common/awardOdds.ts";
import {
	collegeEfficiency,
	predictCollegeGame,
	type CollegeEfficiency,
} from "../collegeLevel/efficiency.ts";
import { PREDICTION_SD } from "../collegeLevel/efficiencyMath.ts";
import {
	getCollegeSeasonTournaments,
	getSchools,
	schoolSeasonsNow,
} from "../collegeLevel/read.ts";
import { confProfile, confTourneyRounds } from "../collegeLevel/calendar.ts";
import { ladderSlots, placeNational } from "../collegeLevel/postseason.ts";
import { collegeAwardSettings } from "../collegeLevel/awards.ts";
import { NATIONAL_AWARDS } from "../collegeLevel/awardNames.ts";
import { getAwardCandidates } from "../awards/getAwardCandidates.ts";
import {
	collegeNightsDated,
	shownCollegeDay,
} from "../collegeLevel/proDays.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { futuresOffWhileLive, scheduleGoingIn } from "./liveHold.ts";
import { FUTURES_TOP_PRICE, priceBoard } from "./futuresPricing.ts";
import {
	buildTierBoard,
	notSettled,
	openUnlessDecided,
	PRESEASON_AWARD_MAX_PROB,
	PRESEASON_AWARD_POWER,
	priceFuture,
	sortedByPrice,
	type SportsbookBoard,
	type SportsbookTeamInfo,
} from "./getLines.ts";
import {
	simulateCollegeFutures,
	winTotalFromSamples,
	type CollegeFuturesInput,
	type ConfTourneyPlan,
	type FuturesBracket,
	type NationalPlan,
} from "./collegeFutures.ts";

// THE COLLEGE SPORTSBOOK: the pros' book (getLines.ts), every market of it
// in college basketball's terms. Game lines are the efficiency ratings'
// predictions (collegeLevel/efficiency.ts, the lines the schedule shows),
// priced as the pros' are; the futures are one simulation of what's left of
// the season (collegeFutures.ts): the national title and Final Four in
// place of the pros' title, each conference's tournament in place of a
// conference, each conference's regular season in place of a division, and
// regular season win totals; the awards are the college ones
// (collegeLevel/awards.ts), each team award's places as the pros' All-League
// tiers. Bets come from the school a person coaches (its own wallet).

// The school this device bets from: the one it coaches.
export const collegeBettorTid = () => {
	const sid = g.get("userSid");
	return sid === undefined ? undefined : schoolTid(sid);
};

// The schools people here coach.
export const collegeUserTids = () =>
	new Set((g.get("collegeUserSids") ?? []).map(schoolTid));

const MAX_GAME_LINES = 120;
// Seasons the futures play out. Each one works its tournaments out exactly
// (collegeFutures.ts), so the title, Final Four and conference tournament
// boards need far fewer than counting did; a thousand keeps the board's
// cost where two thousand counted seasons had it.
const FUTURES_ITERATIONS = 1000;

// The efficiency ratings' preseason margin is off by about this much (per
// 100 possessions) from a school's real strength, and a game says this
// much about it.
const PRIOR_EM_SD = 5.5;
const GAME_EM_SD = (PREDICTION_SD * 100) / 68;
const emUncertainty = (gp: number) =>
	1 / Math.sqrt(1 / PRIOR_EM_SD ** 2 + gp / GAME_EM_SD ** 2);
// A game's own noise around the margin its true ratings give.
const GAME_SIGMA = 12;
export { GAME_SIGMA as COLLEGE_GAME_SIGMA };

const priceOdds = (prob: number) =>
	probToAmerican(prob, { maxAmerican: SPORTSBOOK_MAX_AMERICAN });
// A moneyline: the hold on the odds (sportsbook.ts probToAmericanOnOdds), -110
// a side on a pick'em as the pros', so a 26-point favourite hangs about
// -6500 rather than the -99900 the hold on the chance gives him.
const MONEYLINE_HOLD = 0.09;
const priceMoneyline = (prob: number) =>
	probToAmericanOnOdds(prob, {
		vig: MONEYLINE_HOLD,
		maxAmerican: SPORTSBOOK_MAX_AMERICAN,
	});

// A college game's lines from the efficiency ratings' prediction, priced as
// a pro game's are (gameLines.ts): the spread off the predicted margin, the
// moneyline off the chance to win, the total off the predicted points.
export const priceCollegeGame = (
	eff: CollegeEfficiency,
	game: Pick<CollegeScheduleGame, "homeTid" | "awayTid" | "neutralSite">,
) => {
	const p = predictCollegeGame(
		eff,
		game.homeTid,
		game.awayTid,
		!!game.neutralSite,
	);
	if (!p) {
		return undefined;
	}
	const margin = p.pts[0] - p.pts[1];
	const expectedTotal = p.pts[0] + p.pts[1];
	const pHome = probIgnoringPush(coverProbs(margin, 0, PREDICTION_SD));
	const spreadLine = -postedSpread(margin, PREDICTION_SD) + 0;
	const pHomeCovers = probIgnoringPush(
		coverProbs(margin, spreadLine, PREDICTION_SD),
	);
	const totalLine = toHalfPointLine(expectedTotal);
	const pOver = overProb(expectedTotal, totalLine);
	return {
		margin,
		expectedTotal,
		neutralSite: !!game.neutralSite,
		moneyline: {
			home: priceMoneyline(pHome),
			away: priceMoneyline(1 - pHome),
		},
		spread: {
			line: spreadLine,
			home: priceOdds(pHomeCovers),
			away: priceOdds(1 - pHomeCovers),
		},
		total: {
			line: totalLine,
			over: priceOdds(pOver),
			under: priceOdds(1 - pOver),
		},
	};
};

const isRegularKind = (kind: CollegeScheduleGame["kind"]) =>
	!COLLEGE_POSTSEASON_KINDS.has(kind);

// A tournament row as the simulation plays it.
const bracketOfRow = (row: CollegePlayoffSeries): FuturesBracket => {
	const decided = new Map<string, number>();
	for (const [r, round] of row.series.entries()) {
		for (const [i, m] of round.entries()) {
			if (!m.away || m.home.tid < 0 || m.away.tid < 0) {
				continue;
			}
			if (m.home.won > 0) {
				decided.set(`${r}-${i}`, m.home.tid);
			} else if (m.away.won > 0) {
				decided.set(`${r}-${i}`, m.away.tid);
			}
		}
	}
	const seeds = new Map<number, number>();
	for (const m of row.series[0] ?? []) {
		for (const t of [m.home, m.away]) {
			if (t && t.tid >= 0) {
				seeds.set(t.tid, t.seed);
			}
		}
	}
	return {
		first: (row.series[0] ?? []).map((m) => [m.home.tid, m.away?.tid ?? -1]),
		decided,
		seeds,
		campusRounds: row.college.campusRounds ?? 0,
	};
};

// The four schools in a tournament's semifinals, once they're known.
export const semifinalists = (row: CollegePlayoffSeries) => {
	const semis = row.series.find(
		(round, r) => r > 0 && round.length === 2 && round.every((m) => m.away),
	);
	return semis?.flatMap((m) => [m.home.tid, m.away!.tid]);
};

type TeamRow = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	americanOdds: number;
};

// What the futures simulation plays from (simulateCollegeFutures): the
// schools as the efficiency ratings see them, what's left of the regular
// season, the early-season events still going, each conference's tournament
// and the national one. Also the smart CPU's (smartCpu/collegePlayThrough.ts).
export const collegeFuturesSetup = ({
	season,
	schoolSeasons,
	schedule,
	tourneys,
	eff,
	schools,
}: {
	season: number;
	schoolSeasons: SchoolSeason[];
	schedule: CollegeScheduleGame[];
	tourneys: CollegePlayoffSeries[];
	eff: CollegeEfficiency;
	schools: Map<number, School>;
}) => {
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const active = schoolSeasons.filter((ss) => eff.ratings.has(ss.tid));
	const regularLeft = new Map<number, number>();
	const futuresSchedule = [];
	for (const game of schedule) {
		if (!isRegularKind(game.kind)) {
			continue;
		}
		for (const tid of [game.homeTid, game.awayTid]) {
			regularLeft.set(tid, (regularLeft.get(tid) ?? 0) + 1);
		}
		futuresSchedule.push({
			home: game.homeTid,
			away: game.awayTid,
			neutral: !!game.neutralSite,
			conf: game.kind === "conf",
		});
	}

	// Early-season events still going: each school plays every round.
	const events = [];
	for (const row of tourneys) {
		if (row.college.kind !== "event" || row.college.champion !== undefined) {
			continue;
		}
		const tids = (row.series[0] ?? [])
			.flatMap((m) => [m.home.tid, m.away?.tid ?? -1])
			.filter((tid) => tid >= 0);
		const roundsDone = row.series.filter(
			(round) =>
				round.length > 0 &&
				round.every((m) => !m.away || m.home.won + m.away.won > 0),
		).length;
		const scheduled = new Map<number, number>();
		for (const game of schedule) {
			if (game.kind === "event") {
				for (const tid of [game.homeTid, game.awayTid]) {
					scheduled.set(tid, (scheduled.get(tid) ?? 0) + 1);
				}
			}
		}
		const gamesLeft = new Map<number, number>();
		for (const tid of tids) {
			const left = row.series.length - roundsDone - (scheduled.get(tid) ?? 0);
			if (left > 0) {
				gamesLeft.set(tid, left);
				regularLeft.set(tid, (regularLeft.get(tid) ?? 0) + left);
			}
		}
		events.push({ tids, gamesLeft });
	}

	const confRows = new Map(
		tourneys
			.filter((row) => row.college.kind === "confTourney")
			.map((row) => [row.college.cid!, row]),
	);
	const topSeedOf = (cid: number) =>
		schoolSeasons.find((ss) => ss.cid === cid && ss.confSeed === 1)?.tid;
	const confPlans: ConfTourneyPlan[] = [];
	for (const conf of confs) {
		const members = active.filter((ss) => ss.cid === conf.cid);
		if (members.length === 0) {
			continue;
		}
		const row = confRows.get(conf.cid);
		if (row?.college.champion !== undefined) {
			confPlans.push({
				cid: conf.cid,
				kind: "done",
				champion: row.college.champion,
				topSeed: topSeedOf(conf.cid),
			});
		} else if (row) {
			confPlans.push({
				cid: conf.cid,
				kind: "made",
				bracket: bracketOfRow(row),
				topSeed: topSeedOf(conf.cid),
			});
		} else {
			const profile = confProfile(conf, members.length);
			const field =
				profile.field > 0
					? Math.min(profile.field, members.length)
					: members.length;
			const numRounds = confTourneyRounds(field);
			confPlans.push({
				cid: conf.cid,
				kind: "planned",
				order:
					field <= 8
						? bracketOrder(2 ** numRounds)
						: ladderSlots(field, numRounds),
				field,
				campusRounds: profile.campus ? Math.min(profile.campus, numRounds) : 0,
			});
		}
	}

	const nationalRow = tourneys.find((row) => row.college.kind === "ncaa");
	const cidByTid = new Map(
		[...schools.values()].map((s) => [schoolTid(s.sid), s.cid]),
	);
	const national: NationalPlan =
		nationalRow?.college.champion !== undefined
			? {
					kind: "done",
					champion: nationalRow.college.champion,
					finalFour: semifinalists(nationalRow) ?? [],
				}
			: nationalRow
				? { kind: "made", bracket: bracketOfRow(nationalRow) }
				: {
						kind: "planned",
						// (Placed by tid: placeNational only matches ids.)
						place: (autoBids, scores) => {
							const { placed } = placeNational(autoBids, scores, cidByTid, {
								fieldOnly: true,
							});
							const places: number[][] = [];
							for (const region of REGIONS_DOWN) {
								for (const seed of REGION_ORDER) {
									places.push(placed.get(`${region}-${seed}`)?.sids ?? []);
								}
							}
							return places;
						},
					};

	const avgTempo = eff.league.avgT || 68;
	const gamesPlayed = active.reduce((sum, ss) => sum + ss.won + ss.lost, 0);
	const input: Omit<CollegeFuturesInput, "iterations" | "seed"> = {
		teams: active.map((ss) => {
			const r = eff.ratings.get(ss.tid)!;
			return {
				tid: ss.tid,
				cid: ss.cid,
				won: ss.won,
				lost: ss.lost,
				wonConf: ss.wonConf ?? 0,
				lostConf: ss.lostConf ?? 0,
				em: r.o - r.d,
				tempo: r.t,
				uncertainty: emUncertainty(r.gp),
			};
		}),
		schedule: futuresSchedule,
		events,
		confTourneys: confPlans,
		national,
		avgTempo,
		homeEdge: eff.league.home,
		gameSigma: GAME_SIGMA,
	};
	return {
		confs,
		active,
		regularLeft,
		confRows,
		confPlans,
		nationalRow,
		national,
		gamesPlayed,
		avgTempo,
		input,
	};
};

let cached: { key: string; board: SportsbookBoard } | undefined;

export const getCollegeLines = async (): Promise<SportsbookBoard> => {
	const season = g.get("season");
	// Futures priced as they stood going into a game still being played live
	// (see liveHold.ts).
	const gate = await getLiveGate();
	const liveGames = [...gate.games.values()].filter((game) =>
		isCollegeGid(game.gid),
	) as unknown as CollegeGame[];
	const liveShown = liveGames.length > 0 ? await getLiveShown() : undefined;
	const schoolSeasons = (await schoolSeasonsNow(season))
		.filter((ss) => ss.cid !== undefined)
		.map((ss) => (liveShown ? liveShown.teamSeason(ss) : ss));
	const schedule = (await idb.cache.collegeSchedule()).sort(
		(a, b) => a.day - b.day || a.gid - b.gid,
	);
	const tourneys = (await getCollegeSeasonTournaments(season)).map(
		(row) => liveShown?.playoffSeries(row) ?? row,
	);
	const awardsRow = await idb.merged.awards.getCollege(season);

	// Everything the board is made of: the same state always prices the same
	// board, so a bet checked against it (bets.ts) finds the prices shown.
	let decidedGames = 0;
	for (const row of tourneys) {
		for (const round of row.series) {
			for (const m of round) {
				decidedGames += (m.home.won ?? 0) + (m.away?.won ?? 0);
			}
		}
	}
	const key = [
		g.get("lid"),
		season,
		g.get("phase"),
		schedule.length,
		schedule[0]?.gid,
		schoolSeasons.reduce((sum, ss) => sum + ss.won + ss.lost, 0),
		tourneys.length,
		decidedGames,
		awardsRow ? 1 : 0,
		[...gate.hidden].join(","),
		JSON.stringify(g.get("collegeBrands") ?? null).length,
	].join("|");
	if (cached?.key === key) {
		return cached.board;
	}

	const startedAt = performance.now();
	const eff = await collegeEfficiency(season, Infinity, liveShown);
	const schools = await getSchools();
	const infoCache = g.get("schoolInfoCache") ?? [];
	const teamInfo: SportsbookTeamInfo = {};
	const infoOf = (tid: number) => {
		let info = teamInfo[tid];
		if (!info) {
			const sid = sidOfTid(tid);
			const s = infoCache[sid];
			const school = schools.get(sid);
			info = {
				abbrev: s?.abbrev ?? school?.abbrev ?? "",
				region: s?.region ?? school?.region ?? "",
				name: s?.name ?? school?.name ?? "",
				imgURL: school ? schoolLogo(school) : undefined,
				colors: school?.colors,
				cid: school?.cid,
			};
			teamInfo[tid] = info;
		}
		return info;
	};
	const seasonByTid = new Map(schoolSeasons.map((ss) => [ss.tid, ss]));

	// --- Game lines ---------------------------------------------------------
	// Off the board while a game it follows is being watched live.
	const liveTids = new Set<number>();
	for (const game of gate.games.values()) {
		for (const t of game.teams) {
			liveTids.add(t.tid);
		}
	}
	const dated = collegeNightsDated(season);
	const userTid = collegeBettorTid();
	const upcoming = schedule.filter(
		(game) =>
			game.homeTid >= 0 &&
			game.awayTid >= 0 &&
			!gate.hidden.has(game.gid) &&
			!liveTids.has(game.homeTid) &&
			!liveTids.has(game.awayTid),
	);
	// The next two nights, the night's biggest games first (a school of
	// yours, then the best-ranked, then the best-rated).
	const nights = [...new Set(upcoming.map((game) => game.day))].slice(0, 2);
	const rankOf = (tid: number) => seasonByTid.get(tid)?.rank ?? 99;
	const emOf = (tid: number) => {
		const r = eff.ratings.get(tid);
		return r ? r.o - r.d : -99;
	};
	const importance = (game: CollegeScheduleGame) =>
		(game.homeTid === userTid || game.awayTid === userTid ? -1000 : 0) +
		Math.min(rankOf(game.homeTid), rankOf(game.awayTid)) * 10 -
		Math.max(emOf(game.homeTid), emOf(game.awayTid)) / 10;
	const games: SportsbookBoard["games"] = [];
	for (const night of nights) {
		const tonight = upcoming
			.filter((game) => game.day === night)
			.sort((a, b) => importance(a) - importance(b) || a.gid - b.gid);
		for (const game of tonight) {
			if (games.length >= MAX_GAME_LINES) {
				break;
			}
			const line = priceCollegeGame(eff, game);
			if (!line) {
				continue;
			}
			const side = (tid: number) => {
				const info = infoOf(tid);
				const ss = seasonByTid.get(tid);
				return {
					tid,
					abbrev: info.abbrev,
					region: info.region,
					name: info.name,
					won: ss?.won ?? 0,
					lost: ss?.lost ?? 0,
					ats: "",
				};
			};
			games.push({
				gid: game.gid,
				day: shownCollegeDay(season, game.day),
				date: dated ? collegeDayDate(season, game.day) : undefined,
				tip: game.tip,
				home: side(game.homeTid),
				away: side(game.awayTid),
				moneyline: line.moneyline,
				spread: line.spread,
				total: line.total,
			} as SportsbookBoard["games"][number]);
		}
	}

	// --- Futures --------------------------------------------------------------
	// (An event's next round, drawn up from a live game, isn't yet.)
	const futuresSchedule = scheduleGoingIn(
		schedule.filter(
			(row) =>
				row.kind !== "event" ||
				!liveGames.some(
					(game) =>
						game.kind === "event" &&
						row.day > game.day &&
						game.teams.some(
							(t) => t.tid === row.homeTid || t.tid === row.awayTid,
						),
				),
		),
		liveGames.map(({ gid, day, kind, neutralSite, teams: [home, away] }) => ({
			gid,
			day,
			kind,
			neutralSite,
			homeTid: home.tid,
			awayTid: away.tid,
		})),
	);
	const {
		confs,
		active,
		regularLeft,
		confRows,
		confPlans,
		nationalRow,
		national,
		gamesPlayed,
		avgTempo,
		input: futuresInput,
	} = collegeFuturesSetup({
		season,
		schoolSeasons,
		schedule: futuresSchedule,
		tourneys,
		eff,
		schools,
	});
	const futuresAt = performance.now();
	const sim = simulateCollegeFutures({
		...futuresInput,
		iterations: FUTURES_ITERATIONS,
		seed:
			(season * 9301 + gamesPlayed * 49297 + decidedGames * 233 + 17) %
			2147483647,
	});
	const futuresMs = performance.now() - futuresAt;

	// A school's projected strength (win totals' order): its margin a game.
	const strengthOf = (tid: number) => (emOf(tid) * avgTempo) / 100;
	// Each board's exact chances, held and priced as one board (the pros'
	// futuresPricing.ts). Before the season is played it holds more.
	const seasonLeft = Math.max(
		0,
		Math.min(
			1,
			[...regularLeft.values()].reduce((sum, left) => sum + left, 0) /
				Math.max(
					1,
					active.reduce(
						(sum, ss) =>
							sum + (regularLeft.get(ss.tid) ?? 0) + ss.won + ss.lost,
						0,
					),
				),
		),
	);
	const board = (tids: number[], probs: Map<number, number>) => {
		const prices = priceBoard(
			new Map(tids.map((tid) => [tid, probs.get(tid) ?? 0])),
			seasonLeft,
		);
		return tids.map((tid): TeamRow => {
			const info = infoOf(tid);
			return {
				tid,
				abbrev: info.abbrev,
				region: info.region,
				name: info.name,
				americanOdds: prices.get(tid) ?? FUTURES_TOP_PRICE,
			};
		});
	};

	// Only who's still alive, once a field is picked.
	const alive = (probs: Map<number, number>, inBracket: boolean) =>
		active
			.map((ss) => ss.tid)
			.filter((tid) => !inBracket || (probs.get(tid) ?? 0) > 0);

	const nationalOver = national.kind === "done";
	const sortRows = (rows: TeamRow[]) =>
		openUnlessDecided(rows.sort((a, b) => a.americanOdds - b.americanOdds));
	const championship = nationalOver
		? []
		: sortRows(board(alive(sim.title, national.kind === "made"), sim.title));
	const finalFour =
		nationalOver || (nationalRow && semifinalists(nationalRow))
			? []
			: sortRows(
					board(alive(sim.finalFour, national.kind === "made"), sim.finalFour),
				);

	const conferences: SportsbookBoard["conferences"] = [];
	const divisions: SportsbookBoard["divisions"] = [];
	for (const plan of confPlans) {
		const conf = confs.find((c) => c.cid === plan.cid)!;
		const members = active.filter((ss) => ss.cid === plan.cid);
		if (plan.kind !== "done") {
			const row = confRows.get(plan.cid);
			const teams = sortRows(
				board(
					members
						.map((ss) => ss.tid)
						.filter(
							(tid) =>
								plan.kind !== "made" || (sim.confTourney.get(tid) ?? 0) > 0,
						),
					sim.confTourney,
				),
			);
			if (teams.length > 0) {
				conferences.push({
					cid: plan.cid,
					name: row?.college.name ?? confTourneyName(conf),
					teams,
				});
			}
		}
		if (plan.kind === "planned") {
			const teams = sortRows(
				board(
					members.map((ss) => ss.tid),
					sim.confRegular,
				),
			);
			if (teams.length > 0) {
				divisions.push({
					did: plan.cid,
					name: `${conf.name} Regular Season`,
					teams,
				});
			}
		}
	}

	const winTotals: SportsbookBoard["winTotals"] = [];
	for (const ss of active) {
		if ((regularLeft.get(ss.tid) ?? 0) === 0) {
			continue;
		}
		const wt = winTotalFromSamples(sim.wins.get(ss.tid)!);
		const info = infoOf(ss.tid);
		winTotals.push({
			tid: ss.tid,
			abbrev: info.abbrev,
			region: info.region,
			name: info.name,
			line: wt.line,
			over: priceOdds(wt.pOver),
			under: priceOdds(1 - wt.pOver),
		});
	}
	winTotals.sort(
		(a, b) => b.line - a.line || strengthOf(b.tid) - strengthOf(a.tid),
	);

	// --- Awards -----------------------------------------------------------------
	const totalLeft = [...regularLeft.values()].reduce((a, b) => a + b, 0);
	const fractionComplete =
		gamesPlayed + totalLeft > 0 ? gamesPlayed / (gamesPlayed + totalLeft) : 1;
	const awardsClosed = !!awardsRow || totalLeft === 0;
	const awardsAt = performance.now();
	const awardBoards = awardsClosed
		? undefined
		: await collegeAwardBoards({
				season,
				schoolSeasons,
				fractionComplete,
				seed: (season * 31 + gamesPlayed) % 2147483647,
				infoOf,
				liveShown,
			});

	const brands = g.get("collegeBrands");
	const A = NATIONAL_AWARDS;
	const liveHold =
		(liveGames.length > 0 && !liveShown) ||
		futuresOffWhileLive(
			liveGames,
			futuresSchedule.filter((row) => isRegularKind(row.kind)),
			tourneys.some((row) => row.college.kind !== "event"),
		);
	const out: SportsbookBoard = {
		games,
		// (No series: every round of every tournament is a single game.)
		series: [],
		seriesRound: "",
		seriesHeld: false,
		championship: liveHold ? [] : championship,
		conferences: liveHold ? [] : conferences,
		divisions: liveHold ? [] : divisions,
		winTotals: liveHold ? [] : winTotals,
		awards: liveHold ? [] : (awardBoards?.awards ?? []),
		allLeague: liveHold ? [] : (awardBoards?.allLeague ?? []),
		allDefensive: liveHold ? [] : (awardBoards?.allDefensive ?? []),
		allRookie: liveHold ? [] : (awardBoards?.allRookie ?? []),
		allStar: [],
		liveHold,
		allStarRosterSize: 0,
		allRookieSpots: ALL_FRESHMAN_SPOTS,
		college: true,
		finalFour: liveHold ? [] : finalFour,
		names: {
			championship: "National Championship",
			finalFour: "Final Four",
			confSuffix: "Winner",
			divSuffix: "Winner",
			allLeague: collegeAwardBrandName(brands, A.aa),
			allDefensive: collegeAwardBrandName(brands, A.def),
			allRookie: collegeAwardBrandName(brands, A.af),
			allRookieCard: `Makes an ${collegeAwardBrandName(brands, A.af)} Team`,
		},
		teamInfo,
		confNames: Object.fromEntries(confs.map((conf) => [conf.cid, conf.name])),
	};
	// Every school, for wallets and balances that hold no line on the board.
	for (const sid of schools.keys()) {
		infoOf(schoolTid(sid));
	}
	cached = { key, board: out };
	speedLogLine(
		`Sportsbook board: ${((performance.now() - startedAt) / 1000).toFixed(2)} s (futures ${(futuresMs / 1000).toFixed(2)} s, awards ${((performance.now() - awardsAt) / 1000).toFixed(2)} s)`,
	);
	return out;
};

// Two All-Freshman teams of five.
export const ALL_FRESHMAN_SPOTS = 10;

// How deep each award race is read for the boards: the biggest field (the
// All-America board's 40) and the best players by rating behind it.
const RACE_DEPTH = 60;

// The college awards' market keys (the pros' award keys, as the college
// awards act as them).
export const COLLEGE_AWARD_KEYS = {
	mvp: NATIONAL_AWARDS.poy,
	dpoy: NATIONAL_AWARDS.dpoy,
	roy: NATIONAL_AWARDS.foy,
	smoy: NATIONAL_AWARDS.smoy,
	mip: NATIONAL_AWARDS.mip,
} as const;

type AwardRow = {
	pid: number;
	name: string;
	tid: number;
	abbrev: string;
	americanOdds: number;
};

const collegeAwardBoards = async ({
	season,
	schoolSeasons,
	fractionComplete,
	seed,
	infoOf,
	liveShown,
}: {
	season: number;
	schoolSeasons: SchoolSeason[];
	fractionComplete: number;
	seed: number;
	infoOf: (tid: number) => { abbrev: string };
	liveShown: LiveShown | undefined;
}) => {
	const brands = g.get("collegeBrands");
	// The races as the Award Races page runs them (BBGM's awards over the
	// schools, collegeLevel/awards.ts), each deep enough for a board's field.
	const shortNames = new Set<string>(
		Object.values(COLLEGE_AWARD_KEYS).map((info) => info.shortName),
	);
	const races = (
		await getAwardCandidates(
			season,
			collegeAwardSettings().filter(
				(award) => award.group === undefined && shortNames.has(award.shortName),
			),
			{
				college: { settings: [] },
				numPlayersPerIndividualAward: RACE_DEPTH,
				liveShown,
			},
		)
	).awardCandidates.flat();
	// Everyone on a school's roster.
	const players = await idb.cache.players.indexGetAll("playersByTid", [
		SCHOOL_TID_OFFSET,
		Infinity,
	]);
	const byPid = new Map(players.map((p) => [p.pid, p]));
	const ovrOf = (pid: number) => byPid.get(pid)?.ratings.at(-1)?.ovr ?? 0;
	const diqOf = (pid: number): number =>
		(byPid.get(pid)?.ratings.at(-1) as { diq?: number } | undefined)?.diq ?? 0;
	const nameOf = (pid: number) => {
		const p = byPid.get(pid);
		return p ? `${p.firstName} ${p.lastName}`.trim() : "?";
	};
	const freshman = (pid: number) => byPid.get(pid)?.school?.year0 === season;
	const rowOf = (pid: number, tid: number, americanOdds: number): AwardRow => ({
		pid,
		name: nameOf(pid),
		tid,
		abbrev: infoOf(tid).abbrev,
		americanOdds,
	});

	type Candidate = { pid: number; tid: number };
	const fieldOf = (key: keyof typeof COLLEGE_AWARD_KEYS, size: number) => {
		const race = races.find(
			(race) => race.shortName === COLLEGE_AWARD_KEYS[key].shortName,
		);
		const eligible = (race?.players ?? []).flatMap((p) => {
			const score = p.currentStats.score;
			const tid = p.currentStats.tid;
			return typeof score === "number" && typeof tid === "number"
				? [{ c: { pid: p.pid, tid } as Candidate, score }]
				: [];
		});
		const field = eligible
			.toSorted((a, b) => b.score - a.score || a.c.pid - b.c.pid)
			.slice(0, size);
		// The best players stay in a race a few hot nights leave them behind
		// in (the pros' field is off projected seasons, getAwardRaceOdds.ts).
		const inField = new Set(field.map((x) => x.c.pid));
		for (const x of eligible
			.toSorted((a, b) => ovrOf(b.c.pid) - ovrOf(a.c.pid) || a.c.pid - b.c.pid)
			.slice(0, 5)) {
			if (!inField.has(x.c.pid)) {
				field.push(x);
			}
		}
		return field;
	};
	// A national race (~350 schools' players, not 30 teams') stays open
	// longer: no one shorter than about +150 a week in.
	const raceCap = (f: number) => 0.35 + 0.6 * f;

	// Nobody has played yet: each board off the ratings, as the pros' open.
	const preseason = !schoolSeasons.some((ss) => ss.won + ss.lost > 0);
	const rostered = [...byPid.values()];
	const projected = (
		pool: typeof rostered,
		score: (p: (typeof rostered)[number]) => number,
		power: number,
	) => {
		const top = pool
			.map((p) => ({ p, score: score(p) }))
			.sort((a, b) => b.score - a.score || a.p.pid - b.p.pid)
			.slice(0, 20);
		if (top.length === 0) {
			return [];
		}
		const probs = capTopProb(
			strengthProbs(
				top.map((x) => x.score),
				power,
			),
			Math.min(PRESEASON_AWARD_MAX_PROB, raceCap(0)),
		);
		return openUnlessDecided(
			sortedByPrice(
				top.map((x, i) =>
					rowOf(x.p.pid, x.p.tid, priceFuture(probs[i] ?? 0, Infinity)),
				),
			),
		);
	};

	const awards: SportsbookBoard["awards"] = [];
	for (const key of Object.keys(
		COLLEGE_AWARD_KEYS,
	) as (keyof typeof COLLEGE_AWARD_KEYS)[]) {
		const name = collegeAwardBrandName(brands, COLLEGE_AWARD_KEYS[key]);
		if (preseason) {
			// (As the pros': Sixth Man and Most Improved wait for games.)
			const board =
				key === "mvp"
					? projected(rostered, (p) => ovrOf(p.pid), PRESEASON_AWARD_POWER.mvp)
					: key === "dpoy"
						? projected(
								rostered,
								(p) => ovrOf(p.pid) + 0.5 * diqOf(p.pid),
								PRESEASON_AWARD_POWER.dpoyRatingsOnly,
							)
						: key === "roy"
							? projected(
									rostered.filter((p) => freshman(p.pid)),
									(p) => ovrOf(p.pid),
									PRESEASON_AWARD_POWER.roy,
								)
							: [];
			if (board.length > 0) {
				awards.push({ award: key, name, candidates: board });
			}
			continue;
		}
		const field = fieldOf(key, 20);
		if (field.length === 0) {
			continue;
		}
		const probs = capTopProb(
			sharpenProbs(
				awardWinProbs(
					field.map((x) => ({ score: x.score, talent: ovrOf(x.c.pid) })),
					{ fractionComplete, seed: `college|${season}|${key}` },
				),
				awardSharpness(key, fractionComplete),
			),
			raceCap(fractionComplete),
		);
		awards.push({
			award: key,
			name,
			candidates: openUnlessDecided(
				sortedByPrice(
					field.map((x, i) =>
						rowOf(
							x.c.pid,
							x.c.tid,
							probToAmericanOnOdds(probs[i] ?? 0, {
								vig: longshotVig(probs[i] ?? 0, SPORTSBOOK_FUTURES_VIG),
								maxAmerican: SPORTSBOOK_MAX_AMERICAN,
							}),
						),
					),
				),
			),
		});
	}

	// The team awards' places, off the same races, early on leaning on the
	// ratings as the individual races do (awardOdds.ts).
	const tierNoise = 1.2 - 0.6 * fractionComplete;
	const w = talentWeight(fractionComplete);
	const tierField = (
		key: "mvp" | "dpoy" | "roy",
		size: number,
		pool: typeof rostered,
		preseasonScore: (pid: number) => number,
	) => {
		if (preseason) {
			return pool
				.map((p) => ({ p, score: preseasonScore(p.pid) }))
				.sort((a, b) => b.score - a.score || a.p.pid - b.p.pid)
				.slice(0, size)
				.map((x) => ({
					pid: x.p.pid,
					name: nameOf(x.p.pid),
					tid: x.p.tid,
					abbrev: infoOf(x.p.tid).abbrev,
					awardScore: x.score,
				}));
		}
		const field = fieldOf(key, size);
		const scores = field.map((x) => x.score);
		const talent = talentScores(
			scores,
			field.map((x) => ovrOf(x.c.pid)),
		);
		return field.map((x, i) => ({
			pid: x.c.pid,
			name: nameOf(x.c.pid),
			tid: x.c.tid,
			abbrev: infoOf(x.c.tid).abbrev,
			awardScore: (1 - w) * scores[i]! + w * talent[i]!,
		}));
	};
	const allLeague = buildTierBoard(
		tierField("mvp", 40, rostered, ovrOf),
		[5, 5, 5],
		seed + 101,
		tierNoise,
	);
	const allDefensive = buildTierBoard(
		tierField("dpoy", 30, rostered, (pid) => ovrOf(pid) + 0.5 * diqOf(pid)),
		[5, 5],
		seed + 202,
		tierNoise,
	);
	const allRookie = notSettled(
		buildTierBoard(
			tierField(
				"roy",
				ALL_FRESHMAN_SPOTS + 15,
				rostered.filter((p) => freshman(p.pid)),
				ovrOf,
			),
			[ALL_FRESHMAN_SPOTS],
			seed + 303,
			tierNoise,
		)[0]?.candidates ?? [],
	);
	return { awards, allLeague, allDefensive, allRookie };
};
