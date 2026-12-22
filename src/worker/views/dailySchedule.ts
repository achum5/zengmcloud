import { getLiveShown } from "../util/liveGameShown.ts";
import {
	type HubPreview,
	type PreviewGame,
	previewsOf,
} from "../util/gamePreviews.ts";
import { inContext, previewContext } from "../util/previewContext.ts";
import { collegeWeight } from "../util/previewStorylines.ts";
import { confsByName } from "../../common/confs.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import {
	collegeWatchScope,
	inWatchScope,
} from "../core/collegeLevel/watchScope.ts";
import { season } from "../core/index.ts";
import { getGlobalSettings } from "../util/getGlobalSettings.ts";
import { DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS } from "../../common/ownGameSim.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { defineView, keepType } from "../util/defineView.ts";
import { getTopPlayers, getUpcoming, schoolRanks } from "./schedule.ts";
import { schoolBrandings } from "../util/schoolBrandings.ts";
import {
	computeStandingsAsOf,
	getAutoRecapsForCollegeDay,
	getAutoRecapsForDay,
	type RecapDayStandings,
	type RecapGame,
} from "../util/getDayGamesForRecap.ts";
import {
	buildFront,
	buildHub,
	NUM_INJURIES,
	outGoingIn,
} from "./dailyScheduleHub.ts";
import {
	isCollegeGid,
	collegeDayDate,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	getCollegeGameDays,
	lastCollegeGameDay,
	getSchoolGames,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import { gameRank, orderCollegeGames } from "../core/collegeLevel/ranks.ts";
import { confRecord, orderSchoolsByConf } from "../util/orderTeams.ts";
import { collegeCalendar } from "../core/collegeLevel/calendar.ts";
import {
	collegeClock,
	collegeDaysShownAs,
	collegeNightsDated,
	collegeShownToday,
	isCollegeTonight,
	shownCollegeDay,
} from "../core/collegeLevel/proDays.ts";
import {
	collegeTourneyGames,
	withTourney,
} from "../core/collegeLevel/tourneyGames.ts";
import type { HubTeam } from "../../ui/components/LeagueHub/hubTeams.ts";
import { PHASE } from "../../common/constants.ts";
import { makeResponsiveDropdownOption } from "../../common/makeResponsiveDropdownOption.tsx";
import { env } from "../util/env.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { orderBy } from "../../common/utils.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	isAllStarGame,
	isNoGameDay,
	isTradeDeadline,
} from "../../common/specialGames.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { getCalendarIfDated } from "./calendar.ts";
import { getLiveGate, liveScheduleRow } from "../util/liveGameGate.ts";
import { dueThisSeason } from "../core/game/dayClose.ts";
import {
	getPlannedPlayoffGames,
	lastNight,
	plannedNights,
	type PlannedPlayoffGame,
} from "../util/plannedPlayoffGames.ts";
import { nationalTagsPlayed } from "./nationalBroadcast.ts";
import type { Game, NationalTag } from "../../common/types.ts";

// THE COLLEGE LEVEL'S NIGHTS ARE THIS PAGE'S TOO (route type "college"):
// its schools' games (college gids, school tids) from the same stores, read
// by the college selectors. A college night has no spreads, live games or
// trade deadline; its recaps are its Top 25 and coach's school's games'
// (getAutoRecapsForCollegeDay); its standings are one conference's
// (conference record), its order the coach's school's game, then the
// ranked schools'.

// A college night's games told in its recap: the most a night reads.
const COLLEGE_RECAP_GAMES = 24;

// A college box score as the hub reads a night's games (dailyScheduleHub.ts):
// its stat lines, who won.
// (Last night's, while tonight has no final: only its front page's.)
const COLLEGE_LAST_NIGHT_GAMES = 10;

// A college night's games as its stories are ranked: each one's recap, its
// headline without the score, its schools' Top 25 places going in.
const collegeGamesOf = (night: Game[], heads: Record<number, string>) =>
	new Map(
		night.map((game) => [
			game.gid,
			{
				note: game.note,
				head: heads[game.gid],
				ranks: game.teams.map((t) => (t as { rank?: number }).rank),
			},
		]),
	);

const hubGameOfBox = (game: Game): RecapGame =>
	({
		gid: game.gid,
		day: game.day,
		overtimes: game.overtimes,
		winnerTid:
			game.teams[0].pts > game.teams[1].pts
				? game.teams[0].tid
				: game.teams[1].tid,
		playoffs: !!game.playoffs,
		clutchPlays: [],
		teams: game.teams.map((t) => ({
			tid: t.tid,
			pts: t.pts,
			players: (t.players ?? []).map((p: any) => ({
				...p,
				reb: p.orb + p.drb,
			})),
		})),
	}) as unknown as RecapGame;

// A night's games to come with a headline, at most (all of a pro night's: each
// is on its game's card).
const NUM_PREVIEWS = 20;

// (Of a college night's hundred games, the season is read for the biggest.)
const NUM_COLLEGE_PREVIEWS_READ = 12;
// Conference games before a school's place in its conference means much.
const ENOUGH_CONF_GAMES = 4;

// A game to come as its story reads it (gamePreviews.ts): each side's record
// and series off its card, its place and streak off the night's standings,
// its best player unless he's hurt. (What the season says of it is
// previewContext.ts's.)
const previewGame = ({
	game,
	college,
	last,
	myTid,
	standings,
	topPlayers,
	ahead,
}: {
	// A night past tonight's.
	ahead: boolean;
	game: Awaited<ReturnType<typeof getUpcoming>>[number];
	college: boolean;
	last: { home: number; away: number } | undefined;
	myTid: number | undefined;
	standings: RecapDayStandings | undefined;
	topPlayers: Awaited<ReturnType<typeof getTopPlayers>>;
}): PreviewGame => {
	const side = (
		t: (typeof game.teams)[number] & {
			rank?: number;
			branding?: { region: string };
		},
	): PreviewGame["home"] => {
		const conf = standings?.confs.find(
			(c) => !c.top25 && c.teams.some((x) => x.tid === t.tid),
		);
		const row = conf?.teams.find((x) => x.tid === t.tid);
		// (A school's are its conference's records.)
		const placed = !college || (row && row.won + row.lost >= ENOUGH_CONF_GAMES);
		const info = college ? undefined : g.get("teamInfoCache")[t.tid];
		const p =
			topPlayers.type === "byTid"
				? topPlayers.playersByTid[t.tid]?.[0]
				: undefined;
		return {
			tid: t.tid,
			name: college ? (t.branding?.region ?? "") : (info?.name ?? ""),
			...(info ? { region: info.region } : {}),
			won: t.won ?? 0,
			lost: t.lost ?? 0,
			others: (t.tied ?? 0) + (t.otl ?? 0),
			...(row?.streak ? { streak: row.streak } : {}),
			...(conf && row && placed
				? { conf: conf.name, rank: row.rank, gb: row.gb }
				: {}),
			...(t.rank !== undefined ? { poll: t.rank } : {}),
			...(t.playoffs ? { series: t.playoffs.won } : {}),
			...(p && !(p.injury?.gamesRemaining > 0)
				? {
						man: {
							pid: p.pid,
							name: p.name,
							tid: t.tid,
							pts: p.stats?.pts ?? 0,
							reb: p.stats?.trb ?? 0,
							ast: p.stats?.ast ?? 0,
						},
					}
				: {}),
		};
	};
	const [home, away] = game.teams;
	return {
		gid: game.gid,
		home: side(home),
		away: side(away),
		own: myTid !== undefined && (home.tid === myTid || away.tid === myTid),
		...(college ? { college } : {}),
		...(game.spread !== undefined ? { spread: game.spread } : {}),
		...(game.tip !== undefined ? { tip: game.tip } : {}),
		...(game.national ? { national: game.national } : {}),
		...(game.numGamesToWinSeries !== undefined
			? { toWin: game.numGamesToWinSeries }
			: {}),
		...(game.finals ? { finals: true } : {}),
		...(last ? { last } : {}),
		...(ahead ? { ahead } : {}),
	};
};

const processInputs = (params: RouteParams<"dailySchedule">) => {
	// The college level's nights: .../college, or just
	// daily_schedule/college for its night.
	const college =
		g.get("collegeLevel") &&
		(params.type === "college" || params.season === "college");
	if (college && params.season === "college") {
		return { cid: undefined, day: undefined, season: g.get("season"), college };
	}

	let cid;
	if (params.cid !== undefined && params.cid !== "all") {
		cid = Number.parseInt(params.cid);
		if (Number.isNaN(cid)) {
			cid = undefined;
		}
	}

	// (live: today, its live games playing at the top of it.)
	if (params.season === "today" || params.season === "live") {
		return {
			cid,
			day: undefined,
			season: g.get("season"),
			today: true,
			watch: params.season === "live",
			college,
		};
	}

	// The most recently played day (current day - 1), resolved by the view.
	if (params.season === "yesterday") {
		return {
			cid,
			day: undefined,
			season: g.get("season"),
			yesterday: true,
			college,
		};
	}

	const season = validateSeason(params.season);

	let day = params.day === undefined ? undefined : Number.parseInt(params.day);
	if (Number.isNaN(day)) {
		day = 1;
	}

	return {
		cid,
		day,
		season,
		college,
	};
};

// The day actually shown, which can be different than inputs.day, such as when there is no day in the URL
const keepPrevOutput = {
	day: keepType<number>(),
};

export default defineView({
	id: "dailySchedule",
	processInputs,
	keepPrevOutput,
	load: async ({ inputs, updateEvents, prevInputs, prevOutput }) => {
		const currentSeason = g.get("season");

		if (
			updateEvents.has("firstRun") ||
			(inputs.season === currentSeason && updateEvents.has("gameSim")) ||
			updateEvents.has("newPhase") ||
			// A game note was added/edited (e.g. an AI recap filed from this page), so
			// the note under each game card needs to refresh.
			updateEvents.has("notes") ||
			// A game started or finished being played live (see liveGameGate.ts).
			(inputs.season === currentSeason && updateEvents.has("liveGames")) ||
			// A background sim refined the point spreads, so the numbers next to
			// each game changed.
			inputs.watch !== prevInputs?.watch ||
			inputs.season !== prevInputs?.season ||
			inputs.day !== prevOutput.day ||
			inputs.cid !== prevInputs?.cid ||
			inputs.college !== prevInputs?.college ||
			// (Watch List only: who is flagged, or the switch.)
			(!!inputs.college && updateEvents.has("watchList"))
		) {
			const college = !!inputs.college;
			// A college night shows as its date, or (the pros on days) as the
			// pro day it's played with: one day can have several college nights
			// (collegeLevel/proDays.ts).
			const collegeDated = !college || collegeNightsDated(inputs.season);
			const shown = (gameDay: number) =>
				college ? shownCollegeDay(inputs.season, gameDay) : gameDay;
			const nightsOf = (shownDay: number) =>
				college ? collegeDaysShownAs(inputs.season, shownDay) : [shownDay];
			// Each shown day's college games and whether it's the postseason.
			const collegeShownDays = async () => {
				const out = new Map<number, { numGames: number; post: boolean }>();
				const lastRegularDay = collegeCalendar(inputs.season).lastRegularDay;
				for (const [gameDay, numGames] of await getCollegeGameDays(
					inputs.season,
				)) {
					const key = shown(gameDay);
					const prev = out.get(key);
					out.set(key, {
						numGames: (prev?.numGames ?? 0) + numGames,
						post: (prev?.post ?? false) || gameDay > lastRegularDay,
					});
				}
				return out;
			};

			// The college level's schools: their rows that season, Top 25
			// ranks, the coach's school.
			const schools = college ? await getSchools() : undefined;
			// (A game still being played live isn't in a record yet.)
			const liveShown = college ? await getLiveShown() : undefined;
			const schoolSeasons = college
				? (await getSchoolSeasons(inputs.season)).map((ss) =>
						liveShown ? liveShown.teamSeason(ss) : ss,
					)
				: [];
			const ranks = schoolRanks(inputs.season, schoolSeasons);
			// Each conference's schools in standings order (orderTeams).
			const confOrders = college
				? await orderSchoolsByConf(inputs.season, { liveShown })
				: new Map<number, never[]>();
			// Watch List only: the flagged players' games and lines, as if they
			// were all there is in college (collegeLevel/watchScope.ts).
			const watchScope = college
				? await collegeWatchScope(inputs.season)
				: undefined;
			// Each shown night's games of theirs, played (their schools' games).
			const watchedPlayedByDay = async () => {
				const gids = new Map<number, Set<number>>();
				for (const tid of watchScope?.tids ?? []) {
					for (const game of await getSchoolGames(
						sidOfTid(tid),
						inputs.season,
					)) {
						gids
							.getOrInsertComputed(shown(game.day), () => new Set())
							.add(game.gid);
					}
				}
				return new Map([...gids].map(([day, set]) => [day, set.size]));
			};
			const userSid = shownSchoolSid();
			const userSchoolTid =
				userSid !== undefined && schools?.has(userSid)
					? schoolTid(userSid)
					: undefined;
			// The college standings: the Top 25 first (overall records), then
			// every conference in standings order (as the standings page).
			// Shown first: the conference picked on the page, else the Top 25
			// (else the coach's school's conference, before the first poll).
			const conferenceStandings = (
				cid: number | undefined,
				day: number,
			): RecapDayStandings | undefined => {
				const confs = confsByName(g.get("collegeConfs") ?? []);
				const teamOf = (row: { tid: number }) => {
					const s = schools?.get(sidOfTid(row.tid));
					return {
						tid: row.tid,
						abbrev: s?.abbrev ?? "",
						region: s?.region ?? "",
						name: s?.name ?? "",
					};
				};
				const top25 = schoolSeasons
					.filter((row) => (ranks.get(row.tid) ?? Infinity) <= 25)
					.sort((a, b) => ranks.get(a.tid)! - ranks.get(b.tid)!)
					.map((row) => ({
						...teamOf(row),
						rank: ranks.get(row.tid)!,
						won: row.won,
						lost: row.lost,
						gb: 0,
					}));
				const confRows = confs.map((conf) => {
					const ordered = confOrders.get(conf.cid) ?? [];
					// Games back in conference play.
					const gb = helpers.gbFromBest(
						ordered.map((t) => confRecord(t.seasonAttrs)),
					);
					return {
						name: conf.name,
						cid: conf.cid,
						teams: ordered.map((t, i) => ({
							...teamOf(t),
							rank: i + 1,
							won: t.seasonAttrs.wonConf,
							lost: t.seasonAttrs.lostConf,
							gb: gb(confRecord(t.seasonAttrs)),
						})),
					};
				});
				if (confRows.length === 0) {
					return undefined;
				}
				const out: RecapDayStandings = {
					day,
					confs: [
						...(top25.length > 0
							? [{ name: "Top 25", top25: true as const, teams: top25 }]
							: []),
						...confRows.map(({ name, cid, teams }) => ({ name, cid, teams })),
					],
				};
				const offset = top25.length > 0 ? 1 : 0;
				const cidOf = (tid: number | undefined) =>
					schoolSeasons.find((ss) => ss.tid === tid)?.cid;
				const shownCid =
					cid ?? (offset === 0 ? cidOf(userSchoolTid) : undefined);
				const index = confRows.findIndex((conf) => conf.cid === shownCid);
				out.selected = index >= 0 ? index + offset : 0;
				return out;
			};

			const process = async (inputsDayOverride?: number) => {
				let isToday = false;
				// The day the college side is on (a night with games or not).
				let collegeToday: number | undefined;

				let day: number;
				if (inputs.today) {
					day = -1;
				} else {
					// What day is it? Get it from URL by default, but that could be undefined
					day = inputsDayOverride ?? inputs.day ?? -1;
					if (day === -1) {
						if (updateEvents.has("firstRun")) {
							// If this is a new load of the view, initialize to the current day (current season) or day 1 (past season)
							day = -1;
						} else if (prevInputs?.day !== undefined) {
							// If this is a refresh and we're moving from day in URL to no day in URL, go to current day (current season) or day 1 (past season)
							day = -1;
						} else if (
							prevOutput.day !== undefined &&
							// (A college night's day isn't the pros'.)
							!!prevInputs?.college === college
						) {
							// If this is a refresh and we already had a day loaded even with no day in the URL, keep that day the same
							day = prevOutput.day;
						}
					}
				}

				// Games still being played live somewhere read as in progress, and
				// in the playoffs what their tip-off worked out (the next day's
				// games) is not there yet - see liveGameGate.ts.
				// (This side's games: the pros' days and phase aren't the college
				// nights', which show as days of their own.)
				const liveGate =
					inputs.season === currentSeason ? await getLiveGate() : undefined;
				const gate =
					liveGate && college
						? { ...liveGate, dayCutoff: undefined, phase: undefined }
						: liveGate;
				const liveRows = gate
					? [...gate.games.values()]
							.filter((game) => isCollegeGid(game.gid) === college)
							.map((game) =>
								college && game.day !== undefined
									? { ...game, day: shown(game.day) }
									: game,
							)
					: [];

				let schedule;
				// THE TRADE DEADLINE, READ AS PART OF ITS NIGHT. It is a sim day of
				// its own - the league stops at it before that night's games, and on
				// the NBA calendar it shares their date - so its day shows those
				// games under the deadline, and so does their own day until it has
				// passed: one night, the deadline first.
				let deadline: { day: number; gamesDay: number } | undefined;
				if (inputs.season === currentSeason) {
					schedule = college
						? (await idb.cache.collegeSchedule())
								.sort((a, b) => a.day - b.day || a.gid - b.gid)
								.map((game) => ({ ...game, day: shown(game.day) }))
						: await season.getSchedule();
					const deadlineRow = schedule.find((game) =>
						isTradeDeadline(game.homeTid, game.awayTid),
					);
					if (deadlineRow?.day !== undefined) {
						let gamesRow: (typeof schedule)[number] | undefined;
						for (const game of schedule) {
							if (
								game.day !== undefined &&
								game.day > deadlineRow.day &&
								!isNoGameDay(game.homeTid, game.awayTid) &&
								(gamesRow === undefined || game.day < gamesRow.day!)
							) {
								gamesRow = game;
							}
						}
						// (Its own night's - in a league without dates, the next day's.)
						if (gamesRow && gamesRow.date === deadlineRow.date) {
							deadline = { day: deadlineRow.day, gamesDay: gamesRow.day! };
						}
					}
					const dayCutoff = gate?.dayCutoff;
					if (dayCutoff !== undefined) {
						schedule = schedule.filter(
							(game) => game.day === undefined || game.day <= dayCutoff,
						);
					}

					// Today is the day of a game still being played, while nothing
					// past it has been.
					let liveDay: number | undefined;
					for (const game of liveRows) {
						if (
							game.day !== undefined &&
							(liveDay === undefined || game.day < liveDay)
						) {
							liveDay = game.day;
						}
					}
					// (Or a day with its games all played that hasn't ended yet -
					// game/dayClose.ts.)
					const due = g.get("dayCloseDue");
					if (
						liveDay === undefined &&
						!college &&
						dueThisSeason(due, inputs.season)
					) {
						liveDay = due.day;
					}
					if (
						liveDay !== undefined &&
						schedule[0]?.day !== undefined &&
						schedule[0].day <= liveDay
					) {
						liveDay = undefined;
					}
					if (liveDay !== undefined) {
						let lastDay: number | undefined;
						if (college) {
							const night = await lastCollegeGameDay(inputs.season);
							lastDay = night === undefined ? undefined : shown(night);
						} else {
							for (const { season, day } of await idb.cache.games.getAll()) {
								if (
									season === inputs.season &&
									day !== undefined &&
									(lastDay === undefined || day > lastDay)
								) {
									lastDay = day;
								}
							}
						}
						if (lastDay !== undefined && lastDay > liveDay) {
							liveDay = undefined;
						}
					}

					// Today: the first day with games still to play - or, on the
					// college side, the day the top bar is on (the pros' date, or
					// their day) once its games have all been played one at a time
					// while the pro day they go with is still to play.
					let today = schedule[0]?.day;
					if (college) {
						const onDay = await collegeShownToday(await collegeClock());
						if (
							onDay !== undefined &&
							(today === undefined || onDay < today) &&
							(await collegeShownDays()).has(onDay)
						) {
							today = onDay;
						}
					}
					if (day === -1) {
						if (liveDay !== undefined) {
							day = liveDay;
						} else if (today !== undefined) {
							day = today;
						}
					}
					if (day === -1) {
						day = 1;
					}

					// (Unless that day had no games, and the next with some is
					// asked for.)
					if (inputs.yesterday && inputsDayOverride === undefined) {
						// The last day played (a day number before today can have
						// nothing on it: the trade deadline's, or a date with no games
						// left over - season/offDays.ts).
						let lastPlayedDay: number | undefined;
						const played = (gameDay: number | undefined) => {
							if (
								gameDay !== undefined &&
								(today === undefined || gameDay < today) &&
								(lastPlayedDay === undefined || gameDay > lastPlayedDay)
							) {
								lastPlayedDay = gameDay;
							}
						};
						if (college) {
							for (const gameDay of (await collegeShownDays()).keys()) {
								played(gameDay);
							}
						} else {
							await idb.merged.games.forEach(
								{ season: inputs.season },
								(game) => {
									played(game.day);
								},
							);
						}
						if (lastPlayedDay !== undefined) {
							day = lastPlayedDay;
						} else if (today !== undefined) {
							day = Math.max(1, today - 1);
						}
					}

					if (deadline && day === deadline.day) {
						day = deadline.gamesDay;
					}

					const scheduleDay = schedule.filter((game) => game.day === day);
					isToday =
						(!!scheduleDay[0] && schedule[0]!.gid === scheduleDay[0].gid) ||
						(liveDay !== undefined && day === liveDay);
					if (college) {
						// Only tonight's (its nights go with the next pro day): the
						// next college night with games is no more today than the
						// pros' next week is while they have days to play first.
						const clock = await collegeClock();
						isToday =
							scheduleDay.length > 0 &&
							clock !== undefined &&
							nightsOf(day).some((night) => isCollegeTonight(clock, night));
						collegeToday = await collegeShownToday(clock);
					}
				} else {
					if (day === -1) {
						day = 1;
					}
				}

				// Allowing the games to be filtered by conference is really only particularly useful in large leagues, and on mobile it makes the title bar take up an extra row. So only show it for large league or non-mobile.
				const showCids =
					college || g.get("numActiveTeams") >= 60 || !env.mobile;

				// (A college season's conferences: as they were that season.)
				const confs = college
					? (g.get("collegeConfs") ?? []).filter(
							(conf) =>
								!conf.retired ||
								schoolSeasons.some((ss) => ss.cid === conf.cid),
						)
					: g.get("confs", inputs.season);
				let cid: number | undefined;
				if (showCids && inputs.cid !== undefined) {
					cid = confs.find((conf) => conf.cid === inputs.cid)?.cid;
				}

				let cidFilter:
					| ((teams: [{ tid: number }, { tid: number }]) => boolean)
					| undefined;
				if (cid !== undefined) {
					const tids = new Set(
						college
							? schoolSeasons.filter((ss) => ss.cid === cid).map((ss) => ss.tid)
							: (await idb.cache.teams.getAll())
									.filter((t) => t.cid === cid)
									.map((t) => t.tid),
					);

					cidFilter = (teams) => {
						const homeTid = teams[0].tid;
						const awayTid = teams[1].tid;
						return (
							isAllStarGame(homeTid, awayTid) ||
							isTradeDeadline(homeTid, awayTid) ||
							tids.has(awayTid) ||
							tids.has(homeTid)
						);
					};
				}
				// (Watch List only: of those, the flagged players' schools'.)
				if (watchScope) {
					const byConf = cidFilter;
					cidFilter = (teams) =>
						(!byConf || byConf(teams)) && inWatchScope(watchScope, teams);
				}

				// Only keep the whole game for games on this day. For other games, only day and playoffs are needed, for the list of days.
				// (A college season's thousands of games aren't read for the
				// strip: its nights' counts are, below.)
				const games = (
					await Promise.all(
						(college ? nightsOf(day) : [undefined]).map((night) =>
							idb.merged.games.getAll(
								night !== undefined
									? { collegeDay: night, season: inputs.season }
									: { season: inputs.season },
								{
									// (A college game on the day it shows as.)
									map: (game) =>
										college && game.day !== undefined
											? { ...game, day: shown(game.day) }
											: game,
								},
							),
						),
					)
				)
					.flat()
					.map((game) => ({
						day: game.day,
						date: game.date,
						// For the day recap's anchor game, below
						gid: game.gid,
						dayNote: game.dayNote,
						playoffs: game.playoffs,
						// For the week strip: the user's team's game each night.
						tids: [game.teams[0].tid, game.teams[1].tid] as const,
						pts: [game.teams[0].pts, game.teams[1].pts] as const,
						completedGame:
							game.day === day && (!cidFilter || cidFilter(game.teams))
								? game
								: undefined,
					}));

				const daysAndPlayoffs = new Map<number, boolean>();
				// How many games each night has, and the user's team's (the
				// coach's school's) game in it, for the week strip.
				const userTid = college ? userSchoolTid : g.get("userTid");
				const numGamesByDay = new Map<number, number>();
				const mineByDay = new Map<number, { home: boolean; opp: number }>();
				const addMine = (
					day: number,
					game: { homeTid: number; awayTid: number },
				) => {
					if (
						!mineByDay.has(day) &&
						userTid !== undefined &&
						(game.homeTid === userTid || game.awayTid === userTid)
					) {
						mineByDay.set(day, {
							home: game.homeTid === userTid,
							opp: game.homeTid === userTid ? game.awayTid : game.homeTid,
						});
					}
				};
				const addToDay = (
					day: number,
					game: { homeTid: number; awayTid: number },
				) => {
					numGamesByDay.set(day, (numGamesByDay.get(day) ?? 0) + 1);
					addMine(day, game);
				};
				// On a calendar, the night of each day. A trade deadline day shares
				// its night with that night's games, so it's named instead.
				const dateByDay = new Map<number, string>();
				const deadlineDays = new Set<number>();
				if (college) {
					// (Counted off the day index: no box scores read. Watch List
					// only: their schools' games.)
					const watched = watchScope ? await watchedPlayedByDay() : undefined;
					for (const [
						gameDay,
						{ numGames, post },
					] of await collegeShownDays()) {
						numGamesByDay.set(
							gameDay,
							watched ? (watched.get(gameDay) ?? 0) : numGames,
						);
						daysAndPlayoffs.set(gameDay, post);
						if (collegeDated) {
							dateByDay.set(gameDay, collegeDayDate(inputs.season, gameDay));
						}
					}
					if (userSid !== undefined && userSchoolTid !== undefined) {
						for (const game of await getSchoolGames(userSid, inputs.season)) {
							addMine(shown(game.day), {
								homeTid: game.teams[0].tid,
								awayTid: game.teams[1].tid,
							});
						}
					}
				}
				for (const game of college ? [] : games) {
					if (game.day !== undefined) {
						addToDay(game.day, {
							homeTid: game.tids[0],
							awayTid: game.tids[1],
						});
						daysAndPlayoffs.set(game.day, !!game.playoffs);
						if (game.date !== undefined) {
							dateByDay.set(game.day, game.date);
						}
					}
				}

				if (schedule) {
					// (The phase as shown - see util/liveGameGate.ts.)
					const isPlayoffs = (gate?.phase ?? g.get("phase")) === PHASE.PLAYOFFS;

					for (const game of schedule) {
						if (game.day !== undefined) {
							if (
								!isNoGameDay(game.homeTid, game.awayTid) &&
								inWatchScope(watchScope, [
									{ tid: game.homeTid },
									{ tid: game.awayTid },
								])
							) {
								addToDay(game.day, {
									homeTid: game.homeTid,
									awayTid: game.awayTid,
								});
							}
							daysAndPlayoffs.set(
								game.day,
								college
									? (daysAndPlayoffs.get(game.day) ?? false) ||
											!["reg", "conf", "event"].includes(
												(game as { kind?: string }).kind ?? "reg",
											)
									: isPlayoffs,
							);
							if (college) {
								if (collegeDated) {
									dateByDay.set(
										game.day,
										collegeDayDate(inputs.season, game.day),
									);
								}
							} else if (game.date !== undefined) {
								dateByDay.set(game.day, game.date);
							}
							if (isTradeDeadline(game.homeTid, game.awayTid)) {
								deadlineDays.add(game.day);
							}
						}
					}
				}

				// THE ROUND'S NIGHTS STILL TO BE DRAWN UP: on the calendar the
				// playoffs go on the schedule a night at a time, the rest of the
				// round planned (see plannedPlayoffGames.ts). Each its night,
				// on the day it will be.
				const ifNecessaryByDay = new Map<number, number>();
				let plannedGames: PlannedPlayoffGame[] = [];
				if (
					schedule &&
					!college &&
					(gate?.phase ?? g.get("phase")) === PHASE.PLAYOFFS
				) {
					const nights = plannedNights(
						await getPlannedPlayoffGames(),
						lastNight([...games, ...schedule]),
					);
					for (const night of nights) {
						daysAndPlayoffs.set(night.day, true);
						dateByDay.set(night.day, night.date);
						for (const game of night.games) {
							addToDay(night.day, {
								homeTid: game.homeTid,
								awayTid: game.awayTid,
							});
						}
						const maybe = night.games.filter((game) => game.ifNecessary).length;
						if (maybe > 0) {
							ifNecessaryByDay.set(night.day, maybe);
						}
						if (night.day === day) {
							plannedGames = night.games;
						}
					}
				}
				// Its games, as cards for games still to come: no line, no
				// overalls, just who and which game.
				const planned = plannedGames
					.filter(
						(game) =>
							!cidFilter ||
							cidFilter([{ tid: game.homeTid }, { tid: game.awayTid }]),
					)
					.map((game, i) => {
						const side = (tid: number) => ({
							tid,
							playoffs: {
								seed: (tid === game.home.tid ? game.home : game.away).seed,
							},
						});
						return {
							gid: -1 - i,
							season: inputs.season,
							planned: {
								number: game.number,
								ifNecessary: !!game.ifNecessary,
							},
							teams: [side(game.homeTid), side(game.awayTid)] as [
								ReturnType<typeof side>,
								ReturnType<typeof side>,
							],
						};
					});

				const completed: (Game & { national?: NationalTag })[] = games
					.map((game) => game.completedGame)
					.filter((game) => game !== undefined)
					.filter((game) => !gate?.hidden.has(game.gid));
				// A school's branding that season, its Top 25 rank going in (an
				// older past season's game kept none: its final rank).
				const brandings = college
					? await schoolBrandings(inputs.season)
					: undefined;
				const withSchools = (game: Game): Game => ({
					...game,
					numPeriods: game.numPeriods ?? 2,
					teams: game.teams.map((t, j) => ({
						...t,
						rank:
							inputs.season === currentSeason || t.rank !== undefined
								? gameRank(game, j)
								: ranks.get(t.tid),
						branding: brandings?.get(t.tid),
					})) as unknown as Game["teams"],
				});
				if (college) {
					for (const [i, game] of completed.entries()) {
						completed[i] = withSchools(game);
					}
				}

				let upcoming: (Awaited<ReturnType<typeof getUpcoming>>[number] & {
					live?: true;
				})[] = [];
				if (inputs.season === currentSeason && college) {
					upcoming = (
						await getUpcoming({
							college: true,
							withLive: true,
							cid,
							day,
							withTotals: true,
						})
					).filter((game) => inWatchScope(watchScope, game.teams));
				}
				// A tournament game's: its tournament, region and round, each
				// side's seed.
				if (college) {
					const tourneys = await collegeTourneyGames(inputs.season);
					if (tourneys.size > 0) {
						for (const [i, game] of completed.entries()) {
							completed[i] = withTourney(game, tourneys);
						}
						upcoming = upcoming.map((game) => withTourney(game, tourneys));
					}
				} else if (inputs.season === currentSeason) {
					// If it's the current season, get any upcoming games
					upcoming =
						gate?.dayCutoff !== undefined && day > gate.dayCutoff
							? []
							: await getUpcoming({
									cid,
									day,
									withTotals: true,
								});
					upcoming = [
						...liveRows
							.filter(
								(game) =>
									game.day === day && (!cidFilter || cidFilter(game.teams)),
							)
							.map(liveScheduleRow),
						...upcoming,
					];
				}

				const cids = showCids
					? [
							{
								key: "all",
								label: makeResponsiveDropdownOption(
									"All confs",
									"All conferences",
								),
							},
							...confsByName(confs).map((conf) => {
								// Shorten "Eastern Conference" to "Eastern Conf" on mobile
								const label = conf.name.endsWith("onference")
									? makeResponsiveDropdownOption(
											conf.name.slice(0, -"erence".length),
											conf.name,
										)
									: conf.name;

								return {
									key: conf.cid,
									label,
								};
							}),
						]
					: [];

				const days = Array.from(daysAndPlayoffs.entries())
					.map(([day, playoffs]) => ({ day, playoffs }))
					// (The deadline is its night's, above.)
					.filter(({ day }) => day !== deadline?.day)
					.sort((a, b) => a.day - b.day)
					.map(({ day, playoffs }) => {
						const date = dateByDay.get(day);
						const name =
							date === undefined
								? `${day}`
								: deadlineDays.has(day)
									? "Trade deadline"
									: formatGameDate(date);
						return {
							key: day,
							label: playoffs
								? `${name} (${college ? "postseason" : "playoffs"})`
								: name,
						};
					});

				if (inputs.season !== currentSeason && !college) {
					// Add team branding info, in case that was different in past season. Otherwise, ScoreBox uses teamInfoCache for latest values
					for (const [i, game] of completed.entries()) {
						completed[i] = { ...game };

						for (const t of game.teams) {
							const teamSeason = await idb.merged.teamSeasons.getByTidSeason(
								t.tid,
								game.season,
							);

							if (teamSeason) {
								t.branding = {
									region: teamSeason.region,
									name: teamSeason.name,
									abbrev: teamSeason.abbrev,
									imgURL: teamSeason.imgURL,
									imgURLSmall: teamSeason.imgURLSmall,
									colors: teamSeason.colors,
								};
							}
						}
					}
				}

				// Put the user's own team's game(s) at the top of each list, so you never
				// have to hunt for yours. Stable: everything else keeps its order.
				// (A college night as a college scoreboard runs it: the coach's
				// school's game, then the ranked schools' by rank.)
				if (college) {
					const order = orderCollegeGames(
						userSchoolTid !== undefined ? userSid : undefined,
						new Map([...ranks].map(([tid, rank]) => [sidOfTid(tid), rank])),
					);
					const sidsOf = (game: { teams: { tid: number }[] }) =>
						[sidOfTid(game.teams[0]!.tid), sidOfTid(game.teams[1]!.tid)] as [
							number,
							number,
						];
					completed.splice(0, Infinity, ...order(completed, sidsOf));
					upcoming = order(upcoming, sidsOf);
				}
				// The team picked on this device first (userTid is per device in a
				// cloud room), then the other user teams' (league mates', or the
				// rest in multi team mode), then everybody else.
				const myTid = college ? userSchoolTid : g.get("userTid");
				const userTids = new Set(
					college
						? (g.get("collegeUserSids") ?? []).map((sid) => schoolTid(sid))
						: g.get("userTids"),
				);
				const tier = (game: { teams: { tid: number }[] }) =>
					game.teams.some((t) => t.tid === myTid)
						? 0
						: game.teams.some((t) => userTids.has(t.tid))
							? 1
							: 2;
				const userFirst = (a: any, b: any) => tier(a) - tier(b);
				// (Otherwise in the order they tip, as the night runs.)
				if (!college) {
					const byTip = (a: { tip?: number }, b: { tip?: number }) =>
						(a.tip ?? 0) - (b.tip ?? 0);
					completed.sort(byTip);
					upcoming.sort(byTip);
				}
				completed.sort(userFirst);
				upcoming.sort(userFirst);
				planned.sort(userFirst);

				// The national games' networks, as on each game's own page.
				if (__SPORT === "basketball" && completed.length > 0 && !college) {
					const national = await nationalTagsPlayed(
						completed.map((game) => game.gid),
						inputs.season,
					);
					for (const [i, game] of completed.entries()) {
						const tag = national.get(game.gid);
						if (tag) {
							completed[i] = { ...game, national: tag };
						}
					}
				}

				// Every completed game gets an automatic, procedural recap (headline +
				// a couple of fact-anchored paragraphs) shown under its card, and the
				// whole day gets an auto day recap. Both are generated fresh here
				// (deterministic, never stored) and only fill in where there's no real
				// note - a filed AI/manual recap always wins. The "Copy AI Prompt" flow
				// reads the database note/dayNote, which these never touch, so it stays
				// available as the on-demand upgrade.
				// (The night's own recap waits for its last game; each game's comes
				// with its final, a game still being played live left out of it.)
				const dayStillPlaying = liveRows.some((game) => game.day === day);
				let autoDayRecap = "";
				let recapGames: RecapGame[] = [];
				// (A college night's stories: each note's headline without its
				// score.)
				let collegeHeads: Record<number, string> = {};
				let standings: RecapDayStandings | undefined;
				// A college night's: the coach's school's game, every game with a
				// Top 25 school, the national tournament's (in the order the page
				// puts them: the coach's, then by rank).
				const collegeRecapGids = (night: Game[], max: number) =>
					night
						.filter(
							(game) =>
								game.teams.some(
									(t: { tid: number; rank?: number }) =>
										t.rank !== undefined ||
										t.tid === myTid ||
										userTids.has(t.tid),
								) || (game as { kind?: string }).kind === "ncaa",
						)
						.slice(0, max)
						.map((game) => game.gid);
				if (completed.length > 0 && college) {
					const recaps = await getAutoRecapsForCollegeDay({
						season: inputs.season,
						gids: collegeRecapGids(completed, COLLEGE_RECAP_GAMES),
					});
					autoDayRecap = recaps.dayRecap;
					collegeHeads = { ...recaps.heads };
					for (const [i, game] of completed.entries()) {
						if (!game.note && recaps.notes[game.gid]) {
							completed[i] = { ...game, note: recaps.notes[game.gid] };
						} else {
							// (A filed recap's own headline stands.)
							delete collegeHeads[game.gid];
						}
					}
				}
				if (completed.length > 0 && !college) {
					const recaps = await getAutoRecapsForDay({
						season: inputs.season,
						day,
						heldBack: liveRows,
					});
					const { notes, dayRecap } = recaps;
					autoDayRecap = dayRecap;
					recapGames = recaps.games;
					standings = recaps.standings;
					for (const [i, game] of completed.entries()) {
						if (!game.note && notes[game.gid]) {
							completed[i] = { ...game, note: notes[game.gid] };
						}
					}
				}

				// The day's "Day in the League" recap is stored on its anchor game (the
				// lowest-gid game of the day - see Game.dayNote / setNote). Resolve the
				// anchor from ALL of the day's games, NOT the possibly conference-filtered
				// `completed`, so it matches the write side (which sees every game) no
				// matter which conference is being viewed.
				const dayGames = games.filter((game) => game.day === day);
				const anchorGame =
					dayGames.length > 0
						? dayGames.reduce((a, b) => (a.gid <= b.gid ? a : b))
						: undefined;
				// A filed "Day in the League" recap wins; otherwise fall back to the
				// auto day recap (never persisted).
				const dayNote = dayStillPlaying
					? undefined
					: (anchorGame?.dayNote ?? (autoDayRecap || undefined));

				// A night still to be played: the standings going into it (the
				// regular season's only - the playoffs have their bracket).
				const dayIsPlayoffs = daysAndPlayoffs.get(day) ?? false;
				// (Read once, for the standings and the previews.)
				let seasonGames: Game[] | undefined;
				if (college) {
					// The Top 25, then every conference (conferenceStandings).
					standings = conferenceStandings(cid, day);
					recapGames = completed.map(hubGameOfBox);
				} else if (
					__SPORT === "basketball" &&
					!standings &&
					!dayIsPlayoffs &&
					upcoming.length > 0
				) {
					// (Not counting a game still being played live.)
					seasonGames = await idb.merged.games.getAll({
						season: inputs.season,
					});
					standings = await computeStandingsAsOf(
						inputs.season,
						day - 1,
						seasonGames.filter((game) => !gate?.hidden.has(game.gid)),
						liveRows,
					);
				}

				// Every night of the season, for the week strip, and the user's
				// team's game in it.
				const nights = Array.from(daysAndPlayoffs.entries())
					.map(([nightDay, playoffs]) => {
						const mine = mineByDay.get(nightDay);
						return {
							day: nightDay,
							date: dateByDay.get(nightDay),
							numGames: numGamesByDay.get(nightDay) ?? 0,
							// (Games on the plan that may not be needed.)
							maybe: ifNecessaryByDay.get(nightDay) ?? 0,
							playoffs,
							deadline: deadlineDays.has(nightDay),
							...(mine ? { mine } : {}),
						};
					})
					.sort((a, b) => a.day - b.day);

				// Each game to come's last meeting this season, by today's sides.
				const lastMeetings = new Map<number, { home: number; away: number }>();
				if (isToday && !college) {
					for (const game of upcoming) {
						const [home, away] = [game.teams[0].tid, game.teams[1].tid];
						const met = games.findLast(
							(x) =>
								!gate?.hidden.has(x.gid) &&
								x.tids.includes(home) &&
								x.tids.includes(away),
						);
						if (met) {
							const i = met.tids[0] === home ? 0 : 1;
							lastMeetings.set(game.gid, {
								home: met.pts[i],
								away: met.pts[1 - i]!,
							});
						}
					}
				}

				const hub = buildHub({
					games: recapGames,
					standings,
					pids: watchScope?.pids,
				});
				// Before and during a night, who sits out its games to come too.
				if (__SPORT === "basketball" && isToday && !college) {
					hub.injuries = [
						...hub.injuries,
						...(await outGoingIn(
							upcoming
								.filter((game) => !game.live)
								.flatMap((game) => game.teams.map((t) => t.tid)),
							dayIsPlayoffs,
						)),
					].slice(0, NUM_INJURIES);
				}

				const todayDay =
					inputs.season !== currentSeason
						? undefined
						: college
							? collegeToday
							: deadline && schedule?.[0]?.day === deadline.day
								? deadline.gamesDay
								: schedule?.[0]?.day;

				// Before tonight's first final, last night's news is the news.
				let nightBefore:
					| {
							day: number;
							games: RecapGame[];
							notes?: Record<number, string>;
							collegeGames?: ReturnType<typeof collegeGamesOf>;
					  }
					| undefined;
				if (
					__SPORT === "basketball" &&
					isToday &&
					recapGames.length === 0 &&
					!watchScope
				) {
					let lastDay = -Infinity;
					for (const nightDay of college
						? (await collegeShownDays()).keys()
						: games
								.filter((game) => !gate?.hidden.has(game.gid))
								.map((game) => game.day ?? -Infinity)) {
						if (nightDay < day && nightDay > lastDay) {
							lastDay = nightDay;
						}
					}
					if (lastDay > -Infinity && college) {
						const played = (
							await Promise.all(
								nightsOf(lastDay).map((night) =>
									idb.merged.games.getAll({
										collegeDay: night,
										season: inputs.season,
									}),
								),
							)
						)
							.flat()
							.filter((game) => !cidFilter || cidFilter(game.teams))
							.map(withSchools);
						const best = (game: Game) =>
							Math.min(
								...game.teams.map(
									(t) => (t as { rank?: number }).rank ?? Infinity,
								),
							);
						const gids = collegeRecapGids(
							orderBy(played, [best, "gid"]),
							COLLEGE_LAST_NIGHT_GAMES,
						);
						const recaps = await getAutoRecapsForCollegeDay({
							season: inputs.season,
							gids,
						});
						nightBefore = {
							day: lastDay,
							games: played.map(hubGameOfBox),
							collegeGames: collegeGamesOf(
								played.map((game) => ({
									...game,
									note: game.note ?? recaps.notes[game.gid],
								})),
								recaps.heads,
							),
						};
					} else if (lastDay > -Infinity) {
						const recaps = await getAutoRecapsForDay({
							season: inputs.season,
							day: lastDay,
						});
						const notes = { ...recaps.notes };
						for (const game of games) {
							const note = game.completedGame?.note;
							if (game.day === lastDay && note) {
								notes[game.gid] = note;
							}
						}
						nightBefore = { day: lastDay, games: recaps.games, notes };
					}
				}

				return {
					lastMeetings,
					dayIsPlayoffs,
					seasonGames,
					cid,
					cids,
					// (Watch List only: on each card, the flagged players' lines.)
					completed: watchScope
						? completed.map((game) => ({
								...game,
								teams: game.teams.map((t) => ({
									...t,
									players: (t.players ?? []).filter((p: { pid: number }) =>
										watchScope.pids.has(p.pid),
									),
								})) as Game["teams"],
							}))
						: completed,
					hub,
					// The front page: a night that's over, tonight as far as it has
					// gone, a night ahead (games to come have their own stories:
					// `previews`).
					front:
						__SPORT === "basketball" &&
						(isToday || upcoming.length > 0 || recapGames.length > 0)
							? await buildFront({
									games: recapGames,
									season: inputs.season,
									day,
									through: recapGames.length > 0 ? day : day - 1,
									hidden: gate?.hidden,
									liveShown: gate ? await getLiveShown() : undefined,
									// (A night ahead: the news as of today.)
									date: dateByDay.get(
										recapGames.length > 0 ? day : (todayDay ?? day),
									),
									isToday: day === todayDay || recapGames.length === 0,
									injuries: hub.injuries,
									...(nightBefore ? { lastNight: nightBefore } : {}),
									...(dayIsPlayoffs
										? {
												playoffTids: new Set(
													[...completed, ...upcoming].flatMap((game) =>
														game.teams.map((t) => t.tid),
													),
												),
											}
										: {}),
									college: !!college,
									standings,
									watchPids: watchScope?.pids,
									...(college
										? {
												collegeGames: collegeGamesOf(completed, collegeHeads),
											}
										: {}),
								})
							: undefined,
					nights,
					// The night the league is on, for the strip's "today" (at the
					// deadline, its night's).
					todayDay,
					// The trade deadline still to come before this night's games, and
					// whether it is the next thing the league does.
					deadline:
						deadline && day === deadline.gamesDay
							? { today: schedule?.[0]?.day === deadline.day }
							: undefined,
					date: dateByDay.get(day),
					day,
					dayNote,
					days,
					isToday,
					planned,
					upcoming,
				};
			};

			let info = await process();

			if (
				info.completed.length === 0 &&
				info.upcoming.length === 0 &&
				info.planned.length === 0 &&
				info.days.length > 0
			) {
				const dayAbove = info.days.find(({ key }) => key > info.day);

				const newDay = dayAbove ? dayAbove.key : info.days.at(-1)!.key;

				// No games at requested day, so just use the last day we actually have games for
				info = await process(newDay);
			}

			// (A college night's: its schools' best players, for its games to
			// come.)
			const topPlayers = college
				? await getTopPlayers(
						undefined,
						1,
						info.day,
						info.upcoming.flatMap((game) => game.teams.map((t) => t.tid)),
						watchScope?.pids,
					)
				: await getTopPlayers(undefined, 1, info.day);

			const { dayIsPlayoffs, lastMeetings, seasonGames, ...shownInfo } = info;
			// Tonight's games still to come, told like its stories.
			let previews: HubPreview[] = [];
			if (__SPORT === "basketball") {
				const toCome = info.upcoming
					.filter((game) => !game.live && game.teams.every((t) => t.tid >= 0))
					.map((game) => ({
						date: game.date,
						preview: previewGame({
							game,
							college,
							last: lastMeetings.get(game.gid),
							myTid: college ? userSchoolTid : g.get("userTid"),
							standings: info.hub.standings,
							topPlayers,
							ahead: !info.isToday,
						}),
					}));
				const read = college
					? orderBy(
							toCome,
							[
								({ preview }) => Number(!!preview.own),
								({ preview }) => collegeWeight(preview),
							],
							["desc", "desc"],
						).slice(0, NUM_COLLEGE_PREVIEWS_READ)
					: toCome;
				if (read.length > 0) {
					const context = await previewContext({
						college,
						games: college
							? undefined
							: (seasonGames ??
								(await idb.merged.games.getAll({ season: inputs.season }))),
						liveShown: await getLiveShown(),
						playoffs: dayIsPlayoffs && !college,
						season: inputs.season,
						standings: info.hub.standings,
						toCome: read.map(({ date, preview }) => ({
							gid: preview.gid,
							date,
							homeTid: preview.home.tid,
							awayTid: preview.away.tid,
						})),
					});
					previews = previewsOf(
						read.map(({ preview }) => inContext(preview, context)),
						NUM_PREVIEWS,
					);
				}
			}

			// The hub's schools by tid (pro teams come from teamInfoCache).
			// (The pros' night says it has none of these, so a college night's
			// aren't left behind on the page.)
			let collegeInfo:
				| {
						college: true;
						schools: Record<number, HubTeam>;
						todayDate: string;
						userSchoolTid: number | undefined;
				  }
				| {
						college: false;
						schools: undefined;
						todayDate: undefined;
						userSchoolTid: undefined;
				  } = {
				college: false,
				schools: undefined,
				todayDate: undefined,
				userSchoolTid: undefined,
			};
			if (college) {
				const schoolsOut: Record<number, HubTeam> = {};
				const tidsShown = new Set<number>([
					...info.completed.flatMap((game) => game.teams.map((t) => t.tid)),
					...info.upcoming.flatMap((game) => game.teams.map((t) => t.tid)),
					...info.nights.flatMap((night) =>
						night.mine ? [night.mine.opp] : [],
					),
					...[
						...info.hub.performers,
						...(info.front?.last?.performers ?? []),
					].flatMap((p) => [p.tid, p.oppTid]),
					...(info.front?.last?.stories ?? []).flatMap((x) => [
						x.home.tid,
						x.away.tid,
					]),
					...info.hub.injuries.map((injury) => injury.tid),
					...(info.hub.standings?.confs ?? []).flatMap((conf) =>
						conf.teams.map((t) => t.tid ?? -1),
					),
					...(userSchoolTid !== undefined ? [userSchoolTid] : []),
				]);
				for (const tid of tidsShown) {
					const s = isSchoolTid(tid) ? schools?.get(sidOfTid(tid)) : undefined;
					if (s) {
						schoolsOut[tid] = {
							abbrev: s.abbrev,
							region: s.region,
							name: s.name,
							imgURL: schoolLogo(s),
							imgURLSmall: s.imgURLSmall,
							colors: s.colors,
						};
					}
				}
				collegeInfo = {
					college: true,
					schools: schoolsOut,
					// (Dated nights, whatever the season: "" matches none.)
					todayDate:
						info.todayDay !== undefined && collegeDated
							? collegeDayDate(inputs.season, info.todayDay)
							: "",
					userSchoolTid,
				};
			}

			return {
				...shownInfo,
				...collegeInfo,
				previews,
				calendar: college
					? undefined
					: await getCalendarIfDated(inputs.season, "all"),
				// So the UI can grey the sim buttons with the SAME rule the worker
				// enforces, instead of offering a button that is then refused.
				ownGameSimCutoffSeconds:
					(await getGlobalSettings()).ownGameSimCutoffSeconds ??
					DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS,
				elam: !college && g.get("elam"),
				elamASG: !college && g.get("elamASG"),
				season: inputs.season,
				ties: !college && season.hasTies("current"),
				topPlayers,
				watch: !!inputs.watch,
			};
		}
	},
});
