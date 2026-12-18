import { PHASE } from "../../common/constants.ts";
import type { NationalSlate, NationalTag } from "../../common/types.ts";
import { slateOf } from "../../common/nationalBroadcasts.ts";
import { isAllStarGame, isTradeDeadline } from "../../common/specialGames.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { season as seasonCore } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason, validateTeam } from "../util/processInputs.ts";
import { getLiveGate, nightShown } from "../util/liveGameGate.ts";
import {
	getPlannedPlayoffGames,
	lastNight,
	plannedNights,
} from "../util/plannedPlayoffGames.ts";
import {
	nationalTag,
	nationalTags,
	nationalTagsPlayed,
} from "./nationalBroadcast.ts";
import { collegeDayDate, isSchoolTid } from "../../common/college.ts";
import { collegeBroadcastOf } from "../core/collegeLevel/networks.ts";
import {
	collegeNightsDated,
	calendarTodays,
	collegeScheduleShown,
	shownCollegeDay,
} from "../core/collegeLevel/proDays.ts";
import { getCollegeGameDays } from "../core/collegeLevel/read.ts";
import { eventNightsToCome } from "../core/collegeLevel/postseason.ts";
import { schoolBrandings } from "../util/schoolBrandings.ts";
import { getUpcoming } from "./schedule.ts";
import type { CollegeGameKind } from "../../common/collegeTypes.ts";

// A SEASON'S NIGHTS, month by month, for a team or the whole league: the
// month calendar on Daily Schedule, Schedule and the dashboard, from
// getCalendarData. The view itself serves the team page's Schedule section
// (any season); its old page address only forwards to Schedule.

const processInputs = (params: RouteParams<"calendar">) => ({
	season: validateSeason(params.season),
	tid:
		params.team === undefined
			? g.get("userTid")
			: validateTeam(params.team, ["all"]),
});

export type CalendarGame = {
	gid: number;
	date: string;
	// For the Daily Schedule link.
	day: number | undefined;
	homeTid: number;
	awayTid: number;
	playoffs: boolean;
	// A play-in game.
	playIn?: boolean;
	// A playoff game on the plan, not yet on the schedule (no gid of its own,
	// a negative one; its day the one it will be, see plannedNights), and
	// whether it may not be needed.
	planned?: boolean;
	ifNecessary?: boolean;
	// The final, once it's played.
	homePts?: number;
	awayPts?: number;
	overtimes?: number;
	// The network, for a team's national game (this season's).
	national?: NationalTag;
	// On a team's calendar, a game to come's line, the one its Upcoming
	// Games box quotes (getUpcoming): home's spread.
	spread?: number;
	// A school's early-season event game whose opponent is still to be
	// decided (awayTid -1): the event's name.
	event?: string;
};

export type CalendarKeyDate = {
	date: string;
	day: number | undefined;
	// The NBA's special nights too: opening night, Christmas, MLK Day and
	// Rivals Week (see slateOf).
	type: "allStar" | "tradeDeadline" | NationalSlate;
	// The All-Star Game's box score, once it's played.
	gid?: number;
};

export type CalendarData = {
	games: CalendarGame[];
	keyDates: CalendarKeyDate[];
	// Every night with games and its day, for the Daily Schedule link (on a
	// team's calendar, its nights off too).
	nightDays: Record<string, number>;
	// The next night to be played, in the current season.
	today: string | undefined;
	// Games on classic numbered days, before the league went on the
	// calendar.
	undated: boolean;
	// A school's (the college level): its nights open the college Daily
	// Schedule, and its opponents' names and logos come with it (the page
	// has pro teams' by tid).
	college?: true;
	teams?: Record<number, CalendarTeam>;
};

export type CalendarTeam = {
	abbrev: string;
	region: string;
	name: string;
	imgURL: string | undefined;
	imgURLSmall: string | undefined;
};

// The networks a school's games are on, as a pro team's national games show
// on its calendar: the league's college networks' pick, the same as each
// game's own score bug (collegeLevel/networks.ts).
const collegeNetworkTags = async (
	games: {
		gid: number;
		day: number | undefined;
		homeTid: number;
		awayTid: number;
		kind?: CollegeGameKind;
	}[],
	season: number,
) => {
	const tags = new Map<number, NationalTag>();
	const logos = new Map<string, string | undefined>();
	for (const game of games) {
		const network = await collegeBroadcastOf({
			gid: game.gid,
			season,
			day: game.day,
			kind: game.kind,
			teams: [{ tid: game.homeTid }, { tid: game.awayTid }],
		});
		if (network) {
			tags.set(game.gid, await nationalTag(network, logos));
		}
	}
	return tags;
};

// A season's dated games and key dates: every game, or one team's. A
// school's (the college level): its games on the college nights, each night
// shown as its day (collegeLevel/proDays.ts) and opening the college Daily
// Schedule, the NBA's special nights left off. A team's games to come carry
// their lines, from its games to come as getUpcoming has them (passed in by
// a page that has them already).
export const getCalendarData = async (
	season: number,
	tid: number | "all",
	upcoming?: { gid: number; spread?: number }[],
): Promise<CalendarData> => {
	const games: CalendarGame[] = [];
	const keyDates: CalendarKeyDate[] = [];
	let undated = false;
	const forTeam = (homeTid: number, awayTid: number) =>
		tid === "all" || homeTid === tid || awayTid === tid;
	const school = tid !== "all" && isSchoolTid(tid);
	// (A college game's own night and kind, for its network.)
	const collegeOf = new Map<
		number,
		{ day: number | undefined; kind?: CollegeGameKind }
	>();
	const dayOf = (day: number | undefined) =>
		school && day !== undefined ? shownCollegeDay(season, day) : day;

	const playoffSeries = school
		? undefined
		: await idb.merged.playoffSeries.get(season);
	const playInGids = new Set(
		(playoffSeries?.playIns ?? []).flatMap((playIn) =>
			playIn.flatMap((matchup) => matchup.gids ?? []),
		),
	);

	// A game still being played live hasn't happened yet, and nothing it gave
	// rise to has (see liveGameGate.ts).
	const gate =
		season === g.get("season") && !school ? await getLiveGate() : undefined;

	// Every regular season night, with its day.
	const regularNights = new Map<string, number | undefined>();
	// Every night's day: its games', not the deadline's or the All-Star
	// Game's alone.
	const nightDays: Record<string, number> = {};
	const addNight = (date: string, day: number | undefined, special = false) => {
		if (day !== undefined && (!special || nightDays[date] === undefined)) {
			nightDays[date] = day;
		}
	};

	const played = school
		? await idb.merged.games.getAll({ schoolTid: tid, season })
		: await idb.merged.games.getAll({ season });
	// (A team's, for the networks they were on.)
	const playedGames: CalendarGame[] = [];
	for (const game of played) {
		if (game.date === undefined) {
			undated = true;
			continue;
		}
		const [home, away] = game.teams;
		addNight(game.date, dayOf(game.day), isAllStarGame(home.tid, away.tid));
		if (!game.playoffs && !isAllStarGame(home.tid, away.tid)) {
			regularNights.set(game.date, dayOf(game.day));
		}
		if (isAllStarGame(home.tid, away.tid)) {
			keyDates.push({
				date: game.date,
				day: game.day,
				type: "allStar",
				gid: game.gid,
			});
			continue;
		}
		if (!forTeam(home.tid, away.tid)) {
			continue;
		}
		collegeOf.set(game.gid, {
			day: game.day,
			kind: (game as { kind?: CollegeGameKind }).kind,
		});
		const calendarGame: CalendarGame = {
			gid: game.gid,
			date: game.date,
			day: dayOf(game.day),
			homeTid: home.tid,
			awayTid: away.tid,
			// (No G-numbers on a school's tournament games.)
			playoffs: !school && !!game.playoffs,
			...(playInGids.has(game.gid) ? { playIn: true } : {}),
			...(gate?.hidden.has(game.gid)
				? {}
				: {
						homePts: home.pts,
						awayPts: away.pts,
						overtimes: game.overtimes,
					}),
		};
		games.push(calendarGame);
		playedGames.push(calendarGame);
	}

	// A past season's team calendar: the networks its games were on.
	if (season !== g.get("season") && tid !== "all") {
		const byNetwork = new Map<string, NationalTag>();
		const tags = school
			? await collegeNetworkTags(
					playedGames.map((game) => ({ ...game, ...collegeOf.get(game.gid) })),
					season,
				)
			: await nationalTagsPlayed(
					playedGames.map((game) => game.gid),
					season,
				);
		for (const game of playedGames) {
			const tag = tags.get(game.gid);
			if (tag) {
				if (!byNetwork.has(tag.network)) {
					byNetwork.set(tag.network, tag);
				}
				game.national = byNetwork.get(tag.network)!;
			}
		}
	}

	let today: string | undefined;
	if (season === g.get("season")) {
		// (A school's, the college side's; a pro team's, the pros' next
		// night - proDays.ts calendarTodays.)
		const todays = await calendarTodays();
		today = school ? todays.college : todays.pro;
		const proSchedule = school ? [] : await seasonCore.getSchedule();
		if (gate) {
			today = nightShown(today, gate);
		}
		// (The phase as shown - see util/liveGameGate.ts. A school's
		// tournament games are on its schedule as the rest.)
		const playoffs =
			!school && (gate?.phase ?? g.get("phase")) === PHASE.PLAYOFFS;
		const schedule: ((typeof proSchedule)[number] & {
			kind?: CollegeGameKind;
			night?: number;
		})[] = school ? await collegeScheduleShown() : proSchedule;
		// (The last day there is, for the planned nights' days.)
		const shownRows = [
			...played,
			...(gate?.dayCutoff === undefined
				? schedule
				: schedule.filter((game) => game.day <= gate.dayCutoff!)),
		];
		// A team's national games, played (the same pick as the scores bar's)
		// and to come. (One tag object a network, so its logo crosses to the
		// page once.)
		const national = new Map<number, NationalTag>();
		if (tid !== "all") {
			const byNetwork = new Map<string, NationalTag>();
			const tags = school
				? await collegeNetworkTags(
						[
							...playedGames.map((game) => ({
								...game,
								...collegeOf.get(game.gid),
							})),
							...schedule
								.filter((game) => forTeam(game.homeTid, game.awayTid))
								.map((game) => ({ ...game, day: game.night })),
						],
						season,
					)
				: [
						...(await nationalTagsPlayed(playedGames.map((game) => game.gid))),
						...(await nationalTags(schedule)),
					];
			for (const [gid, tag] of tags) {
				if (!byNetwork.has(tag.network)) {
					byNetwork.set(tag.network, tag);
				}
				national.set(gid, byNetwork.get(tag.network)!);
			}
			for (const game of playedGames) {
				const tag = national.get(game.gid);
				if (tag) {
					game.national = tag;
				}
			}
		}
		// A team's games to come: each one's line.
		const lines = new Map<number, number>();
		if (tid !== "all") {
			for (const game of upcoming ?? (await getUpcoming({ tid }))) {
				if (game.spread !== undefined) {
					lines.set(game.gid, game.spread);
				}
			}
		}
		for (const game of schedule) {
			if (game.date === undefined) {
				undated = true;
				continue;
			}
			if (
				!playoffs &&
				!isTradeDeadline(game.homeTid, game.awayTid) &&
				!isAllStarGame(game.homeTid, game.awayTid)
			) {
				regularNights.set(game.date, game.day);
			}
			if (gate?.dayCutoff !== undefined && game.day > gate.dayCutoff) {
				continue;
			}
			addNight(
				game.date,
				game.day,
				isTradeDeadline(game.homeTid, game.awayTid) ||
					isAllStarGame(game.homeTid, game.awayTid),
			);
			if (isTradeDeadline(game.homeTid, game.awayTid)) {
				keyDates.push({
					date: game.date,
					day: game.day,
					type: "tradeDeadline",
				});
			} else if (isAllStarGame(game.homeTid, game.awayTid)) {
				keyDates.push({
					date: game.date,
					day: game.day,
					type: "allStar",
				});
			} else if (forTeam(game.homeTid, game.awayTid)) {
				games.push({
					gid: game.gid,
					date: game.date,
					day: game.day,
					homeTid: game.homeTid,
					awayTid: game.awayTid,
					playoffs,
					...(playoffs && playoffSeries?.currentRound === -1
						? { playIn: true }
						: {}),
					...(national.has(game.gid)
						? { national: national.get(game.gid) }
						: {}),
					...(lines.has(game.gid) ? { spread: lines.get(game.gid) } : {}),
				});
			}
		}

		// The rest of the round's games, on the nights they're planned for
		// (see playoffCalendar.ts).
		if (playoffs) {
			const listed = new Set(
				games
					.filter((game) => game.playoffs)
					.map((game) => `${game.date}:${game.homeTid}:${game.awayTid}`),
			);
			const planned = (await getPlannedPlayoffGames()).filter(
				(game) => !listed.has(`${game.date}:${game.homeTid}:${game.awayTid}`),
			);
			// Each night still to be drawn up, its Daily Schedule's day.
			const plannedDays = new Map<string, number>();
			for (const night of plannedNights(planned, lastNight(shownRows))) {
				plannedDays.set(night.date, night.day);
				addNight(night.date, night.day);
			}
			let gid = -1;
			for (const game of planned) {
				if (forTeam(game.homeTid, game.awayTid)) {
					games.push({
						gid: gid--,
						date: game.date,
						day: plannedDays.get(game.date),
						homeTid: game.homeTid,
						awayTid: game.awayTid,
						playoffs: true,
						planned: true,
						...(game.playIn ? { playIn: true } : {}),
						...(game.ifNecessary ? { ifNecessary: true } : {}),
					});
				}
			}
		}
	}

	// The special nights, from opening night on. (The NBA's: none on a
	// school's.)
	const nights = school ? [] : [...regularNights.keys()].sort();
	for (const date of nights) {
		const slate = slateOf(date, nights[0]);
		if (slate !== undefined) {
			keyDates.push({ date, day: regularNights.get(date), type: slate });
		}
	}

	games.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));

	if (school) {
		return {
			...(await schoolCalendarExtras(season, tid, games, nightDays)),
			games,
			keyDates,
			nightDays,
			today,
			undated,
		};
	}

	return { games, keyDates, nightDays, today, undated };
};

// What a school's calendar has besides (the page has pro teams' names and
// logos by tid, and the college nights' days): every college night opening
// its Daily Schedule, its own or not (its played games are all it read);
// its early-season event's later rounds on their nights, opponent to be
// decided; its opponents' names and logos.
const schoolCalendarExtras = async (
	season: number,
	tid: number,
	games: CalendarGame[],
	nightDays: Record<string, number>,
) => {
	const dated = collegeNightsDated(season);
	if (dated) {
		for (const night of (await getCollegeGameDays(season)).keys()) {
			nightDays[collegeDayDate(season, night)] ??= shownCollegeDay(
				season,
				night,
			);
		}
	}
	const teams: Record<number, CalendarTeam> = {};
	if (dated && season === g.get("season")) {
		const tbd = (await eventNightsToCome(season)).get(tid) ?? [];
		for (const [i, { day, name }] of tbd.entries()) {
			games.push({
				gid: -1 - i,
				date: collegeDayDate(season, day),
				day: shownCollegeDay(season, day),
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
			games.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));
		}
	}
	const brandings = await schoolBrandings(season);
	for (const game of games) {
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
	}
	return { college: true as const, teams };
};

// For pages that show the calendar only when the season has dates.
export const getCalendarIfDated = async (
	season: number,
	tid: number | "all",
	upcoming?: { gid: number; spread?: number }[],
) => {
	const data = await getCalendarData(season, tid, upcoming);
	return data.games.length > 0 || data.keyDates.length > 0 ? data : undefined;
};

export default defineView({
	id: "calendar",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			!updateEvents.has("firstRun") &&
			!updateEvents.has("gameAttributes") &&
			!updateEvents.has("newPhase") &&
			!(inputs.season === g.get("season") && updateEvents.has("gameSim")) &&
			!(inputs.season === g.get("season") && updateEvents.has("liveGames")) &&
			inputs.season === prevInputs?.season &&
			inputs.tid === prevInputs.tid
		) {
			return;
		}

		return {
			...(await getCalendarData(inputs.season, inputs.tid)),
			nbaCalendar: g.get("nbaCalendar"),
			season: inputs.season,
			tid: inputs.tid,
		};
	},
});
