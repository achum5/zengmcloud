import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import { getCollegeLine } from "../core/collegeLevel/read.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type {
	CollegeBoxStat,
	CollegeGame,
	School,
	SchoolSeason,
} from "../../common/collegeTypes.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { makeResponsiveDropdownOption } from "../../common/makeResponsiveDropdownOption.tsx";
import { PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import {
	getCollegeGameDays,
	getCollegeGamesOnDay,
	getSchoolGames,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import { REGULAR_SEASON_LAST_DAY } from "../core/collegeLevel/schedule.ts";
import { orderCollegeGames } from "../core/collegeLevel/ticker.ts";
import { orderConference } from "./collegeShared.ts";
import type {
	DailyScheduleHub,
	HubInjury,
	HubPerformer,
} from "./dailyScheduleHub.ts";
import type { RecapDayStandings } from "../util/getDayGamesForRecap.ts";

// THE COLLEGE LEVEL'S DAILY SCHEDULE: the pro page (dailySchedule.ts, the
// league hub) fed a night of college games - the nights across the top, the
// night's games as cards, and down the side its top performers, a
// conference's standings and who got hurt. The coach's school's game first,
// then the ranked schools', as a college scoreboard runs them. No recaps,
// no spreads, no watching: college games are played as the pro days go by.

const NUM_PERIODS = 2;
const NUM_PERFORMERS = 5;
const NUM_INJURIES = 6;

export type CollegeDailyScheduleInputs = {
	season: number;
	day: number | undefined;
	cid: number | undefined;
	today?: boolean;
	yesterday?: boolean;
};

// The schools' names, logos and colors the page draws, by tid.
export type CollegeScheduleSchool = {
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors: string[];
};

const ranksFor = (season: number, schoolSeasons: SchoolSeason[]) => {
	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [i, sid] of polls.weeks.at(-1)!.sids.entries()) {
			ranks.set(sid, i + 1);
		}
	} else {
		for (const ss of schoolSeasons) {
			if (ss.rank !== undefined) {
				ranks.set(sidOfTid(ss.tid), ss.rank);
			}
		}
	}
	return ranks;
};

// Hollinger's game score, as the pro hub picks its top performers.
const gameScore = (p: Record<CollegeBoxStat, number>) =>
	p.pts +
	0.4 * p.fg -
	0.7 * p.fga -
	0.4 * (p.fta - p.ft) +
	0.5 * (p.orb + p.drb) +
	p.stl +
	0.7 * p.ast +
	0.7 * p.blk -
	0.4 * p.pf -
	p.tov;

export const collegeDailySchedule = async (
	inputs: CollegeDailyScheduleInputs,
) => {
	const { season } = inputs;
	const current = season === g.get("season");
	const schools = await getSchools();
	const schoolSeasons = await getSchoolSeasons(season);
	const ssBySid = new Map(schoolSeasons.map((ss) => [sidOfTid(ss.tid), ss]));
	const ranks = ranksFor(season, schoolSeasons);
	const userSid = g.get("userSid");
	const userSchoolTid =
		userSid !== undefined && schools.has(userSid)
			? schoolTid(userSid)
			: undefined;

	// Every night of the season with games: played (on disk or in the cache),
	// then this season's still to come.
	const numGamesByDay = await getCollegeGameDays(season);
	const scheduled = current ? await idb.cache.collegeSchedule() : [];
	const scheduledByDay = new Map<number, typeof scheduled>();
	for (const game of scheduled) {
		const list = scheduledByDay.get(game.day);
		if (list) {
			list.push(game);
		} else {
			scheduledByDay.set(game.day, [game]);
		}
		numGamesByDay.set(game.day, (numGamesByDay.get(game.day) ?? 0) + 1);
	}
	const allDays = [...numGamesByDay.keys()].sort((a, b) => a - b);
	const todayDay = current ? Math.min(...scheduledByDay.keys()) : Infinity;
	const lastPlayedDay = allDays.findLast((day) => day < todayDay);

	let day: number;
	if (inputs.yesterday) {
		day = lastPlayedDay ?? allDays[0] ?? 1;
	} else if (inputs.today || inputs.day === undefined) {
		day = Number.isFinite(todayDay)
			? todayDay
			: (lastPlayedDay ?? allDays[0] ?? 1);
	} else {
		day = inputs.day;
	}
	// No games that night: the next night with some, or the last.
	if (allDays.length > 0 && !numGamesByDay.has(day)) {
		day = allDays.find((d) => d > day) ?? allDays.at(-1)!;
	}

	// The conferences (as they were that season), to see one at a time.
	const confs = (g.get("collegeConfs") ?? []).filter(
		(conf) => !conf.retired || schoolSeasons.some((ss) => ss.cid === conf.cid),
	);
	const cid =
		inputs.cid !== undefined && confs.some((conf) => conf.cid === inputs.cid)
			? inputs.cid
			: undefined;
	const cidOf = (sid: number) => ssBySid.get(sid)?.cid ?? schools.get(sid)?.cid;
	const inConf = (sids: number[]) =>
		cid === undefined || sids.some((sid) => cidOf(sid) === cid);
	const cids = [
		{
			key: "all",
			label: makeResponsiveDropdownOption("All confs", "All conferences"),
		},
		...confs.map((conf) => ({ key: conf.cid, label: conf.name })),
	];

	const usedSids = new Set<number>();
	const order = orderCollegeGames(userSid, ranks);

	// The night's results.
	const played: CollegeGame[] = order(
		(await getCollegeGamesOnDay(season, day)).filter((game) =>
			inConf([sidOfTid(game.teams[0].tid), sidOfTid(game.teams[1].tid)]),
		),
		(game) => [sidOfTid(game.teams[0].tid), sidOfTid(game.teams[1].tid)],
	);
	const completed = played.map((game) => ({
		gid: game.gid,
		season: game.season,
		day: game.day,
		numPeriods: NUM_PERIODS,
		overtimes: game.overtimes,
		neutralSite: game.neutralSite,
		teams: game.teams.map((t) => {
			const sid = sidOfTid(t.tid);
			usedSids.add(sid);
			return {
				tid: t.tid,
				pts: t.pts,
				won: t.won,
				lost: t.lost,
				rank: ranks.get(sid),
				players: t.players ?? [],
			};
		}) as [any, any],
	}));

	// The night's games still to come, each school's record now.
	const upcoming = order(
		(scheduledByDay.get(day) ?? []).filter((game) =>
			inConf([sidOfTid(game.homeTid), sidOfTid(game.awayTid)]),
		),
		(game) => [sidOfTid(game.homeTid), sidOfTid(game.awayTid)],
	).map((game) => ({
		gid: game.gid,
		season,
		day: game.day,
		teams: [sidOfTid(game.homeTid), sidOfTid(game.awayTid)].map((sid) => {
			usedSids.add(sid);
			return {
				tid: schoolTid(sid),
				won: ssBySid.get(sid)?.won ?? 0,
				lost: ssBySid.get(sid)?.lost ?? 0,
				rank: ranks.get(sid),
			};
		}) as [any, any],
	}));

	// Each school's best player for the cards of games to come (his season
	// so far).
	const playersByTid: Record<number, any[]> = {};
	if (upcoming.length > 0) {
		const playing = new Set(
			upcoming.flatMap((game) => game.teams.map((t) => t.tid)),
		);
		const collegePlayers = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.COLLEGE,
		);
		const best = new Map<number, (typeof collegePlayers)[number]>();
		for (const p of collegePlayers) {
			const sid = p.school?.sid;
			if (
				sid === undefined ||
				p.school!.year0 > season ||
				!playing.has(schoolTid(sid)) ||
				p.injury.gamesRemaining > 0
			) {
				continue;
			}
			const have = best.get(sid);
			if (!have || p.ratings.at(-1)!.ovr > have.ratings.at(-1)!.ovr) {
				best.set(sid, p);
			}
		}
		const formatted = await player.formatAll([...best.values()], {
			attrs: ["pid", "name", "injury"],
			ratings: ["ovr", "pos"],
			season,
			showNoStats: true,
			showRookies: true,
			fuzz: true,
		});
		for (const p of formatted) {
			const raw = collegePlayers.find((x) => x.pid === p.pid);
			const sid = raw?.school?.sid;
			if (sid === undefined) {
				continue;
			}
			const row = await getCollegeLine(p.pid, season);
			const line = row ? row : undefined;
			const per = (x: number) => (line && line.gp > 0 ? x / line.gp : 0);
			playersByTid[schoolTid(sid)] = [
				{
					...p,
					stats: {
						pts: per(line?.pts ?? 0),
						trb: per((line?.orb ?? 0) + (line?.drb ?? 0)),
						ast: per(line?.ast ?? 0),
					},
				},
			];
		}
	}

	// The night's top performers and new injuries, off the box scores.
	const performers: (HubPerformer & { gmsc: number })[] = [];
	const injuries: HubInjury[] = [];
	for (const game of completed) {
		for (const [i, t] of game.teams.entries()) {
			const opp = game.teams[i === 0 ? 1 : 0];
			for (const p of t.players as any[]) {
				if (p.min > 0) {
					performers.push({
						pid: p.pid,
						name: p.name,
						tid: t.tid,
						oppTid: opp.tid,
						gid: game.gid,
						home: i === 0,
						won: t.pts > opp.pts,
						pts: p.pts,
						trb: p.orb + p.drb,
						ast: p.ast,
						stl: p.stl,
						blk: p.blk,
						tp: p.tp,
						score: [t.pts, opp.pts],
						overtimes: game.overtimes,
						gmsc: gameScore(p),
					});
				}
				if (p.injury?.newThisGame) {
					injuries.push({
						pid: p.pid,
						name: p.name,
						tid: t.tid,
						type: p.injury.type,
						gamesRemaining: 0,
					});
				}
			}
		}
	}
	performers.sort((a, b) => b.gmsc - a.gmsc);
	// How long each is out, as he stands now (still out, the same injury).
	const hurt = await idb.merged.players.getAll({
		pids: injuries.map((injury) => injury.pid),
	});
	const outNow = new Map(hurt.map((p) => [p.pid, p.injury]));
	const injuriesOut = injuries
		.map((injury) => {
			const now = outNow.get(injury.pid);
			return now?.type === injury.type && now.gamesRemaining > 0
				? { ...injury, gamesRemaining: now.gamesRemaining }
				: undefined;
		})
		.filter((injury) => injury !== undefined)
		.sort((a, b) => b.gamesRemaining - a.gamesRemaining)
		.slice(0, NUM_INJURIES);

	// One conference's standings: the one picked, else the coach's school's,
	// else the top-ranked school's.
	const topSid = [...ranks.entries()].find(([, rank]) => rank === 1)?.[0];
	const standingsCid =
		cid ??
		(userSid !== undefined ? cidOf(userSid) : undefined) ??
		(topSid !== undefined ? cidOf(topSid) : undefined) ??
		confs[0]?.cid;
	const standingsConf = confs.find((conf) => conf.cid === standingsCid);
	let standings: RecapDayStandings | undefined;
	if (standingsConf) {
		const regionOf = (sid: number) => schools.get(sid)?.region ?? "";
		const ordered = orderConference(
			schoolSeasons.filter((ss) => ss.cid === standingsConf.cid),
			regionOf,
		);
		standings = {
			day,
			confs: [
				{
					name: standingsConf.name,
					teams: ordered.map(({ row, gb }, i) => {
						const sid = sidOfTid(row.tid);
						usedSids.add(sid);
						const s = schools.get(sid);
						return {
							rank: i + 1,
							tid: row.tid,
							abbrev: s?.abbrev ?? "",
							region: s?.region ?? "",
							name: s?.name ?? "",
							// (Conference games: what college standings go by.)
							won: row.wonConf,
							lost: row.lostConf,
							gb,
						};
					}),
				},
			],
		};
	}

	const hub: DailyScheduleHub = {
		performers: performers.slice(0, NUM_PERFORMERS).map(({ gmsc, ...p }) => p),
		injuries: injuriesOut,
		standings,
	};
	for (const p of hub.performers) {
		usedSids.add(sidOfTid(p.tid));
		usedSids.add(sidOfTid(p.oppTid));
	}
	for (const injury of hub.injuries) {
		usedSids.add(sidOfTid(injury.tid));
	}

	// Each night for the strip across the top, with the coach's school's game.
	const mineByDay = new Map<number, { home: boolean; opp: number }>();
	if (userSid !== undefined) {
		for (const game of await getSchoolGames(userSid, season)) {
			const home = game.teams[0].tid === schoolTid(userSid);
			mineByDay.set(game.day, {
				home,
				opp: game.teams[home ? 1 : 0].tid,
			});
		}
		for (const game of scheduled) {
			if (
				sidOfTid(game.homeTid) === userSid ||
				sidOfTid(game.awayTid) === userSid
			) {
				const home = sidOfTid(game.homeTid) === userSid;
				mineByDay.set(game.day, {
					home,
					opp: schoolTid(
						home ? sidOfTid(game.awayTid) : sidOfTid(game.homeTid),
					),
				});
			}
		}
		usedSids.add(userSid);
		for (const mine of mineByDay.values()) {
			usedSids.add(sidOfTid(mine.opp));
		}
	}
	const nights = allDays.map((nightDay) => ({
		day: nightDay,
		date: collegeDayDate(season, nightDay),
		numGames: numGamesByDay.get(nightDay) ?? 0,
		playoffs: nightDay > REGULAR_SEASON_LAST_DAY,
		deadline: false,
		...(mineByDay.has(nightDay) ? { mine: mineByDay.get(nightDay)! } : {}),
	}));

	const days = allDays.map((nightDay) => {
		const name = formatGameDate(collegeDayDate(season, nightDay));
		return {
			key: nightDay,
			label: nightDay > REGULAR_SEASON_LAST_DAY ? `${name} (postseason)` : name,
		};
	});

	const schoolsOut: Record<number, CollegeScheduleSchool> = {};
	for (const sid of usedSids) {
		const s = schools.get(sid);
		if (s) {
			schoolsOut[schoolTid(sid)] = schoolBrand(s);
		}
	}

	return {
		college: true as const,
		cid,
		cids,
		completed,
		date: collegeDayDate(season, day),
		day,
		days,
		hub,
		isToday: current && day === todayDay,
		nights,
		schools: schoolsOut,
		season,
		// (Dated nights, whatever the season: "" matches none.)
		todayDate: Number.isFinite(todayDay)
			? collegeDayDate(season, todayDay)
			: "",
		todayDay: Number.isFinite(todayDay) ? todayDay : undefined,
		topPlayers: { type: "byTid" as const, playersByTid },
		upcoming,
		userSchoolTid,
		// (What the pro page has that a college night doesn't.)
		calendar: undefined,
		dayNote: undefined,
		deadline: undefined,
		elam: false,
		elamASG: false,
		ownGameSimCutoffSeconds: 0,
		planned: [],
		ties: false,
	};
};

export type CollegeDailyScheduleView = Awaited<
	ReturnType<typeof collegeDailySchedule>
>;

const schoolBrand = (s: School): CollegeScheduleSchool => ({
	abbrev: s.abbrev,
	region: s.region,
	name: s.name,
	imgURL: schoolLogo(s),
	imgURLSmall: s.imgURLSmall,
	colors: s.colors,
});
