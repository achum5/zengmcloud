import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { PHASE } from "../../../common/constants.ts";
import type { ScheduleGame } from "../../../common/types.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";
import { nightOf } from "../../../common/nationalBroadcasts.ts";
import { teamTimeZone } from "../../../common/teamLocation.ts";
import {
	nightTips,
	offsetFromEt,
	type TipTeam,
} from "../../../common/tipTimes.ts";
import { nationalSchedule } from "../../views/nationalBroadcast.ts";

// TIP TIMES ON THE SCHEDULE (see common/tipTimes.ts): every pro game's row
// keeps its tip (ScheduleGame.tip), set when the schedule is made, and the
// played game keeps it (Game.tip). A night's national games are in their
// network's windows - as the national games stand when the tips are set;
// the night to come is set again once the day before it is over (its
// national games are final then, as the records going into it are), the
// way the NBA flexes its national games.

const isGame = (s: ScheduleGame) =>
	!isCollegeGid(s.gid) &&
	((s.homeTid >= 0 && s.awayTid >= 0) || isAllStarGame(s.homeTid, s.awayTid));

const nightKey = (s: { day: number; date?: string }) =>
	s.date ?? `day ${s.day}`;

// The tips of these games, by gid: each night of them with all its games
// (`rows`, the nights whole).
export const tipsFor = async (
	rows: ScheduleGame[],
): Promise<Map<number, number>> => {
	const out = new Map<number, number>();
	const games = rows.filter(isGame);
	if (games.length === 0) {
		return out;
	}
	const season = g.get("season");

	const teams = await idb.cache.teams.getAll();
	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	);
	const seasonOf = new Map(teamSeasons.map((ts) => [ts.tid, ts]));

	// The season's first night (played or to come), for opening night and the
	// weekdays of a league with no calendar; and its last.
	let openingDate: string | undefined;
	let closingDate: string | undefined;
	let openingDay: number | undefined;
	const see = (p: { gid: number; day?: number; date?: string }) => {
		if (isCollegeGid(p.gid)) {
			return;
		}
		if (
			p.date !== undefined &&
			(openingDate === undefined || p.date < openingDate)
		) {
			openingDate = p.date;
		}
		if (
			p.date !== undefined &&
			(closingDate === undefined || p.date > closingDate)
		) {
			closingDate = p.date;
		}
		if (
			p.day !== undefined &&
			(openingDay === undefined || p.day < openingDay)
		) {
			openingDay = p.day;
		}
	};
	for (const p of await idb.cache.games.getAll()) {
		if (p.season === season && !p.playoffs) {
			see(p);
		}
	}
	const playoffs = g.get("phase") === PHASE.PLAYOFFS;
	if (!playoffs) {
		for (const s of await idb.cache.schedule.getAll()) {
			if (isGame(s)) {
				see(s);
			}
		}
	}

	const national = await nationalSchedule(games);

	for (const night of Map.groupBy(games, nightKey).values()) {
		const { day, date } = night[0]!;
		const teamOf = (tid: number): TipTeam | undefined => {
			const t = teams.find((t) => t.tid === tid);
			const ts = seasonOf.get(tid);
			if (!t || !ts) {
				return undefined;
			}
			return {
				region: ts.region ?? t.region,
				pop: ts.pop ?? t.pop ?? 1,
				cid: ts.cid,
				offset: offsetFromEt(
					teamTimeZone({ region: ts.region ?? t.region, homeCity: t.homeCity }),
					date,
				),
			};
		};
		const tips = nightTips(
			night.map((s) => ({
				gid: s.gid,
				homeTid: s.homeTid,
				awayTid: s.awayTid,
				national: national.has(s.gid),
			})),
			{
				season,
				date,
				day,
				weekday: nightOf({ date, day }, openingDay) ?? 2,
				openingDate,
				closingDate,
				playoffs,
			},
			teamOf,
		);
		for (const [gid, tip] of tips) {
			out.set(gid, tip);
		}
	}
	return out;
};

// The tips of these games to come, by gid: each row's own, and a row from
// before tip times (till its first day's end gives it one) as it will be.
export const scheduleTips = async (
	rows: ScheduleGame[],
): Promise<Map<number, number>> => {
	const out = new Map<number, number>();
	if (__SPORT !== "basketball") {
		return out;
	}
	const games = rows.filter(isGame);
	const missing = new Set(
		games.filter((s) => s.tip === undefined).map(nightKey),
	);
	if (missing.size > 0) {
		try {
			for (const [gid, tip] of await tipsFor(
				games.filter((s) => missing.has(nightKey(s))),
			)) {
				out.set(gid, tip);
			}
		} catch (error) {
			console.error("Could not work out tip times", error);
		}
	}
	for (const s of games) {
		if (s.tip !== undefined) {
			out.set(s.gid, s.tip);
		}
	}
	return out;
};

// Gives the schedule's games their tips: every game without one, and with
// `nextNight`, the night to come set again (its national games final now).
// Best effort - a tip is never a reason to fail a sim.
export const setTips = async ({ nextNight }: { nextNight?: boolean } = {}) => {
	// (Basketball's: the NBA's times.)
	if (__SPORT !== "basketball") {
		return;
	}
	try {
		const rows = (await idb.cache.schedule.getAll()).filter(isGame);
		let next: string | undefined;
		if (
			nextNight &&
			g.get("phase") >= PHASE.REGULAR_SEASON &&
			g.get("phase") < PHASE.PLAYOFFS
		) {
			let first: ScheduleGame | undefined;
			for (const s of rows) {
				if (!first || s.day < first.day) {
					first = s;
				}
			}
			next = first ? nightKey(first) : undefined;
		}
		const wanted = new Set(
			rows
				.filter((s) => s.tip === undefined || nightKey(s) === next)
				.map(nightKey),
		);
		if (wanted.size === 0) {
			return;
		}
		const nights = rows.filter((s) => wanted.has(nightKey(s)));
		const tips = await tipsFor(nights);
		const changed: ScheduleGame[] = [];
		// (As the schedule is now: a game played meanwhile, here or on a league
		// mate's device, is off it, and must not be put back.)
		for (const s of (await idb.cache.schedule.getAll()).filter(isGame)) {
			const tip = tips.get(s.gid);
			if (
				tip !== undefined &&
				tip !== s.tip &&
				(s.tip === undefined || nightKey(s) === next)
			) {
				changed.push({ ...s, tip });
			}
		}
		if (changed.length > 0) {
			await idb.cache.schedule.putAll(changed);
		}
	} catch (error) {
		console.error("Could not set tip times", error);
	}
};
