import { gameRank, schoolRanksNow } from "./ranks.ts";
import { shownSchoolSid } from "./shownSchool.ts";
import {
	collegeDayDate,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import { collegeNightsDated } from "./proDays.ts";
import {
	collegeEfficiency,
	collegeLineOf,
	predictCollegeGame,
} from "./efficiency.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import { toUI } from "../../util/toUI.ts";
import { getSchoolGames, getSchools } from "./read.ts";

// The scores bar under the navbar on the college side of the Pro/College
// switch (schoolGames, LeagueTopBar.tsx): the coach's school's games, as the
// pro side's is the user's team's - its results this season and its next
// game. A college-only league (New League's college page with no pro team)
// is the same: its pro side keeps the pro bar.

const NUM_PERIODS = 2;

type BarGame = LocalStateUI["games"][number];

const brandingOf = async () => {
	const schools = await getSchools();
	return (sid: number) => {
		const s = schools.get(sid);
		return {
			region: s?.region ?? "",
			name: s?.name ?? "",
			abbrev: s?.abbrev ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
		};
	};
};

// The school's next game, or undefined once its season is over.
export const schoolNextBarGame = async (
	sid: number,
	branding?: Awaited<ReturnType<typeof brandingOf>>,
): Promise<BarGame | undefined> => {
	let next;
	for (const game of await idb.cache.collegeSchedule()) {
		if (
			(sidOfTid(game.homeTid) === sid || sidOfTid(game.awayTid) === sid) &&
			(next === undefined ||
				game.day < next.day ||
				(game.day === next.day && game.gid < next.gid))
		) {
			next = game;
		}
	}
	if (!next) {
		return;
	}
	const brand = branding ?? (await brandingOf());
	const ranks = schoolRanksNow();
	const team = (sid2: number) => ({
		tid: schoolTid(sid2),
		rank: ranks.get(sid2),
		branding: brand(sid2),
	});
	// (On a league with dates: its night's date, for the calendar bar.)
	const season = g.get("season");
	// Its line from the efficiency ratings, from the home side (positive =
	// home favored), to the half point, as the Schedule page's.
	const p = predictCollegeGame(
		await collegeEfficiency(season),
		next.homeTid,
		next.awayTid,
		!!next.neutralSite,
	);
	const spread = p ? collegeLineOf(p).spread : undefined;
	return {
		date: collegeNightsDated(season)
			? collegeDayDate(season, next.day)
			: undefined,
		gid: next.gid,
		numPeriods: NUM_PERIODS,
		spread,
		teams: [team(sidOfTid(next.homeTid)), team(sidOfTid(next.awayTid))],
	};
};

// Its results this season, oldest first, then its next game.
export const schoolBarGames = async (sid: number): Promise<BarGame[]> => {
	const brand = await brandingOf();
	const games: BarGame[] = (await getSchoolGames(sid, g.get("season"))).map(
		(game) => ({
			date: (game as { date?: string }).date,
			gid: game.gid,
			numPeriods: NUM_PERIODS,
			overtimes: game.overtimes,
			teams: [
				{
					tid: game.teams[0].tid,
					pts: game.teams[0].pts,
					rank: gameRank(game, 0),
					branding: brand(sidOfTid(game.teams[0].tid)),
				},
				{
					tid: game.teams[1].tid,
					pts: game.teams[1].pts,
					rank: gameRank(game, 1),
					branding: brand(sidOfTid(game.teams[1].tid)),
				},
			],
		}),
	);
	const next = await schoolNextBarGame(sid, brand);
	if (next) {
		games.push(next);
	}
	return games;
};

// The user's school (coached or followed), whose games the college side's
// bar shows.
export const sideBarSid = () => {
	if (!g.get("collegeLevel") || __SPORT !== "basketball") {
		return undefined;
	}
	return shownSchoolSid();
};

export const refreshSideBarGames = async () => {
	const sid = sideBarSid();
	await toUI("updateLocal", [
		{ schoolGames: sid === undefined ? [] : await schoolBarGames(sid) },
	]);
};

// After a night of college games (or the schedule being made): the bar as
// it stands.
export const refreshSchoolBar = async () => {
	if (sideBarSid() !== undefined) {
		await refreshSideBarGames();
	}
};
