import { pollWeekRanks } from "../../../common/collegeTypes.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import { toUI } from "../../util/toUI.ts";
import { getSchoolGames, getSchools } from "./read.ts";

// The scores bar under the navbar in a college-only league (New League's
// college page with no pro team: spectator mode on the pro side). There the
// bar is the coach's school's games, as a pro league's is the user's team's:
// its results this season and its next game. Pro paths that would put the
// spectator pro team's games on it stay out (writeGameStats,
// getUpcomingGamesForUI).

const NUM_PERIODS = 2;

export const collegeOnlySid = () => {
	// (season.ts's collegeLevelOn, without importing season.ts, which calls
	// refreshSchoolBar.)
	if (
		!g.get("collegeLevel") ||
		__SPORT !== "basketball" ||
		!g.get("spectator")
	) {
		return undefined;
	}
	const sid = g.get("userSid");
	return sid !== undefined && g.get("schoolInfoCache")[sid] ? sid : undefined;
};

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

const ranksNow = () => {
	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === g.get("season") && polls.weeks.length > 0) {
		for (const [sid, rank] of pollWeekRanks(polls.weeks.at(-1)!)) {
			if (rank <= 25) {
				ranks.set(sid, rank);
			}
		}
	}
	return ranks;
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
	const ranks = ranksNow();
	const team = (sid2: number) => ({
		tid: schoolTid(sid2),
		rank: ranks.get(sid2),
		branding: brand(sid2),
	});
	return {
		gid: next.gid,
		numPeriods: NUM_PERIODS,
		teams: [team(sidOfTid(next.homeTid)), team(sidOfTid(next.awayTid))],
	};
};

// Its results this season, oldest first, then its next game.
export const schoolBarGames = async (sid: number): Promise<BarGame[]> => {
	const brand = await brandingOf();
	const games: BarGame[] = (await getSchoolGames(sid, g.get("season"))).map(
		(game) => ({
			gid: game.gid,
			numPeriods: NUM_PERIODS,
			overtimes: game.overtimes,
			teams: [
				{
					tid: game.teams[0].tid,
					pts: game.teams[0].pts,
					branding: brand(sidOfTid(game.teams[0].tid)),
				},
				{
					tid: game.teams[1].tid,
					pts: game.teams[1].pts,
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

// A pro league whose user also coaches a school: its scores bar on the
// college side is the school's games (schoolGames, LeagueTopBar.tsx).
export const sideBarSid = () => {
	if (
		!g.get("collegeLevel") ||
		__SPORT !== "basketball" ||
		g.get("spectator")
	) {
		return undefined;
	}
	const sid = g.get("userSid");
	return sid !== undefined && g.get("schoolInfoCache")[sid] ? sid : undefined;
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
	const sid = collegeOnlySid();
	if (sid === undefined) {
		if (sideBarSid() !== undefined) {
			await refreshSideBarGames();
		}
		return;
	}
	await toUI("updateLocal", [{ games: await schoolBarGames(sid) }]);
};
