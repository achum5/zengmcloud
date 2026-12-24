import { getLiveGate } from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { unplayed } from "../../util/liveSpoilers.ts";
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
	efficiencyAtHand,
	predictCollegeGame,
} from "./efficiency.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import { toUI } from "../../util/toUI.ts";
import { getSchoolGames, getSchools } from "./read.ts";
import { collegeTourneyGames } from "./tourneyGames.ts";
import type { CollegeTourneyGame } from "../../../common/collegeTourneyNames.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";
import {
	collegeWatchOnly,
	collegeWatchScope,
	type WatchScope,
} from "./watchScope.ts";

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

// A game's line from the efficiency ratings, from the home side (positive =
// home favored), to the half point, as the Schedule page's: a game still
// being played live isn't in them yet, so its own stays what it was. (None
// while the season's games are still to be read: see linesLater.)
const lineOf = async (homeTid: number, awayTid: number, neutral?: boolean) => {
	if (!(await efficiencyAtHand())) {
		return;
	}
	const p = predictCollegeGame(
		await collegeEfficiency(g.get("season"), Infinity, await getLiveShown()),
		homeTid,
		awayTid,
		!!neutral,
	);
	return p ? collegeLineOf(p).spread : undefined;
};

// The school's next game, or undefined once its season is over.
export const schoolNextBarGame = async (
	sid: number,
	branding?: Awaited<ReturnType<typeof brandingOf>>,
	tourneys?: Map<number, CollegeTourneyGame>,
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
	const ranks = schoolRanksNow(await getLiveShown());
	// (On a league with dates: its night's date, for the calendar bar.)
	const season = g.get("season");
	// A tournament game's seeds, in the ranks' place.
	const seeds = (tourneys ?? (await collegeTourneyGames(season))).get(
		next.gid,
	)?.seeds;
	const team = (sid2: number) => ({
		tid: schoolTid(sid2),
		rank: ranks.get(sid2),
		...withSeed(seeds, schoolTid(sid2)),
		branding: brand(sid2),
	});
	const spread = await lineOf(next.homeTid, next.awayTid, next.neutralSite);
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

// A side's seed in a tournament game, if it has one.
const withSeed = (seeds: Record<number, number> | undefined, tid: number) =>
	seeds?.[tid] !== undefined ? { seed: seeds[tid] } : {};

// A played game as the bar shows it - one still being played live as not
// played yet, as on the pros' bar (liveSpoilers.ts).
const barGameOf = async (
	game: Awaited<ReturnType<typeof getSchoolGames>>[number],
	brand: Awaited<ReturnType<typeof brandingOf>>,
	tourneys: Map<number, CollegeTourneyGame>,
	hidden: ReadonlySet<number>,
): Promise<BarGame> => {
	const seeds = tourneys.get(game.gid)?.seeds;
	const barGame: BarGame = {
		date: (game as { date?: string }).date,
		gid: game.gid,
		numPeriods: NUM_PERIODS,
		overtimes: game.overtimes,
		teams: [
			{
				tid: game.teams[0].tid,
				pts: game.teams[0].pts,
				rank: gameRank(game, 0),
				...withSeed(seeds, game.teams[0].tid),
				branding: brand(sidOfTid(game.teams[0].tid)),
			},
			{
				tid: game.teams[1].tid,
				pts: game.teams[1].pts,
				rank: gameRank(game, 1),
				...withSeed(seeds, game.teams[1].tid),
				branding: brand(sidOfTid(game.teams[1].tid)),
			},
		],
	};
	if (!hidden.has(game.gid)) {
		return barGame;
	}
	const [home, away] = game.teams;
	return {
		...unplayed(barGame),
		spread: await lineOf(home.tid, away.tid, game.neutralSite),
	};
};

// WATCH LIST ONLY (watchScope.ts): the flagged players' schools' games in
// one bar, oldest first - each school's results this season, then their
// next night's games - each marked with its flagged school (the shown
// school's, if both are), whose win or loss it shows.
export const watchBarGames = async (scope: WatchScope): Promise<BarGame[]> => {
	const brand = await brandingOf();
	const season = g.get("season");
	const tourneys = await collegeTourneyGames(season);
	const { hidden } = await getLiveGate();
	const shownTid =
		shownSchoolSid() === undefined ? undefined : schoolTid(shownSchoolSid()!);
	const barTidOf = (tids: number[]) =>
		tids.find((tid) => tid === shownTid && scope.tids.has(tid)) ??
		tids.find((tid) => scope.tids.has(tid));
	const played = new Map<number, { day: number; game: BarGame }>();
	const next: { day: number; game: BarGame }[] = [];
	for (const tid of scope.tids) {
		const sid = sidOfTid(tid);
		for (const game of await getSchoolGames(sid, season)) {
			if (!played.has(game.gid)) {
				played.set(game.gid, {
					day: game.day,
					game: {
						...(await barGameOf(game, brand, tourneys, hidden)),
						barTid: barTidOf(game.teams.map((t) => t.tid)),
					},
				});
			}
		}
		const upcoming = await schoolNextBarGame(sid, brand, tourneys);
		if (upcoming && !next.some((row) => row.game.gid === upcoming.gid)) {
			const day = (await idb.cache.collegeSchedule()).find(
				(game) => game.gid === upcoming.gid,
			)?.day;
			if (day !== undefined) {
				next.push({
					day,
					game: {
						...upcoming,
						barTid: barTidOf(upcoming.teams.map((t) => t.tid)),
					},
				});
			}
		}
	}
	// (Their next night: the first of the next games'.)
	const nextDay = Math.min(...next.map((row) => row.day));
	const byDay = (
		a: { day: number; game: BarGame },
		b: { day: number; game: BarGame },
	) => a.day - b.day || a.game.gid - b.game.gid;
	return [
		...[...played.values()].sort(byDay),
		...next.filter((row) => row.day === nextDay).sort(byDay),
	].map((row) => row.game);
};

// Its results this season, oldest first, then its next game.
export const schoolBarGames = async (sid: number): Promise<BarGame[]> => {
	const brand = await brandingOf();
	const season = g.get("season");
	const tourneys = await collegeTourneyGames(season);
	const { hidden } = await getLiveGate();
	const games: BarGame[] = [];
	for (const game of await getSchoolGames(sid, season)) {
		games.push(await barGameOf(game, brand, tourneys, hidden));
	}
	const next = await schoolNextBarGame(sid, brand, tourneys);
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
	const scope =
		__SPORT === "basketball" ? await collegeWatchScope() : undefined;
	const schoolGames = scope
		? await watchBarGames(scope)
		: sid === undefined
			? []
			: await schoolBarGames(sid);
	await toUI("updateLocal", [{ schoolGames }]);
	if (schoolGames.length > 0 && !(await efficiencyAtHand())) {
		void linesLater();
	}
};

// The bar's lines, once the season's games have been read: a league just
// opened has them all to read, which opening it doesn't wait for.
let linesComing: number | undefined;
const linesLater = async () => {
	const lid = g.get("lid");
	const season = g.get("season");
	if (linesComing === lid) {
		return;
	}
	linesComing = lid;
	try {
		await collegeEfficiency(season);
		if (
			g.get("lid") === lid &&
			g.get("season") === season &&
			!inCollegeHistory() &&
			(await efficiencyAtHand())
		) {
			await refreshSideBarGames();
		}
	} catch (error) {
		// (The league closed meanwhile, most likely.)
		console.log("Scores bar lines failed", error);
	} finally {
		if (linesComing === lid) {
			linesComing = undefined;
		}
	}
};

// After a night of college games (or the schedule being made): the bar as
// it stands.
export const refreshSchoolBar = async () => {
	// (Not from College History's seasons: history.ts.)
	if (
		(sideBarSid() !== undefined || collegeWatchOnly()) &&
		!inCollegeHistory()
	) {
		await refreshSideBarGames();
	}
};
