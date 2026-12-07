import { schoolRanksNow } from "./ranks.ts";
import { shownSchoolSid } from "./shownSchool.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import { TICKER_LIMITS, type TickerItem } from "../../../common/ticker.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import {
	getCollegeGamesOnDay,
	getSchools,
	lastCollegeGameDay,
} from "./read.ts";
import { collegeTourneyGames } from "./tourneyGames.ts";
import type { CollegeTourneyGame } from "../../../common/collegeTourneyNames.ts";

// The bottom ticker on the college side of the Pro/College switch: the
// college level's, as the pro side's is the pro league's - the last night's
// scores and best lines, the next night's games, the news.

// A league running its college level has a college ticker, shown on the
// college side of the Pro/College switch (schoolTickerItems,
// LeagueTicker.tsx), as its scores bar is the school's there (topBar.ts).
// A college-only league is the same: its pro side keeps the pro ticker.
export const collegeSideTickerOn = () =>
	__SPORT === "basketball" &&
	!!g.get("collegeLevel") &&
	g.get("schoolInfoCache").length > 0;

// Each school's logo, color and rank, by its tid.
export const collegeTickerMarks = async () => {
	if (!collegeSideTickerOn()) {
		return undefined;
	}
	const ranks = schoolRanksNow();
	const marks = new Map<
		number,
		{ logo?: string; color: string; rank?: number }
	>();
	for (const s of (await getSchools()).values()) {
		marks.set(schoolTid(s.sid), {
			logo: s.imgURLSmall ?? schoolLogo(s),
			color: s.colors[0] ?? "#000000",
			rank: ranks.get(s.sid),
		});
	}
	return marks;
};

// A night's games as a college scoreboard runs them: the coach's school's,
// then the ranked schools' (the best ranked first), then the rest in order.
export const orderCollegeGames = (
	userSid: number | undefined,
	ranks: Map<number, number>,
) => {
	const key = (sids: [number, number]) => {
		if (userSid !== undefined && sids.includes(userSid)) {
			return 0;
		}
		const best = Math.min(...sids.map((sid) => ranks.get(sid) ?? Infinity));
		return best === Infinity ? 100 : best;
	};
	return <T>(games: T[], sidsOf: (game: T) => [number, number]) =>
		games
			.map((game, i) => ({ game, i, key: key(sidsOf(game)) }))
			.sort((a, b) => a.key - b.key || a.i - b.i)
			.map(({ game }) => game);
};

// (The college side's, its user's school first if he coaches one.)
export const collegeTickerGames = async () => {
	if (!collegeSideTickerOn()) {
		return undefined;
	}
	const userSid = shownSchoolSid();
	const season = g.get("season");
	const ranks = schoolRanksNow();
	const order = orderCollegeGames(userSid, ranks);

	const lastDay = await lastCollegeGameDay(season);
	const played =
		lastDay === undefined
			? []
			: order(await getCollegeGamesOnDay(season, lastDay), (game) => [
					sidOfTid(game.teams[0].tid),
					sidOfTid(game.teams[1].tid),
				]);

	// The next night's games.
	const schedule = await idb.cache.collegeSchedule();
	let nextDay = Infinity;
	for (const game of schedule) {
		nextDay = Math.min(nextDay, game.day);
	}
	const marks = (await collegeTickerMarks()) ?? new Map();
	const abbrevs = g.get("schoolInfoCache");
	const tourneys = await collegeTourneyGames(season);
	const team = (sid: number, gid: number) => {
		const tid = schoolTid(sid);
		const mark = marks.get(tid);
		return {
			tid,
			abbrev: abbrevs[sid]?.abbrev ?? "???",
			logo: mark?.logo,
			color: mark?.color,
			// (A tournament game: its seed, in its rank's place.)
			rank: tourneys.get(gid)?.seeds?.[tid] ?? mark?.rank,
		};
	};
	const upcoming: TickerItem[] = order(
		schedule.filter((game) => game.day === nextDay),
		(game) => [sidOfTid(game.homeTid), sidOfTid(game.awayTid)],
	)
		.slice(0, TICKER_LIMITS.upcoming)
		.map((game) => ({
			type: "upcoming" as const,
			key: `up-${game.gid}`,
			away: team(sidOfTid(game.awayTid), game.gid),
			home: team(sidOfTid(game.homeTid), game.gid),
			college: true as const,
		}));

	return {
		// (The stream keeps the first TICKER_LIMITS.score; every game's lines
		// count for the night's best.)
		played,
		upcoming,
		tourneys,
	};
};

// The last night's scores with each tournament game's seeds in the ranks'
// place.
export const seedScoreItems = (
	items: TickerItem[],
	tourneys: Map<number, CollegeTourneyGame>,
): TickerItem[] =>
	items.map((item) => {
		const seeds =
			item.type === "score" ? tourneys.get(item.gid)?.seeds : undefined;
		if (item.type !== "score" || !seeds) {
			return item;
		}
		const seeded = (t: typeof item.away) =>
			seeds[t.tid] !== undefined ? { ...t, rank: seeds[t.tid] } : t;
		return { ...item, away: seeded(item.away), home: seeded(item.home) };
	});
