import { pollWeekRanks } from "../../../common/collegeTypes.ts";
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
import { collegeOnlySid } from "./topBar.ts";

// The bottom ticker in a college-only league (New League's college page with
// no pro team): the college level's, as a pro league's is the pro league's -
// the last night's scores and best lines, the next night's games, the news.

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

// A pro league running its college level has a college ticker too, shown on
// the college side (schoolTickerItems, LeagueTicker.tsx), as its scores bar
// is the school's there (topBar.ts sideBarSid).
export const collegeSideTickerOn = () =>
	__SPORT === "basketball" &&
	!!g.get("collegeLevel") &&
	!g.get("spectator") &&
	g.get("schoolInfoCache").length > 0;

// Each school's logo, color and rank, by its tid.
export const collegeTickerMarks = async () => {
	if (collegeOnlySid() === undefined && !collegeSideTickerOn()) {
		return undefined;
	}
	const ranks = ranksNow();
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

// (`side`: the college side's of a pro league, its user's school first if he
// coaches one.)
export const collegeTickerGames = async ({ side = false } = {}) => {
	let userSid: number | undefined;
	if (side) {
		if (!collegeSideTickerOn()) {
			return undefined;
		}
		const sid = g.get("userSid");
		userSid =
			sid !== undefined && g.get("schoolInfoCache")[sid] ? sid : undefined;
	} else {
		userSid = collegeOnlySid();
		if (userSid === undefined) {
			return undefined;
		}
	}
	const season = g.get("season");
	const ranks = ranksNow();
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
	const team = (sid: number) => {
		const tid = schoolTid(sid);
		const mark = marks.get(tid);
		return {
			tid,
			abbrev: abbrevs[sid]?.abbrev ?? "???",
			logo: mark?.logo,
			color: mark?.color,
			rank: mark?.rank,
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
			away: team(sidOfTid(game.awayTid)),
			home: team(sidOfTid(game.homeTid)),
			college: true as const,
		}));

	return {
		// (The stream keeps the first TICKER_LIMITS.score; every game's lines
		// count for the night's best.)
		played,
		upcoming,
	};
};
