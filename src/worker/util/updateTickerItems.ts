import { allStarSides } from "./allStarSides.ts";
import { getLiveShown } from "./liveGameShown.ts";
import { idb } from "../db/index.ts";
import {
	COLLEGE_GID_MIN,
	isCollegeEvent,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { env } from "./env.ts";
import g from "./g.ts";
import { toUI } from "./toUI.ts";
import { formatEventText } from "./formatEventText.ts";
import { isTickerNews } from "./tickerNews.ts";
import { types } from "../../common/transactionInfo.ts";
import { formatAmerican } from "../../common/sportsbook.ts";
import { PHASE } from "../../common/constants.ts";
import { ALL_STAR_GAME_TIDS } from "../../common/specialGames.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	TICKER_LIMITS,
	type TickerItem,
	type TickerRaceEntry,
} from "../../common/ticker.ts";
import { getUpcoming } from "../views/schedule.ts";
import getAwardRaceOdds from "../core/season/getAwardRaceOdds.ts";
import type { EventBBGM, Game } from "../../common/types.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	orderCollegeGames,
	schoolRanksNow,
} from "../core/collegeLevel/ranks.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import {
	getCollegeGamesOnDay,
	getSchoolGames,
	lastCollegeGameDay,
} from "../core/collegeLevel/read.ts";
import { collegeTourneyGames } from "../core/collegeLevel/tourneyGames.ts";
import {
	collegeWatchScope,
	inWatchScope,
	watchScopeKey,
	type WatchScope,
} from "../core/collegeLevel/watchScope.ts";
import {
	eventGivesAwayLiveGame,
	getLiveGate,
	liveEventCutoffs,
	type LiveGate,
} from "./liveGameGate.ts";

// Everything the bottom ticker shows, built league-wide: for each league the
// save has - the pros', and a league running its college level, the college
// level's, for its side of the Pro/College switch (schoolTickerItems,
// LeagueTicker.tsx). One builder; only where a league's games, slate and
// news come from differs.
//
// Five feeds, and they are not equally cheap. Scores, performances and news
// come from bounded reads that can run after every simulated day. The award
// races and the point spreads load and score every player in the league, so
// they are memoized on a short timer - without that, simming to the playoffs
// would recompute the entire award model eighty times over.

const abbrevOf = (tid: number): string =>
	(isSchoolTid(tid)
		? g.get("schoolInfoCache")[sidOfTid(tid)]?.abbrev
		: g.get("teamInfoCache")[tid]?.abbrev) ??
	markByTid.get(tid)?.abbrev ??
	"???";

// Franchise marks are not in teamInfoCache, so they are read once per refresh
// and passed down. Cheap - the teams store is small and already in the cache.
// The logo is what gets drawn beside the abbreviation; the colour is the flash
// a team with no logo falls back to.
// (`abbrev`: of an All-Star side, in none of the caches.)
type Mark = { abbrev?: string; logo?: string; color: string; rank?: number };
let markByTid = new Map<number, Mark>();

// A league running its college level has a college side, with its own ticker.
const collegeSideOn = () =>
	__SPORT === "basketball" &&
	!!g.get("collegeLevel") &&
	g.get("schoolInfoCache").length > 0;

const loadTeamMarks = async () => {
	try {
		const teams = await idb.cache.teams.getAll();
		markByTid = new Map<number, Mark>(
			teams.map((t) => [
				t.tid,
				{
					logo: t.imgURLSmall ?? t.imgURL,
					color: t.colors?.[0] ?? "#000000",
				},
			]),
		);
		const allStars = await idb.cache.allStars.get(g.get("season"));
		if (allStars) {
			for (const [i, side] of allStarSides(allStars).entries()) {
				markByTid.set(ALL_STAR_GAME_TIDS[i]!, {
					abbrev: side.abbrev,
					logo: side.imgURL,
					color: side.colors[0],
				});
			}
		}
		// (And the schools', with their Top 25 rank.)
		if (collegeSideOn()) {
			const ranks = schoolRanksNow(await getLiveShown());
			for (const s of await idb.cache.schools.getAll()) {
				markByTid.set(schoolTid(s.sid), {
					logo: s.imgURLSmall ?? schoolLogo(s),
					color: s.colors[0] ?? "#000000",
					rank: ranks.get(s.sid),
				});
			}
		}
	} catch {
		markByTid = new Map();
	}
};

// (`rank`: in the rank's place - a tournament game's seed.)
const teamRef = (tid: number, pts?: number, rank?: number) => ({
	tid,
	abbrev: abbrevOf(tid),
	pts,
	logo: markByTid.get(tid)?.logo,
	color: markByTid.get(tid)?.color,
	rank: rank ?? markByTid.get(tid)?.rank,
});

// A college tournament game's seeds (the college level's, by gid and tid).
type Seeds = Map<number, Record<number, number> | undefined>;

// ---------------------------------------------------------------- most recent
// The last night a flagged player's school played.
const lastWatchedNight = async (season: number, watch: WatchScope) => {
	let last: number | undefined;
	for (const tid of watch.tids) {
		const day = (await getSchoolGames(sidOfTid(tid), season)).at(-1)?.day;
		if (day !== undefined && (last === undefined || day > last)) {
			last = day;
		}
	}
	return last;
};

// The last day that actually has games, league-wide, without reading a season.
//
// `gid` is an autoincrement, so walking it backwards is newest-first: take the
// day off the newest completed game and then keep collecting while the day
// matches. Games simmed this session are still in the cache, so they come off
// the top first.
const recentGames = async (
	college: boolean,
	watch?: WatchScope,
): Promise<Game[]> => {
	// The college level's last night (its games by the "season, day" index),
	// as a college scoreboard runs them: the shown school's game, then the
	// ranked schools'. Every game, so the night's best lines are its best.
	// (Watch List only: the flagged players' schools' last night.)
	if (college) {
		const season = g.get("season");
		const nightOf = async (day: number | undefined) =>
			day === undefined
				? []
				: (
						(await getCollegeGamesOnDay(season, day)) as unknown as Game[]
					).filter((game) => inWatchScope(watch, game.teams));
		let games = await nightOf(await lastCollegeGameDay(season));
		if (watch && games.length === 0 && watch.tids.size > 0) {
			games = await nightOf(await lastWatchedNight(season, watch));
		}
		const ranks = schoolRanksNow(await getLiveShown());
		return orderCollegeGames(shownSchoolSid(), ranks)(games, (game) => [
			sidOfTid(game.teams[0].tid),
			sidOfTid(game.teams[1].tid),
		]);
	}

	const collected: Game[] = [];
	const seen = new Set<number>();
	let day: number | undefined;
	let scanned = 0;

	const consider = (game: Game): boolean => {
		if (game.season !== g.get("season") || seen.has(game.gid)) {
			return true;
		}
		if (day === undefined) {
			day = game.day;
		} else if (game.day !== day) {
			// Walked off the end of the day.
			return false;
		}
		seen.add(game.gid);
		collected.push(game);
		return collected.length < 40;
	};

	// (Pro games: the cache keeps college games apart.)
	const cached = (await idb.cache.games.getAll()) as Game[];
	for (const game of [...cached].sort((a, b) => b.gid - a.gid)) {
		if (!consider(game)) {
			return collected;
		}
	}

	// (Pro gids: college games are numbered after every pro one.)
	let cursor = await idb.league
		.transaction("games")
		.store.openCursor(IDBKeyRange.upperBound(COLLEGE_GID_MIN, true), "prev");
	while (cursor && scanned < 120) {
		scanned += 1;
		if (!consider(cursor.value as Game)) {
			break;
		}
		cursor = await cursor.continue();
	}

	return collected;
};

export const scoreItems = (games: Game[], seeds?: Seeds): TickerItem[] =>
	games.map((game) => {
		// A game record's teams are [home, away].
		const [home, away] = game.teams;
		const allStar = home.tid === -1 && away.tid === -2;
		const seed = seeds?.get(game.gid);
		return {
			type: "score" as const,
			key: `score-${game.gid}`,
			gid: game.gid,
			season: game.season,
			boxScoreTeam: allStar ? "special" : `${abbrevOf(home.tid)}_${home.tid}`,
			away: teamRef(away.tid, away.pts, seed?.[away.tid]),
			home: teamRef(home.tid, home.pts, seed?.[home.tid]),
			overtimes: game.overtimes > 0 ? game.overtimes : undefined,
		};
	});

// ---------------------------------------------------------- day's performances
// The stat lines worth stopping the scroll for, ranked by a rough game score so
// a 40-point night and a triple-double both qualify.
//
// GROUPED BY GAME, and returned that way. The ticker turns each game's lines
// into a block with the score held in the left pane beside them, so what is
// wanted is the best few lines from each of the best few games - not a flat top
// six, which in practice came from six different games and left every one of
// them without its context.
const LINES_PER_GAME = 5;
const GAMES_WITH_LINES = 6;

// (`pids`: Watch List only - just theirs, every line of theirs.)
export const performanceItems = (
	games: Game[],
	pids?: Set<number>,
): TickerItem[] => {
	type Row = { score: number; gid: number; item: TickerItem };
	const rows: Row[] = [];

	for (const game of games) {
		const [home, away] = game.teams;
		const allStar = home.tid === -1 && away.tid === -2;
		for (const team of game.teams) {
			for (const p of team.players ?? []) {
				if (pids && !pids.has(p.pid)) {
					continue;
				}
				const side = abbrevOf(team.tid);
				const line = bySport({
					basketball: () => {
						const pts = p.pts ?? 0;
						const trb = (p.orb ?? 0) + (p.drb ?? 0);
						const ast = p.ast ?? 0;
						const parts = [`${pts} PTS`];
						if (trb >= 8) {
							parts.push(`${trb} REB`);
						}
						if (ast >= 8) {
							parts.push(`${ast} AST`);
						}
						if ((p.blk ?? 0) >= 4) {
							parts.push(`${p.blk} BLK`);
						}
						if ((p.stl ?? 0) >= 4) {
							parts.push(`${p.stl} STL`);
						}
						return {
							score:
								pts + 1.4 * trb + 1.6 * ast + 2 * ((p.blk ?? 0) + (p.stl ?? 0)),
							text: parts.join(", "),
						};
					},
					default: () => {
						const keyStats = p.keyStats ?? p.keyStatsShort;
						return keyStats
							? { score: p.pts ?? p.gp ?? 0, text: String(keyStats) }
							: undefined;
					},
				})();

				// A quiet night is not news. In basketball the bar is a real one; in
				// the other sports there is no comparable single number, so anyone
				// with a key-stats line is a candidate and the cap does the filtering.
				if (
					!line ||
					(__SPORT === "basketball" &&
						line.score < 34 &&
						!(pids && (p.min ?? 0) > 0))
				) {
					continue;
				}

				rows.push({
					score: line.score,
					gid: game.gid,
					item: {
						type: "performance",
						key: `perf-${game.gid}-${p.pid}`,
						gid: game.gid,
						season: game.season,
						boxScoreTeam: allStar
							? "special"
							: `${abbrevOf(home.tid)}_${home.tid}`,
						pid: p.pid,
						team: side,
						name: p.name,
						stat: line.text,
						game: `${abbrevOf(away.tid)} ${away.pts}-${home.pts} ${abbrevOf(home.tid)}`,
					},
				});
			}
		}
	}

	rows.sort((a, b) => b.score - a.score);

	// Best lines first, so each game keeps its best and the games rank by their
	// single best line. Emitted game by game, contiguously, because that grouping
	// is what the segment builder reads.
	const byGame = new Map<number, TickerItem[]>();
	for (const row of rows) {
		const lines = byGame.get(row.gid);
		if (lines) {
			if (lines.length < LINES_PER_GAME) {
				lines.push(row.item);
			}
		} else if (byGame.size < GAMES_WITH_LINES) {
			byGame.set(row.gid, [row.item]);
		}
	}

	return [...byGame.values()].flat().slice(0, TICKER_LIMITS.performance);
};

// Enough of the field to be a race rather than a name. Three left an award
// block occupying about a third of the bar with nothing beside it.
const RACE_CANDIDATES = 5;

// Two numbers from whatever the award is actually judged on - points and
// rebounds for MVP, rebounds and blocks for DPOY - so the odds have something to
// argue with. The keys come from the award itself, so this needs no per-sport
// list of its own.
const STAT_LABELS: Record<string, string> = {
	pts: "PTS",
	trb: "REB",
	ast: "AST",
	blk: "BLK",
	stl: "STL",
	per: "PER",
	ws: "WS",
	dws: "DWS",
};

const raceStatLine = (p: any, statKeys: unknown): string | undefined => {
	if (!Array.isArray(statKeys) || statKeys.length === 0) {
		return undefined;
	}
	const season = g.get("season");
	const row = Array.isArray(p?.stats)
		? p.stats.find((s: any) => s?.season === season && !s?.playoffs)
		: p?.stats;
	if (!row) {
		return undefined;
	}
	const parts: string[] = [];
	for (const key of statKeys.slice(0, 2)) {
		const value = row[key as string];
		if (typeof value === "number" && Number.isFinite(value)) {
			// One decimal, the way every per-game number in the game is shown.
			// helpers.roundStat lives in the UI and the worker cannot reach it;
			// reaching for it anyway threw, and because the whole award section sits
			// inside one try/catch that silently removed every award block from the
			// ticker. Nothing but a browser looking at the bar would have caught it.
			parts.push(
				`${value.toFixed(1)} ${
					STAT_LABELS[key as string] ?? String(key).toUpperCase()
				}`,
			);
		}
	}
	return parts.length > 0 ? parts.join(", ") : undefined;
};

// A ticker says MVP, not Most Valuable Player - the full names are longer than
// the entry they label. Anything not listed keeps its name.
const SHORT_AWARD: Record<string, string> = {
	"Most Valuable Player": "MVP",
	"Defensive Player of the Year": "DPOY",
	"Offensive Player of the Year": "OPOY",
	"Defensive Forward of the Year": "DFOY",
	"Rookie of the Year": "ROY",
	"Defensive Rookie of the Year": "DROY",
	"Offensive Rookie of the Year": "OROY",
	"Sixth Man of the Year": "6MOY",
	"Most Improved Player": "MIP",
	"Goalie of the Year": "GOTY",
	"Protector of the Year": "POTY",
};

// ------------------------------------------------------------------ the news
// (Which news: tickerNews.ts.)
const MAX_NEWS_SCANNED = 400;

// The block is already headed INJURIES, so every line saying "was injured!"
// again is nine repetitions of a word the pane just used, and an exclamation
// mark nine times over. Left alone if the phrasing is not the one expected.
export const tightenNews = (text: string, type: string): string => {
	if (type !== "injury") {
		return text;
	}
	return text
		.replace(" was injured! (", " - ")
		.replace(/\)$/, "")
		.replace(" has recovered from his injury.", " is back");
};

// (`college`: a college-only league's, which are the college level's moves
// and nothing else.)
const newsItems = async (
	gate: LiveGate,
	college = false,
	// Watch List only: news of the flagged players.
	watch?: WatchScope,
): Promise<TickerItem[]> => {
	// (Nor what its tip-off worked out: a clinch, the season's end.)
	const cutoffs = await liveEventCutoffs(gate);
	const qualifies = (event: EventBBGM) =>
		isTickerNews(event) &&
		// (Nor the college level's moves.)
		isCollegeEvent(event) === college &&
		(!watch || (event.pids ?? []).some((pid) => watch.pids.has(pid))) &&
		// (A story about a game still playing out live gives it away.)
		!eventGivesAwayLiveGame(event, gate, cutoffs);

	const picked: EventBBGM[] = [];
	const seen = new Set<number>();

	const cached = await idb.cache.events.getAll();
	for (const event of [...cached].reverse()) {
		if (qualifies(event) && !seen.has(event.eid)) {
			seen.add(event.eid);
			picked.push(event);
		}
		if (picked.length >= TICKER_LIMITS.news) {
			break;
		}
	}

	if (picked.length < TICKER_LIMITS.news) {
		let scanned = 0;
		let cursor = await idb.league
			.transaction("events")
			.store.openCursor(null, "prev");
		while (
			cursor &&
			picked.length < TICKER_LIMITS.news &&
			scanned < MAX_NEWS_SCANNED
		) {
			scanned += 1;
			const event = cursor.value as EventBBGM;
			if (qualifies(event) && !seen.has(event.eid)) {
				seen.add(event.eid);
				picked.push(event);
			}
			cursor = await cursor.continue();
		}
	}

	return Promise.all(
		picked.map(async (event) => ({
			type: "news" as const,
			key: `news-${event.eid}`,
			eid: event.eid,
			text: tightenNews(await formatEventText(event), event.type),
			category: types[event.type]?.category,
		})),
	);
};

// ------------------------------------------------- the expensive half, memoized
//
// Both of these walk every player in the league. Recomputing them per simulated
// day would dominate a long sim, and neither moves fast enough to need it.
//
// The key matters as much as the timer. Both sections are gated on the phase, so
// a result computed in the preseason is an empty list - and if that empty list
// were allowed to answer for the league that just tipped off, the ticker would
// carry no slate and no award race for the first minute of every season. Phase
// and season are therefore part of the identity, not just the age.
const MEMO_MS = 60_000;
const memos = new Map<
	string,
	{ at: number; key: string; items: TickerItem[] }
>();

// The next games up: the pros' (getUpcoming, with the point spread every
// other page shows for them - same helper, so the ticker cannot quote a
// different number), or the college level's next night, as its scoreboard
// runs them.
const upcomingGames = async (
	college: boolean,
	dayCutoff: number | undefined,
	watch?: WatchScope,
): Promise<
	{ gid: number; homeTid: number; awayTid: number; spread?: number }[]
> => {
	if (college) {
		// (Watch List only: their schools' next night.)
		const schedule = (await idb.cache.collegeSchedule()).filter((game) =>
			inWatchScope(watch, [{ tid: game.homeTid }, { tid: game.awayTid }]),
		);
		let nextDay = Infinity;
		for (const game of schedule) {
			nextDay = Math.min(nextDay, game.day);
		}
		return orderCollegeGames(
			shownSchoolSid(),
			schoolRanksNow(await getLiveShown()),
		)(
			schedule.filter((game) => game.day === nextDay),
			(game) => [sidOfTid(game.homeTid), sidOfTid(game.awayTid)],
		);
	}
	return (await getUpcoming({}))
		.filter((game) => dayCutoff === undefined || game.day <= dayCutoff)
		.map((game) => ({
			gid: game.gid,
			homeTid: game.teams[0].tid,
			awayTid: game.teams[1].tid,
			spread: game.spread,
		}));
};

const upcomingAndRaces = async (
	fresh: boolean,
	college: boolean,
	seeds?: Seeds,
	watch?: WatchScope,
): Promise<TickerItem[]> => {
	const now = Date.now();
	// (In the playoffs, not the next day's games while a game of today's is
	// still being played live; nor, while its tip-off moved the phase on, the
	// phase it moved to - see liveGameGate.ts.)
	const gate = await getLiveGate();
	const phase = gate.phase ?? g.get("phase");
	const dayCutoff = gate.dayCutoff;
	const key = `${g.get("lid")}|${g.get("season")}|${phase}|${dayCutoff}|${watchScopeKey(watch)}`;
	const level = college ? "college" : "pro";
	const memo = memos.get(level);
	if (!fresh && memo && memo.key === key && now - memo.at < MEMO_MS) {
		return memo.items;
	}

	const items: TickerItem[] = [];

	// The next games up. The playoffs count: that is when the slate matters
	// most.
	if (phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
		try {
			const upcoming = await upcomingGames(college, dayCutoff, watch);
			for (const game of upcoming.slice(0, TICKER_LIMITS.upcoming)) {
				const home = { tid: game.homeTid };
				const away = { tid: game.awayTid };
				if (home.tid < 0 || away.tid < 0) {
					continue;
				}
				// The spread goes to whoever is laying it, so the renderer can print
				// it beside that team instead of naming them twice. A positive
				// spread favours the home side.
				let awayLine: string | undefined;
				let homeLine: string | undefined;
				let line: string | undefined;
				if (game.spread !== undefined && game.spread !== 0) {
					const text = String(-Math.abs(game.spread));
					if (game.spread > 0) {
						homeLine = text;
					} else {
						awayLine = text;
					}
				} else if (game.spread === 0) {
					line = "PK";
				}
				const seed = seeds?.get(game.gid);
				items.push({
					type: "upcoming",
					key: `up-${game.gid}`,
					away: teamRef(away.tid, undefined, seed?.[away.tid]),
					home: teamRef(home.tid, undefined, seed?.[home.tid]),
					awayLine,
					homeLine,
					line,
					// (Its link is the college Daily Schedule.)
					...(college ? { college: true as const } : {}),
				});
			}
		} catch (error) {
			console.error("Ticker: upcoming games failed", error);
		}
	}

	// Where the award races stand, from the same model the Award Races page and
	// the sportsbook read. (The pros': the college level's awards aren't
	// BBGM's award model yet.)
	if (!college && phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
		try {
			const races = await getAwardRaceOdds(
				g.get("season"),
				// (A game still being played live isn't in the race yet.)
				await getLiveShown(),
			);
			for (const race of races.slice(0, TICKER_LIMITS.race)) {
				const top = (race.players ?? []).slice(0, RACE_CANDIDATES);
				if (top.length === 0) {
					continue;
				}
				items.push({
					type: "race",
					key: `race-${race.name}`,
					// "Most Valuable Player" is too long to scroll past; the short form
					// is what a ticker would say.
					label: SHORT_AWARD[race.name] ?? race.name,
					// Annotated on the way out. getAwardRaceOdds hands back `any`, so a
					// missing field here is not a compile error - it is a name in the
					// ticker that quietly stops being a link.
					entries: top.map((p: any): TickerRaceEntry => ({
						pid: p.pid,
						name: p.name,
						abbrev: typeof p.abbrev === "string" ? p.abbrev : undefined,
						stat: raceStatLine(p, race.stats),
						odds:
							typeof p.odds === "number" ? formatAmerican(p.odds) : undefined,
					})),
				});
			}
		} catch (error) {
			console.error("Ticker: award races failed", error);
		}
	}

	memos.set(level, { at: now, key, items });
	return items;
};

// `fresh` skips the memo. The sim passes it once, at the end of a run: during
// the run the memo is doing its job, but the moment the user is looking at the
// result they should see the slate and the odds as they now stand, not as they
// stood when the sim started.
// A league's ticker: the last day's scores and best lines, its news, the next
// games up and the award races. (`college`: the college level's, its
// tournament games' seeds in the ranks' place.)
export const tickerItemsFor = async (
	college: boolean,
	{ fresh = false } = {},
): Promise<TickerItem[]> => {
	// (Nothing from a game still playing out live - see liveSpoilers.ts.)
	const gate = await getLiveGate();
	// Watch List only (collegeLevel/watchScope.ts): the flagged players'
	// games, lines and news, as if they were all there is in college.
	const watch = college ? await collegeWatchScope() : undefined;
	const games = (await recentGames(college, watch)).filter(
		(game) => !gate.hidden.has(game.gid),
	);
	const seeds: Seeds | undefined = college
		? new Map(
				[...(await collegeTourneyGames(g.get("season")))].map(([gid, game]) => [
					gid,
					game.seeds,
				]),
			)
		: undefined;
	return [
		...scoreItems(games, seeds),
		...performanceItems(games, watch?.pids),
		...(await newsItems(gate, college, watch)),
		...(await upcomingAndRaces(fresh, college, seeds, watch)),
	];
};

export const updateTickerItems = async ({ fresh = false } = {}) => {
	if (env.onServer) {
		return;
	}
	let items: TickerItem[] = [];
	let schoolItems: TickerItem[] = [];

	try {
		await loadTeamMarks();
		items = await tickerItemsFor(false, { fresh });
		// A league running its college level: the college side's, the pros'
		// staying on the pro side.
		if (collegeSideOn()) {
			schoolItems = await tickerItemsFor(true, { fresh });
		}
	} catch (error) {
		// A ticker is decoration. It must never be the reason a sim or a league
		// load fails, so a bad read leaves it as it was.
		console.error("Failed to build ticker items", error);
		return;
	}

	await toUI("updateLocal", [
		{ tickerItems: items, schoolTickerItems: schoolItems },
	]);
};

// A new league, or one being closed, must not inherit the last one's ticker.
export const clearTickerMemo = () => {
	memos.clear();
};
