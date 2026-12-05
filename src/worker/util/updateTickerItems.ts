import { idb } from "../db/index.ts";
import {
	COLLEGE_GID_MIN,
	isCollegeEvent,
	isSchoolTid,
	sidOfTid,
} from "../../common/college.ts";
import g from "./g.ts";
import { toUI } from "./toUI.ts";
import { formatEventText } from "./formatEventText.ts";
import { types } from "../../common/transactionInfo.ts";
import { formatAmerican } from "../../common/sportsbook.ts";
import { PHASE } from "../../common/constants.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	TICKER_LIMITS,
	type TickerItem,
	type TickerRaceEntry,
} from "../../common/ticker.ts";
import { getUpcoming } from "../views/schedule.ts";
import getAwardRaceOdds from "../core/season/getAwardRaceOdds.ts";
import type { EventBBGM, Game } from "../../common/types.ts";
import {
	collegeTickerGames,
	collegeTickerMarks,
} from "../core/collegeLevel/ticker.ts";
import { collegeOnlySid } from "../core/collegeLevel/topBar.ts";
import {
	eventGivesAwayLiveGame,
	getLiveGate,
	liveEventCutoffs,
	type LiveGate,
} from "./liveGameGate.ts";

// Everything the bottom ticker shows, built league-wide.
//
// Five feeds, and they are not equally cheap. Scores, performances and news
// come from bounded reads that can run after every simulated day. The award
// races and the point spreads load and score every player in the league, so
// they are memoized on a short timer - without that, simming to the playoffs
// would recompute the entire award model eighty times over.

const abbrevOf = (tid: number): string =>
	(isSchoolTid(tid)
		? g.get("schoolInfoCache")[sidOfTid(tid)]?.abbrev
		: g.get("teamInfoCache")[tid]?.abbrev) ?? "???";

// Franchise marks are not in teamInfoCache, so they are read once per refresh
// and passed down. Cheap - the teams store is small and already in the cache.
// The logo is what gets drawn beside the abbreviation; the colour is the flash
// a team with no logo falls back to.
let markByTid = new Map<
	number,
	{ logo?: string; color: string; rank?: number }
>();

const loadTeamMarks = async () => {
	try {
		// (A college-only league's are its schools - collegeLevel/ticker.ts.)
		// (A pro league running its college level: both, the schools' for its
		// college side's ticker.)
		const schoolMarks = await collegeTickerMarks();
		if (schoolMarks && collegeOnlySid() !== undefined) {
			markByTid = schoolMarks;
			return;
		}
		const teams = await idb.cache.teams.getAll();
		markByTid = new Map<
			number,
			{ logo?: string; color: string; rank?: number }
		>([
			...teams.map(
				(t) =>
					[
						t.tid,
						{
							logo: t.imgURLSmall ?? t.imgURL,
							color: t.colors?.[0] ?? "#000000",
						},
					] as const,
			),
			...(schoolMarks ?? []),
		]);
	} catch {
		markByTid = new Map();
	}
};

const teamRef = (tid: number, pts?: number) => ({
	tid,
	abbrev: abbrevOf(tid),
	pts,
	logo: markByTid.get(tid)?.logo,
	color: markByTid.get(tid)?.color,
	rank: markByTid.get(tid)?.rank,
});

// ---------------------------------------------------------------- most recent
// The last day that actually has games, league-wide, without reading a season.
//
// `gid` is an autoincrement, so walking it backwards is newest-first: take the
// day off the newest completed game and then keep collecting while the day
// matches. Games simmed this session are still in the cache, so they come off
// the top first.
const recentGames = async (): Promise<Game[]> => {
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

export const scoreItems = (games: Game[]): TickerItem[] =>
	games.map((game) => {
		// A game record's teams are [home, away].
		const [home, away] = game.teams;
		const allStar = home.tid === -1 && away.tid === -2;
		return {
			type: "score" as const,
			key: `score-${game.gid}`,
			gid: game.gid,
			season: game.season,
			boxScoreTeam: allStar ? "special" : `${abbrevOf(home.tid)}_${home.tid}`,
			away: teamRef(away.tid, away.pts),
			home: teamRef(home.tid, home.pts),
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

export const performanceItems = (games: Game[]): TickerItem[] => {
	type Row = { score: number; gid: number; item: TickerItem };
	const rows: Row[] = [];

	for (const game of games) {
		const [home, away] = game.teams;
		const allStar = home.tid === -1 && away.tid === -2;
		for (const team of game.teams) {
			for (const p of team.players ?? []) {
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
				if (!line || (__SPORT === "basketball" && line.score < 34)) {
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
// tradingCard is your own card generator reporting back, not league news, and
// newLeague is a one-line greeting that would otherwise get a whole block of the
// ticker to itself for as long as the league is young.
const IGNORE_TYPES = new Set([
	"retiredList",
	"newTeam",
	"tradingCard",
	"newLeague",
]);
const MIN_NEWS_SCORE = 10;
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
): Promise<TickerItem[]> => {
	// (Nor what its tip-off worked out: a clinch, the season's end.)
	const cutoffs = await liveEventCutoffs(gate);
	const qualifies = (event: EventBBGM) =>
		!IGNORE_TYPES.has(event.type) &&
		// (Nor the college level's moves.)
		isCollegeEvent(event) === college &&
		event.score !== undefined &&
		event.score >= MIN_NEWS_SCORE &&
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
let memo: { at: number; key: string; items: TickerItem[] } | undefined;

const upcomingAndRaces = async (fresh: boolean): Promise<TickerItem[]> => {
	const now = Date.now();
	// (In the playoffs, not the next day's games while a game of today's is
	// still being played live; nor, while its tip-off moved the phase on, the
	// phase it moved to - see liveGameGate.ts.)
	const gate = await getLiveGate();
	const phase = gate.phase ?? g.get("phase");
	const dayCutoff = gate.dayCutoff;
	const key = `${g.get("lid")}|${g.get("season")}|${phase}|${dayCutoff}`;
	if (!fresh && memo && memo.key === key && now - memo.at < MEMO_MS) {
		return memo.items;
	}

	const items: TickerItem[] = [];

	// The next games up, with the point spread every other page shows for them -
	// same helper, so the ticker cannot quote a different number. The playoffs
	// count: that is when the slate matters most.
	if (phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
		try {
			const upcoming = (await getUpcoming({})).filter(
				(game) => dayCutoff === undefined || game.day <= dayCutoff,
			);
			for (const game of upcoming.slice(0, TICKER_LIMITS.upcoming)) {
				const [home, away] = game.teams;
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
				items.push({
					type: "upcoming",
					key: `up-${game.gid}`,
					away: teamRef(away.tid),
					home: teamRef(home.tid),
					awayLine,
					homeLine,
					line,
				});
			}
		} catch (error) {
			console.error("Ticker: upcoming games failed", error);
		}
	}

	// Where the award races stand, from the same model the Award Races page and
	// the sportsbook read.
	if (phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
		try {
			const races = await getAwardRaceOdds(g.get("season"));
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

	memo = { at: now, key, items };
	return items;
};

// `fresh` skips the memo. The sim passes it once, at the end of a run: during
// the run the memo is doing its job, but the moment the user is looking at the
// result they should see the slate and the odds as they now stand, not as they
// stood when the sim started.
export const updateTickerItems = async ({ fresh = false } = {}) => {
	let items: TickerItem[] = [];
	let schoolItems: TickerItem[] = [];

	try {
		await loadTeamMarks();
		// (Nothing from a game still playing out live - see liveSpoilers.ts.)
		const gate = await getLiveGate();
		// A college-only league's ticker is the college level's: the last
		// night's scores and best lines, the next night's games, its news.
		const college = await collegeTickerGames();
		if (college) {
			items = [
				...scoreItems(college.played),
				...performanceItems(college.played),
				...college.upcoming,
				...(await newsItems(gate, true)),
			];
			await toUI("updateLocal", [
				{ tickerItems: items, schoolTickerItems: [] },
			]);
			return;
		}
		const games = (await recentGames()).filter(
			(game) => !gate.hidden.has(game.gid),
		);
		items = [
			...scoreItems(games),
			...performanceItems(games),
			...(await newsItems(gate)),
			...(await upcomingAndRaces(fresh)),
		];
		// A pro league running its college level: the college side's ticker,
		// as a college-only league's is.
		const side = await collegeTickerGames({ side: true });
		if (side) {
			schoolItems = [
				...scoreItems(side.played),
				...performanceItems(side.played),
				...side.upcoming,
				...(await newsItems(gate, true)),
			];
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
	memo = undefined;
};
