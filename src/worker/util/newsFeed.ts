import { schoolPollsShown } from "../core/collegeLevel/ranks.ts";
import {
	getCollegeGamesOnDay,
	getSchoolGames,
	lastCollegeGameDay,
} from "../core/collegeLevel/read.ts";
import {
	collegeNightsDated,
	shownCollegeDay,
} from "../core/collegeLevel/proDays.ts";
import { idb } from "../db/index.ts";
import {
	collegeDayDate,
	collegeStatsRows,
	isCollegeEvent,
	isSchoolTid,
	proStatsRows,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import {
	pollRanks,
	pollWeekRanks,
	type CollegeGame,
} from "../../common/collegeTypes.ts";
import { PHASE } from "../../common/constants.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { TRADING_CARDS_SHOWN } from "../../common/tradingCardsShown.ts";
import getWinner from "../../common/getWinner.ts";
import type {
	EventBBGM,
	Game,
	GamesOut,
	LiveShown,
	LogEventType,
	Player,
} from "../../common/types.ts";
import { SHORT_RACE, storiesOf } from "../views/dailyScheduleHub.ts";
import { formatEventText } from "./formatEventText.ts";
import g from "./g.ts";
import {
	getAutoRecapsForCollegeDay,
	recapGamesOf,
} from "./getDayGamesForRecap.ts";
import { CacheTeamInfoSeason } from "./getTeamInfoBySeason.ts";
import {
	dealNews,
	injuryNews,
	raceNews,
	signingNews,
	timeOut,
	type HubNews,
	type NewsKind,
} from "./leagueNews.ts";
import { eventGivesAwayLiveGame, type LiveGate } from "./liveGameGate.ts";
import { dealOf, personOf, signingOf } from "./newsFacts.ts";
import {
	awardNews,
	collegeSigningNews,
	declaredNews,
	draftNews,
	firstPlaceNews,
	headAndRest,
	listOf,
	LONG_ABSENCE,
	lotteryNews,
	lotteryPickIn,
	plainText,
	pollNews,
	retiredNews,
	returnNews,
	rumorNews,
	settledIn,
	settledNews,
	streakNews,
	taxNews,
	type AwardFact,
	type Club,
	type Named,
	type PickFact,
} from "./newsStories.ts";
import { pressTidsOf } from "./pressConference.ts";

// THE NEWS FEED: the season's news a day at a time, newest first, each day's
// biggest stories first. A story is told once, however many lines the
// league's log has for it (the log itself is the Transactions page's): the
// night's best games, a star hurt or back, a deal by how good the man in it
// is, a streak, a race with a new leader, an award night. All read off the
// league's own games, players and events; nothing here is kept.

export type NewsStory = HubNews & {
	// Its line in the league's log, where it is one: for the feed's reaction
	// to it, and its press conference.
	eid?: number;
	pressTids?: number[];
	// A game's: the final, and the recap it's told from.
	game?: {
		gid: number;
		home: { tid: number; pts: number };
		away: { tid: number; pts: number };
		overtimes: number;
	};
	note?: string;
};

export type NewsDay = {
	key: string;
	// Its place in the season.
	order: number;
	date?: string;
	day?: number;
	// Between seasons there are no days: the part of it.
	phase?: number;
	stories: NewsStory[];
};

// Nights of games a page of it takes in.
const NIGHTS = bySport({ default: 7, football: 3 });
const COLLEGE_NIGHTS = 4;
const MOST_A_DAY = 24;
// Stories on a page of only some kinds of them.
const FULL_PAGE = 24;
const ENOUGH = 9;

// What makes a story news at all, and how much less it takes when it's about
// your own team, or one you're reading up on.
const NEWS = 28;
// (Looking at only the one kind of it, a lesser one will do.)
const NEWS_OF_A_KIND = 16;
const OWN_NEWS = 6;
const OWN_BONUS = 14;
const WATCH_BONUS = 14;
const SMALL_MOVES = 3;
// Of a night's games, the ones worth a story (every one in the playoffs).
const GAMES_A_NIGHT = 4;
const GAME_NEWS = 62;
const COLLEGE_GAMES_A_NIGHT = 5;

const AFTER_SEASON = 1e6;
const DATE_ORDER = (date: string) => Math.round(Date.parse(date) / 86400000);

type Slot = Omit<NewsDay, "stories"> & {
	events: EventBBGM[];
	gameDays: number[];
};

// (`shown`: the day it goes by, where a day has several college nights.)
type Night = { day: number; date?: string; shown?: number };

const IGNORED = new Set<LogEventType>([
	"retiredList",
	"newTeam",
	// (An injury and a return are told off the box scores, a team's playoff
	// place when it clinches it.)
	"injured",
	"healed",
	"madePlayoffs",
	"luxuryTaxDist",
	"minPayroll",
	"newLeague",
]);

// The part of the offseason an event is from, by what it is, where it
// doesn't say.
const PART_OF: Partial<Record<LogEventType, number>> = {
	award: PHASE.DRAFT_LOTTERY,
	hallOfFame: PHASE.DRAFT_LOTTERY,
	retired: PHASE.DRAFT_LOTTERY,
	luxuryTax: PHASE.DRAFT_LOTTERY,
	draftLottery: PHASE.DRAFT_LOTTERY,
	draft: PHASE.DRAFT,
	reSigned: PHASE.RESIGN_PLAYERS,
};
const partOf = (e: EventBBGM, after: number) => {
	const said = ("phase" in e ? e.phase : undefined) ?? PART_OF[e.type] ?? after;
	const phase =
		said === PHASE.AFTER_DRAFT
			? PHASE.DRAFT
			: Math.max(said, PHASE.DRAFT_LOTTERY);
	return Math.max(phase, after);
};

const GAME_IN = /game_log\/[^"/]+\/\d+\/(\d+)/;
const gidIn = (text: string | undefined) => {
	const m = text ? GAME_IN.exec(text) : undefined;
	return m ? Number(m[1]) : undefined;
};

// THE SEASON IN SLOTS: its nights of games and its log's lines, each line in
// the day it is from. On a calendar an event has its date; with only numbered
// days, it is from the day of the last game mentioned before it.
const slotsOf = (
	events: EventBBGM[],
	nights: Night[],
	dayOfGid: Map<number, number>,
	seasonOver: boolean,
): Slot[] => {
	const slots = new Map<string, Slot>();
	const slot = (key: string, order: number, extra: Partial<Slot>) => {
		let s = slots.get(key);
		if (!s) {
			s = { key, order, events: [], gameDays: [], ...extra };
			slots.set(key, s);
		}
		return s;
	};
	const dated = (date: string) => slot(date, DATE_ORDER(date), { date });
	const numbered = (day: number) => slot(`day${day}`, day, { day });
	const part = (phase: number) =>
		slot(
			`part${phase}`,
			phase === PHASE.PRESEASON ? -AFTER_SEASON : AFTER_SEASON + phase,
			{ phase },
		);
	const onCalendar =
		nights.some((x) => x.date !== undefined) ||
		events.some((e) => e.date !== undefined);
	for (const { day, date, shown = day } of nights) {
		const { gameDays } = date === undefined ? numbered(shown) : dated(date);
		if (!gameDays.includes(day)) {
			gameDays.push(day);
		}
	}

	// The last line of the season proper: everything after it is between
	// seasons.
	const lastInSeason = events.findLastIndex((e) =>
		onCalendar
			? e.date !== undefined
			: e.type === "playoffs" || gidIn(e.text) !== undefined,
	);
	let at: Slot | undefined;
	let after: number = PHASE.DRAFT_LOTTERY;
	for (const [i, e] of events.entries()) {
		if (e.date !== undefined) {
			at = dated(e.date);
		} else if (i > lastInSeason && (seasonOver || partSaid(e))) {
			after = partOf(e, after);
			part(after).events.push(e);
			continue;
		} else if (!onCalendar) {
			const day = dayOfGid.get(gidIn(e.text) ?? -1);
			if (day !== undefined) {
				at = numbered(Math.max(day, at?.day ?? 0));
			}
		}
		(at ?? part(PHASE.PRESEASON)).events.push(e);
	}
	return [...slots.values()].sort((a, b) => b.order - a.order);
};
const partSaid = (e: EventBBGM) =>
	"phase" in e && e.phase !== undefined && e.phase > PHASE.PLAYOFFS;

// -------------------------------------------------------- READ OFF THE GAMES
type SeasonFacts = {
	hurt: Map<number, HurtFact[]>;
	back: Map<number, BackFact[]>;
	runs: Map<number, HubNews[]>;
	// Every team's record after each of its days.
	records: Map<number, { day: number; record: string }[]>;
};
type HurtFact = {
	pid: number;
	tid: number;
	type: string;
	games: number;
	daysRemaining?: number;
	gamesOut?: GamesOut;
	restOfSeason: boolean;
};
type BackFact = {
	pid: number;
	tid: number;
	gid: number;
	missed: number;
	line: string;
};

// Not the same news twice in a season's back and forth at the top.
const TOP_AGAIN_DAYS = 21;
const TOP_FROM_GAMES = 15;

const push = <T>(map: Map<number, T[]>, day: number, x: T) => {
	const list = map.get(day);
	if (list) {
		list.push(x);
	} else {
		map.set(day, [x]);
	}
};

const statLine = (p: any) => {
	const out = [`${p.pts} points`];
	const reb = (p.orb ?? 0) + (p.drb ?? 0);
	if (reb >= 5) {
		out.push(`${reb} rebounds`);
	}
	if ((p.ast ?? 0) >= 5) {
		out.push(`${p.ast} assists`);
	}
	return listOf(out);
};

const seasonFacts = (
	games: Game[],
	season: number,
	club: (tid: number) => Club,
	confOf: Map<number, { cid: number; name: string }>,
): SeasonFacts => {
	const facts: SeasonFacts = {
		hurt: new Map(),
		back: new Map(),
		runs: new Map(),
		records: new Map(),
	};
	const missed = new Map<number, number>();
	const teams = new Map<
		number,
		{ won: number; lost: number; streak: number }
	>();
	const teamOf = (tid: number) => {
		let t = teams.get(tid);
		if (!t) {
			t = { won: 0, lost: 0, streak: 0 };
			teams.set(tid, t);
		}
		return t;
	};
	const pct = (tid: number) => {
		const t = teamOf(tid);
		return t.won + t.lost === 0 ? 0.5 : t.won / (t.won + t.lost);
	};
	const record = (tid: number) => `${teamOf(tid).won}-${teamOf(tid).lost}`;
	const top = new Map<number, number>();
	const lastTop = new Map<number, number>();
	const numGames = g.get("numGames", season);

	const endOfDay = (day: number) => {
		const byConf = new Map<number, { name: string; tids: number[] }>();
		for (const tid of teams.keys()) {
			const conf = confOf.get(tid);
			if (conf) {
				const row = byConf.get(conf.cid) ?? { name: conf.name, tids: [] };
				row.tids.push(tid);
				byConf.set(conf.cid, row);
			}
		}
		for (const [cid, { name, tids }] of byConf) {
			const was = top.get(cid);
			const best = Math.max(...tids.map(pct));
			const now =
				was !== undefined && pct(was) === best
					? was
					: tids.find((tid) => pct(tid) === best)!;
			if (
				was !== undefined &&
				now !== was &&
				teamOf(now).won + teamOf(now).lost >= TOP_FROM_GAMES &&
				day - (lastTop.get(now) ?? -Infinity) > TOP_AGAIN_DAYS
			) {
				push(facts.runs, day, firstPlaceNews(club(now), name, record(now)));
			}
			top.set(cid, now);
			lastTop.set(now, day);
		}
	};

	let day: number | undefined;
	let regular = true;
	for (const game of games) {
		const d = game.day ?? 0;
		if (day !== undefined && d !== day && regular) {
			endOfDay(day);
		}
		day = d;
		regular = !game.playoffs;
		const winner = getWinner(game.teams);
		if (regular && (winner === 0 || winner === 1)) {
			for (const i of [0, 1] as const) {
				const { tid } = game.teams[i];
				const t = teamOf(tid);
				const won = i === winner;
				t.won += won ? 1 : 0;
				t.lost += won ? 0 : 1;
				t.streak = won ? Math.max(1, t.streak + 1) : Math.min(-1, t.streak - 1);
				push(facts.records, tid, { day: d, record: record(tid) });
				const story = streakNews(
					club(tid),
					won,
					Math.abs(t.streak),
					record(tid),
				);
				if (story) {
					// (A team can have the same streak twice in a season.)
					push(facts.runs, d, { ...story, key: `${story.key}-${d}` });
				}
			}
		}
		for (const i of [0, 1] as const) {
			const t = game.teams[i];
			const opp = game.teams[1 - i]!;
			for (const p of t.players) {
				const injury = p.injury as
					| {
							type: string;
							gamesRemaining: number;
							daysRemaining?: number;
							gamesOut?: GamesOut;
							newThisGame?: boolean;
					  }
					| undefined;
				if (p.min > 0) {
					const n = missed.get(p.pid) ?? 0;
					if (n >= LONG_ABSENCE) {
						push(facts.back, d, {
							pid: p.pid,
							tid: t.tid,
							gid: game.gid,
							missed: n,
							line: `${bySport({ default: "", basketball: `${statLine(p)} in ` })}${
								winner === i ? "a win over" : "a loss to"
							} ${club(opp.tid).name}`,
						});
					}
					missed.delete(p.pid);
					if (injury?.newThisGame) {
						const left = numGames - teamOf(t.tid).won - teamOf(t.tid).lost;
						push(facts.hurt, d, {
							pid: p.pid,
							tid: t.tid,
							type: injury.type,
							games: injury.gamesRemaining,
							daysRemaining: injury.daysRemaining,
							gamesOut: injury.gamesOut,
							restOfSeason:
								regular && left > 0
									? injury.gamesOut
										? !!injury.gamesOut.more
										: injury.gamesRemaining >= left
									: false,
						});
					}
				} else if ((injury?.gamesRemaining ?? 0) > 0) {
					missed.set(p.pid, (missed.get(p.pid) ?? 0) + 1);
				}
			}
		}
	}
	if (day !== undefined && regular) {
		endOfDay(day);
	}
	return facts;
};

// A night over doesn't change: its games' stories are written once (keyed by
// its games, one of them maybe still being played live here).
const nightCache = new Map<string, NewsStory[]>();
const remember = (key: string, stories: NewsStory[]) => {
	if (nightCache.size > 120) {
		nightCache.clear();
	}
	nightCache.set(key, stories);
};
const nightKey = (games: Pick<Game, "gid">[]) =>
	[g.get("lid"), ...games.map((x) => x.gid)].join("|");

// (A school from outside a poll, as if it had been next.)
const UNRANKED = 26;

type HubStoryRow = ReturnType<typeof storiesOf>[number];
const gameStory = (
	s: HubStoryRow,
	note: string | undefined,
	extra = 0,
): NewsStory => ({
	key: `game${s.gid}`,
	kind: "game",
	headline: s.headline,
	weight: s.weight + extra,
	tids: [s.winnerTid, s.winnerTid === s.home.tid ? s.away.tid : s.home.tid],
	...(s.man
		? { man: { pid: s.man.pid, name: s.man.name, tid: s.man.tid } }
		: {}),
	link: { type: "game", gid: s.gid, tid: s.home.tid },
	game: {
		gid: s.gid,
		home: s.home,
		away: s.away,
		overtimes: s.overtimes,
	},
	...(note ? { note } : {}),
});

const proNights = async (
	season: number,
	nights: Game[][],
	heldBack: Game[],
): Promise<Map<number, NewsStory>> => {
	const out = new Map<number, NewsStory>();
	const fresh = nights.filter((games) => !nightCache.has(nightKey(games)));
	const { games, notes } = await recapGamesOf({
		season,
		gids: new Set(fresh.flat().map((x) => x.gid)),
		heldBack,
	});
	for (const night of fresh) {
		const gids = new Set(night.map((x) => x.gid));
		remember(
			nightKey(night),
			storiesOf(games.filter((x) => gids.has(x.gid))).map((s) =>
				gameStory(s, notes.get(s.gid)),
			),
		);
	}
	for (const night of nights) {
		for (const s of nightCache.get(nightKey(night)) ?? []) {
			out.set(s.game!.gid, s);
		}
	}
	return out;
};

const rankIn = (game: CollegeGame, i: 0 | 1, ranks: Map<number, number>) =>
	game.teams[i].rank ?? ranks.get(sidOfTid(game.teams[i].tid));

const collegeNight = async (
	season: number,
	day: number,
	night: CollegeGame[],
	own: (tid: number) => boolean,
): Promise<NewsStory[]> => {
	const ranks = pollRanks(g.get("schoolPolls"), season, day);
	const big = night
		.map((game) => {
			const [r0, r1] = [rankIn(game, 0, ranks), rankIn(game, 1, ranks)];
			const winner = getWinner(game.teams);
			const [w, l] = winner === 0 ? [r0, r1] : [r1, r0];
			let n = 0;
			for (const r of [r0, r1]) {
				n += r === undefined ? 0 : 26 - r;
			}
			if (l !== undefined && (w === undefined || w > l)) {
				n += 40 - l;
			}
			if (game.kind === "ncaa") {
				n += 60;
			}
			if (own(game.teams[0].tid) || own(game.teams[1].tid)) {
				n += 1000;
			}
			return { game, n, ranks: [r0, r1] };
		})
		.filter((x) => x.n >= 14)
		.sort((a, b) => b.n - a.n)
		.slice(0, COLLEGE_GAMES_A_NIGHT + 2);
	const key = nightKey(big.map((x) => x.game));
	const had = nightCache.get(key);
	if (had) {
		return had;
	}
	const { games, heads, notes } = await getAutoRecapsForCollegeDay({
		season,
		gids: big.map((x) => x.game.gid),
	});
	const rows = storiesOf(games, {
		collegeGames: new Map(
			big.map(({ game, ranks }) => [
				game.gid,
				{ note: notes[game.gid], head: heads[game.gid], ranks },
			]),
		),
	});
	const ncaa = new Set(
		big.filter((x) => x.game.kind === "ncaa").map((x) => x.game.gid),
	);
	const stories = rows.map((s) =>
		gameStory(s, notes[s.gid], ncaa.has(s.gid) ? 50 : 14),
	);
	remember(key, stories);
	return stories;
};

// ---------------------------------------------------------- READ OFF THE LOG
const isAward = (e: EventBBGM) => e.type === "award";

export const newsFeed = async ({
	season,
	college = false,
	tid,
	watchPids,
	userTid,
	before,
	gate,
	liveShown,
	kinds,
	nights = college ? COLLEGE_NIGHTS : NIGHTS,
}: {
	season: number;
	college?: boolean;
	// One team's (or school's) only.
	tid?: number;
	// Only what's about the players on the Watch List.
	watchPids?: ReadonlySet<number>;
	userTid: number | undefined;
	// The days before this one (NewsDay's order).
	before?: number;
	// (Nothing that gives away a game still being played live.)
	gate?: LiveGate;
	liveShown?: LiveShown;
	// Only these kinds of story: then as far back as it takes to fill a page.
	kinds?: ReadonlySet<NewsKind>;
	nights?: number;
}): Promise<{ days: NewsDay[]; next: number | undefined }> => {
	const info = new CacheTeamInfoSeason(season);
	const clubs = new Map<number, Club>();
	const clubOf = async (t: number): Promise<Club> => {
		let club = clubs.get(t);
		if (!club) {
			const team = await info.get(t);
			club = isSchoolTid(t)
				? { tid: t, name: team?.region ?? "", college: true }
				: { tid: t, name: team?.name ?? "" };
			clubs.set(t, club);
		}
		return club;
	};
	const people = new Map<number, Awaited<ReturnType<typeof personOf>>>();
	const named = async (
		pid: number | undefined,
		t: number,
	): Promise<Named | undefined> => {
		if (pid === undefined) {
			return undefined;
		}
		if (!people.has(pid)) {
			people.set(pid, await personOf(pid, season));
		}
		const p = people.get(pid);
		return p ? { ...p, tid: t } : undefined;
	};
	const withGames = !kinds || kinds.has("game");
	const own = (t: number) => t === tid || (tid === undefined && t === userTid);

	// ---- the season's games and its log
	const stored = (await idb.merged.events.getAll({ season })).filter(
		(e) =>
			isCollegeEvent(e) === college &&
			!IGNORED.has(e.type) &&
			(e.type !== "tradingCard" || TRADING_CARDS_SHOWN) &&
			(!gate || !eventGivesAwayLiveGame(e, gate)),
	);
	const events = liveShown ? liveShown.events(stored) : stored;

	const proGames = college
		? []
		: (await idb.merged.games.getAll({ season }))
				.filter(
					(x) =>
						!gate?.hidden.has(x.gid) &&
						x.won !== undefined &&
						x.lost !== undefined &&
						x.teams[0].tid >= 0 &&
						x.teams[1].tid >= 0,
				)
				.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid);
	const schoolGames =
		college && tid !== undefined
			? (await getSchoolGames(sidOfTid(tid), season)).filter(
					(x) => !gate?.hidden.has(x.gid),
				)
			: undefined;

	const gamesByDay = new Map<number, Game[]>();
	const dayOfGid = new Map<number, number>();
	for (const x of schoolGames ?? proGames) {
		if (tid === undefined || x.teams.some((t) => t.tid === tid)) {
			push(gamesByDay, x.day ?? 0, x as Game);
		}
		dayOfGid.set(x.gid, x.day ?? 0);
	}
	// (A college season's nights are dates where the pros' are.)
	const dated = college && collegeNightsDated(season);
	const dateOf = (day: number) =>
		dated ? collegeDayDate(season, day) : undefined;
	const nightOf = (day: number): Night => ({
		day,
		date: dateOf(day),
		shown: shownCollegeDay(season, day),
	});
	const nightList: Night[] = [...gamesByDay.entries()].map(([day, list]) =>
		college ? nightOf(day) : { day, date: list[0]!.date },
	);
	const polls = college ? schoolPollsShown(liveShown) : undefined;
	if (polls?.season === season) {
		for (const { day } of polls.weeks) {
			nightList.push(nightOf(day));
		}
	}
	// ---- what its games say
	for (const t of new Set(proGames.flatMap((x) => x.teams.map((y) => y.tid)))) {
		await clubOf(t);
	}
	const confOf = new Map<number, { cid: number; name: string }>();
	if (!college) {
		const names = new Map(
			g.get("confs", season).map((conf) => [conf.cid, conf.name]),
		);
		for (const ts of await idb.merged.teamSeasons.getAll({ season })) {
			const name = names.get(ts.cid);
			if (name !== undefined) {
				confOf.set(ts.tid, { cid: ts.cid, name });
			}
		}
	}
	const facts = seasonFacts(proGames, season, (t) => clubs.get(t)!, confOf);
	const raceNow = new Map<number, HubNews[]>();
	if (!college) {
		// (None that knows of a game still being played.)
		const live = new Set([...(gate?.games.values() ?? [])].map((x) => x.day));
		const kept = (g.get("awardRacePulses") ?? [])
			.filter((x) => x.season === season && !live.has(x.day))
			.sort((a, b) => a.day - b.day);
		for (const [i, pulse] of kept.entries()) {
			const was = kept[i - 1];
			for (const [race, pids] of Object.entries(pulse.races)) {
				const from = was?.races[race]?.[0];
				const pid = pids[0];
				if (from !== undefined && pid !== undefined && from !== pid) {
					const p = await idb.merged.players.get(pid);
					const before = await named(from, -1);
					const leader = await named(pid, p?.tid ?? -1);
					if (leader && leader.tid >= 0) {
						const story = raceNews({
							name: SHORT_RACE[race] ?? race,
							leader,
							...(before ? { from: lastNameOf(before.name) } : {}),
						});
						const top = await Promise.all(
							pids.slice(0, 4).map((x) => named(x, -1)),
						);
						push(raceNow, pulse.day, {
							...story,
							detail: top
								.flatMap((x, n) => (x ? `${n + 1}. ${x.name}` : []))
								.join(", "),
							key: `${story.key}-${pulse.day}`,
							weight: race === "mvp" ? 50 : 32,
						});
					}
				}
			}
		}
	}

	const confNames = college
		? (g.get("collegeConfs") ?? []).map((conf) => conf.name)
		: [];
	// ---- a page of it
	const pageBefore = async (
		before: number | undefined,
	): Promise<{ days: NewsDay[]; next: number | undefined }> => {
		if (college && !schoolGames && withGames) {
			// (Every school's games are thousands: the last few nights', read as
			// they come up.)
			let day = await lastCollegeGameDay(season);
			while (
				day !== undefined &&
				before !== undefined &&
				(dated ? DATE_ORDER(dateOf(day)!) : shownCollegeDay(season, day)) >=
					before
			) {
				day -= 1;
			}
			for (let n = 0; day !== undefined && day >= 0 && n < nights + 1; day--) {
				const list = (await getCollegeGamesOnDay(season, day)).filter(
					(x) => !gate?.hidden.has(x.gid) && x.won && x.lost,
				);
				if (list.length > 0) {
					gamesByDay.set(day, list as unknown as Game[]);
					nightList.push(nightOf(day));
					n += 1;
				}
			}
		}

		const slots = slotsOf(
			events,
			nightList,
			dayOfGid,
			season < g.get("season") || g.get("phase") > PHASE.PLAYOFFS,
		);
		// ---- the page of it asked for
		const page: Slot[] = [];
		let next: number | undefined;
		let took = 0;
		for (const slot of slots) {
			if (before !== undefined && slot.order >= before) {
				continue;
			}
			if (withGames && took >= nights && slot.order > -AFTER_SEASON) {
				next = page.at(-1)!.order;
				break;
			}
			page.push(slot);
			if (slot.gameDays.length > 0) {
				took += 1;
			}
		}

		const byNight = (withGames ? page : []).flatMap((slot) =>
			slot.gameDays.map((day) => gamesByDay.get(day) ?? []),
		);
		const gameStories = college
			? new Map<number, NewsStory>()
			: await proNights(
					season,
					byNight.filter((x) => x.length > 0),
					gate ? [...gate.games.values()] : [],
				);

		const days: NewsDay[] = [];
		let told = 0;
		for (const slot of page) {
			if (!withGames && told >= FULL_PAGE) {
				next = days.at(-1)!.order;
				break;
			}
			const stories: NewsStory[] = [];
			const add = (story: NewsStory | undefined) => {
				if (story) {
					stories.push(story);
				}
			};

			// Its games.
			for (const day of slot.gameDays) {
				const list = gamesByDay.get(day) ?? [];
				const recaps = (
					!withGames
						? []
						: college
							? await collegeNight(
									season,
									day,
									list as unknown as CollegeGame[],
									own,
								)
							: list.flatMap((x) => gameStories.get(x.gid) ?? [])
				).sort((a, b) => b.weight - a.weight);
				const playoffs = list.some((x) => x.playoffs) && !college;
				let n = 0;
				for (const story of recaps) {
					const mine = story.tids.some(own);
					if (
						mine ||
						playoffs ||
						(n < (college ? COLLEGE_GAMES_A_NIGHT : GAMES_A_NIGHT) &&
							(college || story.weight >= GAME_NEWS))
					) {
						n += 1;
						// (A game's own scale runs higher than the rest of the news'.)
						add({
							...story,
							weight: story.weight * (college ? 1 : 0.6),
						});
					}
				}
				for (const x of facts.hurt.get(day) ?? []) {
					const p = await named(x.pid, x.tid);
					if (p) {
						const story = injuryNews({
							...p,
							team: (await clubOf(x.tid)).name,
							type: x.type,
							out: x.restOfSeason
								? "rest of season"
								: x.daysRemaining === undefined
									? `${x.games} ${x.games === 1 ? "game" : "games"}`
									: timeOut(x.daysRemaining),
							games: x.games,
							tonight: true,
						});
						// (A few days off is news only of a star.)
						add(
							story && {
								...story,
								weight: story.weight * Math.min(1, 0.6 + x.games / 20),
							},
						);
					}
				}
				for (const x of facts.back.get(day) ?? []) {
					const p = await named(x.pid, x.tid);
					if (p) {
						add(returnNews({ p, ...x }));
					}
				}
				// (Unless the game that made it says so itself.)
				const said = (t: number, word: RegExp) =>
					stories.some(
						(s) =>
							s.kind === "game" && s.tids.includes(t) && word.test(s.headline),
					);
				for (const x of facts.runs.get(day) ?? []) {
					if (
						!said(
							x.tids[0]!,
							x.kind === "streak" ? /straight|streak|in a row/ : /first/,
						)
					) {
						add(x);
					}
				}
				for (const x of raceNow.get(day) ?? []) {
					add(x);
				}
				const week =
					polls?.season === season
						? polls.weeks.findIndex((w) => w.day === day)
						: -1;
				if (week >= 0) {
					const now = polls!.weeks[week]!;
					const was = polls!.weeks[week - 1];
					const ranks = pollWeekRanks(now);
					const fell = was?.sids.find((sid) => !ranks.has(sid));
					const wasRanks = was ? pollWeekRanks(was) : undefined;
					const climber = wasRanks
						? now.sids
								.map((sid) => ({
									sid,
									from: wasRanks.get(sid),
									to: ranks.get(sid)!,
								}))
								.sort(
									(a, b) =>
										(b.from ?? UNRANKED) - b.to - ((a.from ?? UNRANKED) - a.to),
								)[0]
						: undefined;
					const top = await Promise.all(
						now.sids.slice(0, 5).map((sid) => clubOf(schoolTid(sid))),
					);
					add(
						pollNews({
							day,
							top,
							...(was?.sids[0] !== undefined
								? { before: schoolTid(was.sids[0]) }
								: {}),
							...(climber
								? {
										climber: {
											club: await clubOf(schoolTid(climber.sid)),
											from: climber.from,
											to: climber.to,
										},
									}
								: {}),
							...(fell !== undefined
								? {
										fell: {
											club: await clubOf(schoolTid(fell)),
											rank: wasRanks!.get(fell)!,
										},
									}
								: {}),
						}),
					);
				}
			}

			// Its lines in the log.
			const awards: AwardFact[] = [];
			const inducted: Named[] = [];
			const settled = new Map<string, Club[]>();
			const picks: PickFact[] = [];
			const lottery: { pick: number; club: Club }[] = [];
			const bills: { club: Club; amount: string }[] = [];
			const declared: Named[] = [];
			const withdrew: Named[] = [];
			for (const e of slot.events) {
				const t = e.tids?.[0];
				const club = t !== undefined && t >= 0 ? await clubOf(t) : undefined;
				const pid = e.pids?.[0];
				const p = await named(pid, t ?? -1);
				const text = plainText(e.text ?? "");
				if (e.type === "trade") {
					const deal = await dealOf(e);
					const story = deal ? dealNews(deal) : undefined;
					if (story) {
						add({
							...story,
							// (Each side's haul, where the headline hasn't room.)
							eid: e.eid,
							pressTids: await pressTidsOf(e),
						});
					}
				} else if (e.type === "freeAgent" || e.type === "reSigned") {
					if (e.college) {
						if (p && club && e.type === "freeAgent" && !e.college.walkOn) {
							const from = e.tids[1];
							add({
								...collegeSigningNews({
									eid: e.eid,
									p,
									club,
									stars: e.college.stars ?? 0,
									...(from !== undefined ? { from: await clubOf(from) } : {}),
								}),
								eid: e.eid,
							});
						}
					} else {
						const signing = await signingOf(e);
						if (signing) {
							add({
								...signingNews(signing),
								eid: e.eid,
								pressTids: await pressTidsOf(e),
							});
						}
					}
				} else if (e.type === "release") {
					if (p && club) {
						const story = signingNews({
							eid: e.eid,
							age: 0,
							tid: club.tid,
							team: club.name,
							man: p,
							extension: false,
						});
						add({
							...story,
							key: `release${e.eid}`,
							headline: `${club.name} ${club.college ? "releases" : "release"} ${p.name}`,
							eid: e.eid,
						});
					}
				} else if (isAward(e)) {
					if (p) {
						awards.push({ text, p });
					}
				} else if (e.type === "hallOfFame") {
					if (p) {
						inducted.push(p);
					}
				} else if (e.type === "playoffs") {
					const action = settledIn(text);
					if (action && club) {
						settled.set(action, [...(settled.get(action) ?? []), club]);
					} else if (
						(e.score ?? 0) >= 20 &&
						slot.gameDays.length === 0 &&
						club
					) {
						// (A series won, in a season whose box scores are gone: else its
						// game says so.)
						add({
							key: `event${e.eid}`,
							kind: "playoffs",
							...headAndRest(text),
							weight: 50,
							tids: e.tids ?? [],
							link: { type: "playoffs" },
							eid: e.eid,
						});
					}
				} else if (e.type === "playerFeat") {
					const gid = gidIn(e.text);
					// (A game with a story of its own is told there.)
					if (
						p &&
						(e.score ?? 0) >= 15 &&
						!(
							__SPORT === "basketball" &&
							gid !== undefined &&
							dayOfGid.has(gid)
						) &&
						!(college && slot.gameDays.length > 0)
					) {
						add({
							key: `event${e.eid}`,
							kind: "game",
							...headAndRest(text),
							weight: 10 + (e.score ?? 0),
							tids: p.tid >= 0 ? [p.tid] : [],
							man: { pid: p.pid, name: p.name, tid: p.tid },
							link:
								gid === undefined || p.tid < 0
									? { type: "player", pid: p.pid }
									: { type: "game", gid, tid: p.tid },
							eid: e.eid,
						});
					}
				} else if (e.type === "draft" && college) {
					if (p) {
						(/withdrew/.test(text)
							? withdrew
							: /declared|to the draft/.test(text) && !/combine/.test(text)
								? declared
								: []
						).push(p);
					}
				} else if (e.type === "draft") {
					const row =
						pid === undefined ? undefined : await idb.merged.players.get(pid);
					if (p && club && row) {
						picks.push({
							p,
							club,
							round: row.draft.round,
							pick: row.draft.pick,
						});
					}
				} else if (e.type === "draftLottery") {
					const pick = lotteryPickIn(text);
					if (pick !== undefined && club) {
						lottery.push({ pick, club });
					}
				} else if (e.type === "luxuryTax") {
					const m = /luxury tax of (.+?) for/.exec(text);
					if (m && club) {
						bills.push({ club, amount: m[1]! });
					}
				} else if (e.type === "rumor") {
					if (p && e.rumor) {
						const { rumor } = e;
						const tids = e.tids ?? [];
						const story = rumorNews({
							eid: e.eid,
							kind: rumor.kind,
							tier: rumor.tier,
							text,
							// (On his own team, never the one after him.)
							p: { ...p, tid: rumor.seller ?? rumor.from?.[0] ?? p.tid },
							seller:
								rumor.seller === undefined
									? undefined
									: await clubOf(rumor.seller),
							buyers: await Promise.all(
								(rumor.buyer === undefined
									? tids.filter((x) => x !== rumor.seller && x !== rumor.team)
									: [rumor.buyer]
								).map(clubOf),
							),
							team:
								rumor.team === undefined ? undefined : await clubOf(rumor.team),
						});
						add({ ...story, eid: e.eid });
					}
				} else if (e.type === "retired") {
					const row =
						pid === undefined ? undefined : await idb.merged.players.get(pid);
					const stats = row
						? (college ? collegeStatsRows : proStatsRows)(row.stats)
						: [];
					const played = new Set(
						stats.filter((x) => (x.gp ?? 0) > 0).map((x) => x.season),
					);
					if (p && row && played.size > 0) {
						const count = new Map<string, number>();
						for (const award of row.awards) {
							const { type } = award;
							if (type && HONORS[type]) {
								count.set(type, (count.get(type) ?? 0) + 1);
							}
						}
						add({
							...retiredNews({
								p: {
									...p,
									value: Math.max(...row.ratings.map((r) => r.ovr)),
									tid:
										t !== undefined && t >= 0
											? t
											: (row.statsTids.at(-1) ?? -1),
								},
								seasons: played.size,
								honors: [...count]
									.sort((a, b) => HONORS[b[0]]!.rank - HONORS[a[0]]!.rank)
									.slice(0, 3)
									.map(([type, n]) =>
										n === 1
											? HONORS[type]!.word
											: `${n}-time ${HONORS[type]!.word}`,
									),
							}),
							eid: e.eid,
						});
					}
				} else if (e.type === "collegePortal") {
					if (p && /entered/.test(text)) {
						add({
							key: `event${e.eid}`,
							kind: "signing",
							headline: `${p.name} enters transfer portal`,
							weight: 4 + (p.value - 45) * 1.4,
							tids: [p.tid],
							man: { pid: p.pid, name: p.name, tid: p.tid },
							link: { type: "player", pid: p.pid },
							eid: e.eid,
						});
					}
				} else {
					// The rest is rare enough to be news as it is.
					const said =
						text === "" ? plainText((await formatEventText(e)) ?? "") : text;
					if (said !== "" && (e.score ?? 0) >= 10) {
						add({
							key: `event${e.eid}`,
							kind: e.type.startsWith("team") || club ? "team" : "league",
							...headAndRest(said),
							weight: (e.score ?? 0) >= 20 ? 56 : 30,
							tids: (e.tids ?? []).filter((x) => x >= 0),
							...(p ? { man: { pid: p.pid, name: p.name, tid: p.tid } } : {}),
							link: p
								? { type: "player", pid: p.pid }
								: club
									? { type: "team", tid: club.tid }
									: { type: "standings" },
							eid: e.eid,
						});
					}
				}
			}
			for (const story of awardNews(awards, {
				confs: confNames,
				key: slot.key,
			})) {
				add(story);
			}
			if (inducted.length > 0) {
				add({
					key: `hof-${slot.key}`,
					kind: "award",
					headline: `${listOf(
						inducted.map((p) => p.name),
						2,
					)} ${inducted.length === 1 ? "makes" : "make"} ${college ? "College " : ""}Hall of Fame`,
					weight: 54,
					tids: inducted[0]!.tid >= 0 ? [inducted[0]!.tid] : [],
					man: {
						pid: inducted[0]!.pid,
						name: inducted[0]!.name,
						tid: inducted[0]!.tid,
					},
					link: { type: "hallOfFame" },
				});
			}
			for (const [action, list] of settled) {
				const story = settledNews(action, list);
				const record =
					list.length === 1
						? facts.records
								.get(list[0]!.tid)
								?.findLast((x) => x.day <= Math.max(...slot.gameDays))?.record
						: undefined;
				add(record === undefined ? story : { ...story, detail: record });
			}
			for (const story of draftNews(picks, own)) {
				add(story);
			}
			add(lotteryNews(lottery));
			add(taxNews(bills));
			for (const story of declaredNews({ key: slot.key, declared, withdrew })) {
				add(story);
			}

			// A man's award or his pick: who he is, in a line.
			for (const story of stories) {
				if (
					story.detail === undefined &&
					story.man &&
					(story.kind === "award" || story.kind === "draft")
				) {
					const row = await idb.merged.players.get(story.man.pid);
					const line = row
						? story.kind === "draft"
							? prospectLine(row)
							: seasonLine(row, season, college, /Finals|Semi/.test(story.key))
						: undefined;
					if (line !== undefined) {
						story.detail = line;
					}
				}
			}

			// Only what's asked for, and what's news.
			let smallMoves = 0;
			const kept = stories
				.filter(
					(s) =>
						(tid === undefined || s.tids.includes(tid)) &&
						(!kinds || kinds.has(s.kind)),
				)
				.map((s) => {
					const mine = s.tids.some(own);
					const watched =
						s.man !== undefined && (watchPids?.has(s.man.pid) ?? false);
					return {
						mine: mine || watched,
						watched,
						story: {
							...s,
							weight:
								s.weight + (mine ? OWN_BONUS : 0) + (watched ? WATCH_BONUS : 0),
						},
					};
				})
				.filter(
					(x) =>
						(!watchPids || x.watched) &&
						x.story.weight >=
							(x.mine ? OWN_NEWS + OWN_BONUS : kinds ? NEWS_OF_A_KIND : NEWS),
				)
				.map((x) => x.story)
				.sort((a, b) => b.weight - a.weight)
				// (Your own smaller moves, no more than a few a day.)
				.filter(
					(s) =>
						s.kind !== "signing" ||
						s.weight >= NEWS + OWN_BONUS ||
						!s.tids.some(own) ||
						++smallMoves <= SMALL_MOVES,
				)
				.slice(0, MOST_A_DAY);
			if (kept.length > 0) {
				told += kept.length;
				days.push({
					key: slot.key,
					order: slot.order,
					...(slot.date !== undefined ? { date: slot.date } : {}),
					...(slot.day !== undefined ? { day: slot.day } : {}),
					...(slot.phase !== undefined ? { phase: slot.phase } : {}),
					stories: kept,
				});
			}
		}
		return { days, next };
	};

	// (Quiet nights, or ones without the man or the team asked about, and it
	// goes on back till there's a page of it.)
	const days: NewsDay[] = [];
	let next = before;
	let told = 0;
	do {
		const page = await pageBefore(next);
		days.push(...page.days);
		told += page.days.reduce((sum, day) => sum + day.stories.length, 0);
		next = page.next;
	} while (next !== undefined && told < ENOUGH && watchPids?.size !== 0);
	return { days, next: watchPids?.size === 0 ? undefined : next };
};

// "24.1 points, 8.2 rebounds, 5.3 assists a game", in the playoffs for an
// award won there.
const seasonLine = (
	p: Player,
	season: number,
	college: boolean,
	playoffs: boolean,
) => {
	if (__SPORT !== "basketball") {
		return undefined;
	}
	let gp = 0;
	let pts = 0;
	let reb = 0;
	let ast = 0;
	for (const row of (college ? collegeStatsRows : proStatsRows)(p.stats)) {
		if (row.season === season && !!row.playoffs === playoffs && row.gp) {
			gp += row.gp;
			pts += row.pts ?? 0;
			reb += (row.orb ?? 0) + (row.drb ?? 0);
			ast += row.ast ?? 0;
		}
	}
	return gp === 0
		? undefined
		: `${(pts / gp).toFixed(1)} points, ${(reb / gp).toFixed(1)} rebounds, ${(ast / gp).toFixed(1)} assists a game`;
};

// "PG from Duke, 19 years old".
const prospectLine = (p: Player) => {
	const pos = p.ratings.findLast((r) => r.season <= p.draft.year)?.pos;
	const from = p.college || p.born.loc;
	return `${pos ?? "Drafted"}${from ? ` from ${from}` : ""}, ${p.draft.year - p.born.year} years old`;
};

const HONORS: Record<string, { word: string; rank: number }> = {
	"Most Valuable Player": { word: "MVP", rank: 9 },
	"Finals MVP": { word: "Finals MVP", rank: 7 },
	"Won Championship": { word: "champion", rank: 8 },
	"Defensive Player of the Year": {
		word: "Defensive Player of the Year",
		rank: 6,
	},
	"All-Star": { word: "All-Star", rank: 5 },
	"Rookie of the Year": { word: "Rookie of the Year", rank: 4 },
};
const lastNameOf = (name: string) => name.slice(name.indexOf(" ") + 1);
