import { isSchoolTid, proStatsRows } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import getWinner from "../../common/getWinner.ts";
import type {
	Game,
	LiveShown,
	Player,
	PlayoffSeries,
	TeamSeason,
} from "../../common/types.ts";
import { awardRacesNow } from "../core/awards/awardRacePulses.ts";
import { idb } from "../db/index.ts";
import { roundLabel } from "../views/playoffSeries.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import type { HubNews, NewsKind } from "./leagueNews.ts";
import type { LiveGate } from "./liveGameGate.ts";
import { fameScale, fameScaleOf } from "./newsFame.ts";
import {
	AFTER_SEASON,
	DATE_ORDER,
	newsFeed,
	type NewsDay,
	type NewsStory,
} from "./newsFeed.ts";
import { settledAt } from "./newsTrends.ts";
import { words, type Bit } from "./seasonSoFarWords.ts";
import { biggest, lastsOf, stillNews, yearWeight } from "./yearNews.ts";

// THE SEASON SO FAR: everything that has happened in it, on one page, the
// biggest first - what to read to be caught up on the whole year. Its stories
// are the News Feed's (newsFeed.ts), weighed as the year will remember them
// (yearNews.ts); who has broken out, which team nobody saw coming and what a
// trade has done since are read off its games and players here. Every list
// asks how much of the season stands behind it (`settledAt`), so each comes in
// by itself when there is something to say. Nothing here is kept.

export type SoFarTeam = {
	tid: number;
	name: string;
	conf?: string;
	won: number;
	lost: number;
	// "41-41", last season.
	last?: string;
	// The sportsbook's win total as the season began.
	picked?: number;
	// Wins by the end of it, at this rate.
	pace?: number;
};
type Averages = {
	gp: number;
	min: number;
	pts: number;
	reb: number;
	ast: number;
};
export type SoFarMan = Averages & { pid: number; name: string; tid: number };

export type SoFarGroup = {
	key: string;
	// A calendar's month, a stretch of numbered days, or a part of the year
	// without games.
	month?: string;
	days?: [number, number];
	part?: "summer" | "preseason" | "after";
	stories: SoFarStory[];
};
export type SoFarStory = NewsStory & {
	// How its team has done since.
	since?: { name: string; won: number; lost: number };
	// From the last day played.
	fresh?: boolean;
	day?: number;
};

export type SeasonSoFar = {
	season: number;
	// Games played, by the league's middle team.
	gp: number;
	settled: number;
	// The last day played.
	now?: { date?: string; day: number };
	over: boolean;
	awardsGiven: boolean;
	words: Bit[][];
	champion?: {
		team: SoFarTeam;
		opp?: SoFarTeam;
		games?: number;
		mvp?: SoFarMan;
	};
	playoffs?: {
		round: string;
		left: SoFarTeam[];
		finals?: { teams: [SoFarTeam, SoFarTeam]; won: [number, number] };
	};
	// The best record, and each conference's.
	leaders: SoFarTeam[];
	surprises: SoFarTeam[];
	letdowns: SoFarTeam[];
	// Who is ahead for each award, or who won it.
	races: { key: string; name: string; men: SoFarMan[] }[];
	breakouts: (SoFarMan & { was: Averages; why?: string })[];
	declines: (SoFarMan & { was: Averages; why?: string })[];
	rookies: (SoFarMan & { pick?: number })[];
	bestGames: (Pick<SoFarMan, "pid" | "name" | "tid"> & {
		gid: number;
		line: string;
		result: string;
		date?: string;
		day: number;
	})[];
	moves: SoFarStory[];
	// Men whose team has missed them most.
	absences: (Pick<SoFarMan, "pid" | "name" | "tid"> & {
		team: string;
		missed: number;
		won: number;
		lost: number;
		out: boolean;
	})[];
	top: SoFarStory[];
	timeline: SoFarGroup[];
	user?: SoFarTeam & { place: number };
	// What it began with: whom the sportsbook had winning it, the last
	// champions, and the summer's biggest move.
	favorite?: SoFarTeam;
	defending?: SoFarTeam;
	summerMove?: NewsStory;
};

const TOP = 12;
const A_MONTH = 9;
const SUMMER = 10;
const LIST = 5;
// The nights whose games are told as the nights they were.
const LAST_NIGHTS = 2;
const GAME_MOST = 62;
// The finishes of the year told with them.
const FINISHES = 12;
// Between seasons there are no days: each part of the summer is worth these.
const DAYS_A_PART = 10;
// Days to a stretch, where they only have numbers.
const STRETCH = 30;

// ------------------------------------------------------------------- PLAYERS
const SUMS = [
	"gp",
	"min",
	"pts",
	"orb",
	"drb",
	"ast",
	"stl",
	"blk",
	"tov",
	"pf",
	"fg",
	"fga",
	"ft",
	"fta",
	"tp",
	"tpa",
] as const;
type Sums = Record<(typeof SUMS)[number], number>;
type Row = Player["stats"][number];
const sumOf = (rows: Row[]): Sums => {
	const out = Object.fromEntries(SUMS.map((key) => [key, 0])) as Sums;
	for (const row of rows) {
		for (const key of SUMS) {
			out[key] += row[key] ?? 0;
		}
		// (Old seasons have only the total.)
		out.drb += row.trb ?? 0;
	}
	return out;
};
const averages = (s: Sums): Averages => ({
	gp: s.gp,
	min: s.min / s.gp,
	pts: s.pts / s.gp,
	reb: (s.orb + s.drb) / s.gp,
	ast: s.ast / s.gp,
});
const gameScore = (s: Sums) => helpers.gameScore(s) / s.gp;

// What is behind a man's better or worse season: how much he plays, and how he
// shoots. (His averages say the rest.)
const whyOf = (was: Sums, now: Sums, up: boolean) => {
	const sign = up ? 1 : -1;
	const out: { weight: number; text: string }[] = [];
	const minutes = [was.min / was.gp, now.min / now.gp] as const;
	const add = (weight: number, text: string) => {
		if (weight >= 1) {
			out.push({ weight, text });
		}
	};
	add(
		(sign * (minutes[1] - minutes[0])) / 4,
		`${Math.round(minutes[0])} to ${Math.round(minutes[1])} minutes`,
	);
	const shots = [
		["from three", "tp", "tpa", 2, 0.04],
		["shooting", "fg", "fga", 6, 0.03],
	] as const;
	for (const [word, made, tried, enough, step] of shots) {
		if (was[tried] / was.gp >= enough && now[tried] / now.gp >= enough) {
			const pct = [was[made] / was[tried], now[made] / now[tried]] as const;
			add(
				(sign * (pct[1] - pct[0])) / step,
				`${(100 * pct[0]).toFixed(0)}% to ${(100 * pct[1]).toFixed(0)}% ${word}`,
			);
		}
	}
	return out.length === 0
		? undefined
		: out
				.sort((a, b) => b.weight - a.weight)
				.slice(0, 2)
				.map((x) => x.text)
				.join(", ");
};

// Enough of a season before for it to have been one.
const A_SEASON = 0.2;
// How far up or down the league he has to have gone.
const MOVED = 7;
const MOVED_SCORE = 1.5;

// (A night or two in, one who has hardly played is not among the best.)
const A_ROOKIE = 4;

const playersSoFar = async (
	season: number,
	gp: number,
	numGames: number,
	liveShown: LiveShown | undefined,
) => {
	const raw =
		season === g.get("season")
			? await idb.cache.players.getAll()
			: await idb.merged.players.getAll({ activeSeason: season });
	const men: {
		p: Player;
		now: Sums;
		score: number;
		tid: number;
		before: Map<number, Row[]>;
	}[] = [];
	for (const whole of raw) {
		if (!whole.stats.some((row) => row.season === season)) {
			continue;
		}
		const p = liveShown ? liveShown.player(whole) : whole;
		const regular = proStatsRows(p.stats).filter(
			(row) => !row.playoffs && (row.gp ?? 0) > 0 && row.season <= season,
		);
		const rows = regular.filter((row) => row.season === season);
		if (rows.length === 0) {
			continue;
		}
		const now = sumOf(rows);
		men.push({
			p,
			now,
			score: gameScore(now),
			tid: rows.at(-1)!.tid,
			before: Map.groupBy(
				regular.filter((row) => row.season < season),
				(row) => row.season,
			),
		});
	}
	const man = ({ p, now, tid }: (typeof men)[number]): SoFarMan => ({
		pid: p.pid,
		name: `${p.firstName} ${p.lastName}`.trim(),
		tid,
		...averages(now),
	});

	// By where his play puts him in the league: from one of the crowd to a
	// starter, or from a starter to a star, is a breakout; a star a little
	// better than he was is not.
	const regulars = men.filter((x) => x.now.gp >= 0.5 * gp);
	const place = fameScaleOf(
		regulars.map((x) => x.score),
		g.get("numActiveTeams"),
	);
	type Moved = SeasonSoFar["breakouts"][number] & { by: number };
	const breakouts: Moved[] = [];
	const declines: Moved[] = [];
	for (const x of regulars) {
		const settled = settledAt(x.now.gp, numGames);
		const past = [...x.before]
			.map(([year, rows]) => ({ year, sums: sumOf(rows) }))
			.filter((y) => y.sums.gp >= A_SEASON * numGames)
			.map((y) => ({ ...y, score: gameScore(y.sums) }));
		const last = past.find((y) => y.year === season - 1);
		if (!last) {
			continue;
		}
		const best = Math.max(...past.map((y) => y.score));
		const up = settled * (place(x.score) - place(best));
		const down = settled * (place(last.score) - place(x.score));
		const row = {
			...man(x),
			was: averages(last.sums),
		};
		if (up >= MOVED && settled * (x.score - best) >= MOVED_SCORE) {
			breakouts.push({ ...row, why: whyOf(last.sums, x.now, true), by: up });
		}
		if (down >= MOVED && settled * (last.score - x.score) >= MOVED_SCORE) {
			declines.push({ ...row, why: whyOf(last.sums, x.now, false), by: down });
		}
	}
	const most = (list: Moved[]) =>
		list
			.sort((a, b) => b.by - a.by)
			.slice(0, LIST)
			.map(({ by: _by, ...x }) => x);

	const rookies = men
		.filter(
			(x) =>
				x.p.draft.year === season - 1 &&
				x.before.size === 0 &&
				x.score >= A_ROOKIE,
		)
		.sort(
			(a, b) =>
				b.score * Math.min(1, b.now.gp / (0.6 * gp || 1)) -
				a.score * Math.min(1, a.now.gp / (0.6 * gp || 1)),
		)
		.slice(0, LIST)
		.map((x) => ({
			...man(x),
			...(x.p.draft.round === 1 && x.p.draft.pick > 0
				? { pick: x.p.draft.pick }
				: {}),
		}));
	return {
		breakouts: most(breakouts),
		declines: most(declines),
		rookies,
		byPid: new Map(men.map((x) => [x.p.pid, man(x)])),
	};
};

// --------------------------------------------------------------------- GAMES
type Result = { day: number; order: number; won: boolean; opp: number };

const gamesSoFar = (games: Game[], clubName: (tid: number) => string) => {
	const results = new Map<number, Result[]>();
	const best: (SeasonSoFar["bestGames"][number] & {
		score: number;
		opp: number;
		own: string;
		pts: number;
		doubles: number;
		fg: string;
		playoffs: boolean;
		order: number;
	})[] = [];
	const outs = new Map<
		number,
		{
			name: string;
			tid: number;
			missed: number;
			won: number;
			lost: number;
			out: boolean;
		}
	>();
	for (const game of games) {
		const day = game.day ?? 0;
		const order = game.date === undefined ? day : DATE_ORDER(game.date);
		const winner = getWinner(game.teams);
		for (const i of [0, 1] as const) {
			const t = game.teams[i];
			const opp = game.teams[1 - i]!;
			const won = winner === i;
			if (!game.playoffs) {
				results
					.getOrInsertComputed(t.tid, () => [])
					.push({ day, order, won, opp: opp.tid });
			}
			for (const p of t.players) {
				if (p.min > 0) {
					const had = outs.get(p.pid);
					if (had) {
						had.out = false;
					}
					const score = helpers.gameScore(p as any);
					if (score < 25) {
						continue;
					}
					const reb = (p.orb ?? 0) + (p.drb ?? 0);
					const parts = [`${p.pts} points`];
					for (const [n, word, min] of [
						[reb, "rebounds", 8],
						[p.ast, "assists", 7],
						[p.stl, "steals", 5],
						[p.blk, "blocks", 5],
						[p.tp, "threes", 8],
					] as const) {
						if ((n ?? 0) >= min) {
							parts.push(`${n} ${word}`);
						}
					}
					best.push({
						pid: p.pid,
						name: p.name,
						tid: t.tid,
						gid: game.gid,
						line:
							parts.length === 1
								? parts[0]!
								: `${parts.slice(0, -1).join(", ")} and ${parts.at(-1)}`,
						result: `${won ? "a win over" : "a loss to"} the ${clubName(opp.tid)}`,
						own: `${clubName(t.tid)} ${t.pts}, ${clubName(opp.tid)} ${opp.pts}`,
						...(game.date === undefined ? {} : { date: game.date }),
						day,
						order,
						opp: opp.tid,
						score: score * (game.playoffs ? 1.12 : 1) * (won ? 1 : 0.93),
						pts: p.pts,
						fg: `${p.fg}-${p.fga} shooting`,
						doubles: [p.pts, reb, p.ast, p.stl ?? 0, p.blk ?? 0].filter(
							(n) => n >= 10,
						).length,
						playoffs: !!game.playoffs,
					});
				} else if (!game.playoffs && (p.injury?.gamesRemaining ?? 0) > 0) {
					const row = outs.getOrInsertComputed(p.pid, () => ({
						name: p.name,
						tid: t.tid,
						missed: 0,
						won: 0,
						lost: 0,
						out: true,
					}));
					row.tid = t.tid;
					row.missed += 1;
					row.out = true;
					if (winner !== -1) {
						row[won ? "won" : "lost"] += 1;
					}
				}
			}
		}
	}
	best.sort((a, b) => b.score - a.score);
	return { results, best, outs };
};
type BestGame = ReturnType<typeof gamesSoFar>["best"][number];

// How a game was won, by the shots that decided it: at the buzzer, in the last
// seconds, after overtime, in the playoffs.
const finish = (game: Game) => {
	const late = (game.clutchPlays ?? []).some((text) =>
		/game-winning/.test(text),
	);
	if (!late) {
		return 0;
	}
	const text = game.clutchPlays!.join(" ");
	const left = /with (\d+(?:\.\d+)?) seconds? remaining/.exec(text);
	return (
		(/at the buzzer|no time/.test(text)
			? 3
			: left && Number(left[1]) <= 3
				? 2
				: 1) +
		Math.min(2, game.overtimes ?? 0) +
		(game.playoffs ? 2 : 0)
	);
};

// A great game as a story, for as long as it is one.
const gameStory = (x: BestGame): SoFarStory => ({
	key: `best${x.gid}-${x.pid}`,
	kind: "game",
	headline:
		x.pts >= 45 || x.doubles < 3
			? `${x.name} scores ${x.pts}${x.playoffs ? " in playoff game" : ""}`
			: `${x.name} has ${x.line}`,
	detail: `${x.pts >= 45 || x.doubles < 3 ? `${x.line === `${x.pts} points` ? x.fg : x.line}. ` : ""}${x.own}`,
	weight: 1.7 * x.score - 30,
	lasts: 0.85,
	tids: [x.tid, x.opp],
	man: { pid: x.pid, name: x.name, tid: x.tid },
	link: { type: "game", gid: x.gid, tid: x.tid },
	...(x.date === undefined ? {} : { date: x.date }),
});

// A team's runs, each told once, at its longest.
const LONG_RUN = { won: 7, lost: 8 };
const runsOf = (
	results: Map<number, Result[]>,
	clubName: (tid: number) => string,
) => {
	const out: { order: number; day: number; story: SoFarStory }[] = [];
	for (const [tid, list] of results) {
		let n = 0;
		for (const [i, { won }] of list.entries()) {
			n = i > 0 && list[i - 1]!.won === won ? n + 1 : 1;
			const next = list[i + 1];
			if (n < LONG_RUN[won ? "won" : "lost"] || next?.won === won) {
				continue;
			}
			const last = list[i]!;
			out.push({
				order: last.order,
				day: last.day,
				story: {
					key: `run${tid}-${last.day}`,
					kind: "streak",
					headline: `${clubName(tid)} ${won ? "win" : "lose"} ${n} straight`,
					detail: next ? `Ended by ${clubName(next.opp)}` : "Still going",
					weight: won ? 14 + 2.4 * n : 12 + 1.8 * n,
					tids: [tid],
					link: { type: "team", tid },
				},
			});
		}
	}
	return out;
};

// --------------------------------------------------------------------- TEAMS
// Better or worse than was expected of them, by this much of a season's games.
const NOT_EXPECTED = 0.07;

const teamsSoFar = (
	rows: TeamSeason[],
	before: Map<number, TeamSeason>,
	numGames: number,
) => {
	const confs = new Map(g.get("confs").map((c) => [c.cid, c.name]));
	const teams = rows.map((ts) => {
		const gp = ts.won + ts.lost + ts.tied + ts.otl;
		const last = before.get(ts.tid);
		const lastGp = last ? last.won + last.lost + last.tied + last.otl : 0;
		const picked = ts.preseasonOdds?.winTotal;
		const lost = ts.lost + ts.otl;
		const pct = gp > 0 ? (ts.won + 0.5 * ts.tied) / gp : 0.5;
		// (Without a line on them, a good team is expected back nearer the pack.)
		const expected =
			picked !== undefined
				? picked / numGames
				: last && lastGp > 0
					? 0.5 + 0.6 * (last.won / lastGp - 0.5)
					: undefined;
		const team: SoFarTeam = {
			tid: ts.tid,
			name: ts.name ?? g.get("teamInfoCache")[ts.tid]?.name ?? "",
			conf: confs.get(ts.cid),
			won: ts.won,
			lost,
			...(last && lastGp > 0
				? { last: `${last.won}-${last.lost + last.otl}` }
				: {}),
			...(picked === undefined ? {} : { picked }),
			...(gp > 0 ? { pace: Math.round(pct * numGames) } : {}),
		};
		return {
			team,
			gp,
			pct,
			by:
				expected === undefined ? 0 : (pct - expected) * settledAt(gp, numGames),
		};
	});
	const order = [...teams].sort(
		(a, b) => b.pct - a.pct || b.team.won - a.team.won,
	);
	const leaders = order
		.filter(
			(x, i) =>
				x.gp > 0 &&
				(i === 0 ||
					order.findIndex((y) => y.team.conf === x.team.conf) === i ||
					x.pct === order[0]!.pct),
		)
		.map((x) => x.team);
	const off = (sign: 1 | -1) =>
		teams
			// (The best team there is surprises nobody by winning: it leads the
			// page already.)
			.filter(
				(x) => sign * x.by >= NOT_EXPECTED && !(sign === 1 && x === order[0]),
			)
			.sort((a, b) => sign * (b.by - a.by))
			.slice(0, LIST)
			.map((x) => x.team);
	return { teams, order, leaders, surprises: off(1), letdowns: off(-1) };
};

const playoffsSoFar = async (
	bracket: PlayoffSeries | undefined,
	season: number,
	teamOf: (tid: number) => SoFarTeam | undefined,
) => {
	const series = bracket?.series ?? [];
	const round = bracket?.currentRound ?? -1;
	const matchups = series[round];
	if (!matchups || matchups.length === 0) {
		return {};
	}
	const need = helpers.numGamesToWinRound(round, season);
	const last = round === series.length - 1;
	const left: SoFarTeam[] = [];
	for (const { home, away } of matchups) {
		for (const [mine, theirs] of [
			[home, away],
			[away, home],
		]) {
			const team = mine ? teamOf(mine.tid) : undefined;
			if (team && !(theirs && theirs.won >= need)) {
				left.push(team);
			}
		}
	}
	const { home, away } = matchups[0]!;
	if (last && away) {
		const [a, b] = [teamOf(home.tid), teamOf(away.tid)];
		if (a && b) {
			const done = home.won >= need || away.won >= need;
			if (done) {
				const homeWon = home.won >= need;
				return {
					champion: {
						team: homeWon ? a : b,
						opp: homeWon ? b : a,
						games: home.won + away.won,
					},
				};
			}
			return {
				playoffs: {
					round: "Finals",
					left,
					finals: {
						teams: [a, b] as [SoFarTeam, SoFarTeam],
						won: [home.won, away.won] as [number, number],
					},
				},
			};
		}
	}
	const label = await roundLabel(season, round, series.length, undefined);
	return { playoffs: { round: label.toLowerCase(), left } };
};

// ------------------------------------------------------------------- STORIES
const SUMMER_KINDS = new Set<NewsKind>([
	"trade",
	"signing",
	"draft",
	"retired",
	"team",
	"league",
]);
// Somebody new for a team: not a man let go, nor one kept.
const isMove = (s: HubNews) =>
	s.kind === "trade" ||
	(s.kind === "signing" &&
		!s.key.startsWith("release") &&
		!/ extension /.test(s.headline));
const NOT_TOLD = new Set<NewsKind>(["rumor", "streak"]);

const partOf = (day: NewsDay): SoFarGroup["part"] =>
	day.phase === undefined
		? undefined
		: day.phase === PHASE.PRESEASON
			? "preseason"
			: "after";

const byTime = (days: NewsDay[]) => {
	const out: SoFarGroup[] = [];
	for (const day of days) {
		const part = partOf(day);
		const month = part ? undefined : day.date?.slice(0, 7);
		const stretch =
			part || month ? undefined : Math.floor(((day.day ?? 1) - 1) / STRETCH);
		const key = part ?? month ?? `days${stretch}`;
		let group = out.find((x) => x.key === key);
		if (!group) {
			group = {
				key,
				...(part ? { part } : {}),
				...(month ? { month } : {}),
				...(stretch === undefined
					? {}
					: {
							days: [stretch * STRETCH + 1, (stretch + 1) * STRETCH] as [
								number,
								number,
							],
						}),
				stories: [],
			};
			out.push(group);
		}
		group.stories.push(...day.stories);
	}
	return out;
};

// (The order they happened in, the newest first.)
const inOrder = <T extends HubNews>(stories: T[], most: number) => {
	const picked = new Set(biggest(stories, most));
	return stories.filter((x) => picked.has(x));
};

export const getSeasonSoFar = async ({
	gate,
	liveShown,
	season,
}: {
	gate?: LiveGate;
	liveShown?: LiveShown;
	season: number;
}): Promise<SeasonSoFar> => {
	const numGames = g.get("numGames", season);
	const current = season === g.get("season");
	const phase = !current ? Infinity : (gate?.phase ?? g.get("phase"));
	const ended = phase > PHASE.PLAYOFFS && !liveShown?.seasonEnd;

	// ---- its teams
	const rowsOf = async (year: number) =>
		(await idb.merged.teamSeasons.getAll({ season: year })).filter(
			(ts) => !isSchoolTid(ts.tid),
		);
	const before = new Map((await rowsOf(season - 1)).map((ts) => [ts.tid, ts]));
	const { teams, order, leaders, surprises, letdowns } = teamsSoFar(
		(await rowsOf(season)).map((ts) =>
			liveShown ? liveShown.teamSeason(ts) : ts,
		),
		before,
		numGames,
	);
	const teamByTid = new Map(teams.map((x) => [x.team.tid, x.team]));
	const teamOf = (tid: number) => teamByTid.get(tid);
	const clubName = (tid: number) => teamOf(tid)?.name ?? "";
	const gps = teams.map((x) => x.gp).sort((a, b) => a - b);
	const gp = gps[Math.floor(gps.length / 2)] ?? 0;

	const settled = settledAt(gp, numGames);

	const bracket = await idb.merged.playoffSeries.get(season);
	const { champion: won, playoffs } =
		phase >= PHASE.PLAYOFFS
			? await playoffsSoFar(
					bracket && liveShown ? liveShown.playoffSeries(bracket) : bracket,
					season,
					teamOf,
				)
			: {};

	// ---- its games
	const games = (await idb.merged.games.getAll({ season }))
		.filter(
			(x) =>
				!gate?.hidden.has(x.gid) &&
				x.won !== undefined &&
				x.lost !== undefined &&
				x.teams[0].tid >= 0 &&
				x.teams[1].tid >= 0,
		)
		.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid);
	const { results, best, outs } = gamesSoFar(games, clubName);
	const lastGame = games.at(-1);
	const now = lastGame && {
		day: lastGame.day ?? 0,
		...(lastGame.date === undefined ? {} : { date: lastGame.date }),
	};
	const nights = [
		...new Set(
			games.map((x) =>
				x.date === undefined ? (x.day ?? 0) : DATE_ORDER(x.date),
			),
		),
	];

	// ---- its players
	const { breakouts, declines, rookies, byPid } = await playersSoFar(
		season,
		gp,
		numGames,
		liveShown,
	);

	// ---- the awards, or the races for them
	const races: SeasonSoFar["races"] = [];
	let mvp: SoFarMan | undefined;
	const awards = ended ? await idb.merged.awards.get(season) : undefined;
	if (awards) {
		for (const award of awards.awards) {
			// (A series' own: only the finals'.)
			const series = typeof award.statRange === "number";
			if (
				award.numTeams !== undefined ||
				(award.group !== undefined && !series) ||
				(series && award.statRange !== -1)
			) {
				continue;
			}
			const pid = award.winner[0]?.pid;
			const man = pid === undefined ? undefined : byPid.get(pid);
			if (man && series) {
				mvp ??= man;
			} else if (man && award.statRange === undefined) {
				races.push({
					key: award.shortName.toLowerCase(),
					name: award.name,
					men: [man],
				});
			}
		}
	} else if (current && gp > 0) {
		for (const race of await awardRacesNow(season, liveShown)) {
			races.push({
				key: race.key,
				name: race.name,
				men: race.rows
					.slice(0, 3)
					.flatMap((p: { pid: number }) => byPid.get(p.pid) ?? []),
			});
		}
	}

	// ---- its news
	const told = new Set(
		games
			.map((x) => ({ x, n: finish(x) }))
			.filter(({ n }) => n > 0)
			.sort((a, b) => b.n - a.n)
			.slice(0, FINISHES)
			.map(({ x }) => x.gid),
	);
	const lately = nights.at(-LAST_NIGHTS) ?? nights[0] ?? 0;
	for (const x of games) {
		if ((x.date === undefined ? (x.day ?? 0) : DATE_ORDER(x.date)) >= lately) {
			told.add(x.gid);
		}
	}
	const common = { userTid: undefined, floor: 14, nights: Infinity };
	const { days } = await newsFeed({
		...common,
		season,
		gate,
		liveShown,
		since: -Infinity,
		gamesTold: told,
	});
	const lastDay = nights.at(-1) ?? 0;
	const dayAt = (order: number): NewsDay => {
		let day = days.find((x) => x.order === order);
		if (!day) {
			const game = games.find(
				(x) =>
					(x.date === undefined ? (x.day ?? 0) : DATE_ORDER(x.date)) === order,
			)!;
			day = {
				key: game.date ?? `day${game.day}`,
				order,
				...(game.date === undefined ? { day: game.day } : { date: game.date }),
				stories: [],
			};
			days.push(day);
		}
		return day;
	};
	// (Its great games, unless the night they were on is told as it was.)
	for (const x of best.slice(0, 40)) {
		const day = dayAt(x.order);
		if (!day.stories.some((s) => s.game?.gid === x.gid)) {
			day.stories.push(gameStory(x));
		}
	}
	for (const { order, story } of runsOf(results, clubName)) {
		dayAt(order).stories.push(story);
	}
	days.sort((a, b) => b.order - a.order);

	const phaseNow = Number.isFinite(phase) ? phase : PHASE.FREE_AGENCY;
	const ageOf = (day: NewsDay) =>
		day.phase === undefined
			? lastDay -
				day.order +
				DAYS_A_PART * Math.max(0, phaseNow - PHASE.PLAYOFFS)
			: day.phase === PHASE.PRESEASON
				? nights.length + 1
				: DAYS_A_PART * Math.max(0, phaseNow - day.phase);
	const scale = await fameScale(false);
	const ofYear: SoFarStory[] = [];
	for (const day of days) {
		const age = ageOf(day);
		// (A series won is the story of the game that won it, which says how.)
		const series = day.stories.filter(
			(s) => s.topic === "series" && s.kind === "playoffs" && !s.lasts,
		);
		for (const s of day.stories) {
			const won =
				s.game &&
				series.find((x) => x.tids.every((tid) => s.tids.includes(tid)));
			if (won && s.note) {
				won.note = s.note;
				won.link = s.link;
			}
		}
		day.stories = day.stories
			.filter(
				(s) =>
					!NOT_TOLD.has(s.kind) &&
					!(
						s.game &&
						series.some((x) => x.tids.every((tid) => s.tids.includes(tid)))
					),
			)
			.concat(day.stories.filter((s) => s.key.startsWith("run")))
			.map((s): SoFarStory => {
				const since =
					isMove(s) && day.phase === undefined
						? (results.get(s.tids[0]!) ?? []).filter((r) => r.order > day.order)
						: [];
				const wins = since.filter((r) => r.won).length;
				return {
					...s,
					// (A game's own scale runs higher than the rest of the news'.)
					weight: s.game ? Math.min(GAME_MOST, s.weight) : s.weight,
					...(day.date === undefined
						? day.day === undefined
							? {}
							: { day: day.day }
						: { date: day.date }),
					...(since.length >= 5
						? {
								since: {
									name: clubName(s.tids[0]!),
									won: wins,
									lost: since.length - wins,
								},
							}
						: {}),
					...(day.phase === undefined &&
					day.order === lastDay &&
					nights.length > LAST_NIGHTS &&
					phase <= PHASE.PLAYOFFS
						? { fresh: true }
						: {}),
				};
			});
		for (const s of day.stories) {
			ofYear.push({ ...s, weight: yearWeight(s, age, settled) });
		}
	}
	const top = biggest(stillNews(ofYear, !!awards), TOP);
	const moves = ofYear
		.filter(isMove)
		.sort((a, b) => b.weight - a.weight)
		.filter((s) => s.weight >= 28)
		.slice(0, LIST);

	const timeline = byTime(days).map((group) => ({
		...group,
		stories: inOrder(
			group.stories.map((s) => ({
				...s,
				weight: s.weight * (0.4 + 0.6 * lastsOf(s)),
			})),
			group.part === "after" ? SUMMER : A_MONTH,
		),
	}));
	let summerMove: NewsStory | undefined;
	// The summer before it, which made its teams.
	if (season > g.get("startingSeason")) {
		const { days: summer } = await newsFeed({
			...common,
			season: season - 1,
			kinds: SUMMER_KINDS,
			since: AFTER_SEASON,
		});
		summerMove = summer
			.flatMap((day) => day.stories)
			.filter(isMove)
			.sort((a, b) => b.weight - a.weight)[0];
		timeline.push({
			key: "summer",
			part: "summer",
			stories: inOrder(
				summer.flatMap((day) => day.stories),
				SUMMER,
			),
		});
	}

	// ---- who has been missed
	const absences: (SeasonSoFar["absences"][number] & { weight: number })[] = [];
	for (const [pid, x] of outs) {
		const p = x.missed >= 5 ? await idb.merged.players.get(pid) : undefined;
		const fame = p
			? scale(
					current
						? p.valueFuzz
						: (p.ratings.findLast((r) => r.season === season)?.ovr ?? 0),
				)
			: 0;
		if (fame >= 13) {
			absences.push({
				...x,
				pid,
				team: `the ${clubName(x.tid)}`,
				weight: x.missed * fame,
			});
		}
	}
	absences.sort((a, b) => b.weight - a.weight);

	const userTid = g.get("userTid", season);
	const mine = teamOf(userTid);
	const rounds = g.get("numGamesPlayoffSeries", season - 1).length;
	const champions = [...before.values()].find(
		(ts) => rounds > 0 && ts.playoffRoundsWon === rounds,
	);
	const defending = champions && teamOf(champions.tid);
	const favorite = [...teams]
		.filter((x) => x.team.picked !== undefined)
		.sort((a, b) => b.team.picked! - a.team.picked!)[0]?.team;
	const out: Omit<SeasonSoFar, "words"> = {
		season,
		gp,
		settled,
		now,
		...(favorite ? { favorite } : {}),
		...(defending ? { defending } : {}),
		...(summerMove ? { summerMove } : {}),
		over: !!won || ended,
		awardsGiven: !!awards,
		...(won ? { champion: { ...won, ...(mvp ? { mvp } : {}) } } : {}),
		...(playoffs ? { playoffs } : {}),
		leaders,
		surprises,
		letdowns,
		races,
		breakouts,
		declines,
		rookies,
		bestGames: best.slice(0, LIST).map((x) => ({
			pid: x.pid,
			name: x.name,
			tid: x.tid,
			gid: x.gid,
			line: x.line,
			result: x.result,
			...(x.date === undefined ? {} : { date: x.date }),
			day: x.day,
		})),
		moves,
		absences: absences.slice(0, LIST).map(({ weight: _w, ...x }) => x),
		top,
		timeline: timeline.filter((x) => x.stories.length > 0),
		...(mine
			? {
					user: {
						...mine,
						place:
							order
								.filter((x) => x.team.conf === mine.conf)
								.findIndex((x) => x.team.tid === userTid) + 1,
					},
				}
			: {}),
	};
	return { ...out, words: words(out) };
};
