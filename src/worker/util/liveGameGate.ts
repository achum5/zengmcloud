// WHAT A LIVE GAME HIDES, ON SCREEN ONLY.
//
// In a shared league a game being live simmed is played in full the moment it
// tips off: the result is saved and goes up to the cloud like any other, and
// every device has it within seconds. Nothing here changes that. What this
// decides is what the pages SHOW while the game is still being played out on
// somebody's screen, so it looks like a game in progress everywhere: LIVE on
// the schedules, no final in the box score, standings and bracket as they were
// going in, and nothing the game gave rise to (the next playoff day, a series
// ending) until the final buzzer on the screen playing it.
//
// Which games, from liveSpoilers.ts:
// - `watching`: this device's own live game, or the one it is watching. Hidden
//   till it has played out on this screen, whatever else happens.
// - `room`: every other game a league mate is playing live. Hidden till it is
//   over on theirs - except in the regular season once the league has played
//   past its day (a day sim doesn't wait for a live game, and the day after's
//   results would give it away anyway). In the playoffs nothing is simmed past
//   a live game (see liveGameHoldingDay in sync/connect.ts).
//
// And the phase: the regular season's last tip-off starts the playoffs, the
// Finals' last one ends the season (the title, the awards, retirements, the
// draft lottery), all at once. While that game is still on, the phase shown
// is the one it tipped off in (`phase` below; getPhaseShown).

import { PHASE } from "../../common/constants.ts";
import { isCollegeGid, sidOfTid } from "../../common/college.ts";
import { idb } from "../db/index.ts";
import { liveClockGame } from "./clockGames.ts";
import g from "./g.ts";
import {
	linksAGame,
	liveEventMark,
	liveSpoilerSets,
	gamesLinked,
	liveSpoilerGids,
	mentionsHiddenGame,
	noteLiveEventMark,
} from "./liveSpoilers.ts";
import getWinner from "../../common/getWinner.ts";
import type { GameResult } from "./gameResult.ts";
import type { CollegePlayoffSeries } from "../../common/collegePlayoffSeries.ts";
import type {
	EventBBGM,
	Game,
	Phase,
	PlayoffSeries,
} from "../../common/types.ts";

type GameTeam = Game["teams"][number];

export type LiveGate = {
	hidden: ReadonlySet<number>;
	// The playoff day a hidden game is on, while it's the last one played. What
	// the app works out at tip-off of a day's last game - the next day's games -
	// is on a later day, so nothing past this one is shown yet.
	dayCutoff: number | undefined;
	// This season's rows of the hidden games played here.
	games: ReadonlyMap<number, Game>;
	// The phase a hidden game tipped off in, when its tip-off moved the
	// league's on (phaseAtTipOff). Undefined: the phase shown is the real one.
	phase: Phase | undefined;
};

const NO_GATE: LiveGate = {
	hidden: new Set(),
	dayCutoff: undefined,
	games: new Map(),
	phase: undefined,
};

// The phase to show while these hidden games are on, where it isn't the real
// one: a playoff game with the league past the playoffs (the Finals' last game
// won the title at its tip-off), a regular season game with the league in the
// playoffs (the regular season's last game started them). Pure, for the tests.
export const phaseAtTipOff = (
	phase: Phase,
	games: Iterable<Pick<Game, "playoffs">>,
	hadTradeDeadline: boolean,
): Phase | undefined => {
	let shown: Phase | undefined;
	for (const game of games) {
		let atTipOff: Phase | undefined;
		if (game.playoffs) {
			if (phase > PHASE.PLAYOFFS) {
				atTipOff = PHASE.PLAYOFFS;
			}
		} else if (phase >= PHASE.PLAYOFFS) {
			atTipOff = hadTradeDeadline
				? PHASE.AFTER_TRADE_DEADLINE
				: PHASE.REGULAR_SEASON;
		}
		if (atTipOff !== undefined) {
			shown = shown === undefined || atTipOff < shown ? atTipOff : shown;
		}
	}
	return shown;
};

// Whether a hidden game is on the last day the league has played: only then is
// what its tip-off worked out - the next day, the next phase - still to come.
// Once a later day has been played, the league is on that one, and a game this
// screen is still in (or never got to the end of) hides itself and nothing
// else (Alex 2026-12-29: one from Wednesday had the Daily Schedule open on
// opening night on the Saturday).
const onLastDay = (
	row: Pick<Game, "day">,
	maxPlayedDay: () => number | undefined,
) => row.day !== undefined && row.day >= (maxPlayedDay() ?? -Infinity);

// The rule above, given the games' rows (where this device has them) and the
// latest (pro) day of the season played. Pure, for the tests.
export const decideLiveGate = ({
	watching,
	room,
	rows,
	maxPlayedDay,
}: {
	watching: ReadonlySet<number>;
	room: ReadonlySet<number>;
	rows: ReadonlyMap<number, Pick<Game, "day" | "playoffs">>;
	maxPlayedDay: () => number | undefined;
}): { hidden: Set<number>; dayCutoff: number | undefined } => {
	const hidden = new Set(watching);
	for (const gid of room) {
		if (hidden.has(gid)) {
			continue;
		}
		const row = rows.get(gid);
		if (row && !row.playoffs && row.day !== undefined && !isCollegeGid(gid)) {
			const maxDay = maxPlayedDay();
			if (maxDay !== undefined && maxDay > row.day) {
				continue;
			}
		}
		hidden.add(gid);
	}
	// (A college game's day is on the college calendar, not the pro days
	// these cut off.)
	let dayCutoff: number | undefined;
	for (const gid of hidden) {
		const row = rows.get(gid);
		if (row?.playoffs && !isCollegeGid(gid) && onLastDay(row, maxPlayedDay)) {
			dayCutoff = row.day;
		}
	}
	return { hidden, dayCutoff };
};

// Never throws: it is asked in the middle of a sim (game/play.ts) and by
// every page. On any trouble every live game is simply hidden, rows unknown.
export const getLiveGate = async (): Promise<LiveGate> => {
	const { watching, room } = liveSpoilerSets();
	if (watching.size === 0 && room.size === 0) {
		return NO_GATE;
	}
	try {
		const gate = await readLiveGate(watching, room);
		lastPhaseShown = { key: setsKey(watching, room), phase: gate.phase };
		return gate;
	} catch (error) {
		console.error("Live game gate failed", error);
		return {
			hidden: new Set([...watching, ...room]),
			dayCutoff: undefined,
			games: new Map(),
			phase: undefined,
		};
	}
};

// The phase as the screen should have it (see phaseAtTipOff). For pages and
// the header only: anything that decides something reads g's.
export const getPhaseShown = async (): Promise<Phase> =>
	(await getLiveGate()).phase ?? g.get("phase");

// The same, for code that can't wait (a page's processInputs): as the gate
// last worked it out, while the same games are live; otherwise the real one.
let lastPhaseShown: { key: string; phase: Phase | undefined } | undefined;
const setsKey = (watching: ReadonlySet<number>, room: ReadonlySet<number>) =>
	`${[...watching].sort((a, b) => a - b).join(",")}|${[...room]
		.sort((a, b) => a - b)
		.join(",")}`;
export const phaseShownNow = (): Phase => {
	const { watching, room } = liveSpoilerSets();
	if (
		(watching.size > 0 || room.size > 0) &&
		lastPhaseShown?.phase !== undefined &&
		lastPhaseShown.key === setsKey(watching, room)
	) {
		return lastPhaseShown.phase;
	}
	return g.get("phase");
};

const readLiveGate = async (
	watching: ReadonlySet<number>,
	room: ReadonlySet<number>,
): Promise<LiveGate> => {
	const season = g.get("season");
	const rows = new Map<number, Game>();
	for (const gid of new Set([...watching, ...room])) {
		// (A college game's is on disk once saved.)
		const game = await idb.merged.games.get(gid);
		if (game && game.season === season) {
			// (A copy: the pages working from these can never touch the
			// cache's own row, which is what gets saved and synced.)
			rows.set(gid, structuredClone(game));
		}
	}

	// (The pros' days only: a college game's is on the college calendar.)
	let maxDay: number | undefined;
	let maxDayLoaded = false;
	const seasonGames = [...rows.keys()].some((gid) => !isCollegeGid(gid))
		? await idb.cache.games.getAll()
		: [];
	const maxPlayedDay = () => {
		if (!maxDayLoaded) {
			maxDayLoaded = true;
			for (const game of seasonGames) {
				if (
					game.season === season &&
					game.day !== undefined &&
					(maxDay === undefined || game.day > maxDay) &&
					!isCollegeGid(game.gid)
				) {
					maxDay = game.day;
				}
			}
		}
		return maxDay;
	};

	const { hidden, dayCutoff } = decideLiveGate({
		watching,
		room,
		rows,
		maxPlayedDay,
	});
	for (const gid of rows.keys()) {
		if (!hidden.has(gid)) {
			rows.delete(gid);
		}
	}
	const holding = [...rows].filter(
		([gid, row]) => isCollegeGid(gid) || onLastDay(row, maxPlayedDay),
	);
	const phase = phaseAtTipOff(
		g.get("phase"),
		holding.map(([, row]) => row),
		g.get("tradeDeadline") < 1,
	);
	// (The regular season's last game, whose tip-off drew up the playoffs: the
	// first night of them is a day the screen hasn't got to yet either.)
	let cutoff = dayCutoff;
	if (phase !== undefined && phase < PHASE.PLAYOFFS) {
		for (const [gid, row] of holding) {
			if (!row.playoffs && row.day !== undefined && !isCollegeGid(gid)) {
				cutoff = cutoff === undefined ? row.day : Math.min(cutoff, row.day);
			}
		}
	}
	return { hidden, dayCutoff: cutoff, games: rows, phase };
};

// Today on the calendar as the screen should have it: while a playoff game is
// still being played live, its night. The next one - worked out at its
// tip-off - is not shown yet. Pure: today is getCalendarDate's.
export const nightShown = (
	today: string | undefined,
	gate: Pick<LiveGate, "dayCutoff" | "games">,
) => {
	if (gate.dayCutoff !== undefined) {
		for (const game of gate.games.values()) {
			if (game.day === gate.dayCutoff && game.date !== undefined) {
				return game.date;
			}
		}
	}
	return today;
};

// A team in a game row as it stood going in: the row stores records and the
// series standing as they were AFTER the game, its result already counted.
export const teamGoingIn = <
	T extends Pick<GameTeam, "won" | "lost" | "tied" | "otl" | "playoffs">,
>(
	game: Pick<Game, "teams" | "overtimes">,
	i: 0 | 1,
	t: T,
	otlSetting: boolean,
): T => {
	const winner = getWinner(game.teams);
	const out = { ...t };
	if (winner === -1) {
		if (out.tied !== undefined) {
			out.tied = Math.max(0, out.tied - 1);
		}
	} else if (winner === i) {
		if (out.won !== undefined) {
			out.won = Math.max(0, out.won - 1);
		}
	} else if (otlSetting && game.overtimes > 0 && out.otl !== undefined) {
		out.otl = Math.max(0, out.otl - 1);
	} else if (out.lost !== undefined) {
		out.lost = Math.max(0, out.lost - 1);
	}
	if (out.playoffs) {
		out.playoffs = {
			...out.playoffs,
			won: Math.max(0, out.playoffs.won - (winner === i ? 1 : 0)),
			lost: Math.max(
				0,
				out.playoffs.lost - (winner !== -1 && winner !== i ? 1 : 0),
			),
		};
	}
	return out;
};

// A team's regular season record with the hidden games taken back out, for
// pages that show standings. The per-team deltas only: the season row itself
// is never touched.
export type RecordDelta = {
	won: number;
	lost: number;
	tied: number;
	otl: number;
	wonHome: number;
	lostHome: number;
	tiedHome: number;
	otlHome: number;
	wonAway: number;
	lostAway: number;
	tiedAway: number;
	otlAway: number;
	wonDiv: number;
	lostDiv: number;
	tiedDiv: number;
	otlDiv: number;
	wonConf: number;
	lostConf: number;
	tiedConf: number;
	otlConf: number;
	gp: number;
	pts: number;
	oppPts: number;
};

export const emptyDelta = (): RecordDelta => ({
	won: 0,
	lost: 0,
	tied: 0,
	otl: 0,
	wonHome: 0,
	lostHome: 0,
	tiedHome: 0,
	otlHome: 0,
	wonAway: 0,
	lostAway: 0,
	tiedAway: 0,
	otlAway: 0,
	wonDiv: 0,
	lostDiv: 0,
	tiedDiv: 0,
	otlDiv: 0,
	wonConf: 0,
	lostConf: 0,
	tiedConf: 0,
	otlConf: 0,
	gp: 0,
	pts: 0,
	oppPts: 0,
});

// Whether a game goes in its teams' won-lost records: the regular season's,
// and a school's postseason too (writeTeamStats' playoffsInRecord).
export const countsInRecord = (game: Pick<Game, "gid" | "playoffs">) =>
	!game.playoffs || isCollegeGid(game.gid);

export const recordDeltas = (
	games: Iterable<GameResult>,
	{
		otlSetting,
		divByTid,
		confByTid,
	}: {
		otlSetting: boolean;
		divByTid: ReadonlyMap<number, number>;
		confByTid: ReadonlyMap<number, number>;
	},
): Map<number, RecordDelta> => {
	const deltas = new Map<number, RecordDelta>();
	for (const game of games) {
		if (!countsInRecord(game)) {
			continue;
		}
		const winner = getWinner(game.teams);
		for (const i of [0, 1] as const) {
			const t = game.teams[i];
			const other = game.teams[i === 0 ? 1 : 0];
			if (t.tid < 0) {
				continue;
			}
			const d = deltas.get(t.tid) ?? emptyDelta();
			deltas.set(t.tid, d);
			const result =
				winner === -1
					? "tied"
					: winner === i
						? "won"
						: otlSetting && game.overtimes > 0
							? "otl"
							: "lost";
			d[result] += 1;
			// (A game on a neutral floor is neither side's home or road game, and
			// a postseason one isn't a conference game - as in writeTeamStats.)
			if (!game.neutralSite) {
				d[`${result}${i === 0 ? "Home" : "Away"}`] += 1;
			}
			if (!game.playoffs) {
				if (divByTid.get(t.tid) === divByTid.get(other.tid)) {
					d[`${result}Div`] += 1;
				}
				if (confByTid.get(t.tid) === confByTid.get(other.tid)) {
					d[`${result}Conf`] += 1;
				}
			}
			d.gp += 1;
			d.pts += t.pts;
			d.oppPts += other.pts;
		}
	}
	return deltas;
};

type ResultRow = { tid: number; result: 1 | 0 | -1 | "OTL" };

// "Won 3" / "Lost 1" / "None", and "7-3", from a team's games newest first -
// the same text team.getFormatted makes from the season row, for when the
// season row counts a game that isn't to be shown yet.
export const streakAndLastTen = (
	results: ResultRow["result"][],
): { streak: string; lastTen: string } => {
	let streak = 0;
	for (const r of results) {
		if (r === 0) {
			break;
		}
		const won = r === 1;
		if (streak === 0) {
			streak = won ? 1 : -1;
		} else if (won && streak > 0) {
			streak += 1;
		} else if (!won && streak < 0) {
			streak -= 1;
		} else {
			break;
		}
	}
	let w = 0;
	let l = 0;
	let otl = 0;
	let t = 0;
	for (const r of results.slice(0, 10)) {
		if (r === 1) {
			w += 1;
		} else if (r === -1) {
			l += 1;
		} else if (r === "OTL") {
			otl += 1;
		} else {
			t += 1;
		}
	}
	let lastTen = `${w}-${l}`;
	if (otl > 0) {
		lastTen += `-${otl}`;
	}
	if (t > 0) {
		lastTen += `-${t}`;
	}
	return {
		streak:
			streak === 0
				? "None"
				: streak > 0
					? `Won ${streak}`
					: `Lost ${Math.abs(streak)}`,
		lastTen,
	};
};

// One team's regular season results, newest first, leaving out hidden games.
export const teamResultsNewestFirst = (
	games: readonly GameResult[],
	tid: number,
	hidden: ReadonlySet<number>,
	otlSetting: boolean,
): ResultRow["result"][] =>
	games
		.filter(
			(game) =>
				countsInRecord(game) &&
				!hidden.has(game.gid) &&
				(game.teams[0].tid === tid || game.teams[1].tid === tid),
		)
		.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid)
		.map((game) => {
			const i = game.teams[0].tid === tid ? 0 : 1;
			const winner = getWinner(game.teams);
			if (winner === -1) {
				return 0;
			}
			if (winner === i) {
				return 1;
			}
			return otlSetting && game.overtimes > 0 ? "OTL" : -1;
		});

// A hidden game as a schedule row: the teams as they stood going in, the
// spread it was quoted at, and `live` so the page shows it in progress.
export const liveScheduleRow = (game: Game) => {
	const otlSetting = !!g.get("otl", game.season);
	const team = (i: 0 | 1) => {
		const t = game.teams[i];
		return teamGoingIn(
			game,
			i,
			{
				ovr: t.ovr ?? 0,
				tid: t.tid,
				won: t.won ?? 0,
				lost: t.lost ?? 0,
				tied: t.tied ?? 0,
				otl: t.otl ?? 0,
				playoffs: t.playoffs,
			},
			otlSetting,
		);
	};
	return {
		date: game.date,
		day: game.day ?? 0,
		finals: game.finals,
		forceWin: undefined,
		gid: game.gid,
		live: true as const,
		numGamesToWinSeries: game.numGamesToWinSeries,
		season: game.season,
		spread: game.spread,
		teams: [team(0), team(1)] as [
			ReturnType<typeof team>,
			ReturnType<typeof team>,
		],
	};
};

// The bracket as it stood before the hidden playoff games: each one's win and
// points out of its series, and every later round - drawn up only once this
// one was over, which took that game - empty again. A copy; the stored
// bracket is never touched. (Play-in games are left as they are.)
export const unplaySeries = <
	S extends {
		home: { tid: number; won: number; pts?: number; sPts?: number };
		away?: { tid: number; won: number; pts?: number; sPts?: number };
		gids?: number[];
	},
>(
	series: S[][],
	games: Iterable<Pick<Game, "gid" | "teams">>,
): S[][] => {
	let out = series;
	let copied = false;
	for (const game of games) {
		for (const [r, round] of out.entries()) {
			const i = round.findIndex((s) => s.gids?.includes(game.gid));
			if (i < 0) {
				continue;
			}
			if (!copied) {
				out = structuredClone(series);
				copied = true;
			}
			const s = out[r]![i]!;
			const winner = getWinner(game.teams);
			for (const t of game.teams) {
				const side =
					s.home.tid === t.tid
						? s.home
						: s.away?.tid === t.tid
							? s.away
							: undefined;
				if (!side) {
					continue;
				}
				if (winner !== -1 && game.teams[winner].tid === t.tid) {
					side.won = Math.max(0, side.won - 1);
				}
				if (side.pts !== undefined) {
					side.pts -= t.pts;
				}
				if (side.sPts !== undefined && t.sPts !== undefined) {
					side.sPts -= t.sPts;
				}
			}
			s.gids = s.gids!.filter((gid) => gid !== game.gid);
			if (s.gids.length === 0) {
				// (As a series is before its first game.)
				delete s.gids;
				s.home.pts = undefined;
				s.home.sPts = undefined;
				if (s.away) {
					s.away.pts = undefined;
					s.away.sPts = undefined;
				}
			}
			for (let later = r + 1; later < out.length; later++) {
				out[later] = [];
			}
			break;
		}
	}
	return out;
};

// The play-in as it stood before the hidden games: each one's result out of
// it, the last game of a play-in (drawn up from the first two's results) gone
// again when one of those is hidden, and the first round spot a hidden game's
// winner took waiting for it again. Copies; the stored rows are never
// touched. Pure, for the tests.
type PlayInSide = {
	tid: number;
	seed: number;
	won: number;
	pts?: number;
	sPts?: number;
	pendingPlayIn?: true;
};
export const unplayPlayIns = <
	S extends { home: PlayInSide; away?: PlayInSide },
	M extends { home: PlayInSide; away: PlayInSide; gids?: number[] },
>(
	firstRound: S[] | undefined,
	playIns: M[][] | undefined,
	games: Iterable<Pick<Game, "gid" | "teams">>,
): { firstRound: S[] | undefined; playIns: M[][] | undefined } => {
	if (!playIns) {
		return { firstRound, playIns };
	}
	let outRound = firstRound;
	let outPlayIns = playIns;
	let copied = false;
	for (const game of games) {
		for (const [i, playIn] of outPlayIns.entries()) {
			const j = playIn.findIndex((m) => m.gids?.includes(game.gid));
			if (j < 0) {
				continue;
			}
			if (!copied) {
				outPlayIns = structuredClone(playIns);
				outRound = firstRound ? structuredClone(firstRound) : undefined;
				copied = true;
			}
			const tournament = outPlayIns[i]!;
			const m = tournament[j]!;
			const winner = getWinner(game.teams);
			const winnerTid = winner === -1 ? undefined : game.teams[winner].tid;
			for (const side of [m.home, m.away]) {
				side.won = 0;
				side.pts = undefined;
				side.sPts = undefined;
			}
			delete m.gids;

			// Its last game waits on both of the first two.
			if (j < 2 && tournament.length > 2) {
				tournament.length = 2;
			}

			// The first game sends its winner to the spot of the play-in's top
			// team, the last game its winner to the spot of the second
			// (getPlayInTargetTid).
			const waiting =
				j === 0
					? tournament[0]!.home
					: j === 2
						? tournament[0]!.away
						: undefined;
			if (waiting && winnerTid !== undefined && outRound) {
				for (const matchup of outRound) {
					for (const type of ["home", "away"] as const) {
						const t = matchup[type];
						if (t && t.tid === winnerTid && !t.pendingPlayIn) {
							matchup[type] = {
								...t,
								...structuredClone(waiting),
								seed: t.seed,
								won: 0,
								pts: undefined,
								sPts: undefined,
								pendingPlayIn: true,
							};
						}
					}
				}
			}
			break;
		}
	}
	return { firstRound: outRound, playIns: outPlayIns };
};

// Whether a college tournament was drawn up after one of these games, from
// what it left: a conference's once its regular season is over (postseason.ts
// makeConfTourney), the national and second ones once every conference has its
// champion. (An event is drawn up before the season.)
export const drawnUpAfter = (
	{ cid, kind, nights }: CollegePlayoffSeries["college"],
	games: Iterable<Pick<Game, "gid" | "day" | "teams">>,
) => {
	const firstNight = nights?.[0]?.[0];
	if (kind === "event" || firstNight === undefined) {
		return false;
	}
	for (const game of games) {
		if (
			isCollegeGid(game.gid) &&
			game.day !== undefined &&
			game.day < firstNight &&
			(kind !== "confTourney" ||
				game.teams.some(
					({ tid }) => g.get("schoolInfoCache")[sidOfTid(tid)]?.cid === cid,
				))
		) {
			return true;
		}
	}
	return false;
};

// A college tournament (a row of its own, common/collegePlayoffSeries.ts) as
// it stood before the hidden games: its series, an event's placing games, the
// place in the round of 64 an opening game's winner took, and its champion and
// MVP while its final isn't over. A copy when anything changes. Pure, for the
// tests.
export const unplayCollegeTournament = <
	S extends Pick<CollegePlayoffSeries, "series" | "college">,
>(
	row: S,
	games: ReadonlyMap<number, Pick<Game, "gid" | "teams">>,
): S => {
	const roundOf = (rounds: PlayoffSeries["series"] | undefined) =>
		rounds?.findIndex((round) =>
			round.some((m) => m.gids?.some((gid) => games.has(gid))),
		) ?? -1;
	const { placing } = row.college;
	const played = [roundOf(row.series), roundOf(placing)].filter((r) => r >= 0);
	if (played.length === 0) {
		return row;
	}
	const first = Math.min(...played);
	// (Both halves of an event's next round come from the whole round before.)
	const upTo = <T>(rounds: T[][]) =>
		rounds.map((round, r) => (r > first ? [] : round));

	let series = upTo(unplaySeries(row.series, games.values()));
	if (row.college.kind === "ncaa" && first === 0) {
		// The round of 64 is there from the start, waiting on the opening games.
		const waiting = new Set(
			row.series[0]!.flatMap((m) =>
				m.away && m.gids?.some((gid) => games.has(gid))
					? [m.home.tid, m.away.tid]
					: [],
			),
		);
		series = series.with(
			1,
			(row.series[1] ?? []).map((m) => {
				if (!m.away || !waiting.has(m.away.tid)) {
					return m;
				}
				const { gids, ...rest } = m;
				return {
					...rest,
					home: { ...m.home, won: 0, pts: undefined },
					away: {
						tid: -1,
						cid: -1,
						seed: m.away.seed,
						won: 0,
						pendingPlayIn: true,
					},
				};
			}),
		);
	}

	const college = { ...row.college };
	if (placing) {
		college.placing = upTo(unplaySeries(placing, games.values()));
	}
	const final = series.at(-1)?.[0];
	if (!final || (final.home.won === 0 && !final.away?.won)) {
		delete college.champion;
		delete college.mvp;
	}
	return { ...row, series, college };
};

// THE BRACKET AS THE SCREEN HAS IT, with the games still being played live not
// played yet: each series as it stood going in (unplaySeries), the play-in and
// the spots it fills (unplayPlayIns), and the round the league is in - and no
// bracket at all while the regular season's last games, which draw it up, are
// still on. The row itself when nothing is live. Every page that shows a
// series, or who is in the playoffs, reads it through here (or liveShown's
// playoffSeries, the same).
export const unplayPlayoffSeries = <
	S extends Pick<PlayoffSeries, "currentRound" | "playIns" | "series">,
>(
	row: S,
	gate: Pick<LiveGate, "phase"> & {
		games: ReadonlyMap<number, Pick<Game, "gid" | "day" | "teams">>;
	},
): S | undefined => {
	const { college } = row as Partial<CollegePlayoffSeries>;
	if (!college && gate.phase !== undefined && gate.phase < PHASE.PLAYOFFS) {
		return;
	}
	if (gate.games.size === 0) {
		return row;
	}
	if (college) {
		if (drawnUpAfter(college, gate.games.values())) {
			return;
		}
		const shown = unplayCollegeTournament(
			row as S & CollegePlayoffSeries,
			gate.games,
		);
		return shown === row
			? row
			: {
					...shown,
					currentRound: Math.max(
						0,
						shown.series.findLastIndex((round) => round.length > 0),
					),
				};
	}

	let series = unplaySeries(row.series, gate.games.values());
	const { firstRound, playIns } = unplayPlayIns(
		series[0],
		row.playIns,
		gate.games.values(),
	);
	if (firstRound && firstRound !== series[0]) {
		series = [firstRound, ...series.slice(1)];
	}

	let { currentRound } = row;
	while (currentRound > 0 && (series[currentRound]?.length ?? 0) === 0) {
		currentRound -= 1;
	}
	if (
		currentRound === 0 &&
		playIns &&
		series[0]?.some(
			({ home, away }) => home.pendingPlayIn || away?.pendingPlayIn,
		)
	) {
		currentRound = -1;
	}

	return { ...row, series, playIns, currentRound };
};

// The college games still to come, without the ones a game still being played
// live has already put on the schedule (its winner's next game, a tournament
// drawn up from it). Pages only.
export const collegeScheduleGoingIn = async () => {
	const schedule = await idb.cache.collegeSchedule();
	const gate = await getLiveGate();
	if (![...gate.games.keys()].some(isCollegeGid)) {
		return schedule;
	}
	const gidsOf = (row: CollegePlayoffSeries | undefined) =>
		[...(row?.series ?? []), ...(row?.college.placing ?? [])].flatMap((round) =>
			round.flatMap((m) => m.gids ?? []),
		);
	const notYet = new Set<number>();
	for (const row of await idb.merged.playoffSeries.getCollege(
		g.get("season"),
	)) {
		const shown = new Set(gidsOf(unplayPlayoffSeries(row, gate)));
		for (const gid of gidsOf(row)) {
			if (!shown.has(gid)) {
				notYet.add(gid);
			}
		}
	}
	return schedule.filter((game) => !notYet.has(game.gid));
};

export const getPlayoffSeriesShown = async (season: number) => {
	const row = await idb.merged.playoffSeries.get(season);
	return row && season === g.get("season")
		? unplayPlayoffSeries(row, await getLiveGate())
		: row;
};

// A news story that gives away a game still being played live: one about the
// game itself (game stories link its box score), or the series it ended (a
// story with no game link naming both teams - the same two only ever meet
// once in a postseason; a story about one of the series' other games links
// that game, and is no secret).
//
// With `cutoffs` (liveEventCutoffs), also whatever came after its tip-off and
// was worked out by it - see eventAfterLiveTipOff.
export const eventGivesAwayLiveGame = (
	event: {
		eid?: number;
		text?: string;
		type: string;
		tids?: number[];
		season?: number;
	},
	gate: Pick<LiveGate, "hidden" | "games"> & { phase?: LiveGate["phase"] },
	cutoffs?: ReadonlyMap<number, number>,
): boolean => {
	if (gate.hidden.size === 0) {
		return false;
	}
	if (mentionsHiddenGame(event.text, gate.hidden)) {
		return true;
	}
	if (
		event.type === "playoffs" &&
		event.tids &&
		event.tids.length === 2 &&
		!linksAGame(event.text)
	) {
		for (const game of gate.games.values()) {
			if (
				game.playoffs &&
				(event.season === undefined || event.season === game.season) &&
				event.tids.includes(game.teams[0].tid) &&
				event.tids.includes(game.teams[1].tid)
			) {
				return true;
			}
		}
	}
	return cutoffs !== undefined && eventAfterLiveTipOff(event, gate, cutoffs);
};

// Stories a game makes about the teams in it, besides its own.
const GAME_STORY_TYPES = new Set([
	"gameLost",
	"gameTied",
	"gameWon",
	"injured",
	"playerFeat",
]);

// A news story from after a live game's tip-off (its eid past the game's
// cutoff, liveEventCutoffs) that the game worked out: while the phase it moved
// on is held (the Finals' last game - the title, the awards, retirements, the
// Hall of Fame, the lottery; the regular season's last - who made the
// playoffs), any story at all; otherwise a clinch, an elimination, a series or
// a play-in decided (type "playoffs", any team - one team's result can settle
// another's), and the stories a game makes about the two teams in it. Pure,
// for the tests.
export const eventAfterLiveTipOff = (
	event: { eid?: number; type: string; tids?: number[]; season?: number },
	gate: Pick<LiveGate, "games"> & { phase?: LiveGate["phase"] },
	cutoffs: ReadonlyMap<number, number>,
): boolean => {
	if (event.eid === undefined) {
		return false;
	}
	for (const [gid, cutoff] of cutoffs) {
		if (event.eid <= cutoff) {
			continue;
		}
		const game = gate.games.get(gid);
		if (game && event.season !== undefined && event.season !== game.season) {
			continue;
		}
		if (gate.phase !== undefined) {
			return true;
		}
		if (event.type === "playoffs" || event.type === "madePlayoffs") {
			return true;
		}
		// (A college tournament's MVP, named as its final is played.)
		if (event.type === "award" && game?.playoffs && isCollegeGid(gid)) {
			return true;
		}
		if (
			game &&
			GAME_STORY_TYPES.has(event.type) &&
			event.tids?.some(
				(tid) => tid === game.teams[0].tid || tid === game.teams[1].tid,
			)
		) {
			return true;
		}
	}
	return false;
};

// The last news story from before each hidden game's result, by gid: the one
// this device noted when the result arrived (liveEventMark), or else - a
// device opened mid game - the one before the game's own first story (a
// playoff game's, the series it ended). A game with neither has no cutoff.
// One live by the league's clock: the one before the first written while it
// was live (EventBBGM.liveTill), on every device. Never throws.
export const liveEventCutoffs = async (
	gate: Pick<LiveGate, "hidden" | "games">,
): Promise<Map<number, number>> => {
	const cutoffs = new Map<number, number>();
	if (gate.hidden.size === 0) {
		return cutoffs;
	}
	try {
		let events: EventBBGM[] | undefined;
		for (const gid of gate.hidden) {
			const mark = liveEventMark(gid);
			if (mark !== undefined) {
				cutoffs.set(gid, mark);
				continue;
			}
			const onClock = liveClockGame(gid);
			if (onClock) {
				events ??= await idb.cache.events.getAll();
				let first = Infinity;
				for (const { eid, liveTill } of events) {
					if (
						liveTill !== undefined &&
						liveTill >= onClock.endsAt &&
						eid < first
					) {
						first = eid;
					}
				}
				if (first < Infinity) {
					cutoffs.set(gid, first - 1);
				}
				continue;
			}
			const game = gate.games.get(gid);
			if (!game) {
				continue;
			}
			events ??= await idb.cache.events.getAll();
			const one = { hidden: new Set([gid]), games: new Map([[gid, game]]) };
			let first: number | undefined;
			for (const event of events) {
				if (
					event.season === game.season &&
					(first === undefined || event.eid < first) &&
					eventGivesAwayLiveGame(event, one)
				) {
					first = event.eid;
				}
			}
			if (first !== undefined) {
				cutoffs.set(gid, first - 1);
			}
		}
	} catch (error) {
		console.error("Live game news cutoff failed", error);
	}
	return cutoffs;
};

// The games live on a screen or by the clock that a news story gives away, or
// was made by, any one of them. For what is told of outside the app, which waits
// for a game however far the league has gone on past it.
export const liveGamesTold = async () => {
	const games = new Map<number, Game>();
	// (What a college game makes happen isn't told of there.)
	const hidden = new Set(
		[...liveSpoilerGids()].filter((gid) => !isCollegeGid(gid)),
	);
	for (const gid of hidden) {
		const game = await idb.cache.games.get(gid);
		if (game) {
			games.set(gid, game);
		}
	}
	const cutoffs = await liveEventCutoffs({ hidden, games });
	const gates = [...hidden].map((gid) => {
		const game = games.get(gid);
		const cutoff = cutoffs.get(gid);
		return {
			gid,
			gate: {
				hidden: new Set([gid]),
				games: new Map(game ? [[gid, game]] : []),
				phase: phaseAtTipOff(
					g.get("phase"),
					game ? [game] : [],
					g.get("tradeDeadline") < 1,
				),
			},
			cutoffs: new Map(cutoff === undefined ? [] : [[gid, cutoff]]),
		};
	});
	return (event: Parameters<typeof eventGivesAwayLiveGame>[0]): number[] => [
		...new Set([
			...gamesLinked(event.text),
			...gates
				.filter(({ gate, cutoffs }) =>
					eventGivesAwayLiveGame(event, gate, cutoffs),
				)
				.map(({ gid }) => gid),
		]),
	];
};

// Note the newest news story here, as a live game's result arrives or this
// device's own live sim starts (see liveEventMark). Never throws.
export const markLiveEvents = async (gid: number) => {
	if (liveEventMark(gid) !== undefined) {
		return;
	}
	try {
		let max = 0;
		for (const event of await idb.cache.events.getAll()) {
			if (event.eid > max) {
				max = event.eid;
			}
		}
		noteLiveEventMark(gid, max);
	} catch (error) {
		console.error("Live game news mark failed", error);
	}
};
