// WHAT A LIVE GAME LEAVES OUT OF THE NUMBERS, ON SCREEN ONLY.
//
// liveGameGate.ts says which games are still being played live on somebody's
// screen, and the schedules, box score, standings and bracket already show
// those as in progress. But a game is played in full the moment it tips off,
// so its result is also in every total it fed: the teams' records, splits,
// streaks and team stats, each player's season line and season highs, an
// injury picked up in it, the head-to-head record, a series it won. This takes
// the hidden games back out of COPIES of those rows, for the pages showing
// them. The rows themselves - what the sim reads and what syncs - are never
// touched.
//
// Pages only: team.getFormattedAll's and player.format's `liveShown` option,
// or the methods directly on rows a page reads itself. Never hand it to
// anything that decides something - in a shared league every device has to
// reach the same decisions from the same data, and only some devices are
// holding a game back.
//
// What it can't take back out: the advanced stats worked out from the season
// totals after each day (PER, win shares and the like), and money (revenue,
// hype). Neither says who won.

import { glimpse } from "../db/foldedRows.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import {
	countsInRecord,
	drawnUpAfter,
	eventGivesAwayLiveGame,
	getLiveGate,
	liveEventCutoffs,
	recordDeltas,
	unplayPlayoffSeries,
	type LiveGate,
	type RecordDelta,
} from "./liveGameGate.ts";
import { processPlayerStats } from "./processPlayerStats.ts";
import { isCollegeGid, isSchoolTid, sidOfTid } from "../../common/college.ts";
import { collegeMvpAwardName } from "../../common/collegeTourneyNames.ts";
import { NATIONAL_AWARDS } from "../core/collegeLevel/awardNames.ts";
import { lastCollegeGameDay } from "../core/collegeLevel/read.ts";
import { liveEventMark } from "./liveSpoilers.ts";
import { shownAdvStats, withShownAdvStats } from "./liveAdvStats.ts";
import playerStatsInfo from "../core/player/stats.ts";
import teamStatsInfo from "../core/team/stats.ts";
import getWinner from "../../common/getWinner.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import type { CollegePlayoffSeries } from "../../common/collegePlayoffSeries.ts";
import {
	pollWeekRanks,
	type SchoolPolls,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { isAllStarGame } from "../../common/specialGames.ts";
import type {
	Game,
	HeadToHead,
	LiveShown,
	Player,
	PlayerInjury,
	PlayoffSeries,
} from "../../common/types.ts";

type Box = Record<string, any>;

// The regular season record keys a game adds to a team season row.
const RECORD_KEYS = [
	"won",
	"lost",
	"tied",
	"otl",
	"wonHome",
	"lostHome",
	"tiedHome",
	"otlHome",
	"wonAway",
	"lostAway",
	"tiedAway",
	"otlAway",
	"wonDiv",
	"lostDiv",
	"tiedDiv",
	"otlDiv",
	"wonConf",
	"lostConf",
	"tiedConf",
	"otlConf",
] as const satisfies readonly (keyof RecordDelta)[];

// As in writePlayerStats.
const DERIVED_MAX_STATS = bySport({
	baseball: ["ab", "ip", "tb", "gmsc"],
	basketball: ["2p", "2pa", "trb", "gmsc"],
	hockey: ["g", "a", "pts"],
	football: undefined,
});

// Football's "longest" stats are kept as a maximum, which can't be taken back.
const isLongest = (key: string) =>
	__SPORT === "football" && key.endsWith("Lng");

const lowerFirst = (s: string) => s.charAt(0).toLowerCase() + s.slice(1);

// row[key] minus value, for a number or a per-position array.
const minus = (row: Record<string, any>, key: string, value: unknown) => {
	const current = row[key];
	if (typeof current === "number" && typeof value === "number") {
		row[key] = current - value;
	} else if (Array.isArray(current) && Array.isArray(value)) {
		row[key] = current.map((x, i) =>
			typeof x === "number" && typeof value[i] === "number" ? x - value[i] : x,
		);
	}
};

// Newest first, as in liveGameGate's teamResultsNewestFirst, in the stored
// lastTen's own values (1 won, 0 lost, "OTL", -1 tied).
const lastTenAndStreak = (
	games: readonly Game[],
	tid: number,
	hides: (gid: number) => boolean,
	otlSetting: boolean,
) => {
	const results = games
		.filter(
			(game) =>
				countsInRecord(game) &&
				!hides(game.gid) &&
				(game.teams[0].tid === tid || game.teams[1].tid === tid),
		)
		.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid)
		.map((game): 1 | 0 | "OTL" | -1 => {
			const i = game.teams[0].tid === tid ? 0 : 1;
			const winner = getWinner(game.teams);
			if (winner === -1) {
				return -1;
			}
			if (winner === i) {
				return 1;
			}
			return otlSetting && game.overtimes > 0 ? "OTL" : 0;
		});

	let streak = 0;
	for (const r of results) {
		if (r === -1) {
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

	return { lastTen: results.slice(0, 10), streak };
};

// What a box score line says he had going into the game: the injury he
// played or sat out with (on the NBA calendar with the days it had left then),
// or for one picked up in it, what he had before (injuryAtStart, if he was
// playing through one). Undefined for a line without one (old box scores).
export const tipOffInjury = (box: Box): PlayerInjury | undefined => {
	const injury = box.injury as
		| (PlayerInjury & { newThisGame?: boolean })
		| undefined;
	if (!injury || typeof injury.gamesRemaining !== "number") {
		return;
	}
	const going: PlayerInjury | undefined = injury.newThisGame
		? box.injuryAtStart
		: injury;
	if (!going || !(going.gamesRemaining > 0)) {
		return { type: "Healthy", gamesRemaining: 0 };
	}
	const out: PlayerInjury = {
		type: going.type,
		gamesRemaining: going.gamesRemaining,
	};
	if (going.daysRemaining !== undefined) {
		out.daysRemaining = going.daysRemaining;
	}
	if (going.gamesOut !== undefined) {
		out.gamesOut = { ...going.gamesOut };
	}
	return out;
};

// Where each hidden playoff game sits: its round, or a play-in game.
export const playoffPlaceOf = (
	gid: number,
	playoffSeries: Pick<PlayoffSeries, "series" | "playIns"> | undefined,
): number | "playIn" | undefined => {
	if (!playoffSeries) {
		return;
	}
	for (const [round, matchups] of playoffSeries.series.entries()) {
		if (matchups.some((s) => s.gids?.includes(gid))) {
			return round;
		}
	}
	if (playoffSeries.playIns && playoffSeries.playIns.length > 0) {
		return "playIn";
	}
};

// Awards given during the season (the All-Star break's); every other award
// of a season is given at its end.
const IN_SEASON_AWARDS = new Set([
	"All-Star",
	"All-Star MVP",
	"Slam Dunk Contest Winner",
	"Three-Point Contest Winner",
]);

// A player as he was before his season's end: none of its awards (nor the
// Hall of Fame), and, retired at it, still with the team of his last stats
// row. A copy when anything changes. (A player who died this season is left
// as he is: that can happen any day.) Pure, for the tests.
export const beforeSeasonEnd = <P extends object>(p: P, season: number): P => {
	const row = p as Record<string, any>;
	let out: Record<string, any> | undefined;
	if (Array.isArray(row.awards)) {
		const awards = row.awards.filter(
			(award: { season: number; type: string }) =>
				award.season !== season || IN_SEASON_AWARDS.has(award.type),
		);
		if (awards.length !== row.awards.length) {
			out = { ...row, awards };
			if (
				row.hof &&
				row.awards.some(
					(award: { season: number; type: string }) =>
						award.season === season &&
						award.type === "Inducted into the Hall of Fame",
				)
			) {
				out.hof = 0;
			}
		}
	}
	if (
		row.tid === PLAYER.RETIRED &&
		row.retiredYear === season &&
		row.diedYear === undefined &&
		Array.isArray(row.stats)
	) {
		const last = row.stats.findLast(
			(stats: { season: number; tid: number }) =>
				stats.season === season && stats.tid >= 0,
		);
		if (last) {
			out ??= { ...row };
			out.tid = last.tid;
			out.retiredYear = Infinity;
		}
	}
	return (out ?? p) as P;
};

// What a hidden game wrote on schools' season rows as their tournaments moved
// on (postseason.ts recordWin, finishTournament) or were drawn up from it
// (makeConfTourney, makeNational, makeSecond), taken back out of a copy. By
// tid; `all`: every school's. Pure.
type SchoolRow = Partial<
	Pick<
		SchoolSeason,
		| "confSeed"
		| "confTourneyRoundsWon"
		| "confTourneyWon"
		| "eventWon"
		| "playoffRoundsWon"
		| "rank"
		| "secondRoundsWon"
		| "secondSeed"
		| "seed"
		| "tourneyOpening"
		| "tourneyRegion"
	>
> & { cid?: number };
export const schoolRowGoingIn = (
	games: readonly Game[],
	tourneys: readonly CollegePlayoffSeries[],
) => {
	const byTid = new Map<number, ((row: SchoolRow) => void)[]>();
	const all: ((row: SchoolRow) => void)[] = [];
	const gate = { games: new Map(games.map((game) => [game.gid, game])) };
	for (const tourney of tourneys) {
		const { champion, cid, kind } = tourney.college;
		if (drawnUpAfter(tourney.college, games)) {
			all.push((row) => {
				if (kind === "confTourney") {
					if (row.cid === cid) {
						delete row.confSeed;
						delete row.confTourneyWon;
						row.confTourneyRoundsWon = 0;
					}
				} else if (kind === "ncaa") {
					delete row.seed;
					delete row.tourneyRegion;
					delete row.tourneyOpening;
					row.playoffRoundsWon = -1;
				} else {
					delete row.secondSeed;
					delete row.secondRoundsWon;
				}
			});
			continue;
		}
		const add = (tid: number, undo: (row: SchoolRow) => void) => {
			byTid.getOrInsertComputed(tid, () => []).push(undo);
		};
		for (const [round, matchups] of tourney.series.entries()) {
			for (const { gids, home, away } of matchups) {
				const game = gids?.map((gid) => gate.games.get(gid)).find(Boolean);
				// (Not moved on yet: nothing written.)
				if (!game || home.won + (away?.won ?? 0) === 0 || kind === "event") {
					continue;
				}
				add(game.teams[getWinner(game.teams) === 0 ? 0 : 1].tid, (row) => {
					if (kind === "ncaa" && round === 0) {
						row.tourneyOpening = "lost";
						return;
					}
					const key =
						kind === "ncaa"
							? "playoffRoundsWon"
							: kind === "nit"
								? "secondRoundsWon"
								: "confTourneyRoundsWon";
					row[key] = Math.max(0, (row[key] ?? 0) - 1);
				});
			}
		}
		if (
			champion !== undefined &&
			unplayPlayoffSeries(tourney, { ...gate, phase: undefined })?.college
				.champion === undefined
		) {
			add(champion, (row) => {
				if (kind === "confTourney") {
					delete row.confTourneyWon;
				} else if (kind === "event") {
					delete row.eventWon;
				}
			});
		}
	}
	return (tid: number) => [...all, ...(byTid.get(tid) ?? [])];
};

// Pure, for the tests: everything but the reads.
export const buildLiveShown = ({
	games,
	season,
	otlSetting,
	divByTid,
	confByTid,
	seasonGames,
	lastCollegeDay,
	lastCountedDay,
	playoffSeries,
	collegeTourneys = [],
	schoolPolls,
	phase,
	eventCutoffs,
}: {
	// This season's rows of the hidden games.
	games: readonly Game[];
	season: number;
	otlSetting: boolean;
	divByTid: ReadonlyMap<number, number>;
	confByTid: ReadonlyMap<number, number>;
	// Every game of the season - of the schools', the ones their teams played
	// (read only if a page needs a streak, last ten or season high worked out
	// again).
	seasonGames: () => readonly Game[];
	// The last night the schools have played, when one of theirs is hidden.
	lastCollegeDay?: number;
	// The season's last pro day whose end has run (lastDailyCountdownDay).
	lastCountedDay?: number;
	playoffSeries: Pick<PlayoffSeries, "series" | "playIns"> | undefined;
	// The season's college tournaments, when one of the schools' is hidden.
	collegeTourneys?: readonly CollegePlayoffSeries[];
	// Its Top 25 polls.
	schoolPolls?: SchoolPolls;
	// The phase one of them tipped off in, when its tip-off moved the league's
	// on (LiveGate's): the season's end is not to be seen yet.
	phase?: LiveGate["phase"];
	// The last news story from before each one's result (liveEventCutoffs).
	eventCutoffs?: ReadonlyMap<number, number>;
}): LiveShown => {
	const hiddenGids = new Set(games.map((game) => game.gid));
	const hides = (gid: number | undefined) =>
		gid !== undefined && hiddenGids.has(gid);

	const recordByTid = recordDeltas(games, { otlSetting, divByTid, confByTid });

	// Home games: attendance (writeTeamStats counts every home game, playoffs
	// too).
	const homeByTid = new Map<number, { gp: number; att: number }>();
	// How many playoff rounds a team had won going in.
	const roundsWonByTid = new Map<number, number>();
	// Each team's side of each game, by team stats row.
	const teamSides = new Map<string, { game: Game; i: 0 | 1 }[]>();
	// Each player's box score line, by pid.
	const playerSides = new Map<
		number,
		{ game: Game; tid: number; box: Box }[]
	>();
	for (const game of games) {
		for (const i of [0, 1] as const) {
			const t = game.teams[i];
			if (t.tid < 0) {
				continue;
			}
			const key = `${t.tid}:${game.playoffs ? 1 : 0}`;
			const sides = teamSides.get(key) ?? [];
			sides.push({ game, i });
			teamSides.set(key, sides);

			for (const box of (t.players ?? []) as Box[]) {
				const list = playerSides.get(box.pid) ?? [];
				list.push({ game, tid: t.tid, box });
				playerSides.set(box.pid, list);
			}

			if (game.playoffs && !isCollegeGid(game.gid)) {
				const place = playoffPlaceOf(game.gid, playoffSeries);
				if (place !== undefined) {
					const wonGoingIn = place === "playIn" ? -1 : place;
					roundsWonByTid.set(
						t.tid,
						Math.min(roundsWonByTid.get(t.tid) ?? Infinity, wonGoingIn),
					);
				}
			}
		}
		const homeTid = game.teams[0].tid;
		if (homeTid >= 0) {
			const home = homeByTid.get(homeTid) ?? { gp: 0, att: 0 };
			home.gp += 1;
			home.att += typeof game.att === "number" ? game.att : 0;
			homeByTid.set(homeTid, home);
		}
	}

	// The pros' or the schools', each on days of its own.
	const seasonGamesSorted = new Map<boolean, readonly Game[]>();
	const getSeasonGames = (college: boolean) =>
		seasonGamesSorted.getOrInsertComputed(college, () =>
			seasonGames()
				.filter(
					(game) =>
						game.season === season && isCollegeGid(game.gid) === college,
				)
				.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid),
		);

	const lastTenByTid = new Map<number, ReturnType<typeof lastTenAndStreak>>();

	// A player's box score lines in the season's games still shown. The season
	// is gone through once for everybody in the hidden games, who are the ones
	// asked about, and only their lines are kept: this is held for as long as
	// a game is watched, on a phone with little room (see foldAway.ts).
	type Appearance = { game: Game; tid: number; box: Box };
	const appearancesByPid = new Map<boolean, Map<number, Appearance[]>>();
	const appearances = (pid: number, college: boolean) => {
		const byPid = appearancesByPid.getOrInsertComputed(
			college,
			() => new Map(),
		);
		if (!byPid.has(pid)) {
			for (const wanted of [pid, ...playerSides.keys()]) {
				byPid.set(wanted, []);
			}
			for (const game of getSeasonGames(college)) {
				if (hides(game.gid)) {
					continue;
				}
				for (const t of game.teams) {
					for (const box of (glimpse(t, "players") ?? []) as Box[]) {
						byPid.get(box.pid)?.push({ game, tid: t.tid, box });
					}
				}
			}
		}
		return byPid.get(pid)!;
	};

	// Whether he had dressed for this team, since he last played for another,
	// in a game still shown - so the row was there going in.
	const dressedGoingIn = (pid: number, tid: number, playoffs: boolean) => {
		// (A school dresses its whole roster every game, the same one all
		// season, and few of its box scores are saved with their lines.)
		if (isSchoolTid(tid)) {
			return getSeasonGames(true).some(
				(game) =>
					!hides(game.gid) &&
					!!game.playoffs === playoffs &&
					(game.teams[0].tid === tid || game.teams[1].tid === tid),
			);
		}
		const list = appearances(pid, false).filter(
			(x) => !!x.game.playoffs === playoffs,
		);
		const lastElsewhere = list.findLastIndex((x) => x.tid !== tid);
		return list.some((x, i) => x.tid === tid && i > lastElsewhere);
	};

	// A season high set in a hidden game: the best of his other games, oldest
	// first like writePlayerStats (a later game has to beat it, not tie it).
	const seasonHigh = (
		pid: number,
		tid: number,
		playoffs: boolean,
		maxKey: string,
	): [number, number] | null => {
		const stat = maxKey.replace("Max", "");
		// (null, as addStatsRow has it before there's a high.)
		let best: [number, number] | null = null;
		for (const { game, tid: gameTid, box } of appearances(
			pid,
			isSchoolTid(tid),
		)) {
			if (gameTid !== tid || !!game.playoffs !== playoffs || !(box.gp > 0)) {
				continue;
			}
			const value =
				box[stat] ??
				(DERIVED_MAX_STATS
					? (processPlayerStats(box as any, DERIVED_MAX_STATS) as Box)[stat]
					: undefined);
			if (typeof value === "number" && (!best || value > best[0])) {
				best = [value, game.gid];
			}
		}
		return best;
	};

	const playoffSeriesShown: LiveShown["playoffSeries"] = (row) =>
		unplayPlayoffSeries(row, {
			games: new Map(games.map((game) => [game.gid, game])),
			phase,
		});

	const schoolUndo = schoolRowGoingIn(
		games.filter((game) => isCollegeGid(game.gid)),
		collegeTourneys,
	);

	// The college tournaments whose champion a hidden game decided.
	const undecided = collegeTourneys.filter((row) => {
		const { champion } = row.college;
		return (
			champion !== undefined &&
			playoffSeriesShown(row)?.college.champion === undefined
		);
	});
	const awards: LiveShown["awards"] = (row) =>
		row.season === season && undecided.length > 0
			? {
					...row,
					awards: row.awards.filter(
						(award) =>
							!undecided.some(
								({ college: { cid, kind } }) =>
									(kind === "ncaa" &&
										award.shortName === NATIONAL_AWARDS.mop.shortName) ||
									(kind === "confTourney" &&
										award.shortName === NATIONAL_AWARDS.ctmvp.shortName &&
										award.group?.type === "conf" &&
										award.group.cid === cid),
							),
					),
				}
			: row;

	// (A poll goes by the results through its day.)
	const firstCollegeDay = Math.min(
		...games.flatMap((game) =>
			isCollegeGid(game.gid) && game.day !== undefined ? [game.day] : [],
		),
	);
	const schoolPollsShown: LiveShown["schoolPolls"] = (polls) =>
		polls?.season === season &&
		polls.weeks.some((w) => w.day >= firstCollegeDay)
			? {
					...polls,
					weeks: polls.weeks.filter((w) => w.day < firstCollegeDay),
				}
			: polls;
	const pollsGoingIn = schoolPollsShown(schoolPolls);
	const ranksGoingIn =
		pollsGoingIn !== schoolPolls && pollsGoingIn!.weeks.length > 0
			? pollWeekRanks(pollsGoingIn!.weeks.at(-1)!)
			: undefined;

	const teamSeason: LiveShown["teamSeason"] = (ts) => {
		if (ts.season !== season) {
			return ts;
		}
		const undo = isSchoolTid(ts.tid) ? schoolUndo(ts.tid) : [];
		if (ranksGoingIn && isSchoolTid(ts.tid)) {
			undo.push((row) => {
				row.rank = ranksGoingIn.get(sidOfTid(ts.tid));
			});
		}
		const record = recordByTid.get(ts.tid);
		const home = homeByTid.get(ts.tid);
		// (In the playoffs or not isn't known till the season's last games are
		// over.)
		const seasonOn =
			phase !== undefined && phase < PHASE.PLAYOFFS && !isSchoolTid(ts.tid);
		const roundsWon = seasonOn ? -1 : roundsWonByTid.get(ts.tid);
		if (!record && !home && roundsWon === undefined && undo.length === 0) {
			return ts;
		}
		const out: Record<string, any> = { ...ts };
		for (const f of undo) {
			f(out);
		}
		if (record) {
			for (const key of RECORD_KEYS) {
				if (typeof out[key] === "number") {
					out[key] = Math.max(0, out[key] - record[key]);
				}
			}
			let recent = lastTenByTid.get(ts.tid);
			if (!recent) {
				recent = lastTenAndStreak(
					getSeasonGames(isSchoolTid(ts.tid)),
					ts.tid,
					hides,
					otlSetting,
				);
				lastTenByTid.set(ts.tid, recent);
			}
			if (Array.isArray(out.lastTen)) {
				out.lastTen = recent.lastTen;
			}
			if (typeof out.streak === "number") {
				out.streak = recent.streak;
			}
		}
		if (home) {
			if (typeof out.gpHome === "number") {
				out.gpHome = Math.max(0, out.gpHome - home.gp);
			}
			if (typeof out.att === "number") {
				out.att = Math.max(0, out.att - home.att);
			}
		}
		if (roundsWon !== undefined && typeof out.playoffRoundsWon === "number") {
			out.playoffRoundsWon = Math.min(out.playoffRoundsWon, roundsWon);
		}
		if (seasonOn) {
			// (Set as the season ends, from the minutes played in it.)
			delete out.avgAge;
		}
		return out as typeof ts;
	};

	const teamStats: LiveShown["teamStats"] = (ts) => {
		if (ts.season !== season) {
			return ts;
		}
		const sides = teamSides.get(`${ts.tid}:${ts.playoffs ? 1 : 0}`);
		if (!sides) {
			return ts;
		}
		const out: Record<string, any> = { ...ts };
		for (const { game, i } of sides) {
			const own = game.teams[i] as Box;
			const other = game.teams[i === 0 ? 1 : 0] as Box;
			for (const key of teamStatsInfo.raw) {
				if (key === "gp") {
					if (typeof out.gp === "number") {
						out.gp = Math.max(0, out.gp - 1);
					}
					continue;
				}
				if (isLongest(key)) {
					continue;
				}
				const isOpp = /^opp[\dA-Z]/.test(key);
				minus(out, key, isOpp ? other[lowerFirst(key.slice(3))] : own[key]);
			}
			if (__SPORT === "hockey") {
				// Kept by writeTeamStats apart from the box score.
				if (other.pts === 0) {
					minus(out, "so", 1);
				}
				if (own.pts === 0) {
					minus(out, "oppSo", 1);
				}
			}
		}
		return out as typeof ts;
	};

	// The season's last day to have ended, the pros' or the schools' (with no
	// word of that, the last one with games).
	const lastDays = new Map<boolean, number>();
	const getLastDay = (college: boolean) =>
		lastDays.getOrInsertComputed(college, () => {
			if (!college && lastCountedDay !== undefined) {
				return lastCountedDay;
			}
			let lastDay = (college ? lastCollegeDay : undefined) ?? -Infinity;
			for (const game of getSeasonGames(college)) {
				if (typeof game.day === "number" && game.day > lastDay) {
					lastDay = game.day;
				}
			}
			return lastDay;
		});

	// A player's injury going into his hidden game (see tipOffInjury), if no
	// day after it has ended: otherwise his stored injury has later days'
	// countdowns in it too, which aren't for this to take back out. (On the
	// league's clock a day's first games tip with the last of the night
	// before's still on. Injuries count down at a day's end.)
	const injuryAtTipOff = (sides: readonly { game: Game; box: Box }[]) => {
		let first: { game: Game; box: Box } | undefined;
		for (const side of sides) {
			if (typeof side.game.day !== "number") {
				return;
			}
			if (!first || side.game.day < first.game.day!) {
				first = side;
			}
		}
		if (!first || first.game.day! < getLastDay(isCollegeGid(first.game.gid))) {
			return;
		}
		return tipOffInjury(first.box);
	};

	const playerFromGames: LiveShown["player"] = (p) => {
		const sides = playerSides.get(p.pid);
		if (!sides) {
			return p;
		}
		const out: Record<string, any> = { ...p };
		let stats = p.stats;
		for (const { game, tid, box } of sides) {
			const played = box.gp > 0;
			// Minutes he was available for count for everybody healthy at tip-off
			// and still healthy at the end, played or not (writePlayerStats).
			const injury = box.injury as
				| (PlayerInjury & { newThisGame?: boolean })
				| undefined;
			const ownTeam = game.teams[0].tid === tid ? game.teams[0] : game.teams[1];
			const minAvailable =
				!injury?.newThisGame &&
				(injury?.gamesRemaining ?? 0) === 0 &&
				typeof ownTeam.min === "number"
					? ownTeam.min / 5
					: 0;
			const playoffs = !!game.playoffs;
			if (!played && minAvailable === 0 && !playoffs) {
				continue;
			}
			const index = stats.findLastIndex(
				(row) =>
					row.season === season &&
					row.tid === tid &&
					!!row.playoffs === playoffs,
			);
			if (index < 0) {
				continue;
			}
			if (stats === p.stats) {
				stats = [...stats];
			}
			const row: Record<string, any> = { ...stats[index] };
			if (typeof row.minAvailable === "number") {
				minus(row, "minAvailable", minAvailable);
			}
			if (played) {
				for (const key of playerStatsInfo.raw) {
					if (!isLongest(key) && key !== "minAvailable") {
						minus(row, key, box[key]);
					}
				}
				for (const key of playerStatsInfo.max) {
					const high = row[key];
					if (Array.isArray(high) && hides(high[1])) {
						row[key] = seasonHigh(p.pid, tid, playoffs, key);
					}
				}
			}
			if (!(row.gp > 0) && !dressedGoingIn(p.pid, tid, playoffs)) {
				// His first game for this team (writePlayerStats adds the row as he
				// dresses for it): the row didn't exist going in.
				stats.splice(index, 1);
			} else {
				stats[index] = row as (typeof stats)[number];
			}
		}
		out.stats = stats;

		// His injury as it stood at tip-off, while nothing has been played since:
		// that night's countdown has already run (on the NBA calendar through
		// any dates with no games to the next night), so the stored days are
		// fewer than the days the game went by - a player held out on 16 days
		// read 13 while that game was still on.
		const tipOff = injuryAtTipOff(sides);
		if (tipOff) {
			const now = out.injury as PlayerInjury | undefined;
			const shown: PlayerInjury =
				now?.type === tipOff.type ? { ...now, ...tipOff } : tipOff;
			if (tipOff.daysRemaining === undefined) {
				delete shown.daysRemaining;
			}
			if (tipOff.gamesOut === undefined) {
				delete shown.gamesOut;
			}
			out.injury = shown;
		}

		// An injury he picked up in it: not hurt yet (or still playing through
		// what he had at tip-off).
		for (const { box } of sides) {
			const injury = box.injury as
				| (PlayerInjury & { newThisGame?: boolean })
				| undefined;
			if (!injury?.newThisGame) {
				continue;
			}
			// (Unless it's healed already: a one game injury is over by the next
			// day.)
			if (
				!tipOff &&
				out.injury?.type === injury.type &&
				out.injury.gamesRemaining > 0
			) {
				out.injury = box.injuryAtStart
					? {
							type: box.injuryAtStart.type,
							gamesRemaining: box.injuryAtStart.gamesRemaining,
						}
					: { type: "Healthy", gamesRemaining: 0 };
			}
			const injuries = out.injuries as
				| { season: number; type: string }[]
				| undefined;
			const lastInjury = injuries?.at(-1);
			if (
				injuries &&
				lastInjury &&
				lastInjury.season === season &&
				lastInjury.type === injury.type
			) {
				const injuryIndex = injuries.length - 1;
				out.injuries = injuries.slice(0, -1);
				// And the ratings it cost him (writePlayerStats' doInjury).
				const ratings = out.ratings as { injuryIndex?: number }[] | undefined;
				if (
					ratings &&
					ratings.length > 1 &&
					ratings.at(-1)!.injuryIndex === injuryIndex
				) {
					out.ratings = ratings.slice(0, -1);
				}
			}
		}

		return out as typeof p;
	};

	const headToHead: LiveShown["headToHead"] = (row) => {
		if (row.season !== season) {
			return row;
		}
		let out: HeadToHead | undefined;
		for (const game of games) {
			const tids = [game.teams[0].tid, game.teams[1].tid];
			if (tids[0]! < 0 || tids[1]! < 0) {
				continue;
			}
			const t0 = Math.min(tids[0]!, tids[1]!);
			const t1 = Math.max(tids[0]!, tids[1]!);
			const i = tids.indexOf(t0) as 0 | 1;
			const j = i === 0 ? 1 : 0;
			const winner = getWinner(game.teams);
			const type = game.playoffs ? "playoffs" : "regularSeason";
			// Each game comes out of what the games before it left (the copy once
			// there is one): a pair whose stored record held fewer of these games
			// than are hidden (a stored row behind its games) is just gone once
			// its record is empty, never taken out of again.
			if (!(out ?? row)[type]?.[t0]?.[t1]) {
				continue;
			}
			out ??= structuredClone(row);
			const e: Record<string, any> = out[type][t0]![t1]!;
			const overtime = game.overtimes > 0 && otlSetting;
			if (type === "regularSeason") {
				const key =
					winner === -1
						? "tied"
						: winner === i
							? overtime
								? "otw"
								: "won"
							: overtime
								? "otl"
								: "lost";
				e[key] = Math.max(0, e[key] - 1);
			} else {
				const key = winner === i ? "won" : "lost";
				e[key] = Math.max(0, e[key] - 1);
				// A series is decided in its last game.
				e.result = undefined;
			}
			e.pts -= game.teams[i].pts;
			e.oppPts -= game.teams[j].pts;
			const played =
				(e.won ?? 0) +
				(e.lost ?? 0) +
				(e.tied ?? 0) +
				(e.otl ?? 0) +
				(e.otw ?? 0);
			if (played <= 0) {
				delete out[type][t0]![t1];
				if (Object.keys(out[type][t0]!).length === 0) {
					delete out[type][t0];
				}
			}
		}
		return out ?? row;
	};

	// Who was hurt in one of these games, and how.
	const injuredHere = new Map<number, string>();
	for (const [pid, sides] of playerSides) {
		for (const { box } of sides) {
			if (box.injury?.newThisGame && typeof box.injury.type === "string") {
				injuredHere.set(pid, box.injury.type);
			}
		}
	}
	const gate = {
		hidden: hiddenGids,
		games: new Map(games.map((game) => [game.gid, game])),
		phase,
	};
	const events: LiveShown["events"] = (list) => {
		// The newest story of each injury picked up in one (its text names it;
		// an older one of the same kind is from before).
		const injuryEids = new Set<number>();
		for (const [pid, type] of injuredHere) {
			let latest: (typeof list)[number] | undefined;
			for (const event of list) {
				if (
					event.type === "injured" &&
					event.eid !== undefined &&
					(event.season === undefined || event.season === season) &&
					event.pids?.[0] === pid &&
					event.text?.includes(type) &&
					(latest === undefined || event.eid > latest.eid!)
				) {
					latest = event;
				}
			}
			if (latest) {
				injuryEids.add(latest.eid!);
			}
		}
		return list.filter(
			(event) =>
				!(event.eid !== undefined && injuryEids.has(event.eid)) &&
				!eventGivesAwayLiveGame(event, gate, eventCutoffs),
		);
	};

	// The season's end, while it is held (see phase above): its awards not
	// given yet, and a player who retired at it still on the team he finished
	// the season with.
	const seasonEnded = phase === PHASE.PLAYOFFS;
	const allStarGame = games.find((game) =>
		isAllStarGame(game.teams[0].tid, game.teams[1].tid),
	);
	const allStars: LiveShown["allStars"] = (row) => {
		if (!allStarGame || row.gid !== allStarGame.gid) {
			return row;
		}
		const out = { ...row };
		delete out.gid;
		delete out.mvp;
		delete out.overtimes;
		delete out.score;
		delete out.sPts;
		return out;
	};
	const player: LiveShown["player"] = (p) => {
		let shown = playerFromGames(p);
		if (allStarGame) {
			const { awards } = shown as { awards?: Player["awards"] };
			if (
				awards?.some(
					(award) => award.season === season && award.type === "All-Star MVP",
				)
			) {
				shown = {
					...shown,
					awards: awards.filter(
						(award) => award.season !== season || award.type !== "All-Star MVP",
					),
				};
			}
		}
		// (A tournament's MVP, on the player himself: finishTournament.)
		const mvpOf = undecided.filter((row) => row.college.mvp?.pid === p.pid);
		const own = (shown as { awards?: Player["awards"] }).awards;
		if (mvpOf.length > 0 && own) {
			const types = new Set<string>(
				mvpOf.map((row) => collegeMvpAwardName(row.college)),
			);
			shown = {
				...shown,
				awards: own.filter(
					(award) =>
						award.season !== season ||
						award.type === undefined ||
						!types.has(award.type),
				),
			};
		}
		if (!seasonEnded) {
			return shown;
		}
		return beforeSeasonEnd(shown, season);
	};

	return {
		player,
		teamSeason,
		teamStats,
		headToHead,
		playoffSeries: playoffSeriesShown,
		awards,
		schoolPolls: schoolPollsShown,
		allStars,
		events,
		hides,
		seasonEnd: seasonEnded,
	};
};

// undefined when no game is being held back here: pages pass it on as is.
// Never throws; on any trouble the page just shows the stored numbers.
//
// Worked out once for as long as the same games are held back and nothing in
// the cache has changed: a page asks several times, and every page after a
// sim asks at once.
let memo: { key: string; shown: Promise<LiveShown | undefined> } | undefined;

export const getLiveShown = async (): Promise<LiveShown | undefined> => {
	const gate = await getLiveGate();
	if (gate.games.size === 0) {
		memo = undefined;
		return;
	}
	const gids = [...gate.games.keys()].sort((a, b) => a - b);
	const key = [
		g.get("lid"),
		g.get("season"),
		g.get("phase"),
		gate.phase,
		idb.cache.writes,
		gids.map((gid) => `${gid}@${liveEventMark(gid) ?? ""}`).join(","),
	].join("|");
	if (memo?.key !== key) {
		memo = { key, shown: readLiveShown(gate) };
	}
	return await memo.shown;
};

// Copies with the games already taken out: handed back as they are when asked
// for again (a page passes its player on to code that asks for itself), never
// taken out twice.
const shownPlayers = new WeakSet<object>();

const readLiveShown = async (
	gate: LiveGate,
): Promise<LiveShown | undefined> => {
	try {
		const season = g.get("season");
		// (Schools too: a college game held back counts in its conference
		// record as a pro game in its team's.)
		const teams = [
			...(await idb.cache.teams.getAll()),
			...(await idb.cache.teams.getAllSchools()),
		];
		// (The cache holds this season's games, and hands back its own rows:
		// only ever read here.)
		// (The schools' are on disk: read only for one of theirs, the two
		// schools' own.)
		const seasonGames: Game[] = [...(await idb.cache.games.getAll())];
		const theirs = new Map<number, Game>();
		for (const { gid, teams: sides } of gate.games.values()) {
			if (isCollegeGid(gid)) {
				for (const { tid } of sides) {
					for (const game of await idb.merged.games.getAll({
						schoolTid: tid,
						season,
					})) {
						theirs.set(game.gid, game);
					}
				}
			}
		}
		seasonGames.push(...theirs.values());
		const counted = g.get("lastDailyCountdownDay");
		const base = buildLiveShown({
			games: [...gate.games.values()],
			season,
			otlSetting: !!g.get("otl", season),
			divByTid: new Map(teams.map((t) => [t.tid, t.did])),
			confByTid: new Map(teams.map((t) => [t.tid, t.cid])),
			seasonGames: () => seasonGames,
			lastCollegeDay:
				theirs.size > 0 ? await lastCollegeGameDay(season) : undefined,
			lastCountedDay: counted?.season === season ? counted.day : undefined,
			playoffSeries: [...gate.games.values()].some((game) => game.playoffs)
				? await idb.cache.playoffSeries.get(season)
				: undefined,
			collegeTourneys:
				theirs.size > 0
					? await idb.merged.playoffSeries.getCollege(season)
					: undefined,
			schoolPolls: theirs.size > 0 ? g.get("schoolPolls") : undefined,
			phase: gate.phase,
			eventCutoffs: await liveEventCutoffs(gate),
		});

		// And the advanced stats worked out from those totals, as they were
		// before these games (liveAdvStats.ts).
		const adv = await shownAdvStats(base, gate.games.values());
		return {
			...base,
			player: (p) => {
				if (shownPlayers.has(p)) {
					return p;
				}
				const shown = base.player(p);
				const withAdv =
					adv && adv.size > 0 ? withShownAdvStats(shown, adv) : shown;
				if (withAdv !== p) {
					shownPlayers.add(withAdv);
				}
				return withAdv;
			},
		};
	} catch (error) {
		console.error("Live game shown numbers failed", error);
		return;
	}
};
