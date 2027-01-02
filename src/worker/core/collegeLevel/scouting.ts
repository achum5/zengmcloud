import { COMPOSITE_WEIGHTS, PHASE, PLAYER } from "../../../common/constants.ts";
import {
	collegeStatsRows,
	isCollegeGid,
	isSchoolTid,
} from "../../../common/college.ts";
import {
	coarsenRating,
	exemptFromCoarseRatings,
} from "../../../common/coarsenRating.ts";
import type { CollegeScheduleGame } from "../../../common/collegeTypes.ts";
import {
	cutScoutTape,
	pickExamples,
	pickScoutPlays,
	shotLinesOf,
	TAPE_PLAYS,
	type ScoutPlay,
	type ScoutTape,
	type ScoutWants,
} from "../../../common/scoutTape.ts";
import {
	readProspect,
	SCOUT_TRAIT_KEYS,
	SCOUT_TRAITS,
	type ScoutRated,
	type ScoutTrait,
} from "../../../common/scoutTraits.ts";
import { subReel } from "../../../common/recapReel.ts";
import { pickShotSpots } from "../../../common/shotSpots.ts";
import type {
	FrozenRatings,
	Player,
	RecapReelRow,
} from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";
import { leagueCoarseRules } from "../../util/proCollege.ts";
import compositeRating from "../player/compositeRating.ts";
import { applyFuzz, getFuzz } from "../player/fuzzRating.ts";
import { collegeLevelPlayers } from "./players.ts";
import { boardRows, boardSeason, boardValueOf } from "./declare.ts";
import { comingDraftClass } from "./draftClass.ts";
import type { PlayedCollegeGame } from "./simGame.ts";

// PROSPECTS' SCOUTING REPORTS, AS DRAFT OUTLETS DO THEM (Alex, 2026-12-26):
// what a prospect is good and bad at, and his own plays that show it, in 3D.
//
// What he's good and bad at is read off the ratings as they're shown, by the
// game sim's own composite ratings, against the draft board's other prospects
// (common/scoutTraits.ts). His tape (common/scoutTape.ts) is cut as the season
// is played: the board's best prospects' games are simmed with play-by-play,
// and only the best few plays of what each one's report is about are kept, on
// the game's recap row (RecapReelRow.scout), so they last as his season does.

// How many of the board's best have a tape kept, and of the mock draft: every
// pick of a draft, and the ones who could still play their way into it. And
// whoever's flagged.
export const trackedCount = () =>
	Math.round(1.25 * g.get("numDraftRounds") * g.get("numActiveTeams"));

// --- What he's rated -------------------------------------------------------------

export type ScoutView = {
	// Shown by the tens digit (Coarse Ratings): read by it alone too, so the
	// report never says more than the ratings do.
	coarse: boolean;
	// The no visible ratings challenge: read off his play instead.
	noRatings: boolean;
};

// A prospect's ratings as the scouts have them.
export const shownRatingsOf = (
	p: Player,
	coarse: boolean,
	ratings: Player["ratings"][number] = last(p.ratings),
) => {
	const row = ratings as unknown as Record<string, number>;
	const fuzz = getFuzz(row.fuzz ?? 0);
	return (key: string) => {
		const value = key === "hgt" ? row[key]! : applyFuzz(row[key]!, fuzz);
		return coarse ? coarsenRating(value) : value;
	};
};

// His college seasons' numbers added up, the latest one he played in.
export type ScoutLine = Record<string, number> & { gp: number; season: number };
export const scoutLineOf = (
	p: Pick<Player, "stats">,
): ScoutLine | undefined => {
	const rows = collegeStatsRows(p.stats).filter((row) => (row as any).gp > 0);
	const season = rows.at(-1)?.season;
	if (season === undefined) {
		return undefined;
	}
	const out: ScoutLine = { gp: 0, season };
	for (const row of rows) {
		if (row.season === season) {
			for (const [key, value] of Object.entries(row)) {
				if (
					typeof value === "number" &&
					!["season", "tid", "yearsWithTeam"].includes(key)
				) {
					out[key] = (out[key] ?? 0) + value;
				}
			}
		}
	}
	out.season = season;
	return out;
};

// His ratings to work with, on the scale the sim's are (a coarse one: the
// middle of what it may be).
export const scoutedRatingsOf = (p: Player, view: ScoutView) => {
	const row = last(p.ratings);
	const rating = shownRatingsOf(p, view.coarse);
	const shown: any = { ...row, fuzz: 0 };
	for (const key of Object.keys(row)) {
		if (
			key.length <= 4 &&
			key !== "pos" &&
			typeof (row as any)[key] === "number"
		) {
			shown[key] = view.coarse ? 10 * rating(key) + 5 : rating(key);
		}
	}
	return shown as typeof row;
};

// How good he's been at each, by his play alone: percentages pulled toward
// the average till there are enough shots to go by.
const shrunk = (made = 0, att = 0, mean: number, n: number) =>
	(made + mean * n) / (att + n);
const playedTraits = (line: ScoutLine | undefined): ScoutRated["traits"] => {
	if (!line || !(line.min! > 100)) {
		return {};
	}
	const per = (key: string) => (line[key] ?? 0) / line.min!;
	const used = line.fga! + 0.44 * line.fta! + line.tov!;
	return {
		three: shrunk(line.tp, line.tpa, 0.33, 60),
		mid: shrunk(line.fgMidRange, line.fgaMidRange, 0.38, 40),
		rim: shrunk(line.fgAtRim, line.fgaAtRim, 0.65, 40),
		post: shrunk(line.fgLowPost, line.fgaLowPost, 0.42, 40),
		handle: used > 0 ? -line.tov! / used : undefined,
		passing: per("ast"),
		rebounding: per("orb") + per("drb"),
		rimProtection: per("blk"),
		perimeter: per("stl"),
	};
};

export const scoutRatedOf = (p: Player, view: ScoutView): ScoutRated => {
	if (view.noRatings) {
		return { pid: p.pid, hgt: p.hgt, traits: playedTraits(scoutLineOf(p)) };
	}
	const shown = scoutedRatingsOf(p, view);
	const traits: ScoutRated["traits"] = {};
	for (const trait of SCOUT_TRAIT_KEYS) {
		const { ratings, weights } = (COMPOSITE_WEIGHTS as any)[
			SCOUT_TRAITS[trait].composite
		];
		traits[trait] = compositeRating(shown, ratings, weights, false);
	}
	return { pid: p.pid, hgt: shown.hgt, traits };
};

// --- The board --------------------------------------------------------------------

// Everyone in a draft, best first as the scouts rank them. One whose class is
// in (the board has moved on to next season's, declare.ts boardSeason) is
// that class, the men already picked in it too, so it's the same board till
// the draft is over.
export const draftRanking = async (draftSeason = boardSeason()) => {
	const valueOf = await boardValueOf("scouts");
	const rows =
		draftSeason < boardSeason()
			? [
					...(await idb.cache.players.indexGetAll(
						"playersByTid",
						PLAYER.UNDRAFTED,
					)),
					...(await idb.cache.players.indexGetAll("playersByTid", [
						PLAYER.FREE_AGENT,
						Infinity,
					])),
				].flatMap((p) =>
					p.draft.year === draftSeason && !isSchoolTid(p.tid)
						? [{ p, value: valueOf(p) }]
						: [],
				)
			: (await boardRows(draftSeason)).map(({ p, value }) => ({
					p,
					value: value ?? valueOf(p),
				}));
	return rows
		.sort((a, b) => b.value - a.value || a.p.pid - b.p.pid)
		.map(({ p }) => p);
};

// Its best prospects.
export const scoutBoard = async () =>
	(await draftRanking()).slice(0, trackedCount());

export const scoutViewOf = (
	p: Pick<Player, "tid">,
	rules = leagueCoarseRules(),
): ScoutView => ({
	coarse:
		g.get("hideRatingsOnesDigit") && !exemptFromCoarseRatings(p.tid, rules),
	noRatings: g.get("challengeNoRatings"),
});

// What each prospect's tape is cut for, by school. Worked out once a week of
// college days, as the board moves little in between (as prospects.ts does).
type Wants = Omit<ScoutWants, "t">;
let cache: { key: string; bySchool: Map<number, Wants[]> } | undefined;

// (For tests.)
export const clearScoutWants = () => {
	cache = undefined;
};

export const SCOUT_TAPES_ON = __SPORT === "basketball";

export const scoutWants = async (
	day: number,
): Promise<ReadonlyMap<number, readonly Wants[]>> => {
	if (!SCOUT_TAPES_ON || inCollegeHistory()) {
		return new Map();
	}
	const key = [
		g.get("lid"),
		g.get("season"),
		g.get("phase"),
		Math.floor(day / 7),
	].join(":");
	if (cache?.key === key) {
		return cache.bySchool;
	}
	const board = await scoutBoard();
	const men = new Map(board.map((p) => [p.pid, p]));
	// (The mock draft's picks: with the best of the board staying in school,
	// they go further down it.)
	const { shown } = await comingDraftClass();
	const most = trackedCount();
	for (const p of await collegeLevelPlayers()) {
		if (p.watch !== undefined || (shown.get(p.pid)?.pick ?? Infinity) <= most) {
			men.set(p.pid, p);
		}
	}
	const bySchool = new Map<number, Wants[]>();
	// (A pool for each way the ratings are shown: one, nearly always.)
	const pools = new Map<string, ScoutRated[]>();
	for (const p of men.values()) {
		if (!isSchoolTid(p.tid)) {
			continue;
		}
		const view = scoutViewOf(p);
		const pool = pools.getOrInsertComputed(JSON.stringify(view), () =>
			board.map((x) => scoutRatedOf(x, view)),
		);
		const { strengths, weaknesses } = readProspect(scoutRatedOf(p, view), pool);
		bySchool
			.getOrInsertComputed(p.tid, () => [])
			.push({
				pid: p.pid,
				strengths: strengths.map((r) => r.trait),
				weaknesses: weaknesses.map((r) => r.trait),
			});
	}
	cache = { key, bySchool };
	return bySchool;
};

// A game with a man in it whose tape is being cut (so it's played with every
// play kept).
export const scoutedGame = (
	wants: ReadonlyMap<number, readonly Wants[]>,
	game: { homeTid: number; awayTid: number },
) => wants.has(game.homeTid) || wants.has(game.awayTid);

// --- The tape ----------------------------------------------------------------------

const bucket = (p: { pid: number; trait: ScoutTrait; good: boolean }) =>
	`${p.pid}|${p.trait}|${p.good ? 1 : 0}`;

// The best TAPE_PLAYS of each prospect's traits, over all his games.
const bestOf = (plays: readonly { gid: number; play: ScoutPlay }[]) => {
	const kept = new Set<ScoutPlay>();
	for (const mine of Map.groupBy(plays, (x) => bucket(x.play)).values()) {
		mine.sort((a, b) => a.gid - b.gid || a.play.i - b.play.i);
		for (const { play } of pickExamples(mine, TAPE_PLAYS, (x) => x.play)) {
			kept.add(play);
		}
	}
	return kept;
};

// What tonight was: a national tournament game, a ranked opponent. (Scouts
// want him against the best.)
const stakesOf = (
	game: CollegeScheduleGame,
	ranks: ReadonlyMap<number, number>,
	sidOf: (tid: number) => number,
) =>
	(game.kind === "ncaa" ? 1 : 0) +
	(ranks.has(sidOf(game.homeTid)) && ranks.has(sidOf(game.awayTid)) ? 0.7 : 0);

export type ScoutedGame = {
	game: CollegeScheduleGame;
	result: PlayedCollegeGame;
};

// The night's plays that make a tape, by gid, and the rows of earlier games
// whose own were pushed out by them - before anything of the night is saved.
export const cutScoutTapes = async (
	played: readonly ScoutedGame[],
	wants: ReadonlyMap<number, readonly Wants[]>,
	{
		ranks,
		sidOf,
		ratingsOf,
	}: {
		ranks: ReadonlyMap<number, number>;
		sidOf: (tid: number) => number;
		ratingsOf: (gid: number) => FrozenRatings | undefined;
	},
): Promise<{ tapes: Map<number, ScoutTape>; pushed: RecapReelRow[] }> => {
	const cuts: { gid: number; tape: ScoutTape }[] = [];
	const gender = g.get("gender");
	for (const { game, result } of played) {
		if (result.playByPlay === undefined) {
			continue;
		}
		const mine: ScoutWants[] = [];
		for (const [t, tid] of [game.homeTid, game.awayTid].entries()) {
			for (const want of wants.get(tid) ?? []) {
				mine.push({ ...want, t: t as 0 | 1 });
			}
		}
		// (Where each shot was from and how it went down, a dunk or a layup, on
		// its lines as for any game shown in 3D: these men's only.)
		pickShotSpots(
			shotLinesOf(result.playByPlay, new Set(mine.map((want) => want.pid))),
			result.gid,
			{ ratings: ratingsOf(result.gid) },
		);
		const tape = cutScoutTape(
			result.playByPlay,
			pickScoutPlays(result.playByPlay, mine, {
				gid: result.gid,
				gender,
				numPeriods: 2,
				stakes: stakesOf(game, ranks, sidOf),
			}),
		);
		if (tape.plays.length === 0) {
			continue;
		}
		cuts.push({ gid: result.gid, tape });
	}
	const tapes = new Map<number, ScoutTape>();
	if (cuts.length === 0) {
		return { tapes, pushed: [] };
	}
	const season = g.get("season");
	const had = (await idb.cache.recapReels.getAll()).filter(
		(row) => row.scout && row.season === season && isCollegeGid(row.gid),
	);
	const touched = new Set(
		cuts.flatMap(({ tape }) => tape.plays.map((p) => bucket(p))),
	);
	const kept = bestOf([
		...had.flatMap((row) =>
			row.scout!.plays.map((play) => ({ gid: row.gid, play })),
		),
		...cuts.flatMap(({ gid, tape }) =>
			tape.plays.map((play) => ({ gid, play })),
		),
	]);
	const only = (tape: ScoutTape): ScoutTape | undefined => {
		const plays = tape.plays.filter((p) => kept.has(p));
		return plays.length === 0
			? undefined
			: plays.length === tape.plays.length
				? tape
				: subReel(tape, (p) => kept.has(p));
	};
	for (const { gid, tape } of cuts) {
		const cut = only(tape);
		if (cut) {
			tapes.set(gid, cut);
		}
	}
	const pushed: RecapReelRow[] = [];
	for (const row of had) {
		if (row.scout!.plays.some((p) => touched.has(bucket(p)) && !kept.has(p))) {
			pushed.push(withScout(row, only(row.scout!)));
		}
	}
	return { tapes, pushed };
};

// A game's row with this tape on it (or none).
export const withScout = (
	row: RecapReelRow,
	tape: ScoutTape | undefined,
): RecapReelRow => {
	const { scout: _, ...rest } = row;
	return tape ? { ...rest, scout: tape } : rest;
};

// A row with a prospect's plays and no night's recap: marked as the plays of
// the year's rows are (RecapReelRow.year), so nothing takes it for a night's.
export const scoutOnlyRow = (row: {
	gid: number;
	season: number;
	day: number;
	scout: ScoutTape;
}): RecapReelRow => ({
	gid: row.gid,
	season: row.season,
	day: row.day,
	year: true,
	reel: { events: [], plays: [] },
	scout: row.scout,
});

// (Nothing left to show: its row goes.)
const putRow = async (row: RecapReelRow) => {
	if (row.scout === undefined && row.reel.plays.length === 0) {
		await idb.cache.recapReels.delete(row.gid);
	} else {
		await idb.cache.recapReels.put(row);
	}
};

export const saveScoutTapes = async (
	day: number,
	tapes: ReadonlyMap<number, ScoutTape>,
	pushed: readonly RecapReelRow[],
) => {
	for (const row of pushed) {
		await putRow(row);
	}
	const season = g.get("season");
	for (const [gid, scout] of tapes) {
		const row = await idb.cache.recapReels.get(gid);
		await putRow(
			row ? withScout(row, scout) : scoutOnlyRow({ gid, season, day, scout }),
		);
	}
	if (tapes.size > 0) {
		// Seasons past: his report is his draft year's.
		for (const row of await idb.cache.recapReels.getAll()) {
			if (row.scout && row.season < season && isCollegeGid(row.gid)) {
				await putRow(withScout(row, undefined));
			}
		}
	}
};

// Is he one the report is written for: in the draft class (or headed there),
// not yet drafted.
export const isScoutable = (p: Player) =>
	SCOUT_TAPES_ON &&
	!!g.get("collegeLevel") &&
	g.get("phase") !== PHASE.FANTASY_DRAFT &&
	(p.tid === PLAYER.UNDRAFTED ||
		(p.school !== undefined &&
			(isSchoolTid(p.tid) || p.tid === PLAYER.COLLEGE)));
