import type { FaceConfig } from "facesjs";
import { getBestPlayerBoxScore } from "../../common/getBestPlayerBoxScore.ts";
import type { Game, NationalTag } from "../../common/types.ts";
import { updateRecordForGameResult } from "../../common/updateRecordForGameResult.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "./index.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { getAutoRecap, notability } from "./getAutoRecap.ts";
import { gameHeadline } from "./recapDay.ts";
import { beginRecapBatch, endRecapBatch, rngFromSeed } from "./recapText.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { getLiveGate } from "./liveGameGate.ts";
import {
	getAutoRecapsForCollegeDay,
	recapGamesForDay,
} from "./getDayGamesForRecap.ts";
import { isCollegeGid } from "../../common/college.ts";
import { isNoGameDay } from "../../common/specialGames.ts";
import { siteLine } from "../../common/collegeSites.ts";
import { tourneyGameLine } from "../../common/collegeTourneyNames.ts";
import { collegeDaysShownAs } from "../core/collegeLevel/proDays.ts";
import { collegeTourneyGames } from "../core/collegeLevel/tourneyGames.ts";
import { collegeGameLine } from "../core/collegeLevel/efficiency.ts";
import { getTotalsPrior } from "../core/sportsbook/gameLines.ts";
import { totalAsOf } from "../views/liveGameInfo.ts";
import { nationalTagsPlayed } from "../views/nationalBroadcast.ts";

// A NIGHT'S RECAP, as its graphics need it: the night's games that have recap
// plays (see core/game/saveRecapReels.ts), the night's biggest first - the
// same order the day's written recap leads with (notability) - each with what
// its GAME RECAP and FINAL cards show. A night still being played has its
// games so far, and how many are left.

export type RecapLeader = {
	pid: number;
	name: string;
	jerseyNumber?: string;
	face?: FaceConfig;
	imgURL?: string;
	pts: number;
	trb: number;
	ast: number;
	// The rest of his line, for the story's box.
	min: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	stl: number;
	blk: number;
	tov: number;
	// Hollinger's game score, as the box score picks its best lines.
	gs: number;
};

export type RecapCardTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	colors: [string, string, string];
	// The uniform its players' faces wear (a jersey style, for facesjs).
	jersey?: string;
	season: number;
	imgURL?: string;
	pts: number;
	// The record going into the game and after it - in the playoffs, the
	// series.
	before: string;
	after: string;
	seed?: number;
	// A college game's number before its name, as its score bug has it: its
	// Top 25 rank going in (a tournament game: its seed).
	rank?: number;
	leaders: RecapLeader[];
	// Points by period, overtimes on the end.
	ptsQtrs: number[];
};

export type RecapNightGame = {
	gid: number;
	// How many plays it has to show, at most.
	numPlays: number;
	// [home, away], as in the box score.
	teams: [RecapCardTeam, RecapCardTeam];
	overtimes: number;
	playoffs: boolean;
	// The man of the game: the best on the winning side, as box scores pick
	// them.
	mvp?: number;
	// Its headline in the night's written recap, without the score - the
	// Daily Schedule's story of it.
	headline?: string;
	// Its written recap, the Daily Schedule's (getAutoRecap.ts), or the note
	// written over it.
	note?: string;
	// What its box score's banner has besides (the story's card): the
	// pregame spread (home's side, positive when home was favored) and the
	// over/under, the national network it was on, its periods, its crowd.
	spread?: number;
	total?: number;
	national?: NationalTag;
	numPeriods: number;
	att?: number;
	// What it was, where: a college tournament's line, a neutral floor.
	occasion?: string;
};

// How many of each team's best lines are kept: the FINAL card shows the
// first few (RecapCards.tsx), the story's box all of them.
const LEADERS_KEPT = 5;

const statsOf = (p: any) => ({
	pts: p.pts ?? 0,
	trb: (p.orb ?? 0) + (p.drb ?? 0),
	ast: p.ast ?? 0,
	min: p.min ?? 0,
	fg: p.fg ?? 0,
	fga: p.fga ?? 0,
	tp: p.tp ?? 0,
	tpa: p.tpa ?? 0,
	ft: p.ft ?? 0,
	fta: p.fta ?? 0,
	stl: p.stl ?? 0,
	blk: p.blk ?? 0,
	tov: p.tov ?? 0,
});

const leadersOf = async (players: any[]): Promise<RecapLeader[]> => {
	const ranked = [...players]
		.filter((p) => (p.min ?? 0) > 0)
		.map((p) => ({ p, score: helpers.gameScore(p) }))
		.sort((a, b) => b.score - a.score)
		.slice(0, LEADERS_KEPT);
	const out: RecapLeader[] = [];
	for (const { p, score } of ranked) {
		const row = await idb.merged.players.get(p.pid);
		out.push({
			pid: p.pid,
			name: p.name,
			...(p.jerseyNumber === undefined ? {} : { jerseyNumber: p.jerseyNumber }),
			...(row?.face ? { face: row.face } : {}),
			...(row?.imgURL ? { imgURL: row.imgURL } : {}),
			...statsOf(p),
			gs: score,
		});
	}
	return out;
};

const record = (t: any, playoffs: boolean) =>
	playoffs
		? t.playoffs
			? `${t.playoffs.won}-${t.playoffs.lost}`
			: ""
		: helpers.formatRecord({
				won: t.won ?? 0,
				lost: t.lost ?? 0,
				tied: t.tied,
				otl: t.otl,
			});

const cardTeam = async (
	game: Game,
	i: 0 | 1,
	// A college game's: each side's seed in its tournament, by tid.
	seeds?: Record<number, number>,
): Promise<RecapCardTeam> => {
	const t: any = game.teams[i];
	// (A college tournament game's records are its schools' seasons'.)
	const college = isCollegeGid(game.gid);
	const playoffs = game.playoffs === true && !college;
	const before = helpers.deepCopy(t);
	updateRecordForGameResult(
		before,
		game as any,
		g.get("otl", game.season) ?? false,
		-1,
	);
	const info = await getTeamInfoBySeason(t.tid, game.season);
	return {
		tid: t.tid,
		abbrev: info?.abbrev ?? "",
		region: info?.region ?? "",
		name: info?.name ?? "",
		colors: info?.colors ?? ["#333", "#999", "#fff"],
		...(info?.jersey ? { jersey: info.jersey } : {}),
		season: game.season,
		...((info as any)?.imgURL ? { imgURL: (info as any).imgURL } : {}),
		pts: t.pts,
		before: record(before, playoffs),
		after: record(t, playoffs),
		...(playoffs && t.playoffs ? { seed: t.playoffs.seed } : {}),
		...(college && seeds?.[t.tid] !== undefined
			? { rank: seeds[t.tid] }
			: college && typeof t.rank === "number"
				? { rank: t.rank }
				: {}),
		leaders: await leadersOf(t.players ?? []),
		ptsQtrs: Array.isArray(t.ptsQtrs) ? t.ptsQtrs : [],
	};
};

export type RecapNight = {
	// The night, as its title says it: its date on a calendar schedule.
	when: string;
	games: RecapNightGame[];
	// Its games still to be played, or still going.
	left?: number;
	// Games of the night with a story of their own that aren't in the night's
	// (a college game kept by Auto-Save Stories, not on its recap).
	alone?: number[];
};

// This season's games still to be played. (The college level's are its own:
// collegeLevel/recapReels.ts.)
const gamesLeft = async (college = false) =>
	(college
		? await idb.cache.collegeSchedule()
		: await idb.cache.schedule.getAll()
	).filter((game) => !isNoGameDay(game.homeTid, game.awayTid));

// A college game's place on a night: its Top 25 sides ahead of a game of
// the same size otherwise (No. 1 most), and a ranked school beaten by one
// ranked below it, or not at all, the night's news.
const collegeWeight = (game: Game) => {
	let n = 0;
	const rankOf = (t: { rank?: number }) =>
		typeof t.rank === "number" ? t.rank : undefined;
	for (const t of game.teams) {
		const rank = rankOf(t);
		if (rank !== undefined) {
			n += 26 - rank;
		}
	}
	const loser = game.teams.find((t) => t.tid === game.lost.tid);
	const winner = game.teams.find((t) => t.tid === game.won.tid);
	const lost = loser ? rankOf(loser) : undefined;
	if (
		game.won.pts !== game.lost.pts &&
		lost !== undefined &&
		(winner ? (rankOf(winner) ?? Infinity) : Infinity) > lost
	) {
		n += 40 + (26 - lost);
	}
	return n;
};

export const nightlyRecap = async ({
	season,
	day,
	college = false,
	gid: asked,
}: {
	season: number;
	// A college day as the college Daily Schedule shows it: a night's own
	// date, or (the pros on days) the pro day its nights go with
	// (collegeLevel/proDays.ts).
	day: number;
	college?: boolean;
	// One of the night's alone, wanted with it.
	gid?: number;
}): Promise<RecapNight> => {
	const when = `Day ${day}`;
	const nights = college ? collegeDaysShownAs(season, day) : [day];
	if (__SPORT !== "basketball") {
		return { when, games: [] };
	}
	// (Not a game still being played live: no highlights till its final.)
	const gate = season === g.get("season") ? await getLiveGate() : undefined;
	const hidden = gate?.hidden;
	const heldBack = [...(gate?.games.values() ?? [])];
	let left = 0;
	if (gate) {
		const onNight = (day: number | undefined) =>
			day !== undefined && nights.includes(day);
		left =
			(await gamesLeft(college)).filter((game) => onNight(game.day)).length +
			heldBack.filter(
				(game) => isCollegeGid(game.gid) === college && onNight(game.day),
			).length;
	}
	// How many plays each game has: the recent nights' from memory, an older
	// one's stories from disk (core/game/gameStories.ts).
	const reels = new Map(
		(await idb.cache.recapReels.getAll())
			.filter(
				(row) =>
					// (Not the plays of the year: no night's recap.)
					!row.year &&
					isCollegeGid(row.gid) === college &&
					row.season === season &&
					nights.includes(row.day) &&
					!hidden?.has(row.gid),
			)
			.map((row) => [row.gid, row.reel.plays.length]),
	);
	const alone: number[] = [];
	if (idb.league) {
		for (const night of nights) {
			for (const row of await idb.merged.gameStories.getAll({
				season,
				day: night,
			})) {
				if (
					isCollegeGid(row.gid) !== college ||
					reels.has(row.gid) ||
					hidden?.has(row.gid)
				) {
					continue;
				}
				if (row.alone && row.gid !== asked) {
					alone.push(row.gid);
				} else {
					reels.set(row.gid, row.numPlays);
				}
			}
		}
	}
	const others = alone.length > 0 ? { alone } : {};
	if (reels.size === 0) {
		return { when, games: [], ...others };
	}

	// (The night's biggest first, as its written recap has them.)
	const weight = new Map<number, number>();
	// (And each game's headline, as the Daily Schedule's stories have it: see
	// dailyScheduleHub.ts's buildFront.)
	const headlines = new Map<number, string>();
	const notes = new Map<number, string>();
	// (An older season's box scores are read from disk: once.)
	let played: Game[] | undefined;
	const seasonGames = async () =>
		(played ??= (await idb.merged.games.getAll({ season })) as Game[]);
	try {
		let recapGames;
		if (college) {
			const got = await getAutoRecapsForCollegeDay({
				season,
				gids: [...reels.keys()],
			});
			recapGames = got.games;
			for (const [gid, head] of Object.entries(got.heads)) {
				headlines.set(Number(gid), head);
			}
			for (const [gid, note] of Object.entries(got.notes)) {
				notes.set(Number(gid), note);
			}
		} else {
			recapGames = await recapGamesForDay({
				season,
				day,
				heldBack,
				games: await seasonGames(),
			});
			for (const game of recapGames) {
				if (!game.allStar) {
					headlines.set(
						game.gid,
						gameHeadline(game, rngFromSeed((game.gid + 1) * 2654435761))
							.bareDisplay,
					);
				}
			}
			// (One night, one pool of phrasing: as getAutoRecapsForDay has them.)
			beginRecapBatch();
			try {
				for (const game of recapGames) {
					notes.set(game.gid, getAutoRecap(game, { wire: true }));
				}
			} finally {
				endRecapBatch();
			}
		}
		for (const game of recapGames) {
			weight.set(game.gid, notability(game));
		}
	} catch (error) {
		console.error("Failed to order the night's recap", error);
	}
	// (A college tournament's seeds - cosmetic.)
	let tourneys: Awaited<ReturnType<typeof collegeTourneyGames>> | undefined;
	if (college) {
		try {
			tourneys = await collegeTourneyGames(season);
		} catch (error) {
			console.error(error);
		}
	}

	// (Each game's line - the box score banner's - cosmetic: none rather
	// than in the way of the recap. The pros' over/under off the season's
	// games, as totalAsOf quotes it; a college game's, its efficiency line.)
	let prior: Awaited<ReturnType<typeof getTotalsPrior>> | undefined;
	const lineOf = async (
		game: Game,
	): Promise<{ spread?: number; total?: number }> => {
		try {
			if (college) {
				const line = await collegeGameLine(game);
				return line ? { spread: line.spread, total: line.total } : {};
			}
			const played = await seasonGames();
			prior ??= await getTotalsPrior(season);
			const gpAtTip = game.teams.map((t) =>
				t.won === undefined || t.lost === undefined
					? -1
					: t.won +
						t.lost +
						(t.tied ?? 0) +
						(t.otl ?? 0) -
						(game.playoffs ? 0 : 1),
			) as [number, number];
			const total = totalAsOf(game as any, played as any, gpAtTip, prior);
			return {
				...(typeof game.spread === "number" ? { spread: game.spread } : {}),
				...(total === undefined ? {} : { total }),
			};
		} catch (error) {
			console.error(error);
			return {};
		}
	};
	let national = new Map<number, NationalTag>();
	if (!college) {
		try {
			national = await nationalTagsPlayed([...reels.keys()], season);
		} catch (error) {
			console.error(error);
		}
	}

	const out: RecapNightGame[] = [];
	let date: string | undefined;
	for (const [gid, numPlays] of reels) {
		const game = await idb.merged.games.get(gid);
		if (!game) {
			continue;
		}
		date ??= game.date;
		if (college) {
			weight.set(gid, (weight.get(gid) ?? 0) + collegeWeight(game));
		}
		const tourney = tourneys?.get(gid);
		const seeds = tourney?.seeds;
		const occasion = [
			tourney ? tourneyGameLine(tourney) : undefined,
			game.site ? siteLine(game.site) : undefined,
		]
			.filter(Boolean)
			.join(" · ");
		const winner = game.teams.find((t) => t.tid === game.won.tid);
		const best =
			game.won.pts !== game.lost.pts && winner
				? getBestPlayerBoxScore(winner.players)
				: undefined;
		out.push({
			gid,
			numPlays,
			teams: [await cardTeam(game, 0, seeds), await cardTeam(game, 1, seeds)],
			overtimes: game.overtimes ?? 0,
			// (A college tournament game's cards show the seasons' records.)
			playoffs: game.playoffs === true && !college,
			...(best ? { mvp: (best.p as any).pid } : {}),
			...(headlines.has(gid) ? { headline: headlines.get(gid) } : {}),
			...(game.note || notes.has(gid)
				? { note: game.note || notes.get(gid) }
				: {}),
			...(await lineOf(game)),
			...(national.has(gid) ? { national: national.get(gid) } : {}),
			numPeriods: game.numPeriods ?? g.get("numPeriods"),
			...(game.att > 0 ? { att: game.att } : {}),
			...(occasion ? { occasion } : {}),
		});
	}
	out.sort(
		(a, b) =>
			(weight.get(b.gid) ?? 0) - (weight.get(a.gid) ?? 0) || a.gid - b.gid,
	);

	return {
		when: date === undefined ? when : formatGameDate(date, "long"),
		games: out,
		...(left > 0 ? { left } : {}),
		...others,
	};
};

// The nights that have a recap and are over, newest first.
export const recapNights = async (): Promise<
	{ season: number; day: number }[]
> => {
	const left = new Set(
		(await idb.cache.schedule.getAll()).map((game) => game.day),
	);
	const seen = new Map<string, { season: number; day: number }>();
	for (const row of await idb.cache.recapReels.getAll()) {
		// (The pros' nights: a college one isn't the pro dashboard's.)
		if (
			row.year ||
			isCollegeGid(row.gid) ||
			(row.season === g.get("season") && left.has(row.day))
		) {
			continue;
		}
		seen.set(`${row.season}:${row.day}`, { season: row.season, day: row.day });
	}
	return [...seen.values()].sort(
		(a, b) => b.season - a.season || b.day - a.day,
	);
};
