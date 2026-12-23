// WHO IS ABOUT TO PASS WHOM. Every player the league has had, his regular
// season totals for his career and season by season, and from them: the
// active players climbing the league's all-time lists, the ones a game or a
// few from a round number, and the ones on pace for one of the best seasons
// the league has seen. Behind the Milestone Watch page and the line of it on
// a player's page.
//
// Retired players' totals don't change, so they are read once (a long-lived
// league has thousands) and kept until the number of them does; everyone
// else's are worked out fresh from the cache each time. A game still being
// played live somewhere is taken back out, as the rest of the app hides it
// (liveGameGate.ts).

import { PHASE, PLAYER } from "../../common/constants.ts";
import type { Game, Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { getLiveGate } from "./liveGameGate.ts";
import { careerOnFile } from "./recapCareer.ts";
import {
	atLevel,
	schoolTid,
	type StatsLevel,
	isCollegeTid,
} from "../../common/college.ts";
import { NUM_GAMES as COLLEGE_NUM_GAMES } from "../core/collegeLevel/schedule.ts";

export const WATCH_STATS = ["pts", "trb", "ast", "stl", "blk", "tp"] as const;
export type WatchStat = (typeof WATCH_STATS)[number];

type Totals = Record<WatchStat, number> & { gp: number };

// Everything the All-Time Ranks rank (allTimeRanks.ts), summed over a
// career's regular seasons or playoffs. PER and BPM by the minute, to be
// divided back out.
const SUM_KEYS = [
	"gp",
	"gs",
	"min",
	"pts",
	"orb",
	"drb",
	// Rebounds from before offensive and defensive were kept apart.
	"trb",
	"ast",
	"stl",
	"blk",
	"tp",
	"tpa",
	"fg",
	"fga",
	"ft",
	"fta",
	"tov",
	"pf",
	"dd",
	"td",
	"ows",
	"dws",
	"vorp",
	"perMin",
	"bpmMin",
] as const;
export type Sums = Record<(typeof SUM_KEYS)[number], number>;

// (The box score's, which a game being played live takes back out.)
const BOX_KEYS = [
	"gs",
	"min",
	"pts",
	"orb",
	"drb",
	"ast",
	"stl",
	"blk",
	"tp",
	"tpa",
	"fg",
	"fga",
	"ft",
	"fta",
	"tov",
	"pf",
] as const;

export const zeroSums = () => {
	const out = {} as Sums;
	for (const key of SUM_KEYS) {
		out[key] = 0;
	}
	return out;
};

const addSums = (t: Sums, row: Record<string, any>) => {
	for (const key of SUM_KEYS) {
		if (key !== "perMin" && key !== "bpmMin") {
			t[key] += row[key] ?? 0;
		}
	}
	const min = row.min ?? 0;
	t.perMin += (row.per ?? 0) * min;
	t.bpmMin += ((row.obpm ?? 0) + (row.dbpm ?? 0)) * min;
};

export type CareerRow = {
	pid: number;
	name: string;
	tid: number;
	active: boolean;
	// Whether his whole career is in the league's files (recapCareer.ts):
	// round numbers are only told of a career that is.
	onFile: boolean;
	career: Totals;
	seasons: Map<number, Totals>;
	// For the All-Time Ranks: all of it, regular season and playoffs, and his
	// first and last regular seasons.
	reg: Sums;
	po: Sums;
	from: number;
	to: number;
};

export const zero = (): Totals => ({
	pts: 0,
	trb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tp: 0,
	gp: 0,
});

export const add = (
	t: Totals,
	row: Record<string, any>,
	sign = 1,
	gp?: number,
) => {
	t.pts += sign * (row.pts ?? 0);
	// (Seasons before offensive and defensive rebounds were kept apart have
	// only a total.)
	t.trb += sign * ((row.trb ?? 0) + (row.orb ?? 0) + (row.drb ?? 0));
	t.ast += sign * (row.ast ?? 0);
	t.stl += sign * (row.stl ?? 0);
	t.blk += sign * (row.blk ?? 0);
	t.tp += sign * (row.tp ?? 0);
	t.gp += sign * (gp ?? row.gp ?? 0);
};

// (The college level counts a career's postseason games in it, as college
// record books do.)
export const careerRow = (
	p: Player,
	season: number,
	withPostseason = false,
): CareerRow => {
	const career = zero();
	const seasons = new Map<number, Totals>();
	const reg = zeroSums();
	const po = zeroSums();
	let from = Infinity;
	let to = -Infinity;
	for (const row of p.stats) {
		if (!row) {
			continue;
		}
		if (row.playoffs) {
			addSums(po, row);
			if (!withPostseason) {
				continue;
			}
		} else {
			addSums(reg, row);
		}
		from = Math.min(from, row.season);
		to = Math.max(to, row.season);
		add(career, row);
		let t = seasons.get(row.season);
		if (!t) {
			t = zero();
			seasons.set(row.season, t);
		}
		add(t, row);
	}
	return {
		pid: p.pid,
		name: `${p.firstName} ${p.lastName}`.trim(),
		tid: p.tid,
		active: p.tid !== PLAYER.RETIRED,
		onFile: careerOnFile(p, season, g.get("startingSeason")),
		career,
		seasons,
		reg,
		po,
		from: Number.isFinite(from) ? from : season,
		to: Number.isFinite(to) ? to : season,
	};
};

let retiredCache: { key: string; rows: CareerRow[] } | undefined;

const retiredRows = async () => {
	const inDb = await idb.league
		.transaction("players")
		.store.index("tid")
		.count(PLAYER.RETIRED);
	const inCache = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.RETIRED)
	).length;
	const key = `${g.get("lid")}:${inDb}:${inCache}`;
	if (retiredCache?.key !== key) {
		const season = g.get("season");
		const rows: CareerRow[] = [];
		// (The pro league's retirees, with their pro rows only: activeAndRetired
		// leaves out the college level's players.)
		await idb.merged.players.forEach({ activeAndRetired: true }, (pRaw) => {
			const p = atLevel(pRaw, "pro");
			if (p.tid === PLAYER.RETIRED && p.stats.length > 0) {
				rows.push(careerRow(p, season));
			}
		});
		retiredCache = { key, rows };
	}
	return retiredCache.rows;
};

// Everyone, with this season's games still being played live taken out.
export const loadRows = async () => {
	const season = g.get("season");
	const active = (
		await idb.cache.players.indexGetAll("playersByTid", [
			PLAYER.FREE_AGENT,
			Infinity,
		])
	)
		// (A pro's college seasons aren't his pro career.)
		.map((p) => atLevel(p, "pro"))
		.filter((p) => p.stats.length > 0)
		.map((p) => careerRow(p, season));

	const gate = await getLiveGate();
	if (gate.games.size > 0) {
		const byPid = new Map(active.map((row) => [row.pid, row]));
		for (const game of gate.games.values() as Iterable<Game>) {
			if (game.playoffs || game.season !== season) {
				continue;
			}
			for (const t of game.teams) {
				for (const line of t.players ?? []) {
					const row = byPid.get(line.pid);
					if (!row) {
						continue;
					}
					const played = (line.min ?? 0) > 0 ? 1 : 0;
					add(row.career, line, -1, played);
					row.reg.gp -= played;
					for (const key of BOX_KEYS) {
						row.reg[key] -= (line as any)[key] ?? 0;
					}
					const t2 = row.seasons.get(season);
					if (t2) {
						add(t2, line, -1, played);
					}
				}
			}
		}
	}

	return [...(await retiredRows()), ...active];
};

// The college level: every college career (school lines only), a player
// still in school active at his school now.
const collegeRows = async () => {
	const season = g.get("season");
	// (The first season the schools played.)
	const firstSeason = Math.max(
		g.get("startingSeason"),
		g.get("collegeDraftFrom") ?? -Infinity,
	);
	const rows: CareerRow[] = [];
	await idb.merged.players.forEach({ collegePlayers: true }, (pRaw) => {
		const p = atLevel(pRaw, "college");
		if (!p.stats.some((row) => (row.gp ?? 0) > 0)) {
			return;
		}
		const row = careerRow(p, season, true);
		const now =
			isCollegeTid(pRaw.tid) && pRaw.school && !pRaw.school.exit
				? pRaw.school
				: undefined;
		row.active = now !== undefined;
		row.tid = now ? schoolTid(now.sid) : p.stats.at(-1)!.tid;
		// Round numbers only for a career the files hold all of.
		row.onFile = now !== undefined && now.year0 >= firstSeason;
		rows.push(row);
	});
	return rows;
};

// ------------------------------------------------------------------ THE LISTS

export type WatchPlayer = {
	pid: number;
	name: string;
	tid: number;
};

export type ChaseRow = WatchPlayer & {
	total: number;
	rank: number;
	// The man one place up, and how many it takes to pass him; for the leader,
	// the man behind and the lead.
	next?: WatchPlayer & { total: number; active: boolean };
	behind?: WatchPlayer & { total: number; active: boolean };
};

export type RoundRow = WatchPlayer & {
	stat: WatchStat;
	total: number;
	mark: number;
	// At this season's rate (his career's, early on), about how many games.
	games: number | undefined;
};

export type PaceRow = WatchPlayer & {
	stat: WatchStat;
	total: number;
	projected: number;
	// Where the projection would put the season among every season before.
	place: number;
	record: { pid: number; name: string; season: number; total: number };
};

// The steps a career mark comes in, and the first one worth telling.
export type RoundSteps = Record<WatchStat, { step: number; min: number }>;
const ROUND: RoundSteps = {
	pts: { step: 5000, min: 10000 },
	trb: { step: 2500, min: 5000 },
	ast: { step: 2500, min: 5000 },
	stl: { step: 500, min: 1000 },
	blk: { step: 500, min: 1000 },
	tp: { step: 500, min: 1000 },
};

// How far off a round number can be, in games at his rate, to be watched.
const ROUND_GAMES = 20;

// How deep in the all-time list a man is worth watching.
export const CHASE_DEPTH = 50;

export const ranked = (rows: CareerRow[], stat: WatchStat) =>
	rows
		.filter((row) => row.career[stat] > 0)
		.sort((a, b) => b.career[stat] - a.career[stat]);

const player = (row: CareerRow): WatchPlayer => ({
	pid: row.pid,
	name: row.name,
	tid: row.tid,
});

const neighbor = (row: CareerRow | undefined, stat: WatchStat) =>
	row
		? { ...player(row), total: row.career[stat], active: row.active }
		: undefined;

export const chaseRow = (
	list: CareerRow[],
	i: number,
	stat: WatchStat,
): ChaseRow => {
	const row = list[i]!;
	// (Tied, he shares the place of the first man on that total.)
	let rank = i + 1;
	while (rank > 1 && list[rank - 2]!.career[stat] === row.career[stat]) {
		rank -= 1;
	}
	return {
		...player(row),
		total: row.career[stat],
		rank,
		next: rank > 1 ? neighbor(list[rank - 2], stat) : undefined,
		behind: rank === 1 ? neighbor(list[i + 1], stat) : undefined,
	};
};

// A man's rate this season, or his career's before he has ten games in.
export const perGame = (row: CareerRow, stat: WatchStat, season: number) => {
	const now = row.seasons.get(season);
	if (now && now.gp >= 10) {
		return now[stat] / now.gp;
	}
	return row.career.gp > 0 ? row.career[stat] / row.career.gp : 0;
};

export const roundRow = (
	row: CareerRow,
	stat: WatchStat,
	season: number,
	// (The college level's are smaller.)
	steps: RoundSteps = ROUND,
): RoundRow | undefined => {
	if (!row.active || !row.onFile) {
		return undefined;
	}
	const total = row.career[stat];
	const { step, min } = steps[stat];
	const mark = Math.max(min, (Math.floor(total / step) + 1) * step);
	const rate = perGame(row, stat, season);
	if (rate <= 0) {
		return undefined;
	}
	const games = Math.ceil((mark - total) / rate);
	if (games > ROUND_GAMES) {
		return undefined;
	}
	return { ...player(row), stat, total, mark, games };
};

// Team games played this season, by tid.
const teamGamesPlayed = async (season: number) => {
	const out = new Map<number, number>();
	for (const ts of await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	)) {
		out.set(ts.tid, ts.won + ts.lost + (ts.tied ?? 0) + (ts.otl ?? 0));
	}
	return out;
};

// The best seasons the league has had, before this one, for a stat.
const pastSeasons = (rows: CareerRow[], stat: WatchStat, season: number) => {
	const out: { row: CareerRow; season: number; total: number }[] = [];
	for (const row of rows) {
		for (const [s, t] of row.seasons) {
			if (s < season && t[stat] > 0) {
				out.push({ row, season: s, total: t[stat] });
			}
		}
	}
	return out.sort((a, b) => b.total - a.total);
};

// How far into the season the pace is worth reading, in team games.
const PACE_FROM = 15;
// How high a projected season has to place to be watched.
const PACE_PLACE = 10;

const paceRows = async (rows: CareerRow[], season: number) => {
	if (g.get("phase") !== PHASE.REGULAR_SEASON) {
		return [];
	}
	return paceRowsFrom(
		rows,
		season,
		await teamGamesPlayed(season),
		g.get("numGames"),
		PACE_FROM,
	);
};

// The seasons on pace to place among the best, given each team's games
// played (by tid) and a season's games.
export const paceRowsFrom = (
	rows: CareerRow[],
	season: number,
	played: Map<number, number>,
	numGames: number,
	paceFrom: number,
) => {
	const out: PaceRow[] = [];
	for (const stat of WATCH_STATS) {
		const past = pastSeasons(rows, stat, season).slice(0, PACE_PLACE);
		const record = past[0];
		if (!record) {
			continue;
		}
		for (const row of rows) {
			const now = row.seasons.get(season);
			const teamGp = played.get(row.tid);
			if (
				!row.active ||
				!now ||
				now.gp < 10 ||
				teamGp === undefined ||
				teamGp < paceFrom
			) {
				continue;
			}
			const projected = Math.round(
				now[stat] + (now[stat] / now.gp) * Math.max(0, numGames - teamGp),
			);
			const place = past.filter((s) => s.total >= projected).length + 1;
			if (place > PACE_PLACE) {
				continue;
			}
			out.push({
				...player(row),
				stat,
				total: now[stat],
				projected,
				place,
				record: {
					pid: record.row.pid,
					name: record.row.name,
					season: record.season,
					total: record.total,
				},
			});
		}
	}
	return out.sort((a, b) => a.place - b.place || b.projected - a.projected);
};

// The all-time lists and the record book mean little until the league has
// some history: five seasons of it, its own or brought in with it.
const HISTORY = 5;
export const hasHistory = (rows: CareerRow[], season: number) => {
	const seasons = new Set<number>();
	for (const row of rows) {
		for (const s of row.seasons.keys()) {
			if (s < season) {
				seasons.add(s);
				if (seasons.size >= HISTORY) {
					return true;
				}
			}
		}
	}
	return false;
};

// A college career's round numbers: four seasons, not fifteen.
const COLLEGE_ROUND: RoundSteps = {
	pts: { step: 500, min: 1000 },
	trb: { step: 250, min: 500 },
	ast: { step: 250, min: 500 },
	stl: { step: 50, min: 100 },
	blk: { step: 50, min: 100 },
	tp: { step: 50, min: 100 },
};

// Into the season far enough for its pace to mean something, in school
// games.
const COLLEGE_PACE_FROM = 10;

export const getMilestoneWatch = async (level: StatsLevel = "pro") => {
	const season = g.get("season");
	const college = level === "college";
	const rows = college ? await collegeRows() : await loadRows();
	const history = hasHistory(rows, season);

	const chase = (history ? WATCH_STATS : []).map((stat) => {
		const list = ranked(rows, stat);
		const out: ChaseRow[] = [];
		for (let i = 0; i < Math.min(list.length, CHASE_DEPTH); i++) {
			if (list[i]!.active) {
				out.push(chaseRow(list, i, stat));
			}
		}
		return { stat, rows: out.slice(0, 5) };
	});

	const round: RoundRow[] = [];
	for (const row of rows) {
		for (const stat of WATCH_STATS) {
			const r = roundRow(
				row,
				stat,
				season,
				college ? COLLEGE_ROUND : undefined,
			);
			if (r) {
				round.push(r);
			}
		}
	}
	round.sort(
		(a, b) => (a.games ?? Infinity) - (b.games ?? Infinity) || b.mark - a.mark,
	);

	// The college pace: while the schools' regular season is on.
	const pace = !history
		? []
		: college
			? // (Its conference tournaments drawn up.)
				(await idb.merged.playoffSeries.getCollege(season)).some(
					(row) => row.college.kind === "confTourney",
				)
				? []
				: paceRowsFrom(
						rows,
						season,
						await teamGamesPlayed(season),
						COLLEGE_NUM_GAMES,
						COLLEGE_PACE_FROM,
					)
			: await paceRows(rows, season);

	return {
		season,
		chase,
		round: round.slice(0, 12),
		pace: pace.slice(0, 8),
	};
};

// ------------------------------------------------------ A PLAYER'S PAGE

// Still playing, the round number he's closest to and a season on a record
// pace, under his All-Time Ranks.
export const getPlayerMilestoneExtras = async (
	rows: CareerRow[],
	me: CareerRow,
) => {
	const season = g.get("season");
	let round: RoundRow | undefined;
	for (const stat of WATCH_STATS) {
		const r = roundRow(me, stat, season);
		if (r && (!round || (r.games ?? 0) < (round.games ?? 0))) {
			round = r;
		}
	}

	const pace =
		me.active && hasHistory(rows, season)
			? (await paceRows(rows, season)).find((row) => row.pid === me.pid)
			: undefined;

	return { round, pace };
};
