import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import {
	REGIONS_DOWN,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import {
	collegeRoundName,
	confTourneyName,
	placingName,
} from "../../common/collegeTourneyNames.ts";
import { schoolLocation } from "../../common/collegeTowns.ts";
import type { CollegeGameKind } from "../../common/collegeTypes.ts";
import { gameRank } from "../core/collegeLevel/ranks.ts";
import {
	getSchoolGames,
	lastCollegeGameDay,
	schoolSeasonNow,
	schoolSeasonsNow,
} from "../core/collegeLevel/read.ts";
import { isChallengeNight, showcaseOf } from "../core/collegeLevel/schedule.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";

// A COLLEGE GAME, AS ITS RECAP NEEDS IT: what a college writer knows that a
// pro one doesn't - each school's Top 25 rank going in, its conference and
// conference record, where it stands in its league, the tournament a game
// is in (its round, region and seeds, and what comes next), a class year
// for each man. Read here from the college level's own stores (the games'
// stored ranks and conference records, the tournaments' playoffSeries rows)
// and written into words by recapCollegeText.ts.

// One of the four tournament kinds, as the bracket rows name them.
type TourneyKind = "ncaa" | "nit" | "confTourney" | "event";

export type RecapCollegeTourney = {
	kind: TourneyKind;
	// "National Tournament", "Coastal Piedmont Tournament", an event's name
	// (a School Info file's when it has one).
	name: string;
	// This game's round: "First Round", "Championship".
	round: string;
	// Rounds from the last: 0 is its title game.
	fromLast: number;
	// The national tournament's region, through its regional final.
	region?: string;
	// The round the winner plays next.
	nextRound?: string;
	// Who the winner plays next, when the bracket knows (a bye, or the other
	// game of the pair already played), or the two who will decide it: by
	// nickname.
	next?: { name: string } | { either: [string, string] };
	// An event's placing game ("3rd Place", "Consolation"): nobody goes on.
	placing?: string;
	// A conference tournament's title game: the national tournament its
	// winner goes to.
	bidTo?: string;
};

export type RecapCollegeGame = {
	kind: CollegeGameKind;
	tourney?: RecapCollegeTourney;
	// A conference challenge's or a showcase's name, for a game in one.
	label?: string;
};

// Where a school stands in its conference, by conference record.
export type RecapConfStanding = {
	rank: number;
	// Tied with others at that rank.
	tied: boolean;
	teams: number;
	// Games back of first (0 in first).
	gb: number;
	// In first: games clear of second.
	lead?: number;
	rankBefore?: number;
	// The regular-season title: clinched tonight (outright, or a share).
	clinched?: "title" | "share";
};

export type RecapCollegeTeam = {
	// Its Top 25 rank going in.
	rank?: number;
	// Its conference's abbreviation, as a record prints it ("5-1 CPC").
	conf?: string;
	// Its conference record after the game, once it has played one.
	confRecord?: { won: number; lost: number };
	standing?: RecapConfStanding;
	// Wins over ranked schools this season before this game.
	rankedWins?: number;
	// Its home town ("Durham"), for a game played there.
	town?: string;
	// Its seed in this game's tournament.
	seed?: number;
};

export type RecapClassYear =
	| "freshman"
	| "sophomore"
	| "junior"
	| "senior"
	| "fifth-year senior";

const CLASS_YEARS: RecapClassYear[] = [
	"freshman",
	"sophomore",
	"junior",
	"senior",
	"fifth-year senior",
];

// His class this season, from his first college season.
export const classYearOf = (
	p: { school?: { year0: number } },
	season: number,
): RecapClassYear | undefined => {
	if (!p.school) {
		return undefined;
	}
	const year = season - p.school.year0;
	return year >= 0 ? CLASS_YEARS[Math.min(year, 4)] : undefined;
};

// The school he transferred from, in his first season after it.
export const transferredFrom = (
	p: { school?: { sid: number; from?: number[]; joined?: number } },
	season: number,
): number | undefined => {
	const s = p.school;
	const from = s?.from?.at(-1);
	return s && s.joined === season && from !== undefined && from !== s.sid
		? from
		: undefined;
};

type GameRow = {
	gid: number;
	day?: number;
	season: number;
	kind?: CollegeGameKind;
	won?: { tid: number };
	lost?: { tid: number };
	teams: { tid: number; rank?: number; pts: number }[];
};

const played = (game: GameRow) => !!game.won && !!game.lost;

// A school's season as the standings and the ranked wins read it.
const lightOf = (x: GameRow): GameRow => ({
	gid: x.gid,
	...(x.day !== undefined ? { day: x.day } : {}),
	season: x.season,
	...(x.kind !== undefined ? { kind: x.kind } : {}),
	...(x.won ? { won: { tid: x.won.tid } } : {}),
	...(x.lost ? { lost: { tid: x.lost.tid } } : {}),
	teams: x.teams.map((t) => ({
		tid: t.tid,
		pts: t.pts,
		...(t.rank !== undefined ? { rank: t.rank } : {}),
	})),
});

// SCHOOLS' SEASONS KEPT BETWEEN RECAPS. A night's recaps read every
// conference mate's season for the race, and the next night's read the same
// schools: each is kept while its record (games played) says nothing was
// added, and a night's games are added to it when they are what was.
const KEPT = new Map<string, { gp: number; rows: GameRow[] }>();

const before = (game: GameRow, gid: number, day: number) =>
	(game.day ?? 0) < day || ((game.day ?? 0) === day && game.gid < gid);

// The game `gid` in a tournament's rows, as its round, region, seeds and
// what comes next.
const tourneyOf = (
	rows: CollegePlayoffSeries[],
	game: GameRow,
):
	| {
			tourney: RecapCollegeTourney;
			seeds: Map<number, number>;
			nextTids?: number[];
	  }
	| undefined => {
	const names = g.get("collegeTourneyNames");
	for (const row of rows) {
		const info = row.college;
		const numRounds = row.series.length;
		const name =
			info.kind === "confTourney"
				? (() => {
						const conf = (g.get("collegeConfs") ?? []).find(
							(c) => c.cid === info.cid,
						);
						return conf ? confTourneyName(conf) : info.name;
					})()
				: info.name;
		for (const [r, round] of row.series.entries()) {
			const i = round.findIndex((m) => m.gids?.includes(game.gid));
			if (i < 0) {
				continue;
			}
			const m = round[i]!;
			const fromLast = numRounds - 1 - r;
			let region: string | undefined;
			if (info.kind === "ncaa" && info.regions) {
				const perRegion = r === 0 ? 16 : 8 / 2 ** (r - 1);
				if (perRegion >= 1) {
					region = info.regions[REGIONS_DOWN[Math.floor(i / perRegion)]!];
				}
			}
			// The Invitational seeds its field 1-32 straight down; a seed is
			// told as its line, four to a line, as its four brackets would.
			const seeds = new Map<number, number>();
			for (const side of [m.home, m.away]) {
				if (side && side.tid >= 0 && side.seed > 0) {
					seeds.set(
						side.tid,
						info.kind === "nit" && numRounds >= 5
							? Math.ceil(side.seed / 4)
							: side.seed,
					);
				}
			}
			let nextTids: number[] | undefined;
			const tourney: RecapCollegeTourney = {
				kind: info.kind,
				name,
				round: collegeRoundName(info.kind, fromLast, numRounds, names),
				fromLast,
				...(region ? { region } : {}),
			};
			if (fromLast === 0 && info.kind === "confTourney") {
				tourney.bidTo = g.get("collegeTourneyName") || "National Tournament";
			}
			if (fromLast > 0) {
				tourney.nextRound = collegeRoundName(
					info.kind,
					fromLast - 1,
					numRounds,
					names,
				);
				// The other game of the pair the winner's next one is made of.
				const sib = round[i ^ 1];
				if (sib) {
					const a = sib.home;
					const b = sib.away;
					if (a && a.tid >= 0 && (!b || b.tid < 0)) {
						nextTids = [a.tid];
					} else if (a && b && a.tid >= 0 && b.tid >= 0) {
						nextTids =
							a.won > 0 || b.won > 0
								? [a.won > 0 ? a.tid : b.tid]
								: [a.tid, b.tid];
					}
				}
			}
			return { tourney, seeds, nextTids };
		}
		for (const [r, round] of (info.placing ?? []).entries()) {
			const i = round.findIndex((m) => m.gids?.includes(game.gid));
			if (i < 0) {
				continue;
			}
			return {
				tourney: {
					kind: info.kind,
					name,
					round: "",
					fromLast: numRounds - 1 - r,
					placing: r === numRounds - 1 ? placingName(3 + 2 * i) : "Consolation",
				},
				seeds: new Map(),
			};
		}
	}
	return undefined;
};

// Conference records as of a day (through `gid` on it, or the night before
// it), counted from the conference's games: [won, lost] by tid.
const confRecords = (
	games: GameRow[],
	tids: Set<number>,
	upTo: (game: GameRow) => boolean,
) => {
	const out = new Map<number, { won: number; lost: number }>();
	for (const tid of tids) {
		out.set(tid, { won: 0, lost: 0 });
	}
	for (const game of games) {
		if (game.kind !== "conf" || !played(game) || !upTo(game)) {
			continue;
		}
		const w = out.get(game.won!.tid);
		const l = out.get(game.lost!.tid);
		if (w && l) {
			w.won += 1;
			l.lost += 1;
		}
	}
	return out;
};

const pctOf = (r: { won: number; lost: number }) =>
	r.won + r.lost > 0 ? r.won / (r.won + r.lost) : 0;

// Its place in a table of conference records: rank by win percentage (ties
// share a rank), games back of first, a leader's margin.
const placeIn = (
	table: Map<number, { won: number; lost: number }>,
	tid: number,
) => {
	const rows = [...table.entries()];
	const mine = table.get(tid);
	if (!mine) {
		return undefined;
	}
	const better = rows.filter(([, r]) => pctOf(r) > pctOf(mine)).length;
	const tied = rows.filter(([t, r]) => t !== tid && pctOf(r) === pctOf(mine));
	const best = rows.reduce((a, [, r]) => (pctOf(r) > pctOf(a) ? r : a), mine);
	const gb = (best.won - mine.won + (mine.lost - best.lost)) / 2;
	let lead: number | undefined;
	if (better === 0 && tied.length === 0) {
		const second = rows
			.filter(([t]) => t !== tid)
			.reduce<{ won: number; lost: number } | undefined>(
				(a, [, r]) => (!a || pctOf(r) > pctOf(a) ? r : a),
				undefined,
			);
		if (second) {
			lead = (mine.won - second.won + (second.lost - mine.lost)) / 2;
		}
	}
	return {
		rank: better + 1,
		tied: tied.length > 0,
		teams: rows.length,
		gb: Math.max(0, gb),
		...(lead !== undefined ? { lead } : {}),
	};
};

// Whether a school's regular-season conference title is settled with its
// conference games left: nobody can pass it ("title"), or nobody can get
// above it ("share").
const titleClinch = (
	table: Map<number, { won: number; lost: number }>,
	left: Map<number, number>,
	tid: number,
): "title" | "share" | undefined => {
	const mine = table.get(tid);
	if (!mine) {
		return undefined;
	}
	const worst = mine.won / (mine.won + mine.lost + (left.get(tid) ?? 0) || 1);
	let share = false;
	for (const [t, r] of table) {
		if (t === tid) {
			continue;
		}
		const n = left.get(t) ?? 0;
		const bestPct = (r.won + n) / (r.won + r.lost + n || 1);
		if (bestPct > worst) {
			return undefined;
		}
		if (bestPct === worst) {
			share = true;
		}
	}
	return share ? "share" : "title";
};

export type CollegeRecapContext = Awaited<
	ReturnType<typeof makeCollegeRecapContext>
>;

// What the recaps of a season's college games read, built once per
// recap run. `games`: the season's college games at hand (a night's run has
// them all; a box score its two schools'); a conference's other schools'
// are read when a standing needs them.
export const makeCollegeRecapContext = async (
	season: number,
	games: GameRow[],
) => {
	const rows = (await idb.merged.playoffSeries.getAll({
		collegeSeason: season,
	})) as CollegePlayoffSeries[];
	const confs = g.get("collegeConfs") ?? [];
	const schools = new Map<number, any>();
	const schoolOf = async (tid: number) => {
		const sid = sidOfTid(tid);
		if (!schools.has(sid)) {
			schools.set(sid, await idb.cache.schools.get(sid));
		}
		return schools.get(sid);
	};
	// Every school's games: the ones given, and any other school's read on
	// demand (its conference's table).
	const byTid = new Map<number, GameRow[]>();
	for (const game of games) {
		for (const t of game.teams) {
			const list = byTid.get(t.tid) ?? [];
			list.push(game);
			byTid.set(t.tid, list);
		}
	}
	const whole = new Set<number>();
	// A night's games, when the schools' kept seasons need them.
	const nights = new Map<number, Promise<GameRow[]>>();
	const nightOf = (day: number) => {
		let pending = nights.get(day);
		if (!pending) {
			pending = idb.merged.games
				.getAll({ collegeDay: day, season })
				.then((list) => (list as unknown as GameRow[]).map(lightOf));
			nights.set(day, pending);
		}
		return pending;
	};
	// (`day`: the night being told, whose games are the likeliest added
	// since a school's season was kept.)
	const gamesOf = async (tid: number, day?: number) => {
		if (!whole.has(tid)) {
			const key = `${season}:${tid}`;
			const row = await schoolSeasonNow(sidOfTid(tid), season);
			const gp = row ? row.won + row.lost : undefined;
			const hit = KEPT.get(key);
			const given = byTid.get(tid) ?? [];
			let rows: GameRow[] | undefined;
			if (gp !== undefined && given.filter(played).length === gp) {
				// (Its whole season was given.)
				rows = given.map(lightOf);
			} else if (hit && gp !== undefined) {
				if (hit.gp === gp) {
					rows = hit.rows;
				} else if (day !== undefined && gp > hit.gp) {
					const have = new Set(hit.rows.map((x) => x.gid));
					const added = (await nightOf(day)).filter(
						(x) =>
							played(x) &&
							!have.has(x.gid) &&
							x.teams.some((t) => t.tid === tid),
					);
					if (hit.gp + added.length === gp) {
						rows = [...hit.rows, ...added];
					}
				}
			}
			if (!rows) {
				rows = (
					(await getSchoolGames(sidOfTid(tid), season)) as unknown as GameRow[]
				).map(lightOf);
			}
			if (gp !== undefined && rows.filter(played).length === gp) {
				if (KEPT.size > 2000) {
					KEPT.clear();
				}
				KEPT.set(key, { gp, rows });
			}
			const have = new Set((byTid.get(tid) ?? []).map((x) => x.gid));
			byTid.set(tid, [
				...(byTid.get(tid) ?? []),
				...rows.filter((x) => !have.has(x.gid)),
			]);
			whole.add(tid);
		}
		return byTid.get(tid)!;
	};
	// Conference games still on the schedule, by tid.
	let scheduled: Map<number, { day: number }[]> | undefined;
	const scheduledOf = async (tid: number) => {
		if (!scheduled) {
			scheduled = new Map();
			if (season === g.get("season")) {
				for (const row of await idb.cache.collegeSchedule()) {
					if (row.kind !== "conf") {
						continue;
					}
					for (const t of [row.homeTid, row.awayTid]) {
						const list = scheduled.get(t) ?? [];
						list.push({ day: row.day });
						scheduled.set(t, list);
					}
				}
			}
		}
		return scheduled.get(tid) ?? [];
	};

	// The last night of the season played, and every school's conference
	// record as it stands (this season's, from the cache).
	let lastDay: Promise<number | undefined> | undefined;
	const lastDayOf = () => {
		lastDay ??= lastCollegeGameDay(season);
		return lastDay;
	};
	let rowsNow: Promise<Map<number, { won: number; lost: number }>> | undefined;
	const schoolRows = () => {
		rowsNow ??= schoolSeasonsNow(season).then(
			(list) =>
				new Map(
					list.map((row) => [
						row.tid,
						{ won: row.wonConf ?? 0, lost: row.lostConf ?? 0 },
					]),
				),
		);
		return rowsNow;
	};

	// A conference's schools (tids) this season.
	const confTids = async (cid: number) => {
		const out = new Set<number>();
		for (const s of await idb.cache.schools.getAll()) {
			if (s.cid === cid && !(s as any).disabled) {
				out.add(s.tid);
			}
		}
		return out;
	};
	const confTidsMemo = new Map<number, Promise<Set<number>>>();

	const standingOf = async (
		game: GameRow,
		tid: number,
		cid: number,
	): Promise<RecapConfStanding | undefined> => {
		let pending = confTidsMemo.get(cid);
		if (!pending) {
			pending = confTids(cid);
			confTidsMemo.set(cid, pending);
		}
		const tids = await pending;
		if (!tids.has(tid) || tids.size < 4) {
			return undefined;
		}
		const day = game.day ?? 0;
		// Played after this game: the night's later games, and later nights'.
		let later: GameRow[];
		let after: Map<number, { won: number; lost: number }>;
		let prior: Map<number, { won: number; lost: number }>;
		const tonightFast =
			season === g.get("season") && day === (await lastDayOf());
		const rows = tonightFast ? await schoolRows() : undefined;
		if (rows && [...tids].every((t) => rows.has(t))) {
			// THE LAST NIGHT PLAYED: the schools' records as they stand are
			// the table after it, less what came after this game that night;
			// before it, less the whole night. (No season read.)
			const tonight = (await nightOf(day)).filter(
				(x) =>
					x.kind === "conf" &&
					played(x) &&
					tids.has(x.won!.tid) &&
					tids.has(x.lost!.tid),
			);
			later = tonight.filter((x) => x.gid > game.gid);
			const less = (list: GameRow[]) => {
				const out = new Map<number, { won: number; lost: number }>();
				for (const t of tids) {
					out.set(t, { ...rows.get(t)! });
				}
				for (const x of list) {
					out.get(x.won!.tid)!.won -= 1;
					out.get(x.lost!.tid)!.lost -= 1;
				}
				return out;
			};
			after = less(later);
			prior = less(tonight);
		} else {
			const confGames = new Map<number, GameRow>();
			for (const t of tids) {
				for (const x of await gamesOf(t, game.day)) {
					confGames.set(x.gid, x);
				}
			}
			const list = [...confGames.values()];
			after = confRecords(
				list,
				tids,
				(x) => x.gid === game.gid || before(x, game.gid, day),
			);
			prior = confRecords(list, tids, (x) => (x.day ?? 0) < day);
			later = list.filter(
				(x) =>
					x.kind === "conf" &&
					played(x) &&
					x.gid !== game.gid &&
					!before(x, game.gid, day),
			);
		}
		const now = placeIn(after, tid);
		if (!now) {
			return undefined;
		}
		const was = placeIn(prior, tid);
		// Conference games each school has left after tonight: played later,
		// or still on the schedule.
		const left = new Map<number, number>();
		for (const t of tids) {
			let n = 0;
			for (const x of later) {
				if (x.won!.tid === t || x.lost!.tid === t) {
					n += 1;
				}
			}
			for (const row of await scheduledOf(t)) {
				if (row.day >= day) {
					n += 1;
				}
			}
			left.set(t, n);
		}
		const clinchNow = titleClinch(after, left, tid);
		// Clinched tonight: not settled going in (its game tonight still to
		// play, the others' as they were).
		const leftBefore = new Map(left);
		leftBefore.set(tid, (left.get(tid) ?? 0) + 1);
		const priorMine = new Map(after);
		const mine = after.get(tid)!;
		const oppTid = game.teams.find((t) => t.tid !== tid)?.tid;
		const wonIt = game.won?.tid === tid;
		priorMine.set(tid, {
			won: mine.won - (wonIt ? 1 : 0),
			lost: mine.lost - (wonIt ? 0 : 1),
		});
		if (oppTid !== undefined && priorMine.has(oppTid)) {
			const o = priorMine.get(oppTid)!;
			priorMine.set(oppTid, {
				won: o.won - (wonIt ? 0 : 1),
				lost: o.lost - (wonIt ? 1 : 0),
			});
			leftBefore.set(oppTid, (left.get(oppTid) ?? 0) + 1);
		}
		const clinchBefore =
			game.kind === "conf"
				? titleClinch(priorMine, leftBefore, tid)
				: clinchNow;
		return {
			...now,
			...(was ? { rankBefore: was.rank } : {}),
			...(clinchNow && clinchNow !== clinchBefore
				? { clinched: clinchNow }
				: {}),
		};
	};

	const gameOf = async (game: GameRow) => {
		const kind = game.kind ?? "reg";
		const out: RecapCollegeGame = { kind };
		let seeds: Map<number, number> | undefined;
		if (kind !== "reg" && kind !== "conf") {
			const found = tourneyOf(rows, game);
			if (found) {
				out.tourney = found.tourney;
				seeds = found.seeds;
				const names: string[] = [];
				for (const tid of found.nextTids ?? []) {
					const s = await schoolOf(tid);
					if (s?.name) {
						names.push(`the ${s.region ? `${s.region} ` : ""}${s.name}`);
					}
				}
				if (names.length === 1) {
					out.tourney.next = { name: names[0]! };
				} else if (names.length === 2 && names[0] !== names[1]) {
					out.tourney.next = { either: [names[0]!, names[1]!] };
				}
			}
		}
		return { game: out, seeds };
	};

	// A challenge's or a showcase's name, for a game out of conference.
	const labelOf = async (game: GameRow): Promise<string | undefined> => {
		if ((game.kind ?? "reg") !== "reg" || game.day === undefined) {
			return undefined;
		}
		const names = g.get("collegeTourneyNames");
		const keys = await Promise.all(
			game.teams.slice(0, 2).map(async (t) => {
				const s = await schoolOf(t.tid);
				const conf = confs.find((c) => c.cid === s?.cid);
				return conf?.key ?? conf?.abbrev;
			}),
		);
		if (keys[0] !== undefined && keys[1] !== undefined) {
			const challenge = names?.challenges?.find(
				(c) =>
					(c.confs[0] === keys[0] && c.confs[1] === keys[1]) ||
					(c.confs[0] === keys[1] && c.confs[1] === keys[0]),
			);
			try {
				if (
					challenge &&
					isChallengeNight([keys[0], keys[1]], game.day, game.season)
				) {
					return challenge.name;
				}
			} catch {}
		}
		try {
			return showcaseOf(
				[sidOfTid(game.teams[0]!.tid), sidOfTid(game.teams[1]!.tid)],
				game.day,
				game.season,
			)?.name;
		} catch {
			return undefined;
		}
	};

	// Wins over ranked schools before this game.
	const rankedWinsOf = async (game: GameRow, tid: number) => {
		let n = 0;
		for (const x of await gamesOf(tid, game.day)) {
			if (
				played(x) &&
				x.won!.tid === tid &&
				before(x, game.gid, game.day ?? 0)
			) {
				const i = x.teams.findIndex((t) => t.tid !== tid);
				if (gameRank(x as any, i) !== undefined) {
					n += 1;
				}
			}
		}
		return n;
	};

	const build = async (game: GameRow) => {
		if (!game.teams.every((t) => isSchoolTid(t.tid))) {
			return undefined;
		}
		const { game: collegeGame, seeds } = await gameOf(game);
		const label = await labelOf(game);
		if (label) {
			collegeGame.label = label;
		}
		const teams: RecapCollegeTeam[] = [];
		for (const [i, t] of game.teams.entries()) {
			const s = await schoolOf(t.tid);
			const conf = confs.find((c) => c.cid === s?.cid);
			const out: RecapCollegeTeam = {};
			const rank = gameRank(game as any, i);
			if (rank !== undefined) {
				out.rank = rank;
			}
			if (conf) {
				out.conf = conf.abbrev;
				// Conference record through tonight (tournament games don't
				// count in it).
				const list = await gamesOf(t.tid, game.day);
				let won = 0;
				let lost = 0;
				for (const x of list) {
					if (
						x.kind === "conf" &&
						played(x) &&
						(x.gid === game.gid || before(x, game.gid, game.day ?? 0))
					) {
						if (x.won!.tid === t.tid) {
							won += 1;
						} else {
							lost += 1;
						}
					}
				}
				if (won + lost > 0) {
					out.confRecord = { won, lost };
				}
				// (The race once there is one: four conference games in.)
				if (game.kind === "conf" && s && won + lost >= 4) {
					const st = await standingOf(game, t.tid, s.cid);
					if (st) {
						out.standing = st;
					}
				}
			}
			out.rankedWins = await rankedWinsOf(game, t.tid);
			const town = s ? schoolLocation(s)?.city : undefined;
			if (town) {
				out.town = town;
			}
			const seed = seeds?.get(t.tid);
			if (seed !== undefined) {
				out.seed = seed;
			}
			teams.push(out);
		}
		return { game: collegeGame, teams };
	};

	return { build };
};
