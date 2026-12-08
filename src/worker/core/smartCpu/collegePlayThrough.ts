import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeScheduleGame,
} from "../../../common/collegeTypes.ts";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";
import { coachesSchool } from "../collegeLevel/coached.ts";
import { collegeCalendar } from "../collegeLevel/calendar.ts";
import { classicDaysByNight } from "../collegeLevel/injuryDays.ts";
import type { CollegePlayoffSeries } from "../../../common/collegePlayoffSeries.ts";
import type { Player, PlayThroughPlan } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { GAME_SIGMA } from "../realisticFrontOffice/seasonSim.ts";
import type { StrengthPlayer } from "../realisticFrontOffice/strength.ts";
import {
	getCollegeSeasonTournaments,
	getSchools,
	schoolSeasonsNow,
} from "../collegeLevel/read.ts";
import { collegeEfficiency } from "../collegeLevel/efficiency.ts";
import { COLLEGE_RULES } from "../collegeLevel/sim.ts";
import {
	COLLEGE_GAME_SIGMA,
	collegeFuturesSetup,
} from "../sportsbook/collegeLines.ts";
import {
	type CollegeFuturesRuns,
	simulateCollegeFutures,
} from "../sportsbook/collegeFutures.ts";
import { timed } from "./clock.ts";
import { smartDecidesHere } from "./decidesHere.ts";
import {
	bestLimit,
	gamesAheadLimit,
	getReinjury,
	hurtPlayer,
	lineOf,
	NEVER,
	pointsOver,
	runWeight,
} from "./playThrough.ts";
import {
	DMAX,
	type HurtPlayer,
	MAX_LIMIT,
	playoffRunValue,
	type Reinjury,
	type SeriesAhead,
	winChance,
} from "./playThroughOdds.ts";

// THE SMART CPU'S PLAY THROUGH INJURIES FOR CPU SCHOOLS (Alex, 2026-12-08:
// "make sure smart cpu applies in college with the injury play or not
// play"). The pros' call (playThrough.ts), made the same way - each hurt
// player weighed on his own, his team's games ahead played out with him
// playing at each count of days left or fewer, against the chance he is
// hurt again - and saved the same way (the school's row is a team row: its
// playThroughPlan, which the game reads as a pro team's, loadTeams.ts).
//
// What changes is what a school plays for. A pro team plays for the title
// and the series on the way; a school plays for the national tournament:
// making the field, each game won there, and the title. So:
// - A regular season game (November's too) is worth what winning it does to
//   the school's chance of the field and its run there - read off the
//   college book's own season simulation (sportsbook/collegeFutures.ts:
//   the rest of the season, the conference tournaments, the committee's
//   field). A conference game counts a little more: the tournament's seeds
//   and byes. A school with nothing riding on its games (out of it, or in
//   for sure and its seed set) doesn't risk anybody.
// - A conference tournament: a school sure of an at-large bid is playing
//   for little (losing, it goes on anyway), a one-bid league's school for
//   its whole season.
// - The national tournament: lose and go home, every game.
// - The second tournament (the NIT): nothing worth the risk. Played out,
//   a game there with nothing after it would always look worth playing a
//   man hurt for (no later round to keep him for), which is backwards: his
//   school sits him, as real ones rest players then.
// College injuries count down by days, as pros' do (collegeLevel/
// injuryDays.ts): between a school's games go the classic days between the
// pro days they're played with - two or three in the regular season, more
// between the regular season and the national tournament or its rounds.

// A college game against a pro game, in points: 40 minutes, a slower pace,
// and its own spread (the college book's game sigma against the pros').
// (Worked out when first needed: these modules import each other.)
const gameMinutes = () =>
	COLLEGE_RULES.numPeriods! * COLLEGE_RULES.quarterLength!;
const collegePoints = () =>
	(gameMinutes() / 48) *
	(COLLEGE_RULES.pace! / defaultGameAttributes.pace) *
	(GAME_SIGMA / COLLEGE_GAME_SIGMA);
// A home floor in D1 (collegeLevel/sim.ts homeCourtAdvantage), on the same
// scale.
const homePoints = () => 3.3 * (GAME_SIGMA / COLLEGE_GAME_SIGMA);

// What the final Top 25 credits a season with, in standard deviations
// (collegeLevel/polls.ts tourneyCredit): making the national field, then each
// game won there. A school's run (runWeight of the title, as a pro team's)
// is shared out the same way.
const FIELD_CREDIT = 0.3;
const ROUND_CREDIT = 0.35;
const NATIONAL_ROUNDS = 6;
const shares = () => {
	const unit = runWeight() / (FIELD_CREDIT + NATIONAL_ROUNDS * ROUND_CREDIT);
	return { field: unit * FIELD_CREDIT, round: unit * ROUND_CREDIT };
};

// Games a school's strength is read over in a tournament.
const TOURNEY_GAMES = 4;

// The season played out (the college book's simulation, its runs kept).
const ITERATIONS = 600;

// Each call as it's made, for a probe to read (src/test/college/
// playThroughProbe).
export const collegePlayThroughWatch: {
	// Off, CPU schools keep the default (an A/B's other side).
	off?: boolean;
	onCall?: (call: {
		tid: number;
		pid: number;
		days: number;
		limit: number;
		stage: Stage;
		// The school's next game's kind.
		kind?: string;
		gain: number;
	}) => void;
} = {};

export type Stage = "regular" | "conf" | "national" | "second";

// What winning a game is worth to a school (in titles), its chance of the
// national field, and of an at-large bid if it doesn't take its
// conference's tournament.
type SchoolWorth = {
	win: number;
	conf: number;
	field: number;
	atLarge: number;
};

// Least squares of y on the columns (each centered), the coefficients; a
// column that never moves gets 0.
const regress = (y: Float64Array, cols: Float64Array[]) => {
	const n = y.length;
	const k = cols.length;
	const mean = (x: Float64Array) => x.reduce((a, b) => a + b, 0) / n;
	const my = mean(y);
	const means = cols.map(mean);
	const live = cols.map((x, j) => {
		let v = 0;
		for (let i = 0; i < n; i++) {
			v += (x[i]! - means[j]!) ** 2;
		}
		return v > 1e-9;
	});
	const idx = [...Array(k).keys()].filter((j) => live[j]);
	const m = idx.length;
	const a: number[][] = idx.map(() => new Array(m + 1).fill(0));
	const xs = idx.map((j) => cols[j]!);
	const ms = idx.map((j) => means[j]!);
	const dx = new Float64Array(m);
	for (let i = 0; i < n; i++) {
		const dy = y[i]! - my;
		for (let r = 0; r < m; r++) {
			dx[r] = xs[r]![i]! - ms[r]!;
		}
		for (let r = 0; r < m; r++) {
			const row = a[r]!;
			row[m]! += dx[r]! * dy;
			for (let c = 0; c < m; c++) {
				row[c]! += dx[r]! * dx[c]!;
			}
		}
	}
	// Gaussian elimination.
	for (let c = 0; c < m; c++) {
		let pivot = c;
		for (let r = c + 1; r < m; r++) {
			if (Math.abs(a[r]![c]!) > Math.abs(a[pivot]![c]!)) {
				pivot = r;
			}
		}
		[a[c], a[pivot]] = [a[pivot]!, a[c]!];
		const d = a[c]![c]!;
		if (Math.abs(d) < 1e-12) {
			continue;
		}
		for (let r = 0; r < m; r++) {
			if (r !== c) {
				const f = a[r]![c]! / d;
				for (let cc = c; cc <= m; cc++) {
					a[r]![cc]! -= f * a[c]![cc]!;
				}
			}
		}
	}
	const out = new Array(k).fill(0);
	for (const [r, j] of idx.entries()) {
		const d = a[r]![r]!;
		out[j] = Math.abs(d) < 1e-12 ? 0 : a[r]![m]! / d;
	}
	return out as number[];
};

// From the season's runs: each school's season (the field, games won
// there, the title) set against its regular season wins and conference
// wins, its true strength in the run held apart - so a win's worth is what
// a win more does, not what a better team gets.
export const worthsOfRuns = (
	tids: readonly number[],
	wins: ReadonlyMap<number, Uint8Array>,
	runs: CollegeFuturesRuns,
	iterations: number,
) => {
	const n = tids.length;
	const { field, round } = shares();
	const out = new Map<number, SchoolWorth>();
	const y = new Float64Array(iterations);
	const w = new Float64Array(iterations);
	const c = new Float64Array(iterations);
	const e = new Float64Array(iterations);
	for (const [i, tid] of tids.entries()) {
		let inField = 0;
		let notChampion = 0;
		let atLarge = 0;
		const won = wins.get(tid)!;
		for (let it = 0; it < iterations; it++) {
			const at = it * n + i;
			const f = runs.field[at]!;
			y[it] = f * field + runs.nationalWins[at]! * round + runs.title[at]!;
			w[it] = won[it]!;
			c[it] = runs.confWins[at]!;
			e[it] = runs.trueEm[at]!;
			inField += f;
			if (!runs.confChampion[at]) {
				notChampion += 1;
				atLarge += f;
			}
		}
		const [bWin, bConf] = regress(y, [w, c, e]);
		out.set(tid, {
			win: Math.max(0, bWin!),
			conf: Math.max(0, bConf!),
			field: inField / iterations,
			atLarge: notChampion > 0 ? atLarge / notChampion : 0,
		});
	}
	return out;
};

let worthCache:
	| { key: string; games: number; worth: Map<number, SchoolWorth> }
	| undefined;

const schoolWorths = async (
	season: number,
	schedule: CollegeScheduleGame[],
	tourneys: CollegePlayoffSeries[],
) => {
	const schoolSeasons = (await schoolSeasonsNow(season)).filter(
		(ss) => ss.cid !== undefined,
	);
	const games = schoolSeasons.reduce((a, ss) => a + ss.won + ss.lost, 0);
	let regularLeft = 0;
	for (const game of schedule) {
		if (!COLLEGE_POSTSEASON_KINDS.has(game.kind)) {
			regularLeft += 2;
		}
	}
	const n = schoolSeasons.length;
	// Worked out again every three games a school, or more often as the
	// season runs out, and when the national field is picked.
	const every = Math.min(3 * n, Math.max(n / 2, regularLeft / 10));
	const national = tourneys.some((row) => row.college.kind === "ncaa");
	const key = `${g.get("lid")}:${season}:${national}`;
	if (
		worthCache &&
		worthCache.key === key &&
		games >= worthCache.games &&
		games - worthCache.games < every
	) {
		return worthCache.worth;
	}
	return timed("college play through: win worth", async () => {
		const eff = await timed("college play through: ratings", () =>
			collegeEfficiency(season),
		);
		const { input, active } = collegeFuturesSetup({
			season,
			schoolSeasons,
			schedule: [...schedule].sort((a, b) => a.day - b.day || a.gid - b.gid),
			tourneys,
			eff,
			schools: await getSchools(),
		});
		const sim = await timed("college play through: season sim", async () =>
			simulateCollegeFutures({
				...input,
				iterations: ITERATIONS,
				seed: (season * 7919 + games * 104729 + 3) % 2147483647,
				track: true,
			}),
		);
		const worth = worthsOfRuns(
			active.map((ss) => ss.tid),
			sim.wins,
			sim.runs!,
			ITERATIONS,
		);
		worthCache = { key, games, worth };
		return worth;
	});
};

// Each school as it will be over the next `over` games, in college points
// over the average.
type SchoolsNow = {
	season: number;
	over: number;
	strengths: Map<number, number>;
	lines: Map<number, StrengthPlayer>;
	players: Map<number, Player[]>;
	mean: number;
};

// (Night to night, most players and schools are as they were: their lines
// by their ratings row and value, a school's points by its men's.)
const lineCache = new WeakMap<
	object,
	{ season: number; value: number; line: StrengthPlayer }
>();
const pointsCache = new Map<number, { key: string; points: number }>();

const schoolsNow = (
	rosters: Map<number, Player[]>,
	season: number,
	over: number,
): SchoolsNow => {
	const lines = new Map<number, StrengthPlayer>();
	const raw = new Map<number, number>();
	for (const [tid, roster] of rosters) {
		let key = `${season}:${over}`;
		for (const p of roster) {
			const ratings = p.ratings.at(-1)!;
			let cached = lineCache.get(ratings);
			if (
				!cached ||
				cached.season !== season ||
				cached.value !== p.valueNoPot
			) {
				cached = { season, value: p.valueNoPot, line: lineOf(p, season) };
				lineCache.set(ratings, cached);
			}
			lines.set(p.pid, cached.line);
			key += `,${p.pid}:${p.valueNoPot}:${p.injury.gamesRemaining}`;
		}
		const was = pointsCache.get(tid);
		let points: number;
		if (was?.key === key) {
			points = was.points;
		} else {
			points = pointsOver(roster, lines, over) * collegePoints();
			pointsCache.set(tid, { key, points });
		}
		raw.set(tid, points);
	}
	const mean =
		[...raw.values()].reduce((a, b) => a + b, 0) / Math.max(1, raw.size);
	return {
		season,
		over,
		strengths: new Map([...raw].map(([tid, x]) => [tid, x - mean])),
		lines,
		players: rosters,
		mean,
	};
};

const baseWithout = (now: SchoolsNow, tid: number, pid: number) =>
	pointsOver(now.players.get(tid)!, now.lines, now.over, pid) *
		collegePoints() -
	now.mean;

const teammatesOf = (now: SchoolsNow, tid: number, pid: number) =>
	now.players
		.get(tid)!
		.filter((p) => p.pid !== pid && p.injury.gamesRemaining <= 2)
		.map((p) => now.lines.get(p.pid)!);

// A tournament's bracket: each first-round place's school, the winners
// known (`${round}-${game}`), and each school's seed.
type Bracket = {
	first: [number, number][];
	decided: Map<string, number>;
	seeds: Map<number, number>;
	campusRounds: number;
};

const bracketOf = (row: CollegePlayoffSeries): Bracket => {
	const decided = new Map<string, number>();
	for (const [r, round] of row.series.entries()) {
		for (const [i, m] of round.entries()) {
			if (!m.away || m.home.tid < 0 || m.away.tid < 0) {
				continue;
			}
			if (m.home.won > 0) {
				decided.set(`${r}-${i}`, m.home.tid);
			} else if (m.away.won > 0) {
				decided.set(`${r}-${i}`, m.away.tid);
			}
		}
	}
	const seeds = new Map<number, number>();
	for (const m of row.series[0] ?? []) {
		for (const t of [m.home, m.away]) {
			if (t && t.tid >= 0) {
				seeds.set(t.tid, t.seed);
			}
		}
	}
	return {
		first: (row.series[0] ?? []).map((m) => [m.home.tid, m.away?.tid ?? -1]),
		decided,
		seeds,
		campusRounds: row.college.campusRounds ?? 0,
	};
};

const numRounds = (b: Bracket) => Math.ceil(Math.log2(b.first.length)) + 1;

// The school's games still to come in a bracket, each against whoever may
// be there (by their chances of getting there): the pros' bracket picture
// (playThrough.ts playoffPicture), a game a round. Undefined: out of it.
const pathIn = (
	b: Bracket,
	tid: number,
	base: number,
	strengths: Map<number, number>,
	worthOf: (round: number, last: boolean) => number,
): (SeriesAhead & { round: number })[] | undefined => {
	const j0 = b.first.findIndex(([a, c]) => a === tid || c === tid);
	if (j0 < 0) {
		return;
	}
	const strength = (t: number) => (t === tid ? base : (strengths.get(t) ?? 0));
	const edgeFor = (a: number, o: number, r: number) => {
		if (r >= b.campusRounds) {
			return 0;
		}
		const sa = b.seeds.get(a) ?? 99;
		const so = b.seeds.get(o) ?? 99;
		return sa <= so ? homePoints() : -homePoints();
	};
	const chance = (a: number, o: number, r: number, gain = 0) =>
		winChance(strength(a) + gain - strength(o) + edgeFor(a, o, r));
	const rounds = numRounds(b);
	// Each round's winners, place by place: who and how likely.
	const slots: Map<number, number>[][] = [];
	slots[0] = b.first.map(([a, c], i) => {
		const known = b.decided.get(`0-${i}`);
		if (known !== undefined) {
			return new Map([[known, 1]]);
		}
		if (a < 0 || c < 0) {
			return new Map([[a < 0 ? c : a, 1]]);
		}
		const p = chance(a, c, 0);
		return new Map([
			[a, p],
			[c, 1 - p],
		]);
	});
	for (let r = 1; r < rounds; r++) {
		const prev = slots[r - 1]!;
		const out: Map<number, number>[] = [];
		for (let i = 0; i < prev.length; i += 2) {
			const x = prev[i]!;
			const y = prev[i + 1];
			const known = b.decided.get(`${r}-${i / 2}`);
			if (known !== undefined) {
				out.push(new Map([[known, 1]]));
				continue;
			}
			if (!y || y.size === 0) {
				out.push(x);
				continue;
			}
			const slot = new Map<number, number>();
			for (const [u, v] of [
				[x, y],
				[y, x],
			] as const) {
				for (const [s, ps] of u) {
					let take = 0;
					for (const [o, po] of v) {
						take += po * chance(s, o, r);
					}
					slot.set(s, (slot.get(s) ?? 0) + ps * take);
				}
			}
			out.push(slot);
		}
		slots[r] = out;
	}

	const series: (SeriesAhead & { round: number })[] = [];
	for (let r = 0; r < rounds; r++) {
		let opponents: [number, number][];
		if (r === 0) {
			const [a, c] = b.first[j0]!;
			if (a < 0 || c < 0) {
				// A bye.
				continue;
			}
			opponents = [[a === tid ? c : a, 1]];
		} else {
			const sibling = slots[r - 1]![(j0 >> (r - 1)) ^ 1];
			if (!sibling || sibling.size === 0) {
				// A bye.
				continue;
			}
			opponents = [...sibling].filter(([o]) => o !== tid);
		}
		const known = b.decided.get(`${r}-${j0 >> r}`);
		if (known !== undefined) {
			if (known !== tid) {
				return;
			}
			continue;
		}
		const total = opponents.reduce((a, [, q]) => a + q, 0);
		const round = r;
		series.push({
			need: 1,
			lose: 1,
			won: 0,
			lost: 0,
			winChance: (_k, gain) => {
				let p = 0;
				for (const [o, q] of opponents) {
					p += q * chance(tid, o, round, gain);
				}
				return total > 0 ? p / total : 0.5;
			},
			worth: worthOf(r, r === rounds - 1),
			round,
		});
	}
	return series;
};

// A national tournament from its start, round after round against the kind
// of school still in it then, on a neutral floor (playThrough.ts
// runFromStart, a game a round).
const nationalFromStart = (
	now: SchoolsNow,
	tid: number,
	base: number,
	{ dayOf, nights }: Spacing,
): SeriesAhead[] => {
	const { round } = shares();
	const others = [...now.strengths]
		.filter(([t]) => t !== tid)
		.map(([, s]) => s)
		.sort((a, b) => b - a);
	const series = [...Array(NATIONAL_ROUNDS).keys()].map((r): SeriesAhead => {
		const left = others.slice(0, Math.max(1, 2 ** (NATIONAL_ROUNDS - r) - 1));
		const opponent = left.reduce((a, b) => a + b, 0) / left.length;
		return {
			need: 1,
			lose: 1,
			won: 0,
			lost: 0,
			winChance: (_k, gain) => winChance(base + gain - opponent),
			worth: round + (r === NATIONAL_ROUNDS - 1 ? 1 : 0),
		};
	});
	// (Its rounds from the round of 64, round 1 of the national's nights.)
	return spaced(
		series,
		series.map((_x, r) => nights.national[r + 1]?.[0]),
		dayOf,
	);
};

// When a season's games are: the classic days by night
// (collegeLevel/injuryDays.ts classicDaysByNight) and the national
// tournament's rounds' nights (calendar.ts).
type Spacing = {
	dayOf: (night: number) => number;
	nights: { national: readonly (readonly number[])[] };
};

const runValue = (
	limit: number,
	player: HurtPlayer,
	reinjury: Reinjury,
	series: readonly SeriesAhead[],
) => playoffRunValue({ limit, player, reinjury, series, between: 0 });

// The classic days that go by from one night's game to a later night's,
// beyond the game's own one (SeriesAhead.between); `dayOf`: classicDaysByNight.
const daysApart = (
	dayOf: (night: number) => number,
	night: number | undefined,
	next: number | undefined,
) =>
	night === undefined || next === undefined
		? 0
		: Math.max(0, dayOf(next) - dayOf(night) - 1);

// A run's games, each with the days after it: `nights[i]` is series i's
// night, `then` the night of what comes after the last.
const spaced = <T extends SeriesAhead>(
	series: readonly T[],
	nights: readonly (number | undefined)[],
	dayOf: (night: number) => number,
	then?: number,
): T[] =>
	series.map((x, i) => ({
		...x,
		between: daysApart(
			dayOf,
			nights[i],
			i + 1 < nights.length ? nights[i + 1] : then,
		),
	}));

// Where a school's season is: the tournament it's still in, or its regular
// season.
const stageOf = (
	tid: number,
	rows: { stage: Stage; row: CollegePlayoffSeries; bracket: Bracket }[],
	nextGame: CollegeScheduleGame | undefined,
) => {
	for (const stage of ["national", "second", "conf"] as const) {
		for (const x of rows) {
			if (x.stage !== stage || x.row.college.champion !== undefined) {
				continue;
			}
			if (x.bracket.first.some(([a, c]) => a === tid || c === tid)) {
				return x;
			}
		}
	}
	if (nextGame && !COLLEGE_POSTSEASON_KINDS.has(nextGame.kind)) {
		return { stage: "regular" as const };
	}
};

// The state the last calls were made in, and the schools they were made
// for then.
let plannedAt: { key: string; tids: Set<number> } | undefined;

// Each CPU school's call for each of its hurt players, for its games ahead:
// before each college night (collegeLevel/season.ts), on the device that
// makes the CPU's moves. Only the schools playing on or before college day
// `through` (the calls are made again before each night, so a school's
// next game is the one that counts).
export const planSchoolPlayThrough = async (through: number) => {
	if (
		!g.get("collegeLevel") ||
		!smartVanillaOn() ||
		!smartDecidesHere() ||
		__SPORT !== "basketball" ||
		collegePlayThroughWatch.off
	) {
		return;
	}
	const season = g.get("season");
	const schedule = await idb.cache.collegeSchedule();
	if (schedule.length === 0) {
		return;
	}
	const players = await idb.cache.players.indexGetAll("playersByTid", [
		SCHOOL_TID_OFFSET,
		Infinity,
	]);
	const hurt = players
		.filter((p) => p.injury.gamesRemaining > 0)
		.map((p) => `${p.pid}.${p.tid}.${p.injury.gamesRemaining}`)
		.join(",");
	const tourneys = await getCollegeSeasonTournaments(season);
	let decided = 0;
	for (const row of tourneys) {
		for (const round of row.series) {
			for (const m of round) {
				decided += (m.home.won ?? 0) + (m.away?.won ?? 0);
			}
		}
	}
	const key = `${g.get("lid")}:${season}:${g.get("phase")}:${schedule.length}:${tourneys.length}:${decided}:${hurt}`;
	if (plannedAt?.key !== key) {
		plannedAt = { key, tids: new Set() };
	}
	const done = plannedAt.tids;
	const soon = new Set<number>();
	for (const game of schedule) {
		if (game.day <= through) {
			for (const tid of [game.homeTid, game.awayTid]) {
				if (!done.has(tid)) {
					soon.add(tid);
				}
			}
		}
	}
	if (soon.size === 0) {
		return;
	}
	for (const tid of soon) {
		done.add(tid);
	}
	await timed("college play through", () =>
		planNow(season, schedule, tourneys, players, soon),
	);
};

const planNow = async (
	season: number,
	schedule: CollegeScheduleGame[],
	tourneys: CollegePlayoffSeries[],
	players: Player[],
	soon: Set<number>,
) => {
	const rosters = Map.groupBy(players, (p) => p.tid);
	const byTid = new Map<number, CollegeScheduleGame[]>();
	for (const game of [...schedule].sort(
		(a, b) => a.day - b.day || a.gid - b.gid,
	)) {
		for (const tid of [game.homeTid, game.awayTid]) {
			byTid.getOrInsert(tid, []).push(game);
		}
	}
	// The schools with a call to make: playing soon, a man hurt.
	const calls = [...rosters].filter(
		([tid, roster]) =>
			soon.has(tid) && roster.some((p) => p.injury.gamesRemaining > 0),
	);
	if (calls.length === 0) {
		return;
	}

	const rows = tourneys.flatMap((row) => {
		const kind = row.college.kind;
		const stage: Stage | undefined =
			kind === "ncaa"
				? "national"
				: kind === "nit"
					? "second"
					: kind === "confTourney"
						? "conf"
						: undefined;
		return stage ? [{ stage, row, bracket: bracketOf(row) }] : [];
	});

	// A team's games left in the regular season, on average.
	let regularGames = 0;
	for (const game of schedule) {
		if (!COLLEGE_POSTSEASON_KINDS.has(game.kind)) {
			regularGames += 2;
		}
	}
	const over = Math.max(
		TOURNEY_GAMES,
		Math.round(regularGames / Math.max(1, rosters.size)),
	);
	const now = schoolsNow(rosters, season, over);
	const reinjury = getReinjury();
	const { field: fieldWorth, round: roundWorth } = shares();
	const spacing: Spacing = {
		dayOf: await classicDaysByNight(season),
		nights: collegeCalendar(season),
	};
	// The round of 64's first night: when the national tournament starts.
	const nationalStart = spacing.nights.national[1]?.[0];
	let worths: Map<number, SchoolWorth> | undefined;
	const worthOf = async (tid: number) => {
		worths ??= await schoolWorths(season, schedule, tourneys);
		return worths.get(tid);
	};

	for (const [tid, roster] of calls) {
		const school = await idb.cache.schools.get(tid - SCHOOL_TID_OFFSET);
		// (A school its coach runs: his own Play Through Injuries.)
		if (!school || coachesSchool(school)) {
			continue;
		}
		const games = byTid.get(tid) ?? [];
		const at = stageOf(tid, rows, games[0]);
		const limits: Record<number, number> = {};
		for (const p of roster) {
			const days = p.injury.gamesRemaining;
			if (days <= 0) {
				continue;
			}
			if (days > MAX_LIMIT || !at) {
				limits[p.pid] = 0;
				continue;
			}
			const player = hurtPlayer(p, teammatesOf(now, tid, p.pid), season, {
				gameMinutes: gameMinutes(),
				points: collegePoints(),
			});
			const base = baseWithout(now, tid, p.pid);
			let call = NEVER;
			if (player.gain.slice(1).some((x) => x > 0)) {
				if (at.stage === "regular") {
					const worth = await worthOf(tid);
					if (worth) {
						const margins: number[] = [];
						const weights: number[] = [];
						const nights: number[] = [];
						for (const game of games) {
							if (COLLEGE_POSTSEASON_KINDS.has(game.kind)) {
								continue;
							}
							nights.push(game.day);
							const home = game.homeTid === tid;
							const opp = now.strengths.get(home ? game.awayTid : game.homeTid);
							margins.push(
								base -
									(opp ?? 0) +
									(game.neutralSite ? 0 : home ? homePoints() : -homePoints()),
							);
							weights.push(worth.win + (game.kind === "conf" ? worth.conf : 0));
						}
						// The days between them, and after the last, to the national
						// tournament.
						const gaps = nights.map((night, k) =>
							Math.max(
								0,
								spacing.dayOf(nights[k + 1] ?? nationalStart ?? night) -
									spacing.dayOf(night),
							),
						);
						// The national tournament after: started with each count of
						// days left (him used as well as he can be then), by the
						// chance of being in it.
						const national = nationalFromStart(now, tid, base, spacing);
						const after = new Float64Array(DMAX + 1).fill(-Infinity);
						for (let limit = 0; limit <= MAX_LIMIT; limit++) {
							const value = runValue(limit, player, reinjury, national);
							for (let d = 0; d <= DMAX; d++) {
								after[d] = Math.max(after[d]!, value[d]!);
							}
						}
						call =
							weights.length > 0 && weights.some((x) => x > 0)
								? gamesAheadLimit({
										days,
										player,
										reinjury,
										margins,
										weights,
										gaps,
										after:
											worth.field > 0.01
												? { chance: worth.field, value: after }
												: undefined,
									})
								: NEVER;
					}
				} else if (at.stage === "conf") {
					const worth = await worthOf(tid);
					const atLarge = worth?.atLarge ?? 0;
					const national = nationalFromStart(now, tid, base, spacing);
					const rounds = numRounds(at.bracket);
					const found = pathIn(at.bracket, tid, base, now.strengths, (r) =>
						r === rounds - 1 ? fieldWorth : 0,
					);
					// (Each round's night, and after the last, the national's.)
					const nightOf = (x: { round: number }) =>
						at.row.college.nights?.[x.round]?.[0];
					const path = found
						? spaced(found, found.map(nightOf), spacing.dayOf, nationalStart)
						: undefined;
					call =
						path && path.length > 0
							? bestLimit((limit) => {
									// Out: an at-large bid, if it comes, the days to the
									// national tournament on.
									const then = runValue(limit, player, reinjury, national);
									return runValue(limit, player, reinjury, [
										...path.map((x) => {
											const wait = daysApart(
												spacing.dayOf,
												nightOf(x),
												nationalStart,
											);
											const ifOut = new Float64Array(DMAX + 1);
											for (let d = 0; d <= DMAX; d++) {
												ifOut[d] =
													atLarge * (fieldWorth + then[Math.max(0, d - wait)]!);
											}
											return { ...x, ifOut };
										}),
										...national,
									])[days]!;
								})
							: NEVER;
				} else if (at.stage === "national") {
					const found = pathIn(
						at.bracket,
						tid,
						base,
						now.strengths,
						(_r, last) => roundWorth + (last ? 1 : 0),
					);
					const path = found
						? spaced(
								found,
								found.map(
									({ round }) =>
										at.row.college.nights?.[round]?.[0] ??
										spacing.nights.national[round]?.[0],
								),
								spacing.dayOf,
							)
						: undefined;
					call =
						path && path.length > 0
							? bestLimit(
									(limit) => runValue(limit, player, reinjury, path)[days]!,
								)
							: NEVER;
				}
			}
			limits[p.pid] = call.limit;
			collegePlayThroughWatch.onCall?.({
				tid,
				pid: p.pid,
				days,
				limit: call.limit,
				stage: at.stage,
				kind: games[0]?.kind,
				gain: call.gain,
			});
		}
		// (The game reads a plan for its postseason or regular season games
		// apart: loadTeams.ts.)
		const plan: PlayThroughPlan = {
			season,
			playoffs: !!at && at.stage !== "regular",
			limits,
		};
		if (JSON.stringify(plan) !== JSON.stringify(school.playThroughPlan)) {
			school.playThroughPlan = plan;
			await idb.cache.schools.put(school);
		}
	}
};
