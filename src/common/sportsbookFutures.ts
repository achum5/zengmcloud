import {
	betterSeedHome,
	MARGIN_SIGMA,
	marginToWinProb,
	mulberry32,
	normalCdf,
	normalSample,
	toHalfPointLine,
} from "./sportsbookOdds.ts";
import { possibleFinals, type SeriesScore } from "./seriesBets.ts";
import { type BookDoubt, drawWorlds, type HurtRisk } from "./futuresDoubt.ts";

// Bookmaker-grade futures: the rest of the season simulated, and every
// playoff bracket in it WORKED OUT, not played out. Every market (division,
// conference, title, win totals) is read off the same simulated seasons, so
// they can never contradict each other.
//
// What is simulated and what is exact:
//
//   - The book's doubt about each team's true strength, and the rest of the
//     regular season (who finishes where, so who meets whom), are drawn:
//     thousands of seasons, each a world with its own strengths and
//     standings.
//   - Everything after that is exact in each world. A series' chance is
//     worked out game by game on the real home pattern from its current
//     score; a bracket round by round, each slot a distribution over the
//     teams that can be in it; a division off each team's wins distribution
//     in that world. The board is the average over the worlds.
//
// So a team's title chance is never a count of the seasons it happened to
// win (a 1-in-20,000 shot was a 0 in 4,000 seasons, and had to be patched up
// from its neighbours): every team that reaches a bracket in any world gets
// its own real number, however small, with no sampling noise in it.
//
// Deterministic for a given seed, so lines are stable between sims (they only
// move when league state changes) and the server can re-derive the same board
// to validate a bet.

export type FuturesTeam = {
	tid: number;
	cid: number;
	did: number;
	won: number;
	gamesRemaining: number;
	// Point margin vs an average team (rating + performance blend).
	rating: number;
};

// One remaining regular-season game, so the season sim prices each team's
// ACTUAL schedule - who it still plays and where - instead of a hypothetical
// slate of league-average opponents.
export type FuturesScheduleGame = {
	homeTid: number;
	awayTid: number;
};

// --- The exact series ----------------------------------------------------

// A best-of series from its current score, exactly: the chance the side
// holding home court (`better`) wins it, and the chance it ends after each
// number of games still to play (length[g - 1]: after g more), and that it
// ends then with the better side winning it (`winIn`). `pGame(k, betterHome)` is the better side's chance in the kth game still to play
// (from 0), at home or away by the engine's own rule (betterSeedHome).
export const seriesOdds = ({
	bestOf,
	betterWon = 0,
	otherWon = 0,
	pGame,
}: {
	bestOf: number;
	betterWon?: number;
	otherWon?: number;
	pGame: (k: number, betterHome: boolean) => number;
}): { win: number; length: number[]; winIn: number[] } => {
	const need = Math.ceil(bestOf / 2);
	if (betterWon >= need) {
		return { win: 1, length: [], winIn: [] };
	}
	if (otherWon >= need) {
		return { win: 0, length: [], winIn: [] };
	}
	// layer[b]: the chance of standing at b wins for the better side after k
	// more games (the other side's wins follow from the games played).
	let layer = new Float64Array(need);
	layer[betterWon] = 1;
	let played = betterWon + otherWon;
	let win = 0;
	const length: number[] = [];
	const winIn: number[] = [];
	for (let k = 0; ; k++) {
		const p = pGame(k, betterSeedHome(bestOf, played));
		const next = new Float64Array(need);
		let ended = 0;
		let wonNow = 0;
		let live = false;
		for (let b = 0; b < need; b++) {
			const pr = layer[b]!;
			if (pr === 0) {
				continue;
			}
			const o = played - b;
			if (b + 1 >= need) {
				win += pr * p;
				wonNow += pr * p;
				ended += pr * p;
			} else {
				next[b + 1]! += pr * p;
				live = true;
			}
			if (o + 1 >= need) {
				ended += pr * (1 - p);
			} else {
				next[b]! += pr * (1 - p);
				live = true;
			}
		}
		length.push(ended);
		winIn.push(wonNow);
		if (!live) {
			break;
		}
		layer = next;
		played += 1;
	}
	return { win, length, winIn };
};

// The same, the fast way, for a series whose teams are the same every game:
// only the better side's chance at home and on the road matter. (The board
// works out hundreds of thousands of these.)
const homePatterns = new Map<number, boolean[]>();
let scratch = new Float64Array(16);
let scratchNext = new Float64Array(16);
export const seriesWin = (
	bestOf: number,
	betterWon: number,
	otherWon: number,
	pHome: number,
	pAway: number,
	// Or the better side's chance game by game: the kth game still to play
	// (from 0), at home or away.
	pGame?: (k: number, betterHome: boolean) => number,
): number => {
	const need = Math.ceil(bestOf / 2);
	if (betterWon >= need) {
		return 1;
	}
	if (otherWon >= need) {
		return 0;
	}
	let pattern = homePatterns.get(bestOf);
	if (!pattern) {
		pattern = Array.from({ length: bestOf }, (_, g) =>
			betterSeedHome(bestOf, g),
		);
		homePatterns.set(bestOf, pattern);
	}
	if (scratch.length < need) {
		scratch = new Float64Array(need);
		scratchNext = new Float64Array(need);
	}
	let layer = scratch;
	let next = scratchNext;
	layer.fill(0, 0, need);
	layer[betterWon] = 1;
	let win = 0;
	const first = betterWon + otherWon;
	for (let played = first; played < bestOf; played++) {
		const p = pGame
			? pGame(played - first, pattern[played]!)
			: pattern[played]
				? pHome
				: pAway;
		next.fill(0, 0, need);
		let live = false;
		for (let b = 0; b < need; b++) {
			const pr = layer[b]!;
			if (pr === 0) {
				continue;
			}
			if (b + 1 >= need) {
				win += pr * p;
			} else {
				next[b + 1]! += pr * p;
				live = true;
			}
			if (played - b + 1 < need) {
				next[b]! += pr * (1 - p);
				live = true;
			}
		}
		if (!live) {
			break;
		}
		const swap = layer;
		layer = next;
		next = swap;
	}
	return win;
};

// --- The exact bracket ---------------------------------------------------

// Who can be in a bracket slot: tid -> chance.
type Slot = Map<number, number>;
// A chance too small to move any price on any board: the longest price
// prices a 1-in-2,001 shot.
const NEGLIGIBLE = 1e-12;
// A day on the playoff calendar -> chance (only kept when strengths move from
// day to day).
type Days = Map<number, number>;

const single = (tid: number): Slot => new Map([[tid, 1]]);
const add = (m: Map<number, number>, k: number, v: number) => {
	if (v !== 0) {
		m.set(k, (m.get(k) ?? 0) + v);
	}
};

// One series between whoever fills two slots. `homeOf(a, b)`: a holds home
// court against b. `won`: the current score, for a series under way between
// the two named teams. `start`: the day its next game is played, as a
// distribution - and if `trackDays`, the days it can end on come back.
const slotSeries = ({
	a,
	b,
	bestOf,
	won,
	homeOf,
	gameP,
	start,
	trackDays,
	steady,
	cache,
	fixedStarts = false,
}: {
	a: Slot;
	b: Slot;
	bestOf: number;
	won?: Map<number, number>;
	homeOf: (x: number, y: number) => boolean;
	// The home-court side's chance in one game on `day`, at home or away.
	gameP: (
		better: number,
		other: number,
		day: number,
		betterHome: boolean,
	) => number;
	start: Days;
	trackDays: boolean;
	// Whether a team is the same team every day (its series can be worked out
	// once and kept in `cache`).
	steady: (tid: number) => boolean;
	cache: Map<number, { win: number; length: number[] }>;
	// The next round starts on a set day (see exactBracket), so the days
	// this series can end on aren't needed.
	fixedStarts?: boolean;
}): { winners: Slot; end: Days } => {
	const winners: Slot = new Map();
	const end: Days = new Map();
	for (const [ta, pa] of a) {
		for (const [tb, pb] of b) {
			const w = pa * pb;
			// (A meeting less likely than this can't move any price.)
			if (w < NEGLIGIBLE) {
				continue;
			}
			const aHome = homeOf(ta, tb);
			const better = aHome ? ta : tb;
			const other = aHome ? tb : ta;
			if (!trackDays) {
				const s = seriesWin(
					bestOf,
					won?.get(better) ?? 0,
					won?.get(other) ?? 0,
					gameP(better, other, 0, true),
					gameP(better, other, 0, false),
				);
				add(winners, better, w * s);
				add(winners, other, w * (1 - s));
				continue;
			}
			const bw = won?.get(better) ?? 0;
			const ow = won?.get(other) ?? 0;
			// The same two teams every night: worked out once, whatever the day.
			const sameEveryDay = steady(better) && steady(other);
			// (tid, tid, wins, wins, length: one number, for speed.)
			const key =
				(((better * 65_536 + other) * 16 + bw) * 16 + ow) * 32 + bestOf;
			if (fixedStarts && !sameEveryDay) {
				for (const [day, pd] of start) {
					const win = seriesWin(bestOf, bw, ow, 0, 0, (k, betterHome) =>
						gameP(better, other, day + k, betterHome),
					);
					add(winners, better, w * pd * win);
					add(winners, other, w * pd * (1 - win));
				}
				continue;
			}
			for (const [day, pd] of start) {
				let s = sameEveryDay ? cache.get(key) : undefined;
				if (!s) {
					s = seriesOdds({
						bestOf,
						betterWon: bw,
						otherWon: ow,
						pGame: (k, betterHome) => gameP(better, other, day + k, betterHome),
					});
					if (sameEveryDay) {
						cache.set(key, s);
					}
				}
				add(winners, better, w * pd * s.win);
				add(winners, other, w * pd * (1 - s.win));
				for (const [g, pg] of s.length.entries()) {
					add(end, day + g, w * pd * pg);
				}
			}
		}
	}
	return { winners, end };
};

// The day after the last of a round's series ends, given each one's end-day
// distribution (independent of each other) and the day the round started
// (a series already over, or a bye, holds nothing up).
const nextRoundStart = (
	ends: Days[],
	roundStart: number,
	horizon: number,
): Days => {
	const ds = new Set<number>([roundStart - 1]);
	const norm: Days[] = [];
	for (const e of ends) {
		let total = 0;
		for (const p of e.values()) {
			total += p;
		}
		if (total <= 0) {
			continue;
		}
		const n: Days = new Map();
		for (const [d, p] of e) {
			n.set(d, p / total);
			ds.add(d);
		}
		norm.push(n);
	}
	const sorted = [...ds].sort((x, y) => x - y);
	const out: Days = new Map();
	let prevCdf = 0;
	for (const d of sorted) {
		let cdf = d >= roundStart - 1 ? 1 : 0;
		for (const n of norm) {
			let c = 0;
			for (const [dd, p] of n) {
				if (dd <= d) {
					c += p;
				}
			}
			cdf *= c;
		}
		add(out, Math.min(horizon, Math.max(roundStart, d + 1)), cdf - prevCdf);
		prevCdf = cdf;
	}
	return out;
};

// How many playoff days a round of best-of-n series typically takes before
// the next one starts: the last of its series to finish, on average (a round
// of best-of-sevens is over in about six days).
export const roundDays = (bestOf: number) => Math.max(1, bestOf - 1);

type Matchup = {
	a: Slot;
	b?: Slot;
	won?: Map<number, number>;
	aHome?: boolean;
	start?: number;
};

// A bracket worked out from its first round on: `first` in bracket order
// (winners of 2i and 2i+1 meet next), each side a slot. Rounds are played
// until one team is left. Returns each round's winners (round 0 first) and
// the two slots of the last series (the finalists).
const exactBracket = ({
	first,
	bestOfAt,
	homeOf,
	gameP,
	hcaOffAt,
	firstStart,
	trackDays,
	steady = () => true,
	horizon = Infinity,
	fixedStarts = false,
}: {
	// (`aHome`: a holds home court whoever fills the two slots; `start`: the
	// day the series' next game is played, when later than the round's.)
	first: Matchup[];
	// Games in the series of round r (from 0) when `teamsLeft` teams start it.
	bestOfAt: (r: number, teamsLeft: number) => number;
	homeOf: (x: number, y: number) => boolean;
	gameP: (
		better: number,
		other: number,
		day: number,
		betterHome: boolean,
		neutral: boolean,
	) => number;
	// Whether round r (with this many series) is played on neutral floors.
	hcaOffAt: (r: number, numSeries: number) => boolean;
	firstStart: number;
	trackDays: boolean;
	steady?: (tid: number) => boolean;
	// The last day anyone's strength changes: every day after it is the same
	// day as far as the bracket is concerned.
	horizon?: number;
	// Each round after the first starts the typical number of days after the
	// one before (roundDays) rather than on each day it can, worked out from
	// how its series end. Each game is still played on its own day, by the
	// teams as they stand then; only when a later round starts is taken as
	// typical. (Kept for brackets whose every team moves day to day - the
	// injuries still to come - where the full spread of start days costs ten
	// times as much for a few hundredths of a point.)
	fixedStarts?: boolean;
}): { rounds: Slot[][]; finalists: Slot[]; champion: Slot } => {
	const cache = new Map<number, { win: number; length: number[] }>();
	let field: Matchup[] = first;
	let roundStart: Days = new Map([[firstStart, 1]]);
	const rounds: Slot[][] = [];
	let finalists: Slot[] = [];
	for (let r = 0; field.length > 0; r++) {
		if (field.length === 1) {
			finalists = field[0]!.b ? [field[0]!.a, field[0]!.b] : [field[0]!.a];
		}
		const teamsLeft = field.reduce((s, m) => s + (m.b ? 2 : 1), 0);
		const bestOf = bestOfAt(r, teamsLeft);
		const neutral = hcaOffAt(r, field.length);
		const winners: Slot[] = [];
		const next: Days = new Map();
		for (const [d0, pd0] of trackDays ? roundStart : new Map([[0, 1]])) {
			const ends: Days[] = [];
			for (const [i, m] of field.entries()) {
				if (!m.b) {
					if (winners[i] === undefined) {
						winners[i] = new Map();
					}
					for (const [t, p] of m.a) {
						add(winners[i]!, t, p * pd0);
					}
					continue;
				}
				const s = slotSeries({
					a: m.a,
					b: m.b,
					bestOf,
					won: m.won,
					homeOf: m.aHome ? () => true : homeOf,
					gameP: (better, other, day, betterHome) =>
						gameP(better, other, day, betterHome, neutral),
					start: new Map([[Math.max(d0, m.start ?? d0), 1]]),
					trackDays,
					steady,
					cache,
					fixedStarts,
				});
				if (winners[i] === undefined) {
					winners[i] = new Map();
				}
				for (const [t, p] of s.winners) {
					add(winners[i]!, t, p * pd0);
				}
				ends.push(s.end);
			}
			if (trackDays && fixedStarts) {
				add(next, d0 + roundDays(bestOf), pd0);
			} else if (trackDays) {
				for (const [d, p] of nextRoundStart(ends, d0, horizon)) {
					add(next, d, p * pd0);
				}
			}
		}
		rounds.push(winners);
		if (winners.length === 1) {
			return { rounds, finalists, champion: winners[0]! };
		}
		const pairs: Matchup[] = [];
		for (let i = 0; i + 1 < winners.length; i += 2) {
			pairs.push({ a: winners[i]!, b: winners[i + 1]! });
		}
		if (winners.length % 2 === 1) {
			pairs.push({ a: winners.at(-1)! });
		}
		field = pairs;
		roundStart = trackDays ? next : new Map([[0, 1]]);
	}
	return { rounds, finalists, champion: new Map() };
};

// Seeds in bracket order for a field of k (a power of two), 0 the best: the
// first round pairs as BBGM's playoffs do (1-8, 4-5, 3-6, 2-7 for eight -
// see season/genPlayoffSeeds.ts).
export const standardBracket = (k: number): [number, number][] => {
	let round: [number, number][] = [[0, 1]];
	while (round.length * 2 < k) {
		const max = round.length * 4 - 1;
		const next: [number, number][] = [];
		for (const m of round) {
			const swap = (next.length / 2) % 2 === 1;
			const x = swap ? m[1] : m[0];
			const y = swap ? m[0] : m[1];
			next.push([x, max - x], [y, max - y]);
		}
		round = next;
	}
	return k >= 2 ? round : [];
};

// A play-in, worked out: who takes the 7 slot (the 7-8 game's winner) and who
// the 8 (the last game's), each a distribution. `p(home, away, day)` is the
// home side's chance; known results are taken as played.
const exactPlayIn = (
	games: {
		first: { home: number; away: number; winner?: number };
		second: { home: number; away: number; winner?: number };
		last?: { home: number; away: number; winner?: number };
	},
	p: (home: number, away: number, day: number) => number,
	lastDay: number,
): { seven: Slot; eight: Slot } => {
	const play = (
		g: { home: number; away: number; winner?: number },
		day: number,
	) => {
		const ph =
			g.winner !== undefined
				? g.winner === g.home
					? 1
					: 0
				: p(g.home, g.away, day);
		return ph;
	};
	const p1 = play(games.first, 0);
	const p2 = play(games.second, 0);
	const seven: Slot = new Map();
	add(seven, games.first.home, p1);
	add(seven, games.first.away, 1 - p1);
	const eight: Slot = new Map();
	if (games.last) {
		const p3 = play(games.last, lastDay);
		add(eight, games.last.home, p3);
		add(eight, games.last.away, 1 - p3);
		return { seven, eight };
	}
	// The 7-8 game's loser hosts the 9-10 game's winner.
	for (const [loser, pl] of [
		[games.first.away, p1],
		[games.first.home, 1 - p1],
	] as const) {
		for (const [w, pw] of [
			[games.second.home, p2],
			[games.second.away, 1 - p2],
		] as const) {
			const q = p(loser, w, lastDay);
			add(eight, loser, pl * pw * q);
			add(eight, w, pl * pw * (1 - q));
		}
	}
	return { seven, eight };
};

// How the book's doubt about each team is averaged over: `draws` worlds, each
// drawing every team's miss once (antithetic pairs, so the average is
// centred), the miss riding with the team through every game it plays.
const drawMisses = (
	tids: number[],
	sd: (tid: number) => number,
	draws: number,
	seed: number,
): Map<number, number>[] => {
	if (tids.every((tid) => sd(tid) === 0)) {
		return [new Map()];
	}
	const rand = mulberry32(seed);
	const out: Map<number, number>[] = [];
	const n = Math.max(2, Math.round(draws / 2) * 2);
	for (let i = 0; i < n; i += 2) {
		const plus = new Map<number, number>();
		const minus = new Map<number, number>();
		for (const tid of tids) {
			const z = normalSample(rand) * sd(tid);
			plus.set(tid, z);
			minus.set(tid, -z);
		}
		out.push(plus, minus);
	}
	return out;
};

export type FuturesResult = {
	titleProb: Map<number, number>;
	confProb: Map<number, number>;
	divProb: Map<number, number>;
	winTotals: Map<
		number,
		{
			line: number;
			pOver: number;
			// Spread of the simulated final-wins distribution, and the mean
			// dP(win a game)/d(rating point) over the team's slate - what the
			// pricing layer needs to charge for its own rating uncertainty (see
			// getLines' win-total load).
			winsSd: number;
			slope: number;
			// Mean of the simulated final wins.
			meanWins: number;
		}
	>;
};

const largestPowerOfTwoAtMost = (n: number): number =>
	2 ** Math.floor(Math.log2(Math.max(1, n)));

// The chance each team finishes with the most wins in its group, given each
// one's wins as a distribution (a team's own wins so far plus its games left
// at its per-game chance, the binomial read off a normal curve), ties split
// evenly as the season sim's coin breaks them.
const groupWinner = (
	members: { won: number; left: number; p: number }[],
): number[] => {
	const n = members.length;
	const los: number[] = [];
	const pmfs: Float64Array[] = [];
	for (const { won, left, p } of members) {
		if (left <= 0) {
			los.push(won);
			pmfs.push(Float64Array.of(1));
			continue;
		}
		const mean = left * p;
		const sd = Math.sqrt(Math.max(0.25, left * p * (1 - p)));
		const from = Math.max(0, Math.floor(mean - 5 * sd));
		const to = Math.min(left, Math.ceil(mean + 5 * sd));
		const pmf = new Float64Array(to - from + 1);
		let total = 0;
		let below = 0;
		for (let k = from; k <= to; k++) {
			const upTo = k === to ? 1 : normalCdf((k + 0.5 - mean) / sd);
			const v = Math.max(0, upTo - below);
			pmf[k - from] = v;
			total += v;
			below = upTo;
		}
		for (let k = 0; k < pmf.length; k++) {
			pmf[k]! /= total;
		}
		los.push(won + from);
		pmfs.push(pmf);
	}
	// Nobody can be ahead of everyone at fewer wins than the second-highest
	// floor in the group.
	const sortedLos = [...los].sort((a, b) => b - a);
	const start = sortedLos[1] ?? sortedLos[0]!;
	let end = -Infinity;
	for (let i = 0; i < n; i++) {
		end = Math.max(end, los[i]! + pmfs[i]!.length - 1);
	}
	const cdf = new Float64Array(n);
	for (let j = 0; j < n; j++) {
		const pmf = pmfs[j]!;
		for (let k = 0; k < pmf.length && los[j]! + k < start; k++) {
			cdf[j]! += pmf[k]!;
		}
	}
	const share = new Float64Array(n);
	const out = new Float64Array(n);
	for (let w = start; w <= end; w++) {
		// Each rival's share of "not beating i at w": below it, or level and
		// losing the coin.
		let zeros = 0;
		let prod = 1;
		for (let j = 0; j < n; j++) {
			const f = pmfs[j]![w - los[j]!] ?? 0;
			const s = cdf[j]! + 0.5 * f;
			share[j] = s;
			if (s === 0) {
				zeros += 1;
			} else {
				prod *= s;
			}
		}
		if (zeros < 2) {
			for (let i = 0; i < n; i++) {
				const f = pmfs[i]![w - los[i]!] ?? 0;
				if (f === 0) {
					continue;
				}
				if (share[i] === 0) {
					out[i]! += f * prod;
				} else if (zeros === 0) {
					out[i]! += (f * prod) / share[i]!;
				}
			}
		}
		for (let j = 0; j < n; j++) {
			cdf[j]! += pmfs[j]![w - los[j]!] ?? 0;
		}
	}
	let sum = 0;
	for (let i = 0; i < n; i++) {
		sum += out[i]!;
	}
	return Array.from(out, (x) => (sum > 0 ? x / sum : 1 / n));
};

export const simulateFutures = ({
	teams,
	numGamesPlayoffSeries,
	iterations = 4000,
	seed = 1,
	ratingUncertainty = 3.5,
	playoffUncertainty,
	schedule,
	hcaPoints = 0,
	playoffHcaPoints,
	sigma = MARGIN_SIGMA,
	playoffsNeutral = false,
	finalsNeutral = false,
	playoffRatings,
	playIn = false,
	byConf = true,
	bookDoubt,
}: {
	teams: FuturesTeam[];
	// Best-of lengths per playoff round, first round first (e.g. [7,7,7,7]).
	numGamesPlayoffSeries: number[];
	// Seasons simulated.
	iterations?: number;
	seed?: number;
	// How unsure the book is about each team's true strength, in points. Each
	// simulated season draws every team's true strength around its rating by
	// this much - real books never treat strength as known exactly, which is
	// why a solid 3rd-best team gets genuine title equity (+2500, not 99-1).
	ratingUncertainty?: number;
	// How unsure it is of each team's PLAYOFF strength, per team, when that is
	// measured separately (see playoffRatings): the same draw of how much
	// better or worse a team is than the book thinks, at this size in May.
	// Missing: ratingUncertainty.
	playoffUncertainty?: Map<number, number>;
	// The remaining regular-season games. When present, each team's per-game win
	// probability comes from its actual slate - opponents' ratings and the
	// home/away split - instead of a league-average opponent. Omitted (or a team
	// absent from it): balanced schedule vs the average of the OTHER teams.
	schedule?: FuturesScheduleGame[];
	// Home team's expected margin bump, in points (engine-calibrated,
	// length-scaled by the caller). Drives the schedule weighting above.
	hcaPoints?: number;
	// The playoff series' home edge, when it differs (basketball's measured
	// playoff HCA is ~1.5 points bigger). Defaults to hcaPoints.
	playoffHcaPoints?: number;
	// Per-game margin sigma (length-scaled by the caller).
	sigma?: number;
	// League set to neutral-site playoffs: no home edge in any playoff series
	// (regular-season HCA still applies).
	playoffsNeutral?: boolean;
	// League set to a neutral-site finals: no home edge in the final series.
	finalsNeutral?: boolean;
	// Per-tid rating for PLAYOFF games, when it differs from the regular
	// season's (basketball: measured on the engine under playoff rules).
	// Missing entries (or the whole map) fall back to the team's rating.
	playoffRatings?: Map<number, number>;
	// The league plays a play-in for its last two playoff places: the four
	// teams just inside and outside the line play the 7-8 / 9-10 / last-chance
	// games for them, so a 9th or 10th seed has a way in and a 7th or 8th can
	// still miss out.
	playIn?: boolean;
	// Playoffs seeded by conference (each sends its top teams to its own
	// bracket); false is one league-wide field, the conferences ignored.
	byConf?: boolean;
	// The real book's doubt about each team's playoff strength, on top of
	// playoffUncertainty, as simulatePlayoffBracket takes it once the bracket
	// is set (futuresDoubt.ts): a t, drawn with the same z (a team better than
	// the book thinks is better in both), its scale stretched by a chi-square.
	bookDoubt?: BookDoubt;
}): FuturesResult => {
	const rounds = Math.max(1, numGamesPlayoffSeries.length);
	const cids = [...new Set(teams.map((t) => t.cid))];
	const perConfCap = Math.max(
		1,
		Math.round(2 ** rounds / Math.max(1, byConf ? cids.length : 1)),
	);

	const rand = mulberry32(seed);

	// Each team's remaining slate, aggregated EXACTLY: the mean per-game win
	// probability over its actual games (each with its opponent's rating and
	// home/away HCA), not the win probability of the mean margin - Phi is
	// concave above a half, so collapsing a varied slate to its mean margin
	// quietly overpaid every strong team about a win. `slope` is the mean
	// dP/d(rating), so per-iteration jitter moves the probability to first
	// order without re-walking the schedule. (Opponents' jitters average out
	// over a slate - noise an order of magnitude below the team's own.)
	const normalPdf = (z: number) =>
		Math.exp(-0.5 * z * z) / Math.sqrt(2 * Math.PI);
	const ratingByTid = new Map(teams.map((t) => [t.tid, t.rating]));
	const scheduleStats = new Map<
		number,
		{ n: number; pSum: number; slopeSum: number }
	>();
	const addGame = (tid: number, margin: number) => {
		let s = scheduleStats.get(tid);
		if (!s) {
			s = { n: 0, pSum: 0, slopeSum: 0 };
			scheduleStats.set(tid, s);
		}
		s.n += 1;
		s.pSum += marginToWinProb(margin, sigma);
		s.slopeSum += normalPdf(margin / sigma) / sigma;
	};
	if (schedule) {
		for (const game of schedule) {
			const home = ratingByTid.get(game.homeTid);
			const away = ratingByTid.get(game.awayTid);
			if (home === undefined || away === undefined) {
				continue;
			}
			addGame(game.homeTid, home - away + hcaPoints);
			addGame(game.awayTid, away - home - hcaPoints);
		}
	}
	// Per team: mean per-game win probability over the slate, and its
	// sensitivity to the team's own rating.
	const baseP = new Map<number, { p: number; slope: number }>();
	for (const t of teams) {
		const s = scheduleStats.get(t.tid);
		if (s && s.n > 0) {
			baseP.set(t.tid, { p: s.pSum / s.n, slope: s.slopeSum / s.n });
		} else {
			// No schedule yet (the preseason - the app draws it up on opening
			// night): a balanced one, every other team home and away, each game
			// at its own margin like a real slate. Read off the average
			// opponent instead, every strong team was paid the win that Phi's
			// curve takes back over a real slate, and every weak one lost it:
			// the preseason win totals ran 6% wider than the same rosters'
			// opening-night ones, in every league audited.
			let n = 0;
			let pSum = 0;
			let slopeSum = 0;
			for (const o of teams) {
				if (o.tid === t.tid) {
					continue;
				}
				for (const hca of [hcaPoints, -hcaPoints]) {
					const margin = t.rating - o.rating + hca;
					n += 1;
					pSum += marginToWinProb(margin, sigma);
					slopeSum += normalPdf(margin / sigma) / sigma;
				}
			}
			baseP.set(
				t.tid,
				n > 0
					? { p: pSum / n, slope: slopeSum / n }
					: { p: 0.5, slope: normalPdf(0) / sigma },
			);
		}
	}

	const titleSum = new Map<number, number>();
	const confSum = new Map<number, number>();
	const divSum = new Map<number, number>();
	const winsSamples = new Map<number, number[]>(teams.map((t) => [t.tid, []]));

	// The best-of for a series when `fieldLen` teams remain ANYWHERE in the
	// bracket path: a field of 2 in a conference is the conference finals
	// (second-to-last round overall), the finals themselves are the last entry,
	// and in one league-wide field a field of 2 is the finals.
	type BracketKind = "conf" | "finals" | "league";
	const bestOfForField = (fieldLen: number, kind: BracketKind): number => {
		const idx =
			kind === "finals"
				? rounds - 1
				: Math.min(
						rounds - 1,
						Math.max(
							0,
							rounds - (kind === "conf" ? 1 : 0) - Math.log2(fieldLen),
						),
					);
		return numGamesPlayoffSeries[idx] ?? 7;
	};

	const basePlayoffHca = playoffHcaPoints ?? hcaPoints;

	// One simulated world's teams.
	const simWins = new Map<number, number>();
	const playoffStrength = new Map<number, number>();
	const homeOf = (x: number, y: number) =>
		(simWins.get(x) ?? 0) >= (simWins.get(y) ?? 0);
	const gameP = (
		better: number,
		other: number,
		_day: number,
		betterHome: boolean,
		neutral: boolean,
	) =>
		marginToWinProb(
			playoffStrength.get(better)! -
				playoffStrength.get(other)! +
				(neutral ? 0 : betterHome ? basePlayoffHca : -basePlayoffHca),
			sigma,
		);

	// A seeded field (best first) worked out: its champion. Field size a power
	// of two; the last two places through the play-in where there is one.
	const runBracket = (sorted: number[], K: number, kind: BracketKind) => {
		const slots: Slot[] = sorted.slice(0, K).map(single);
		if (playIn && K >= 2 && sorted.length >= K + 2) {
			const { seven, eight } = exactPlayIn(
				{
					first: { home: sorted[K - 2]!, away: sorted[K - 1]! },
					second: { home: sorted[K]!, away: sorted[K + 1]! },
				},
				(home, away) =>
					marginToWinProb(
						playoffStrength.get(home)! -
							playoffStrength.get(away)! +
							(playoffsNeutral ? 0 : basePlayoffHca),
						sigma,
					),
				0,
			);
			slots[K - 2] = seven;
			slots[K - 1] = eight;
		}
		if (K === 1) {
			return slots[0]!;
		}
		const first = standardBracket(K).map(([x, y]) => ({
			a: slots[x]!,
			b: slots[y]!,
		}));
		return exactBracket({
			first,
			bestOfAt: (_r, teamsLeft) => bestOfForField(teamsLeft, kind),
			homeOf,
			gameP,
			hcaOffAt: (_r, numSeries) =>
				playoffsNeutral ||
				(kind !== "conf" && numSeries === 1 && finalsNeutral),
			firstStart: 0,
			trackDays: false,
		}).champion;
	};

	const byDiv = new Map<number, FuturesTeam[]>();
	for (const t of teams) {
		const list = byDiv.get(t.did) ?? [];
		list.push(t);
		byDiv.set(t.did, list);
	}
	const pOf = new Map<number, number>();
	const confTeams = new Map(
		cids.map((cid) => [cid, teams.filter((t) => t.cid === cid)]),
	);

	for (let iter = 0; iter < iterations; iter++) {
		// 1. Draw each team's TRUE strength for this simulated world (the book's
		// rating is an estimate, not a fact), then simulate the rest of the
		// regular season (normal approximation of the binomial over remaining
		// games), with a tiny jitter for tie-breaks.
		//
		// No pace clamp here, on purpose. The old [0.15, 0.85] backstop encoded
		// "even the 73-9 Warriors only won 89%" - true of the NBA, false of the
		// engine, which happily lets a +20 roster win 94% of its games. Capping
		// the book at 0.85 while the engine kept winning made every juggernaut
		// win-total Over free money. marginToWinProb's own [0.005, 0.995] clamp
		// still applies.
		for (const t of teams) {
			const z = normalSample(rand);
			const jitter = z * ratingUncertainty;
			const base = baseP.get(t.tid)!;
			const p = Math.min(0.995, Math.max(0.005, base.p + base.slope * jitter));
			pOf.set(t.tid, p);
			let wins = t.won;
			if (t.gamesRemaining > 0) {
				const mean = t.gamesRemaining * p;
				const sd = Math.sqrt(Math.max(0.25, t.gamesRemaining * p * (1 - p)));
				const extra = Math.round(mean + normalSample(rand) * sd);
				wins += Math.min(t.gamesRemaining, Math.max(0, extra));
			}
			winsSamples.get(t.tid)!.push(wins);
			simWins.set(t.tid, wins + rand() * 0.5);
			// The same world, in playoff games: the team is as much better or
			// worse than the book thinks there as here, at the playoff
			// measurement's own size of doubt - and the real book's.
			let bookSd = 0;
			if (bookDoubt && bookDoubt.scale > 0) {
				let chi2 = 0;
				for (let k = 0; k < bookDoubt.dof; k++) {
					chi2 += normalSample(rand) ** 2;
				}
				bookSd =
					bookDoubt.scale * Math.sqrt(bookDoubt.dof / Math.max(1e-9, chi2));
			}
			playoffStrength.set(
				t.tid,
				(playoffRatings?.get(t.tid) ?? t.rating) +
					z * ((playoffUncertainty?.get(t.tid) ?? ratingUncertainty) + bookSd),
			);
		}

		// 2. Division winners, worked out from each team's wins in this world.
		for (const members of byDiv.values()) {
			const shares = groupWinner(
				members.map((t) => ({
					won: t.won,
					left: t.gamesRemaining,
					p: pOf.get(t.tid)!,
				})),
			);
			for (const [i, t] of members.entries()) {
				add(divSum, t.tid, shares[i]!);
			}
		}

		// 3. Conference playoffs (or one league-wide field), worked out.
		const bySimWins = (list: FuturesTeam[]) =>
			list.map((t) => t.tid).sort((a, b) => simWins.get(b)! - simWins.get(a)!);
		if (byConf) {
			const champs: Slot[] = [];
			for (const cid of cids) {
				const sorted = bySimWins(confTeams.get(cid)!);
				if (sorted.length === 0) {
					continue;
				}
				const K = largestPowerOfTwoAtMost(Math.min(perConfCap, sorted.length));
				const champ = runBracket(sorted, K, "conf");
				for (const [tid, p] of champ) {
					add(confSum, tid, p);
				}
				champs.push(champ);
			}
			// 4. The finals between the conference champions.
			const field = champs.slice(0, largestPowerOfTwoAtMost(champs.length));
			if (field.length === 1) {
				for (const [tid, p] of field[0]!) {
					add(titleSum, tid, p);
				}
			} else if (field.length > 1) {
				const pairs: { a: Slot; b: Slot }[] = [];
				for (let i = 0; i + 1 < field.length; i += 2) {
					pairs.push({ a: field[i]!, b: field[i + 1]! });
				}
				const champ = exactBracket({
					first: pairs,
					bestOfAt: (r) =>
						numGamesPlayoffSeries[
							Math.max(0, rounds - Math.log2(field.length) + r)
						] ?? 7,
					homeOf,
					gameP,
					hcaOffAt: (_r, numSeries) =>
						playoffsNeutral || (numSeries === 1 && finalsNeutral),
					firstStart: 0,
					trackDays: false,
				}).champion;
				for (const [tid, p] of champ) {
					add(titleSum, tid, p);
				}
			}
		} else {
			const sorted = bySimWins(teams);
			const K = largestPowerOfTwoAtMost(Math.min(perConfCap, sorted.length));
			for (const [tid, p] of runBracket(sorted, K, "league")) {
				add(titleSum, tid, p);
			}
		}
	}

	// Win totals: scan half-point lines around the median and take the one
	// closest to a coin flip, so the juice stays near-balanced (-110/-110 style)
	// instead of a lopsided +215/-265 market.
	const winTotals: FuturesResult["winTotals"] = new Map();
	for (const t of teams) {
		const samples = winsSamples.get(t.tid)!.sort((a, b) => a - b);
		const median = samples[Math.floor(samples.length / 2)] ?? t.won;
		const base = toHalfPointLine(median);
		let best = { line: base, pOver: 0, dist: Infinity };
		for (let offset = -3; offset <= 3; offset++) {
			const line = base + offset;
			const pOver =
				samples.filter((w) => w > line).length / Math.max(1, samples.length);
			const dist = Math.abs(pOver - 0.5);
			if (dist < best.dist) {
				best = { line, pOver, dist };
			}
		}
		const mean =
			samples.reduce((a, b) => a + b, 0) / Math.max(1, samples.length);
		const winsSd = Math.sqrt(
			samples.reduce((s, w) => s + (w - mean) ** 2, 0) /
				Math.max(1, samples.length),
		);
		winTotals.set(t.tid, {
			line: best.line,
			pOver: best.pOver,
			winsSd,
			slope: baseP.get(t.tid)!.slope,
			meanWins: mean,
		});
	}

	const toProb = (m: Map<number, number>) => {
		const out = new Map<number, number>();
		for (const t of teams) {
			out.set(t.tid, (m.get(t.tid) ?? 0) / iterations);
		}
		return out;
	};

	return {
		titleProb: toProb(titleSum),
		confProb: toProb(confSum),
		divProb: toProb(divSum),
		winTotals,
	};
};

// --- In-playoffs futures: simulate the REAL bracket from its current state ---
//
// Once the playoffs start, the hypothetical simulateFutures bracket above is
// wrong in the worst way: it keeps seeding a fantasy round-1 tournament from
// regular-season records, so an already-ELIMINATED team with a great record
// stays the title favorite and a team up 3-0 in a series gets no credit. This
// simulator instead takes the actual bracket - who's still alive, each series'
// current wins - and Monte Carlos only what's left to play.

export type BracketTeam = {
	tid: number;
	cid: number;
	// Series wins so far in the CURRENT round's matchup.
	won: number;
	// A first-round slot still waiting on the play-in: `tid` is whoever holds
	// it for now, and the play-in decides who really does (see PlayInState).
	pending?: boolean;
};

// One play-in tournament as it stands: the 7-8 game, the 9-10 game, and the
// game between the 7-8 loser and the 9-10 winner once it is set. A game with
// a `winner` has been played. The 7-8 winner takes the slot held by the 7-8
// game's home team, the last game's winner the one held by its away team -
// exactly as updatePlayoffSeries fills them.
export type PlayInGame = {
	home: { tid: number; cid: number };
	away: { tid: number; cid: number };
	winner?: number;
};
export type PlayInState = [PlayInGame, PlayInGame, PlayInGame?];

export type BracketMatchup = {
	home: BracketTeam;
	// Missing away = a bye; home advances automatically.
	away?: BracketTeam;
	// Playoff days until this series' next game (0: tonight). A series whose
	// game tonight is already played (watched live before the rest of the
	// slate) waits a day.
	nextDay?: number;
};

export type BracketFuturesResult = {
	titleProb: Map<number, number>;
	// P(reach the final series) - the "wins the conference" market in a standard
	// two-conference bracket.
	confProb: Map<number, number>;
	// P(win the series being played now) - through the play-in first for a
	// team still in it.
	seriesProb: Map<number, number>;
	// Each series being played now, or set to be: the chance of every final
	// score it can still have. (Not one still waiting on the play-in, nor a
	// single game.)
	seriesFinals: SeriesFinals[];
};

export type SeriesFinals = {
	// The side with home court first.
	tids: [number, number];
	won: SeriesScore;
	bestOf: number;
	finals: { score: SeriesScore; prob: number }[];
};

// Which futures markets a bracket still leaves open.
//
// A real book takes a market down the moment its outcome is knowable, and
// `confProb` here means "reaches the final series" - which is settled as soon
// as the final series exists. Without this the Conference Winner market stayed
// up through the Finals with both finalists priced at a certainty, so either
// one was a guaranteed payout on a publicly known result.
//
// Two ways a conference gets settled:
//   - The final series is set, so both participants have already reached it.
//   - Only one of that conference's teams is still alive in the round being
//     played. Conference finals rarely end on the same day, so this closes the
//     first one as it finishes rather than waiting for the round to turn over.
export const bracketMarketsOpen = ({
	matchups,
	bestOf,
}: {
	// The in-progress round's matchups.
	matchups: BracketMatchup[];
	// Games in that round's series.
	bestOf: number;
}): { conferenceCids: Set<number>; title: boolean } => {
	const winsNeeded = Math.ceil(bestOf / 2);

	// Who can still win their current series.
	const alive: BracketTeam[] = [];
	let anyUndecided = false;
	for (const m of matchups) {
		if (!m.away) {
			alive.push(m.home);
			continue;
		}
		if (m.home.won >= winsNeeded) {
			alive.push(m.home);
		} else if (m.away.won >= winsNeeded) {
			alive.push(m.away);
		} else {
			alive.push(m.home, m.away);
			anyUndecided = true;
		}
	}

	// One matchup left is the final series, so every conference's representative
	// is already known - whoever wins it, both got there.
	const conferenceCids = new Set<number>();
	if (matchups.length > 1) {
		const perConf = new Map<number, number>();
		for (const t of alive) {
			perConf.set(t.cid, (perConf.get(t.cid) ?? 0) + 1);
		}
		for (const [cid, count] of perConf) {
			if (count > 1) {
				conferenceCids.add(cid);
			}
		}
	}

	// The title is settled once the last series left has a winner.
	return { conferenceCids, title: anyUndecided || matchups.length > 1 };
};

export const simulatePlayoffBracket = ({
	matchups,
	startRound,
	numGamesPlayoffSeries,
	ratings,
	ratingsByDay,
	iterations = 256,
	seed = 1,
	ratingUncertainty = 1,
	hcaPoints = 0,
	sigma = MARGIN_SIGMA,
	finalsNeutral = false,
	seedOrder,
	playIns = [],
	bookDoubt,
	hurtRisks,
}: {
	// The in-progress round's matchups, in bracket order (winners of matchups
	// 2i and 2i+1 meet next round - BBGM's fill order; with reseeding enabled the
	// real pairings can differ, an acceptable pricing approximation).
	matchups: BracketMatchup[];
	// Index into numGamesPlayoffSeries for the in-progress round.
	startRound: number;
	numGamesPlayoffSeries: number[];
	// Point margin vs an average team, per tid (same scale as FuturesTeam.rating).
	ratings: Map<number, number>;
	// The same, playoff day by playoff day from tonight (index 0), for teams
	// whose strength moves as injuries heal: each game is played by the team
	// as it stands that day, the last entry holding from then on. A team's
	// Game 6 without its star and its Game 7 with him are different games,
	// and one number for the whole run priced both as neither. Missing: the
	// team's `ratings` number every day.
	ratingsByDay?: Map<number, readonly number[]>;
	// How many draws of the book's doubt about the teams are averaged over
	// (each one worked out exactly).
	iterations?: number;
	seed?: number;
	// How unsure the book is of each team's strength, in points: one number
	// for all, or per team (a team missing from the map: 0).
	ratingUncertainty?: number | Map<number, number>;
	// Home team's expected margin bump in points (engine-calibrated,
	// length-scaled; 0 when the league plays neutral-site playoffs).
	hcaPoints?: number;
	// Per-game margin sigma (length-scaled by the caller).
	sigma?: number;
	// League set to a neutral-site finals: no home edge in the final series.
	finalsNeutral?: boolean;
	// Regular-season finish order (lower = better record), so home court in
	// later rounds goes to the better record - the engine's actual rule -
	// instead of whoever sat higher in the bracket. Omitted: bracket position
	// decides.
	seedOrder?: Map<number, number>;
	// The play-in, while it is being played: it fills the pending first-round
	// slots, so its teams are priced.
	playIns?: PlayInState[];
	// The real book's doubt about every team, on top of ratingUncertainty
	// (see futuresDoubt.ts).
	bookDoubt?: BookDoubt;
	// Each team's men's chances of being hurt in the games ahead, and what
	// each costs it (see futuresDoubt.ts). The worlds the board is averaged
	// over are then stratified (Latin hypercube) rather than antithetic.
	hurtRisks?: ReadonlyMap<number, readonly HurtRisk[]>;
}): BracketFuturesResult => {
	// Every tid in the bracket: the result maps cover exactly the teams still
	// in it (anyone else is simply not in the market).
	const allTids: number[] = [];
	const addTid = (tid: number) => {
		if (!allTids.includes(tid)) {
			allTids.push(tid);
		}
	};
	for (const m of matchups) {
		addTid(m.home.tid);
		if (m.away) {
			addTid(m.away.tid);
		}
	}
	for (const playIn of playIns) {
		for (const game of playIn) {
			if (game) {
				addTid(game.home.tid);
				addTid(game.away.tid);
			}
		}
	}

	// The play-in's days still to come: its first games, then its last.
	const playInDays =
		playIns.length === 0
			? 0
			: playIns.some(
						([first, second]) =>
							first.winner === undefined || second.winner === undefined,
				  )
				? 2
				: 1;

	// Days only matter where a team's strength moves from one to the next.
	const knownHorizon = Math.max(
		0,
		...allTids.map((tid) => (ratingsByDay?.get(tid)?.length ?? 1) - 1),
	);
	const sdOf = (tid: number) =>
		typeof ratingUncertainty === "number"
			? ratingUncertainty
			: (ratingUncertainty.get(tid) ?? 0);
	// Every day the bracket can still run, for the injuries still to come.
	const maxDays =
		playInDays +
		Math.max(0, ...matchups.map((m) => m.nextDay ?? 0)) +
		numGamesPlayoffSeries
			.slice(startRound)
			.reduce((sum, games) => sum + games, 0);
	const inPlayIn = new Set<number>();
	for (const playIn of playIns) {
		for (const game of playIn) {
			if (game) {
				inPlayIn.add(game.home.tid);
				inPlayIn.add(game.away.tid);
			}
		}
	}
	const nextDayOf = new Map<number, number>();
	for (const m of matchups) {
		for (const t of m.away ? [m.home, m.away] : [m.home]) {
			nextDayOf.set(t.tid, playIns.length > 0 ? playInDays : (m.nextDay ?? 0));
		}
	}
	const worlds =
		bookDoubt || hurtRisks
			? drawWorlds({
					tids: allTids,
					sd: sdOf,
					doubt: bookDoubt,
					hurtRisks,
					firstDay: (tid) =>
						inPlayIn.has(tid) ? 0 : (nextDayOf.get(tid) ?? 0),
					days: maxDays,
					n: Math.max(2, iterations),
					seed,
				})
			: drawMisses(allTids, sdOf, iterations, seed).map((miss) => ({
					miss,
					hurt: new Map<number, number[]>(),
				}));

	const titleSum = new Map<number, number>();
	const confSum = new Map<number, number>();
	const seriesSum = new Map<number, number>();

	const bestOfNow = numGamesPlayoffSeries[startRound] ?? 7;
	const seriesFinals = matchups.flatMap(({ away, home, nextDay }) => {
		if (!away || home.pending || away.pending || bestOfNow <= 1) {
			return [];
		}
		const won: SeriesScore = [home.won, away.won];
		const finals = possibleFinals(bestOfNow, won);
		return finals.length === 1
			? []
			: [
					{
						tids: [home.tid, away.tid] as [number, number],
						won,
						bestOf: bestOfNow,
						finals: finals.map((score) => ({ score, prob: 0 })),
						start: playIns.length > 0 ? playInDays : (nextDay ?? 0),
					},
				];
	});

	for (const { miss, hurt } of worlds) {
		const horizon = Math.max(
			knownHorizon,
			...[...hurt.values()].map((days) => days.length - 1),
		);
		const trackDays = horizon > 0;
		// Each team's strength in this world, day by day (its last day holding
		// after).
		const table = new Map<number, Float64Array>();
		for (const tid of allTids) {
			const byDay = ratingsByDay?.get(tid);
			const hurtDays = hurt.get(tid);
			const days = Math.max(1, byDay?.length ?? 1, hurtDays?.length ?? 1);
			const row = new Float64Array(days);
			const m = miss.get(tid) ?? 0;
			for (let d = 0; d < days; d++) {
				row[d] =
					(byDay !== undefined && byDay.length > 0
						? byDay[Math.min(d, byDay.length - 1)]!
						: (ratings.get(tid) ?? 0)) +
					m +
					(hurtDays && hurtDays.length > 0
						? hurtDays[Math.min(d, hurtDays.length - 1)]!
						: 0);
			}
			table.set(tid, row);
		}
		const strengthOn = (tid: number, day: number) => {
			const row = table.get(tid);
			return row ? row[Math.min(Math.max(0, day), row.length - 1)]! : 0;
		};
		const gameP = (
			better: number,
			other: number,
			day: number,
			betterHome: boolean,
			neutral: boolean,
		) =>
			marginToWinProb(
				strengthOn(better, day) -
					strengthOn(other, day) +
					(neutral ? 0 : betterHome ? hcaPoints : -hcaPoints),
				sigma,
			);

		// The play-in, worked out, seats the pending first-round slots.
		const seat = new Map<number, Slot>();
		for (const [first, second, last] of playIns) {
			const g = (game: PlayInGame) => ({
				home: game.home.tid,
				away: game.away.tid,
				...(game.winner !== undefined ? { winner: game.winner } : {}),
			});
			const { seven, eight } = exactPlayIn(
				{
					first: g(first),
					second: g(second),
					...(last ? { last: g(last) } : {}),
				},
				(home, away, day) =>
					marginToWinProb(
						strengthOn(home, day) - strengthOn(away, day) + hcaPoints,
						sigma,
					),
				playInDays - 1,
			);
			seat.set(first.home.tid, seven);
			seat.set(first.away.tid, eight);
		}
		const slotOf = (t: BracketTeam): Slot =>
			(t.pending ? seat.get(t.tid) : undefined) ?? single(t.tid);

		// The named home side hosts a series under way (or, waiting on the
		// play-in, whoever takes its slot); the better record after that.
		const first = matchups.map((m) => {
			const won = new Map<number, number>();
			if (!m.home.pending) {
				won.set(m.home.tid, m.home.won);
			}
			if (m.away && !m.away.pending) {
				won.set(m.away.tid, m.away.won);
			}
			return {
				a: slotOf(m.home),
				...(m.away ? { b: slotOf(m.away) } : {}),
				won,
				aHome: true,
				// The first round waits for the play-in.
				start: playIns.length > 0 ? playInDays : (m.nextDay ?? 0),
			};
		});
		const homeOf = (x: number, y: number) =>
			seedOrder === undefined ||
			(seedOrder.get(x) ?? Infinity) <= (seedOrder.get(y) ?? Infinity);
		const result = exactBracket({
			first,
			bestOfAt: (r) => numGamesPlayoffSeries[startRound + r] ?? 7,
			homeOf,
			gameP,
			hcaOffAt: (_r, numSeries) => numSeries === 1 && finalsNeutral,
			firstStart: 0,
			trackDays,
			steady: (tid) =>
				(ratingsByDay?.get(tid)?.length ?? 0) <= 1 && !hurt.has(tid),
			horizon,
			fixedStarts: hurtRisks !== undefined,
		});
		for (const [tid, p] of result.champion) {
			add(titleSum, tid, p);
		}
		for (const slot of result.finalists) {
			for (const [tid, p] of slot) {
				add(confSum, tid, p);
			}
		}
		for (const slot of result.rounds[0] ?? []) {
			for (const [tid, p] of slot) {
				add(seriesSum, tid, p);
			}
		}
		const neutralNow = matchups.length === 1 && finalsNeutral;
		for (const { finals, start, tids, won } of seriesFinals) {
			const [better, other] = tids;
			const { length, winIn } = seriesOdds({
				bestOf: bestOfNow,
				betterWon: won[0],
				otherWon: won[1],
				pGame: (k, betterHome) =>
					gameP(better, other, start + k, betterHome, neutralNow),
			});
			for (const final of finals) {
				const [b, o] = final.score;
				const g = b + o - won[0] - won[1] - 1;
				final.prob +=
					(b > o ? winIn[g]! : length[g]! - winIn[g]!) / worlds.length;
			}
		}
	}

	const toProb = (m: Map<number, number>) => {
		const out = new Map<number, number>();
		for (const tid of allTids) {
			out.set(tid, Math.min(1, (m.get(tid) ?? 0) / worlds.length));
		}
		return out;
	};

	return {
		titleProb: toProb(titleSum),
		confProb: toProb(confSum),
		seriesProb: toProb(seriesSum),
		seriesFinals: seriesFinals.map(({ start: _start, ...series }) => series),
	};
};
