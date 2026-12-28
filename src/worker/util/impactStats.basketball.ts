// RAPM, EPM AND DARKO: WHAT A TEAM'S SCORING DOES WITH A PLAYER ON THE FLOOR.
//
// The box score stats (PER, BPM, win shares) credit a player with what he did.
// These three start from what the game did while he played: every ten-man
// matchup of the season (Game.shifts), with the possessions and points each
// side got out of it. All are points per 100 possessions better than an
// average player, offense and defense apart, more always better.
//
// - RAPM (regularized adjusted plus-minus): one ridge regression over every
//   matchup, each player's offense and defense an unknown, so his number is
//   what is left after his teammates, his opponents and home court. Knows
//   nothing of the box score, so a season of it is still noisy.
// - EPM (estimated plus-minus): the same regression, but each player starts
//   from what his box score says he is worth instead of from average. The
//   season's best estimate of what a player has been.
// - DARKO (its number is a daily plus-minus): a forecast of what he is now. A
//   Kalman filter over his career: each season's EPM is evidence, as good as
//   the possessions behind it, and between seasons he moves the way players
//   his age do and gets less certain.
//
// The ideas are the public ones (RAPM: Joe Sill, 2010; EPM: Taylor Snarr,
// dunksandthrees.com; DARKO: Kostya Medvedovsky, darko.app). Neither of the
// last two publishes its formula, and theirs fit the NBA. Every number below is
// fit on this game's own sim, where what a player is really worth can be
// measured: 4,300 players each played 28 seasons with and against everybody,
// then ordinary seasons, and careers of five, that these had to guess it from.
// They're off by, after a full season: RAPM 2.2 points, EPM and DARKO 1.0. A
// tenth of the way into one, with careers behind it: EPM 1.6, DARKO 1.1.

import type { SAVED_IMPACT_STATS } from "../../common/impactStats.ts";
import type { Game } from "../../common/types.ts";
import { glimpse } from "../db/foldedRows.ts";

export type ImpactLine = Record<(typeof SAVED_IMPACT_STATS)[number], number>;

export type ImpactPlayer = {
	pid: number;
	born: { year: number };
	// His career, oldest first, this season's row included.
	stats: readonly any[];
};

type ImpactGame = Pick<
	Game,
	"numPlayersOnCourt" | "neutralSite" | "shifts" | "teams"
>;

// How many possessions of average play each player starts out with: the noise
// of one possession against how much players differ. A box score prior leaves
// less unexplained, so it takes more to move a player off it.
const RAPM_POSSESSIONS = 4000;
const EPM_POSSESSIONS = 30000;

// What the box score says a player is worth: points per 100 possessions for
// each of these per 100 possessions over the league's average, [off, def].
const BOX_WEIGHTS = {
	pts: [0.38, 0.039],
	tsa: [-0.503, -0.069],
	tpa: [0.515, -0.022],
	fta: [0.255, 0.198],
	ast: [0.277, -0.091],
	tov: [-0.151, 0.05],
	orb: [0.149, -0.008],
	drb: [0.055, 0.118],
	stl: [-0.216, 0.8],
	blk: [0.493, 0.674],
	pf: [-0.489, -0.397],
} as const;
const BOX_STATS = Object.keys(BOX_WEIGHTS) as (keyof typeof BOX_WEIGHTS)[];
const NUM_BOX = BOX_STATS.length;

// A line over few possessions is mostly luck, so each starts with this many
// possessions of average play...
const BOX_POSSESSIONS = 500;
// ...and a man who hardly plays is likely worse than average, by this much
// before he has played at all, halfway there after this many possessions.
const UNPROVEN = [-1.491, -0.75] as const;
const UNPROVEN_POSSESSIONS = 2000;

// DARKO's filter, [off, def].
const DARKO = [
	{
		// Before he has played: his likely level, and how widely players vary.
		start: { mean: -1.6, variance: 2.85 },
		// One season's EPM off its mark, times its possessions.
		noise: 810,
		// What EPM pulls a man with no possessions to (EPM is never raw).
		epmPull: -0.7,
		// A year's change by age, and how much it varies.
		aging: [
			[19, 0.5],
			[24, 0.3],
			[28, -0.15],
			[36, -0.65],
		],
		agingVariance: [
			[22, 0.7],
			[30, 0.33],
		],
	},
	{
		start: { mean: -0.55, variance: 1.35 },
		noise: 415,
		epmPull: -0.36,
		aging: [
			[19, 0.35],
			[24, 0.1],
			[28, -0.17],
			[36, -0.45],
		],
		agingVariance: [
			[22, 0.16],
			[30, 0.06],
		],
	},
] as const;

// For a season from before EPM was kept (or a real player's, from before the
// league): box plus-minus instead, on EPM's scale, which says less per
// possession, about defense above all.
const BPM_TO_EPM = [
	{ slope: 0.56, noise: 3 },
	{ slope: 0.41, noise: 10 },
] as const;

const POSSESSIONS_PER_MINUTE = 100 / 48;

// Straight lines between points, flat past the ends.
const interpolate = (
	x: number,
	points: readonly (readonly [number, number])[],
) => {
	const first = points[0]!;
	if (x <= first[0]) {
		return first[1];
	}
	for (let i = 1; i < points.length; i++) {
		const [x1, y1] = points[i]!;
		if (x <= x1) {
			const [x0, y0] = points[i - 1]!;
			return y0 + ((x - x0) / (x1 - x0)) * (y1 - y0);
		}
	}
	return points.at(-1)![1];
};

// Every matchup of these games as two regression rows, one side's offense
// against the other's defense and the reverse: the points it scored per
// possession it had.
class Matchups {
	readonly index = new Map<number, number>();
	// Unknowns: each player's offense, each player's defense, then the
	// league's scoring and home court.
	numUnknowns = 0;
	// Per matchup: team 0's players, then team 1's.
	private readonly men: Uint16Array;
	// Per matchup: each side's.
	private readonly poss: Float64Array;
	private readonly pts: Float64Array;
	private readonly home: Float64Array;
	private numMatchups = 0;
	private readonly size: number;

	constructor(games: readonly ImpactGame[], size: number) {
		this.size = size;
		const stride = 2 * size + 4;
		let max = 0;
		for (const { shifts } of games) {
			max += Math.floor(shifts!.length / stride);
		}
		this.men = new Uint16Array(max * 2 * size);
		this.poss = new Float64Array(2 * max);
		this.pts = new Float64Array(2 * max);
		this.home = new Float64Array(max);

		for (const { shifts: maybeShifts, neutralSite } of games) {
			const shifts = maybeShifts!;
			let before = -1;
			for (let i = 0; i + stride <= shifts.length; i += stride) {
				const poss0 = shifts[i + 2 * size]!;
				const poss1 = shifts[i + 2 * size + 1]!;
				if (poss0 + poss1 <= 0) {
					continue;
				}
				const m = this.numMatchups;
				const at = m * 2 * size;
				for (let k = 0; k < 2 * size; k++) {
					const pid = shifts[i + k]!;
					// (The ten of one matchup are mostly the ten of the last.)
					this.men[at + k] =
						before >= 0 && shifts[before + k] === pid
							? this.men[at + k - 2 * size]!
							: this.indexOf(pid);
				}
				before = i;
				this.poss[2 * m] = poss0;
				this.poss[2 * m + 1] = poss1;
				// (Points with no possession of their own have no row to be on.)
				this.pts[2 * m] = poss0 > 0 ? 100 * shifts[i + 2 * size + 2]! : 0;
				this.pts[2 * m + 1] = poss1 > 0 ? 100 * shifts[i + 2 * size + 3]! : 0;
				this.home[m] = neutralSite ? 0 : 0.5;
				this.numMatchups += 1;
			}
		}
		this.numUnknowns = 2 * this.index.size + 2;
	}

	private indexOf(pid: number) {
		let i = this.index.get(pid);
		if (i === undefined) {
			i = this.index.size;
			this.index.set(pid, i);
		}
		return i;
	}

	// Possessions each player was on offense, then on defense, for.
	possessions() {
		const n = this.index.size;
		const out = new Float64Array(2 * n);
		const { men, poss, size } = this;
		for (let m = 0; m < this.numMatchups; m++) {
			for (let k = 0; k < 2 * size; k++) {
				const i = men[m * 2 * size + k]!;
				const side = k < size ? 0 : 1;
				out[i]! += poss[2 * m + side]!;
				out[n + i]! += poss[2 * m + 1 - side]!;
			}
		}
		return out;
	}

	// Adds to `to`, per unknown, `poss * points per 100 expected with x` (the
	// equations' left side), or with `left`, what x leaves of the points
	// scored (their right side less it).
	private apply(x: Float64Array, to: Float64Array, left = false) {
		const n = this.index.size;
		const { home, men, pts, poss, size } = this;
		const muAt = 2 * n;
		const homeAt = muAt + 1;
		const mu = x[muAt]!;
		const homeCourt = x[homeAt]!;
		for (let m = 0, at = 0; m < this.numMatchups; m++, at += 2 * size) {
			let off0 = 0;
			let def0 = 0;
			let off1 = 0;
			let def1 = 0;
			for (let k = 0; k < size; k++) {
				const a = men[at + k]!;
				const b = men[at + size + k]!;
				off0 += x[a]!;
				def0 += x[n + a]!;
				off1 += x[b]!;
				def1 += x[n + b]!;
			}
			const h = home[m]!;
			let y0 = poss[2 * m]! * (mu + h * homeCourt + off0 - def1);
			let y1 = poss[2 * m + 1]! * (mu - h * homeCourt + off1 - def0);
			if (left) {
				y0 = pts[2 * m]! - y0;
				y1 = pts[2 * m + 1]! - y1;
			}
			for (let k = 0; k < size; k++) {
				const a = men[at + k]!;
				const b = men[at + size + k]!;
				to[a]! += y0;
				to[n + a]! -= y1;
				to[b]! += y1;
				to[n + b]! -= y0;
			}
			to[muAt]! += y0 + y1;
			to[homeAt]! += h * (y0 - y1);
		}
	}

	// Ridge regression pulled to `prior` as if by this many possessions of it,
	// by conjugate gradients: a matchup is ten players of the league's hundreds,
	// so a dozen passes over them all is far less work than the full equations.
	solve(prior: Float64Array, pull: number, possessions: Float64Array) {
		const n = 2 * this.index.size;
		const size = this.numUnknowns;
		const { home, numMatchups, poss, pts } = this;

		const x = new Float64Array(size);
		x.set(prior.subarray(0, n));
		let total = 0;
		let points = 0;
		let homeWeight = 0;
		for (let m = 0; m < numMatchups; m++) {
			const both = poss[2 * m]! + poss[2 * m + 1]!;
			total += both;
			points += pts[2 * m]! + pts[2 * m + 1]!;
			homeWeight += both * home[m]! ** 2;
		}
		x[n] = points / total;

		const scale = new Float64Array(size);
		for (let i = 0; i < n; i++) {
			scale[i] = 1 / (possessions[i]! + pull);
		}
		scale[n] = 1 / total;
		scale[n + 1] = homeWeight > 0 ? 1 / homeWeight : 0;

		// (The prior is where x starts, so it pulls at nothing yet.)
		const r = new Float64Array(size);
		this.apply(x, r, true);

		const z = new Float64Array(size);
		const dot = (a: Float64Array, b: Float64Array) => {
			let sum = 0;
			for (let i = 0; i < size; i++) {
				sum += a[i]! * b[i]!;
			}
			return sum;
		};
		for (let i = 0; i < size; i++) {
			z[i] = scale[i]! * r[i]!;
		}
		const d = z.slice();
		const q = new Float64Array(size);
		let rz = dot(r, z);
		const enough = 1e-6 * rz;
		for (let step = 0; step < 100 && rz > enough && rz > 0; step++) {
			q.fill(0);
			this.apply(d, q);
			for (let i = 0; i < n; i++) {
				q[i]! += pull * d[i]!;
			}
			const alpha = rz / dot(d, q);
			for (let i = 0; i < size; i++) {
				x[i]! += alpha * d[i]!;
				r[i]! -= alpha * q[i]!;
				z[i] = scale[i]! * r[i]!;
			}
			const next = dot(r, z);
			const beta = next / rz;
			rz = next;
			for (let i = 0; i < size; i++) {
				d[i] = z[i]! + beta * d[i]!;
			}
		}
		return x.slice(0, n);
	}
}

// What each player's box scores in these games say he is worth.
const boxPrior = (
	games: readonly ImpactGame[],
	matchups: Matchups,
	possessions: Float64Array,
	numPlayersOnCourt: number,
) => {
	const { index } = matchups;
	const n = index.size;
	const box = new Float64Array(n * NUM_BOX);
	const league = new Float64Array(NUM_BOX);
	for (const game of games) {
		for (const t of game.teams) {
			for (const p of glimpse(t, "players") as any[]) {
				const i = index.get(p.pid);
				if (i === undefined || !(p.min > 0)) {
					continue;
				}
				for (let k = 0; k < NUM_BOX; k++) {
					const stat = BOX_STATS[k]!;
					const value = (stat === "tsa" ? p.fga + 0.44 * p.fta : p[stat]) || 0;
					box[i * NUM_BOX + k]! += value;
					league[k]! += value;
				}
			}
		}
	}

	let total = 0;
	for (let i = 0; i < n; i++) {
		total += possessions[i]!;
	}

	// (With fewer men to a side, each has more of the ball.)
	const share = numPlayersOnCourt / 5;
	const out = new Float64Array(2 * n);
	for (let i = 0; i < n; i++) {
		const poss = possessions[i]!;
		const unproven = UNPROVEN_POSSESSIONS / (poss + UNPROVEN_POSSESSIONS);
		for (const side of [0, 1] as const) {
			let value = UNPROVEN[side] * unproven;
			for (let k = 0; k < NUM_BOX; k++) {
				const over = box[i * NUM_BOX + k]! - (league[k]! / total) * poss;
				value +=
					(BOX_WEIGHTS[BOX_STATS[k]!][side] * 100 * share * over) /
					(poss + BOX_POSSESSIONS);
			}
			out[side * n + i] = value;
		}
	}
	return out;
};

// A player's seasons as evidence: regular season and playoffs apart, the rows
// of a traded player's season together. Pro seasons only.
type Evidence = {
	season: number;
	playoffs: boolean;
	min: number;
	row: any;
};
const evidenceOf = (
	stats: readonly any[],
	isPro: (tid: number) => boolean,
): Evidence[] => {
	const out: Evidence[] = [];
	for (const row of stats) {
		if (!isPro(row.tid) || !(row.min > 0)) {
			continue;
		}
		const same = out.findLast(
			(e) => e.season === row.season && e.playoffs === !!row.playoffs,
		);
		if (same) {
			same.min += row.min;
			same.row = row;
		} else {
			out.push({
				season: row.season,
				playoffs: !!row.playoffs,
				min: row.min,
				row,
			});
		}
	}
	return out;
};

// Where a career's evidence leaves one side of a player's game.
const forecast = (
	evidence: readonly { season: number; epm: number; poss: number; k: number }[],
	side: 0 | 1,
	bornYear: number,
	season: number,
) => {
	const model = DARKO[side];
	let { mean, variance } = model.start as { mean: number; variance: number };
	let at = evidence[0]?.season ?? season;
	const advanceTo = (to: number) => {
		for (; at < to; at++) {
			const age = at + 1 - bornYear;
			mean += interpolate(age, model.aging);
			variance += interpolate(age, model.agingVariance);
		}
	};
	for (const { season, epm, poss, k } of evidence) {
		advanceTo(season);
		// (What the possessions alone said, without EPM's pull to average.)
		const noise = model.noise * k;
		const raw =
			(poss + BOX_POSSESSIONS) * epm - BOX_POSSESSIONS * model.epmPull;
		const precision = 1 / variance + poss / noise;
		mean = (mean / variance + raw / noise) / precision;
		variance = 1 / precision;
	}
	advanceTo(season);
	return mean;
};

const weightedMean = (
	values: Float64Array,
	offset: number,
	pids: Iterable<readonly [number, number]>,
	possessions: Float64Array,
	valueFor?: (pid: number) => number | undefined,
) => {
	let sum = 0;
	let anchor = 0;
	let weight = 0;
	for (const [pid, i] of pids) {
		const at = valueFor ? valueFor(pid) : 0;
		if (at === undefined) {
			continue;
		}
		const w = possessions[i]!;
		sum += w * values[offset + i]!;
		anchor += w * at;
		weight += w;
	}
	return weight > 0 ? (sum - anchor) / weight : 0;
};

const round = (x: number) => Math.round(x * 1000) / 1000;

// Every one of these players' lines, from the season's games of one kind
// (regular season or playoffs). Players with no possession in them are left
// out, and it's undefined if no game kept who was on the floor.
export const computeImpactStats = ({
	players,
	games,
	playoffs,
	season,
	isPro = () => true,
}: {
	players: readonly ImpactPlayer[];
	games: Iterable<ImpactGame>;
	playoffs: boolean;
	season: number;
	// Whether a stats row's team is in this league, not a college.
	isPro?: (tid: number) => boolean;
}): Map<number, ImpactLine> | undefined => {
	// (Looked at only: the cache keeps a phone's box scores folded up.)
	const withShifts = Array.from(games, (game) => ({
		neutralSite: game.neutralSite,
		numPlayersOnCourt: game.numPlayersOnCourt,
		shifts: glimpse(game, "shifts"),
		teams: game.teams,
	})).filter((game) => game.shifts?.length);
	const numPlayersOnCourt = withShifts.at(-1)?.numPlayersOnCourt;
	if (!numPlayersOnCourt) {
		return;
	}
	// (The setting changed mid-season: the games played its way.)
	const counted = withShifts.filter(
		(game) => game.numPlayersOnCourt === numPlayersOnCourt,
	);

	const matchups = new Matchups(counted, numPlayersOnCourt);
	const n = matchups.index.size;
	if (n === 0) {
		return;
	}
	const possessions = matchups.possessions();
	const rapm = matchups.solve(
		new Float64Array(2 * n),
		RAPM_POSSESSIONS,
		possessions,
	);
	const epm = matchups.solve(
		boxPrior(counted, matchups, possessions, numPlayersOnCourt),
		EPM_POSSESSIONS,
		possessions,
	);

	// An average player, by how much each played, is 0. In the playoffs that's
	// still the regular season's average player: the playoffs only say who is
	// better than whom among those in them.
	const evidence = new Map(
		players.map((p) => [p.pid, evidenceOf(p.stats, isPro)]),
	);
	for (const [values, keys] of [
		[rapm, ["orapm", "drapm"]],
		[epm, ["oepm", "depm"]],
	] as const) {
		for (const side of [0, 1] as const) {
			const mean = weightedMean(
				values,
				side * n,
				matchups.index,
				possessions,
				playoffs
					? (pid) =>
							evidence
								.get(pid)
								?.findLast((e) => e.season === season && !e.playoffs)?.row[
								keys[side]
							]
					: undefined,
			);
			for (let i = 0; i < n; i++) {
				values[side * n + i]! -= mean;
			}
		}
	}

	const darko = new Float64Array(2 * n);
	const known: [number, number][] = [];
	for (const p of players) {
		const i = matchups.index.get(p.pid);
		if (i === undefined) {
			continue;
		}
		known.push([p.pid, i]);
		for (const side of [0, 1] as const) {
			const key = side === 0 ? "oepm" : "depm";
			const bpmKey = side === 0 ? "obpm" : "dbpm";
			const seasons = [];
			for (const e of evidence.get(p.pid)!) {
				if (e.season === season && e.playoffs === playoffs) {
					continue;
				}
				const poss = e.min * POSSESSIONS_PER_MINUTE;
				if (e.row[key] !== undefined) {
					seasons.push({ season: e.season, epm: e.row[key], poss, k: 1 });
				} else if (Number.isFinite(e.row[bpmKey])) {
					const { slope, noise } = BPM_TO_EPM[side];
					seasons.push({
						season: e.season,
						epm: slope * e.row[bpmKey],
						poss,
						k: noise,
					});
				}
			}
			seasons.push({
				season,
				epm: epm[side * n + i]!,
				poss: possessions[side * n + i]!,
				k: 1,
			});
			darko[side * n + i] = forecast(seasons, side, p.born.year, season);
		}
	}
	return new Map(
		known.map(([pid, i]) => [
			pid,
			{
				orapm: round(rapm[i]!),
				drapm: round(rapm[n + i]!),
				oepm: round(epm[i]!),
				depm: round(epm[n + i]!),
				odarko: round(darko[i]!),
				ddarko: round(darko[n + i]!),
			},
		]),
	);
};
