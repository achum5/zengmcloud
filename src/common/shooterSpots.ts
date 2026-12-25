// WHERE A MAN SHOOTS FROM. The sim knows a shot's zone, never a place on the
// floor (see shotSpots.ts): the place is drawn here as the NBA's own shots
// were spread in it, 2022-23 to 2025-26 (870,000 of them, stats.nba.com's
// locations, each with its shooter's ratings here that season):
//
// - A three by who takes it. The men who handle it, score and shoot take
//   theirs from the top and the wings, and deeper; the ones who run the floor
//   and defend get theirs in the corners. His ratings count against the
//   others' in his game (which says as much in the NBA as the bare numbers,
//   and holds in any league, a college one's too).
// - How it came. One made off the dribble is hardly ever from the corner, one
//   off a pass is a third of the time.
// - His own habits: what he does from season to season that his ratings don't
//   say - a favorite spot, a favorite side, a step deeper than most. How big
//   they are is measured; whose they are is drawn from his id, so they are
//   his for life.
// - The era: the league's own three-point tendency, from the 2003 one's
//   threes on the line and long twos to today's, a few feet behind it and
//   short of the elbow.
//
// Two-pointers' spots don't follow the ratings (tried: no better on men the
// fit had not seen), only how they came and his habits.

import type { FrozenRatings } from "./types.ts";

// From a pass, his own, or missed (nobody knows then whose it was).
export type HowMade = "assisted" | "own" | "missed";

// What is known of the men in the game.
export type Shooters = {
	// His ratings, and how they stand against the others'.
	of: (pid: number) => number[] | undefined;
	// The league's three-point tendency (threePointTendencyFactor): 1 today,
	// less in the past.
	era: number;
};

// A rating's weight, over the threes' places: [corner, then round the arc by
// how far from straight out], and on how deep. Per rating point / its spread
// among the league's shooters.
const THREE_BY_RATING: Record<
	string,
	{ spread: number; at: readonly number[]; deep: number }
> = {
	hgt: {
		spread: 11.7,
		at: [-0.06, 0.14, 0.05, 0.03, -0.03, -0.06, -0.07],
		deep: 0,
	},
	stre: {
		spread: 15.9,
		at: [0.07, -0.01, -0.02, 0.01, -0.01, -0.02, -0.02],
		deep: -0.08,
	},
	spd: {
		spread: 11.8,
		at: [0.14, -0.11, -0.1, -0.05, -0.02, 0.03, 0.1],
		deep: -0.09,
	},
	ins: {
		spread: 18.2,
		at: [-0.24, 0.12, 0.09, 0.03, 0.01, -0.01, -0.01],
		deep: 0.06,
	},
	dnk: {
		spread: 23.5,
		at: [-0.1, 0.06, 0.05, 0.02, 0.04, -0.01, -0.06],
		deep: 0.06,
	},
	ft: {
		spread: 12.1,
		at: [-0.07, 0.03, 0.06, 0.04, -0.01, -0.03, -0.03],
		deep: 0.02,
	},
	fg: { spread: 17.9, at: [-0.13, 0.05, 0.05, 0.03, 0.03, 0, -0.03], deep: 0 },
	tp: {
		spread: 17.7,
		at: [-0.17, 0.01, -0.02, 0, 0.05, 0.07, 0.06],
		deep: 0.17,
	},
	oiq: {
		spread: 11.1,
		at: [0.06, -0.01, -0.01, 0, 0, -0.01, -0.03],
		deep: -0.01,
	},
	diq: {
		spread: 10,
		at: [0.09, -0.06, -0.05, -0.04, -0.01, 0.02, 0.04],
		deep: -0.02,
	},
	drb: {
		spread: 11.4,
		at: [-0.12, 0.06, 0.06, 0.07, 0.03, -0.04, -0.07],
		deep: 0.08,
	},
	pss: {
		spread: 8.4,
		at: [-0.18, 0.09, 0.07, 0.07, 0.03, 0, -0.07],
		deep: 0.04,
	},
	reb: {
		spread: 12.5,
		at: [-0.01, 0.06, 0.05, 0.01, -0.03, -0.04, -0.04],
		deep: -0.04,
	},
};
export const RATINGS = Object.keys(THREE_BY_RATING);

// A zone's places: parts of it by how far round from straight out (degrees,
// either side), each part's odds (logs), what how it came, the era and his
// habits (how far they go) add to them - and then how far out, the odds
// against it being past each distance (logs), the same way.
type Places = {
	from: readonly number[];
	odds: readonly number[];
	assisted: readonly number[];
	own: readonly number[];
	past: readonly number[];
	habit: readonly number[];
	out: {
		ft: readonly number[];
		odds: readonly number[];
		at: readonly number[];
		assisted: number;
		own: number;
		past: number;
		habit: number;
	};
};

// The first is the corner (a place of its own: see cornerThree). Feet past
// the arc - his feet are behind the line, so the ones the NBA has right on it
// are a foot and a bit back.
const THREE: Places = {
	from: [0, 0, 8, 18, 28, 38, 48, 68],
	odds: [0.57, -0.34, -0.31, 0.03, 0.24, -0.04, -0.15],
	assisted: [0.27, -0.12, -0.12, -0.11, -0.06, 0.02, 0.1],
	own: [-0.98, 0.32, 0.41, 0.34, 0.14, -0.02, -0.21],
	past: [0.2, -0.23, -0.57, -0.59, -0.24, 0.23, 0.65],
	habit: [0.4, 0.36, 0.27, 0.21, 0.17, 0.17, 0.24],
	out: {
		ft: [1.2, 1.3, 1.45, 1.7, 2, 2.35, 2.77, 3.3, 4.05, 4.96, 6.25, 8.24],
		odds: [
			-3.84, -2.76, -1.97, -1.27, -0.65, -0.1, 0.48, 1.1, 1.84, 2.61, 3.53,
			4.84,
		],
		at: [0, 0, 0, 0.1, 0.03, -0.38, -1.29],
		assisted: -0.08,
		own: 0,
		past: -1.25,
		habit: 0.34,
	},
};
// Feet from the rim.
const MID_RANGE: Places = {
	from: [0, 12, 28, 45, 62, 78, 90],
	odds: [0.32, 0.39, 0.32, -0.17, -0.53, -0.32],
	assisted: [0.13, 0.01, -0.15, -0.14, -0.02, 0.16],
	own: [0.06, 0.1, 0.12, 0.01, -0.08, -0.2],
	past: [-1.39, -1.34, -0.22, 0.63, 1.08, 1.73],
	habit: [0.32, 0.19, 0.22, 0.25, 0.35, 0.43],
	out: {
		ft: [10.3, 11, 11.7, 12.4, 13.1, 14, 14.9, 15.9, 16.9, 18, 19.4, 21.3],
		odds: [
			-3.1, -1.82, -1.17, -0.75, -0.4, -0.04, 0.29, 0.65, 1.02, 1.46, 2.09,
			3.27,
		],
		at: [0, 0.13, 0.58, 0.34, -0.03, 0.03],
		assisted: -0.05,
		own: -0.18,
		past: 1.08,
		habit: 0.48,
	},
};
const LOW_POST: Places = {
	from: [0, 15, 35, 55, 75, 90],
	odds: [0.35, 0.26, 0.19, -0.05, -0.75],
	assisted: [0.15, 0.04, -0.1, -0.07, -0.02],
	own: [0.11, 0.02, -0.01, -0.02, -0.11],
	past: [-0.27, -0.71, -0.32, 0.42, 1.6],
	habit: [0.29, 0.14, 0.17, 0.25, 0.34],
	out: {
		ft: [4.4, 4.7, 5.1, 5.6, 6.1, 6.7, 7.3, 8, 8.8, 9.6],
		odds: [-3.22, -2.01, -1.31, -0.83, -0.43, 0, 0.42, 0.91, 1.58, 3.12],
		at: [0, -0.04, -0.44, -0.53, -0.08],
		assisted: -0.2,
		own: 0.13,
		past: 0.3,
		habit: 0.32,
	},
};
const PLACES = { three: THREE, midRange: MID_RANGE, lowPost: LOW_POST };
export type PlacedZone = keyof typeof PLACES;
const ZONES = Object.keys(PLACES) as PlacedZone[];

// How far a side he likes goes (log odds of it).
const SIDE_HABIT = 0.28;
// Up the sideline from the baseline, a corner three's feet: tenths of them.
const CORNER_UP = [
	3, 4.25, 4.7, 5.3, 6, 6.9, 7.9, 9.2, 10.7, 12.2, 13.7,
] as const;

// The oldest era the shots go back to (2003). How far out they were taken
// moved early in the change since, the places round the floor all along it.
const OLDEST = 0.476;
const OUT_PER = 0.13;

// A seeded stream (mulberry32).
export const streamOf = (seed: number) => {
	let a = seed >>> 0;
	return () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));
export const chance = (z: number) => 1 / (1 + Math.exp(-z));

// A man's own numbers, spread as a bell curve is, from his id.
export const bellOf = (pid: number, which: number) => {
	const next = streamOf(Math.imul(pid * 8 + which + 1, 2654435761));
	return () =>
		Math.sqrt(-2 * Math.log(1 - next())) * Math.cos(2 * Math.PI * next());
};
const habitsOf = (pid: number, zone: PlacedZone) => {
	const bell = bellOf(pid, ZONES.indexOf(zone));
	const { habit, out } = PLACES[zone];
	return {
		at: habit.map((h) => h * bell()),
		out: out.habit * bell(),
		// (One side for his threes, one for his twos.)
		side: SIDE_HABIT * bellOf(pid, zone === "three" ? 6 : 7)(),
	};
};

// Each man's ratings against the game's shooters' (every attempt counted: a
// man who takes 20 weighs as much as four who take five), in spreads.
export const shootersOf = (
	pids: number[],
	ratings: FrozenRatings | undefined,
	era = 1,
): Shooters => {
	const col = RATINGS.map((k) => ratings?.keys.indexOf(k) ?? -1);
	const sum = RATINGS.map(() => 0);
	const n = RATINGS.map(() => 0);
	const known = (pid: number, i: number) => {
		const v = ratings?.of[pid]?.[col[i]!];
		return typeof v === "number" && Number.isFinite(v) ? v : undefined;
	};
	for (const pid of pids) {
		for (let i = 0; i < RATINGS.length; i++) {
			const v = known(pid, i);
			if (v !== undefined) {
				sum[i]! += v;
				n[i]! += 1;
			}
		}
	}
	return {
		of: (pid) =>
			ratings?.of[pid] &&
			RATINGS.map((k, i) => {
				const v = known(pid, i);
				return v === undefined || n[i] === 0
					? 0
					: clamp((v - sum[i]! / n[i]!) / THREE_BY_RATING[k]!.spread, -4, 4);
			}),
		era: clamp(Number.isFinite(era) ? era : 1, OLDEST, 1),
	};
};

export type ShooterSpot = {
	// In the corner: how far up the sideline from the baseline (ft).
	corner?: number;
	// Else round the rim: this far from straight out (degrees), this far out -
	// for a three, past the arc (ft).
	round: number;
	out: number;
	// Which side of the rim.
	side: -1 | 1;
};

// Where along a list of distances the odds put him.
const along = (
	ft: readonly number[],
	odds: readonly number[],
	z: number,
): number => {
	const last = ft.length - 1;
	if (z <= odds[0]!) {
		return ft[0]!;
	}
	if (z >= odds[last]!) {
		return ft[last]!;
	}
	let i = 1;
	while (odds[i]! < z) {
		i += 1;
	}
	const f = (z - odds[i - 1]!) / (odds[i]! - odds[i - 1]!);
	return ft[i - 1]! + f * (ft[i]! - ft[i - 1]!);
};

export const shooterSpot = (
	zone: PlacedZone,
	pid: number,
	how: HowMade,
	shooters: Shooters,
	rng: () => number,
	// More or less in the corner than that (log odds): a college line's.
	cornerMore = 0,
): ShooterSpot => {
	const P = PLACES[zone];
	const his = zone === "three" ? shooters.of(pid) : undefined;
	const habits = habitsOf(pid, zone);
	const ago = 1 - shooters.era;
	const came = how === "missed" ? undefined : P[how];
	const odds = P.odds.map((base, k) => {
		let z = base + (came?.[k] ?? 0) + P.past[k]! * ago + habits.at[k]!;
		if (zone === "three" && k === 0) {
			z += cornerMore;
		}
		if (his) {
			for (let i = 0; i < RATINGS.length; i++) {
				z += his[i]! * THREE_BY_RATING[RATINGS[i]!]!.at[k]!;
			}
		}
		return Math.exp(z);
	});
	let left = rng() * odds.reduce((a, b) => a + b, 0);
	let k = 0;
	while (k < odds.length - 1 && left >= odds[k]!) {
		left -= odds[k]!;
		k += 1;
	}
	const side = rng() < chance(habits.side) ? 1 : -1;
	const u = clamp(rng(), 1e-6, 1 - 1e-6);
	if (zone === "three" && k === 0) {
		const at = u * (CORNER_UP.length - 1);
		const i = Math.floor(at);
		return {
			corner: CORNER_UP[i]! + (at - i) * (CORNER_UP[i + 1]! - CORNER_UP[i]!),
			round: 90,
			out: 0,
			side,
		};
	}
	let z =
		Math.log(u / (1 - u)) +
		P.out.at[k]! +
		(how === "missed" ? 0 : P.out[how]) +
		P.out.past * (1 - Math.exp(-ago / OUT_PER)) +
		habits.out;
	if (his) {
		for (let i = 0; i < RATINGS.length; i++) {
			z += his[i]! * THREE_BY_RATING[RATINGS[i]!]!.deep;
		}
	}
	return {
		round: P.from[k]! + rng() * (P.from[k + 1]! - P.from[k]!),
		out: along(P.out.ft, P.out.odds, z),
		side,
	};
};
