// WHAT SHOT IT IS. The sim knows a shot's zone, never what he does with it: a
// hook, a floater, a fadeaway, a layup, a dunk, a step-back. That is drawn
// here, straight after the sim along with where he takes it from (see
// shotSpots.ts), as the NBA's own went: every two and every three of the
// 2023-24 season (1,230 games, 132,000 and 86,000 of them, the league's
// play-by-play), each with its place on the floor, how it came and its
// shooter's ratings here that season.
//
// What it is goes by how far out he is before anything else - half the
// floaters are let go 5 to 10 feet out, hooks 3 to 8, fadeaways 8 to 15 -
// then by who he is (a big man who plays inside hooks it, a guard floats it)
// and by his own way of it: a few men go to the hook time and again, others
// as big and as good inside never do. How far such habits go is measured;
// whose they are is drawn from his id, so they are his for life.
//
// A three is a step-back or it isn't: one in twelve, but one in three of those
// a man made himself, one in twenty-eight off a pass. And it is new: one three
// in 180 in 2012, one in 56 in 2016 - so by the league's three-point tendency
// too (1997 to 2025, 8.2 million lines of play-by-play). It takes time: one in
// forty of the threes up within three seconds of a board or a steal, one in
// eight of those late in the clock - so by how long since the last play.

import {
	bellOf,
	chance,
	RATINGS,
	type HowMade,
	type Shooters,
} from "./shooterSpots.ts";

export type ShotSaid =
	| "layup"
	| "floater"
	| "hook"
	| "fade"
	| "stepBack"
	| "jumper";

// (Which ratings tell, in the order of the numbers below; each against the
// game's others', in spreads: see shootersOf.)
const BY = ["hgt", "ins", "fg", "drb", "tp", "dnk"].map((k) =>
	RATINGS.indexOf(k),
);

// The odds of it (logs) against a jumper's: to start with, off a pass, his
// own, the farther round from straight out (all the way to the baseline: 1),
// each three feet farther out than each of FROM, his ratings - and how far
// his own habit goes. `inGame`: what brings the sim's twos, a few more of
// them from out in the lane and past it than the league's, out at as many of
// each a game as the league had (see shotKinds.test.ts).
type Odds = {
	base: number;
	assisted: number;
	own: number;
	round: number;
	out: readonly [number, number, number];
	by: readonly number[];
	habit: number;
	inGame: number;
	// (From the corner; and each whole step of the three-point tendency, 1
	// today, back from it.)
	corner?: number;
	ago?: number;
	// (How long since the play before: over the first QUICK seconds, and each
	// ten after.)
	since?: readonly [number, number];
};
type Table = {
	from: readonly [number, number, number];
	kinds: Partial<Record<ShotSaid, Odds>>;
};

// prettier-ignore
const IN_THE_LANE: Table = {
	from: [4, 6, 8],
	kinds: {
		layup: { base: 3.64, assisted: -0.2, own: -0.67, round: 0.9, out: [-2.65, -0.42, 0.37], by: [0.12, 0.04, -0.25, -0.15, 0.25, 0.21], habit: 0.25, inGame: 0 },
		floater: { base: 2.18, assisted: 0.14, own: -0.22, round: -0.37, out: [-0.12, -0.65, -0.48], by: [-0.06, 0.02, -0.12, -0.06, 0.21, 0.05], habit: 0.4, inGame: -0.36 },
		hook: { base: 1.27, assisted: -0.11, own: -0.01, round: -0.32, out: [-0.45, -1.25, -0.26], by: [0.81, 0.08, -0.16, -0.38, -0.1, 0.05], habit: 0.9, inGame: 0.12 },
		fade: { base: 0.16, assisted: -0.33, own: 0.14, round: 0.24, out: [0.27, -0.27, -0.35], by: [0.33, -0.01, 0.07, 0.01, -0.01, 0.06], habit: 0.7, inGame: -0.15 },
	},
};
// prettier-ignore
const FARTHER_OUT: Table = {
	from: [10, 13, 16],
	kinds: {
		floater: { base: 1.21, assisted: -0.08, own: -0.32, round: -0.76, out: [-1.41, -0.48, 0.77], by: [-0.18, 0.02, -0.26, -0.01, 0.31, 0.08], habit: 0.6, inGame: -0.45 },
		hook: { base: -1.37, assisted: -0.51, own: 0.09, round: -0.3, out: [-2.32, 0.03, 0.42], by: [0.81, 0.05, -0.17, -0.23, -0.01, 0], habit: 0.9, inGame: 0 },
		fade: { base: -0.1, assisted: -0.85, own: 0.13, round: 0.93, out: [-0.68, -0.2, 0.22], by: [0.24, 0.15, 0.01, 0.02, 0.14, 0.13], habit: 0.5, inGame: -0.18 },
		stepBack: { base: -3.73, assisted: -0.61, own: 0.34, round: 0.95, out: [0.32, -0.09, 0.08], by: [-0.05, 0.03, -0.07, 0.19, 0.3, 0.18], habit: 0.6, inGame: -0.33, ago: -4, since: [0.98, 0.17] },
	},
};
// prettier-ignore
const FOR_THREE: Table = {
	from: [24, 26, 28],
	kinds: {
		stepBack: { base: -3.93, assisted: -0.87, own: 1.19, round: 0.12, out: [-0.23, 0.02, -0.65], by: [-0.13, 0.22, 0.05, 0.33, 0.13, 0.06], habit: 0.69, inGame: -0.24, corner: -0.85, ago: -6.6, since: [1.55, 0.48] },
	},
};
const CORNER_ROUND = 72;
const QUICK = 7;
const PLACE = {
	lowPost: IN_THE_LANE,
	midRange: FARTHER_OUT,
	three: FOR_THREE,
};

// A dunk, not a layup, the same way: at the rim, and with his own side's miss
// come back to him.
type Dunks = {
	base: number;
	missed: number;
	assisted: number;
	round: number;
	by: readonly number[];
	habit: number;
	inGame: number;
};
// prettier-ignore
const AT_RIM: Dunks = { base: -1.79, missed: -1.01, assisted: 0.94, round: -0.38, by: [0.45, -0.25, 0.01, -0.05, -0.16, 0.15], habit: 0.6, inGame: -0.06 };
// prettier-ignore
const PUT_BACK: Dunks = { base: -1.29, missed: -1.22, assisted: 0, round: 0, by: [0.38, -0.41, 0.09, 0.09, -0.26, 0.1], habit: 0.4, inGame: 0 };

// (His habits' own draws, past the ones shooterSpots.ts takes: a man's hook
// from in the lane and from past it is the one habit.)
const HABIT: Record<ShotSaid | "dunk", number> = {
	layup: 10,
	floater: 11,
	hook: 12,
	fade: 13,
	stepBack: 14,
	jumper: 15,
	dunk: 16,
};
const habitOf = (pid: number, kind: ShotSaid | "dunk") =>
	bellOf(pid, HABIT[kind])();

const byRatings = (his: number[] | undefined, by: readonly number[]) =>
	his ? by.reduce((a, w, i) => a + w * his[BY[i]!]!, 0) : 0;

export const shotKind = (
	zone: keyof typeof PLACE,
	// From the rim (ft), and round it from straight out (degrees).
	// And how long since the play before (s).
	{ out, round, since }: { out: number; round: number; since: number },
	pid: number,
	how: HowMade,
	shooters: Shooters,
	rng: () => number,
): ShotSaid => {
	const { from, kinds } = PLACE[zone];
	const his = shooters.of(pid);
	const odds = (Object.entries(kinds) as [ShotSaid, Odds][]).map(
		([kind, o]): [ShotSaid, number] => [
			kind,
			Math.exp(
				o.base +
					(how === "missed" ? 0 : o[how]) +
					o.round * (round / 90) +
					(round >= CORNER_ROUND ? (o.corner ?? 0) : 0) +
					(o.ago ?? 0) * (1 - shooters.era) +
					(o.since
						? o.since[0] * Math.min(1, since / QUICK) +
							(o.since[1] * Math.max(0, since - QUICK)) / 10
						: 0) +
					o.out.reduce(
						(a, w, i) => a + (w * Math.max(0, out - from[i]!)) / 3,
						0,
					) +
					byRatings(his, o.by) +
					o.habit * habitOf(pid, kind) -
					// (The habit's own share: as many of it over all as with none.)
					(o.habit * o.habit) / 2 +
					o.inGame,
			),
		],
	);
	let left = rng() * odds.reduce((a, [, w]) => a + w, 1);
	for (const [kind, w] of odds) {
		left -= w;
		if (left < 0) {
			return kind;
		}
	}
	return "jumper";
};

export const isDunk = (
	zone: "atRim" | "putBack",
	round: number,
	pid: number,
	how: HowMade,
	shooters: Shooters,
	rng: () => number,
): boolean => {
	const d = zone === "atRim" ? AT_RIM : PUT_BACK;
	return (
		rng() <
		chance(
			d.base +
				(how === "own" ? 0 : d[how]) +
				d.round * (round / 90) +
				byRatings(shooters.of(pid), d.by) +
				d.habit * habitOf(pid, "dunk") +
				d.inGame,
		)
	);
};
