import { realGauss, truncGauss, uniform } from "../../../common/random.ts";
import { sigmoid } from "../../util/simHelpers.ts";
import type { Miss, MissedFrom } from "./boards.ts";
import { noSooner } from "./shotChoice.ts";

// AFTER AN OWN BOARD. The man who got it goes straight back up - a tip, or
// caught and put back - or he hasn't got that and it is played on: thrown out to
// an open shooter inside a few seconds, or a new set.
//
// Fit to the NBA's play-by-play of 2022-23 and 2023-24: 49,418 own boards, 20 a
// game (tools: /mnt/project-files/threads/putbacks). He goes back up about as
// often whatever the score and the clock say.

// How often he goes back up, by how he finishes at the rim: the league's own
// players' boards on their composite ratings (278 men, 36,992 boards; .67
// between the two, better than their rebounding or their shooting tell it).
const UP = { at: -1.82, byRim: 3.42 };
// ... more often off a miss in close, where it comes down close, than off a
// long one (these on its log odds): 72% off a shot at the rim, 31% off a three.
// A blocked one is loose on the floor, or in a crowd.
const UP_FROM: Record<MissedFrom, number> = {
	tip: 0.5,
	rim: 0.87,
	post: 0.51,
	mid: -0.4,
	three: -1,
	ft: -1.3,
};
const UP_BLOCKED = -1;
const UP_LAST_SECONDS = 0.85; // no time for anything else

// He tips it (and doesn't come down with it), or gathers it and goes up.
const TIP = { at: -1.54, byRim: 2 };
const TIP_FROM: Record<MissedFrom, number> = {
	tip: 0.25,
	rim: 0.25,
	post: 0,
	mid: -0.3,
	three: -0.5,
	ft: -0.4,
};
const TIP_BLOCKED = -2;
const TIP_SECONDS = [0.1, 0.35] as const;
const GATHER_SECONDS = { mean: 0.9, sd: 0.8, min: 0.4, max: 3.2 };

// Played on: seconds from the board to the shot, most of them soon (a log
// curve), till the short shot clock an own board gets.
const ON_SECONDS = { median: 4.5, spread: 0.62, min: 0.6, max: 13.5 };

// Own boards for every shot from a set.
const BOARDS_PER_SHOT = 0.12;

export type SecondChance =
	| { up: "tip" | "gather"; dt: number }
	| { up?: undefined; dt: number };

export const goesUpOdds = (shootingAtRim: number, off?: Miss) =>
	sigmoid(
		shootingAtRim,
		UP.byRim,
		-(UP.at + (off ? UP_FROM[off.from] + (off.blocked ? UP_BLOCKED : 0) : 0)) /
			UP.byRim,
	);

export const secondChance = (
	shootingAtRim: number,
	t: number,
	latest: number,
	off?: Miss,
): SecondChance => {
	const lastSeconds = t < 1.5;
	if (
		Math.random() <
		(lastSeconds ? UP_LAST_SECONDS : goesUpOdds(shootingAtRim, off))
	) {
		const tip =
			t < 0.6 ||
			Math.random() <
				sigmoid(
					shootingAtRim,
					TIP.byRim,
					-(
						TIP.at +
						(off ? TIP_FROM[off.from] + (off.blocked ? TIP_BLOCKED : 0) : 0)
					) / TIP.byRim,
				);
		return tip
			? {
					up: "tip",
					dt: Math.min(t * 0.8, latest, uniform(...TIP_SECONDS)),
				}
			: {
					up: "gather",
					dt: Math.min(
						t * 0.8,
						latest,
						truncGauss(
							GATHER_SECONDS.mean,
							GATHER_SECONDS.sd,
							GATHER_SECONDS.min,
							GATHER_SECONDS.max,
						),
					),
				};
	}

	const max = Math.min(latest, ON_SECONDS.max);
	const dt = ON_SECONDS.median * Math.exp(ON_SECONDS.spread * realGauss(0, 1));
	return {
		dt:
			dt >= ON_SECONDS.min && dt <= max
				? dt
				: uniform(Math.min(ON_SECONDS.min, max / 2), max),
	};
};

// The man with the board keeps it and shoots, if not straight back up, beyond his
// part of any other shot ...
export const keptIt = (seconds: number) => 0.62 * Math.exp(-seconds / 2);

// ... or somebody else does: thrown out to him, and he has to get it up, no
// sooner than this [seconds]. (29 of their threes in 21 tracked games: one in
// fifty by 1.95, one in ten by 2.1.)
export const ANOTHER_SOONEST = 2;
export const byAnother = (seconds: number) =>
	noSooner(seconds, ANOTHER_SOONEST);

// ... and threw the pass himself ...
export const threwItHimself = (seconds: number) =>
	Math.exp(-((seconds / 4.4) ** 1.6));
// ... or it took another one or two, and somebody still found the shooter.
export const foundInTime = (seconds: number) => Math.exp(-((seconds / 9) ** 2));

// The shots a man will get off his own team's misses, as shares of the team's
// shots: his part of the boards times how often he goes back up. They are part
// of the shots his usage stands for, so a set is run for him that much less.
export const shotsOffTheGlass = (
	rebounding: number[],
	shootingAtRim: number[],
) => {
	const total = rebounding.reduce((sum, x) => sum + x, 0);
	return rebounding.map((x, i) =>
		total > 0
			? (BOARDS_PER_SHOT * x * goesUpOdds(shootingAtRim[i]!)) / total
			: 0,
	);
};
