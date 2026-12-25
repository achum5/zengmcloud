import { realGauss, truncGauss, uniform } from "../../../common/random.ts";
import { sigmoid } from "../../util/simHelpers.ts";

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
// long one (these on its log odds): 68% off a shot at the rim, 34% off a three.
export type MissedFrom = "rim" | "post" | "mid" | "three" | "ft";
const UP_FROM = { rim: 0.7, post: 0.35, mid: -0.3, three: -0.65, ft: -0.9 };
const UP_LAST_SECONDS = 0.85; // no time for anything else

// He tips it (and doesn't come down with it), or gathers it and goes up.
const TIP = { at: -1.54, byRim: 2 };
const TIP_FROM = { rim: 0.25, post: 0, mid: -0.3, three: -0.5, ft: -0.4 };
const TIP_SECONDS = [0.1, 0.35] as const;
const GATHER_SECONDS = { mean: 0.9, sd: 0.8, min: 0.4, max: 3.2 };

// Played on: seconds from the board to the shot, most of them soon (a log
// curve), till the short shot clock an own board gets.
const ON_SECONDS = { median: 3.8, spread: 0.75, min: 0.6, max: 13.5 };
// ... and how much likelier than usual (its odds) a quick one is a three.
const KICK_OUT = { odds: 4.5, fades: 2.2 };

// The man who missed it is the likeliest to get it back from in close, and far
// less so from out at the arc: his part of the boards, times this.
export const OWN_MISS = {
	rim: 2.5,
	post: 1.7,
	mid: 0.55,
	three: 0.35,
	ft: 0.8,
};

// Own boards for every shot from a set.
const BOARDS_PER_SHOT = 0.12;

export type SecondChance =
	| { up: "tip" | "gather"; dt: number }
	| { up?: undefined; dt: number };

export const goesUpOdds = (shootingAtRim: number, from?: MissedFrom) =>
	sigmoid(
		shootingAtRim,
		UP.byRim,
		-(UP.at + (from ? UP_FROM[from] : 0)) / UP.byRim,
	);

export const secondChance = (
	shootingAtRim: number,
	t: number,
	latest: number,
	from?: MissedFrom,
): SecondChance => {
	const lastSeconds = t < 1.5;
	if (
		Math.random() <
		(lastSeconds ? UP_LAST_SECONDS : goesUpOdds(shootingAtRim, from))
	) {
		const tip =
			t < 0.6 ||
			Math.random() <
				sigmoid(
					shootingAtRim,
					TIP.byRim,
					-(TIP.at + (from ? TIP_FROM[from] : 0)) / TIP.byRim,
				);
		return tip
			? { up: "tip", dt: Math.min(t * 0.8, uniform(...TIP_SECONDS)) }
			: {
					up: "gather",
					dt: Math.min(
						t * 0.8,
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

// How much likelier than usual a shot this soon after an own board is a three.
export const kickOutThree = (seconds: number) =>
	1 + KICK_OUT.odds * Math.exp(-Math.max(0, seconds - 1) / KICK_OUT.fades);

// The man with the board threw the pass himself ...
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
