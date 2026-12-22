// THE ONE READ OF THE SITUATION (league setting smartLateGame): what the score,
// the clock and the ball are worth, worked out from what a possession brings, a
// second at a time back from the horn. Everything a team does with the end of a
// period in mind asks it - when the shot goes up, whether it needs a three,
// whether to foul, how much to lean on the best man - so holding for the last
// shot, going two for one, running time off the clock, hurrying, and fouling to
// get the ball back all come out of the same numbers. None has a rule of its own.
//
// In the last period (and overtime) the worth is the chance of winning; before
// that it is the points still to be won in the period.
//
// Fit to 2,460 real games (NBA play-by-play, 2022-24): how much less a shot is
// worth as the horn nears, and how far teams go with what a choice is worth
// (SHOT_TIME, NEED_THREE, FOUL, PATIENCE and STARS below). By score and seconds
// left it fouls about as often as they do, shoots about as soon, and goes for as
// many threes.
//
// (No imports from the worker: the college games' second worker runs this too.)

export type SituationRules = {
	shotClock: number; // [seconds]
	threePointers: boolean;
	// How often a shot goes in next to a league with default settings
	twoFactor: number;
	threeFactor: number;
	ftp: number;
};

// What a shot brings when there is time for it: the chances of one, two and
// three points. A two and a three are worth the same (1.06), so with nothing
// riding on it neither is the better shot.
const TWO = [0.06, 0.45, 0.033] as const;
const THREE = [0.01, 0.015, 0.34] as const;
const BEST_FACTOR = 1.8; // Any more and a two would go in more than always

const PROB_TOV = 0.125;
const PROB_ORB = 0.26;
const PROB_ORB_FT = 0.13;

// Going up with this many seconds left, next to the same shot with time to
// spare: a defense set for it, and now and then no shot off at all.
const TWO_LATE = [0.45, 0.8, 0.88, 0.94, 0.97] as const;
const THREE_LATE = [0.28, 0.55, 0.72, 0.84, 0.9] as const;

// How long it takes to get a good shot [seconds]: the share of one a team can
// count on this long after winning the ball is 1 - e^(-seconds / SET_UP). With
// the tables above, that is what an NBA possession brings by how much of the
// period was left when it began.
const SET_UP = 3;

// How long it takes to foul [seconds]
const FOUL_SECONDS = 1.5;

// The margin matters no more beyond this
const MAX_MARGIN = 30;
const MARGINS = 2 * MAX_MARGIN + 1;

// How far back from the horn it is worked out [seconds]
const MAX_SECONDS = 720;

// A team plays on to about its last chance in 100,000, and counts a game that
// is all but won (1 in 500) as won.
const NO_CHANCE = 1e-5;
const AS_GOOD_AS_WON = 2e-3;

// The end of the period has a say in when the shot goes up from here
// [seconds]: in the last period, and before it.
const LOOKS_AHEAD = { last: 300, other: 60 };

// How far a choice goes with what it is worth (0 = not at all): log odds of
// winning, or points in a period that isn't the last.
const SHOT_TIME = { last: 8, other: 15 };
const NEED_THREE = 1.6;
const FOUL = 1 / 3;

// Late in the last period every team works longer for its shot [seconds], and
// longer still by how much a point is worth (next to EARLY_STAKES).
const PATIENCE = { always: 1.6, stakes: 20 };

// Now and then the shot is simply there, whatever the clock says
const TAKES_WHAT_COMES = 0.1;

// How much more the ball finds the best man, by how much a point is worth (next
// to EARLY_STAKES).
const STARS = 16;

// What a point is worth as the last period begins (chance of winning)
const EARLY_STAKES = 0.045;

const clamp = (x: number, min: number, max: number) =>
	x < min ? min : x > max ? max : x;

// The share of a good shot there is `left` seconds from the horn
export const lateShot = (left: number, three: boolean) =>
	(three ? THREE_LATE : TWO_LATE)[Math.floor(left)] ?? 1;

const setUp = (seconds: number) => 1 - Math.exp(-seconds / SET_UP);

// Half the opponent's chances taken away counts the same whether the game is
// even or nearly gone.
const odds = (chance: number) =>
	Math.log((chance + NO_CHANCE) / (1 - chance + AS_GOOD_AS_WON));

export class Situation {
	private rules: SituationRules;

	// Chance of winning for the team that just won the ball, by whole seconds
	// left and its lead: [t * MARGINS + lead + MAX_MARGIN]
	private win = new Float64Array((MAX_SECONDS + 1) * MARGINS);

	// The same, if it is left to play (nobody fouls)
	private winPlay = new Float64Array((MAX_SECONDS + 1) * MARGINS);

	// Points it will outscore the other team by in the rest of a period that
	// isn't the last
	private points = new Float64Array(MAX_SECONDS + 1);

	constructor(rules: SituationRules) {
		this.rules = rules;

		for (let i = 0; i < MARGINS; i++) {
			const lead = i - MAX_MARGIN;
			this.win[i] = this.winPlay[i] = lead > 0 ? 1 : lead === 0 ? 0.5 : 0;
		}

		for (let t = 1; t <= MAX_SECONDS; t++) {
			// With no more than the shot clock left, it can be run out
			const runOut = t <= rules.shotClock;
			const first = runOut ? 0 : t - rules.shotClock;

			let points = runOut ? 0 : -Infinity;
			for (let left = first; left < t; left++) {
				points = Math.max(points, this.pointsFrom(left, setUp(t - left)));
			}
			this.points[t] = points;

			for (let i = 0; i < MARGINS; i++) {
				const lead = i - MAX_MARGIN;
				let play = runOut ? this.win[i]! : 0;
				for (let left = first; left < t; left++) {
					const look = setUp(t - left);
					play = Math.max(play, this.chanceFrom(left, lead, false, look));
					if (rules.threePointers) {
						play = Math.max(play, this.chanceFrom(left, lead, true, look));
					}
				}
				this.winPlay[t * MARGINS + i] = play;
				this.win[t * MARGINS + i] = Math.min(play, this.chanceFouled(t, lead));
			}
		}
	}

	private at(table: Float64Array, t: number, lead: number) {
		const i = clamp(lead, -MAX_MARGIN, MAX_MARGIN) + MAX_MARGIN;
		const seconds = clamp(t, 0, MAX_SECONDS);
		const below = Math.floor(seconds);
		const a = table[below * MARGINS + i]!;
		return below === seconds
			? a
			: a + (seconds - below) * (table[(below + 1) * MARGINS + i]! - a);
	}

	private pointsAt(t: number) {
		const seconds = clamp(t, 0, MAX_SECONDS);
		const below = Math.floor(seconds);
		const a = this.points[below]!;
		return below === seconds
			? a
			: a + (seconds - below) * (this.points[below + 1]! - a);
	}

	// How good a shot it is, next to one with time to spare
	private quality(left: number, three: boolean, look: number) {
		return (
			lateShot(left, three) *
			look *
			Math.min(
				BEST_FACTOR,
				three ? this.rules.threeFactor : this.rules.twoFactor,
			)
		);
	}

	// Chance of winning for a team this far ahead whose shot goes up with `left`
	// on the clock
	private chanceFrom(left: number, lead: number, three: boolean, look = 1) {
		const q = this.quality(left, three, look);
		const shot = three ? THREE : TWO;
		let miss = 1;
		let chance = 0;
		for (let pts = 1; pts <= 3; pts++) {
			const p = shot[pts - 1]! * q;
			miss -= p;
			chance += p * (1 - this.at(this.win, left, -(lead + pts)));
		}
		const after = left - 2;
		chance +=
			miss *
			(after <= 0
				? this.at(this.win, 0, lead)
				: PROB_ORB * this.at(this.win, after, lead) +
					(1 - PROB_ORB) * (1 - this.at(this.win, after, -lead)));
		return (
			PROB_TOV * (1 - this.at(this.win, left, -lead)) + (1 - PROB_TOV) * chance
		);
	}

	private pointsFrom(left: number, look = 1) {
		const q = this.quality(left, false, look);
		let miss = 1;
		let points = 0;
		for (let pts = 1; pts <= 3; pts++) {
			const p = TWO[pts - 1]! * q;
			miss -= p;
			points += p * (pts - this.pointsAt(left));
		}
		points += miss * (2 * PROB_ORB - 1) * this.pointsAt(left - 2);
		return PROB_TOV * -this.pointsAt(left) + (1 - PROB_TOV) * points;
	}

	// Chance of winning for the team with the ball, sent to the line for two
	private chanceFouled(t: number, lead: number) {
		const { ftp } = this.rules;
		const left = Math.max(0, t - FOUL_SECONDS);
		let chance = 0;
		for (const first of [0, 1]) {
			chance +=
				(first === 1 ? ftp : 1 - ftp) *
				(ftp * (1 - this.at(this.win, left, -(lead + first + 1))) +
					(1 - ftp) *
						(PROB_ORB_FT * this.at(this.win, left, lead + first) +
							(1 - PROB_ORB_FT) *
								(1 - this.at(this.win, left, -(lead + first)))));
		}
		return chance;
	}

	// Seconds from now to the shot, for a team that has just won the ball and any
	// other time would shoot in about `mean` (`sd`). A fast break that is on
	// (`fastBreak`, the seconds it takes) is finished if that is as good as
	// playing for a shot. undefined when the end of the period has no say in it.
	shotTime({
		t,
		lead,
		last,
		soonest,
		latest,
		mean,
		sd,
		fastBreak,
	}: {
		t: number;
		lead: number;
		last: boolean;
		soonest: number;
		latest: number;
		mean: number;
		sd: number;
		fastBreak: number | undefined;
	}): number | undefined {
		if (
			t > (last ? LOOKS_AHEAD.last : LOOKS_AHEAD.other) ||
			latest < soonest ||
			Math.random() < TAKES_WHAT_COMES
		) {
			return;
		}

		const worth = (seconds: number) => {
			const left = Math.max(0, t - seconds);
			if (!last) {
				return SHOT_TIME.other * this.pointsFrom(left);
			}
			const two = this.chanceFrom(left, lead, false);
			return (
				SHOT_TIME.last *
				odds(
					this.rules.threePointers
						? Math.max(two, this.chanceFrom(left, lead, true))
						: two,
				)
			);
		};

		const usually =
			mean +
			(last ? PATIENCE.always + PATIENCE.stakes * this.stakes(t, lead) : 0);

		// (Next to the first, so that nothing overflows)
		const base = worth(soonest);
		const weights: number[] = [];
		let usual = 0;
		let total = 0;
		for (let seconds = soonest; seconds <= latest; seconds++) {
			const prior = Math.exp(-(((seconds - usually) / sd) ** 2) / 2);
			const weight = prior * Math.exp(worth(seconds) - base);
			usual += prior;
			total += weight;
			weights.push(weight);
		}

		if (
			fastBreak !== undefined &&
			Math.random() < (Math.exp(worth(fastBreak) - base) * usual) / total
		) {
			return fastBreak;
		}

		let r = Math.random() * total;
		let i = 0;
		while (i < weights.length - 1 && r > weights[i]!) {
			r -= weights[i]!;
			i += 1;
		}
		return Math.min(latest, soonest + i + Math.random() - 0.5);
	}

	// How much likelier a three than a two gets (its odds) by what the score needs.
	// Nobody passes one up because a two would do.
	three(left: number, lead: number) {
		return this.rules.threePointers
			? Math.exp(
					NEED_THREE *
						Math.max(
							0,
							odds(this.chanceFrom(left, lead, true)) -
								odds(this.chanceFrom(left, lead, false)),
						),
				)
			: 1;
	}

	// How often the team without the ball, `lead` the other team's, fouls to get
	// it back - or to keep it from a three that ties
	foul(t: number, lead: number) {
		const better =
			odds(1 - this.chanceFouled(t, lead)) -
			odds(1 - this.at(this.winPlay, t, lead));
		return better > 0 ? 1 - Math.exp(-FOUL * better) : 0;
	}

	// How much more a point is worth now than early on
	private stakes(t: number, lead: number) {
		const point =
			(this.at(this.win, t, lead + 1) - this.at(this.win, t, lead - 1)) / 2;
		return Math.max(0, point - EARLY_STAKES);
	}

	// Added to how much the ball finds the best man, by what a point is worth
	stars(t: number, lead: number) {
		return STARS * this.stakes(t, lead);
	}
}

const situations = new Map<string, Situation>();

// Working it out takes a moment, so once for each set of rules
export const getSituation = (rules: SituationRules) => {
	const key = JSON.stringify(rules);
	let situation = situations.get(key);
	if (!situation) {
		if (situations.size >= 4) {
			situations.clear();
		}
		situation = new Situation(rules);
		situations.set(key, situation);
	}
	return situation;
};
